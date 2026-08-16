package sixty

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"math"
	mathrand "math/rand"
	"net/http"
	"os"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"time"
)

// The public entry point.
//
//	func main() {
//	    defer sixty.Init(sixty.Config{}).Shutdown(context.Background())
//	    ...
//	}
//
// Everything else follows: database/sql queries become child spans of whatever
// operation is running, HTTP requests become root spans through Middleware, and
// the rollup ships on an interval.
//
// ── What is different from the Node and Python agents, and why ───────────────
//
// Neither a build transform nor a decorator is possible here. Go has no
// ambient context and no import hook, and the language's own answer — pass a
// context.Context — is the one this package uses. So functions are measured by
// two lines at the top of the ones worth measuring, and nothing is measured by
// magic. In exchange, there is no build step to configure and nothing to
// misconfigure.
//
// There is also no `cpu` or `blocked` signal, which the Python agent has. Those
// come from a per-thread CPU clock, and a goroutine is not a thread: it migrates
// between them mid-span, so any number this package reported would be the CPU of
// whatever else happened to be running there. The collector treats a missing
// measurement as missing rather than as zero, so a Go service is simply never
// asked about it.

// Config carries what the agent needs. Every field falls back to a SIXTY_*
// environment variable, so the zero value is the normal way to call Init.
type Config struct {
	APIKey      string
	Endpoint    string
	Service     string
	Environment string
	Release     string
	RepoURL     string

	// FlushInterval defaults to 15s.
	FlushInterval time.Duration
	// SampleRate is the share of uneventful traces kept as exemplars. Errors and
	// slow outliers are kept regardless. Defaults to 0.05.
	SampleRate float64
	// SlowTrace is the duration above which a trace is kept whatever the sample
	// rate says. Defaults to one second.
	SlowTrace time.Duration

	// HTTPClient sends the flushes. Supply one to control proxying, TLS or
	// timeouts; the default has a 10 second timeout and no keep-alive surprises.
	HTTPClient *http.Client
	// Transport replaces the whole send. Mostly for tests.
	Transport Transport

	// OnWarn receives the agent's own problems. Defaults to stderr, at most once
	// a minute per kind.
	OnWarn func(string)

	// Debug logs one line at startup saying what the agent decided.
	Debug bool
}

// Agent is a running agent. The zero value is inert, so a nil-safe Shutdown is
// always available even when Init declined to start.
type Agent struct {
	config     Config
	aggregator *aggregator
	exporter   *exporter

	stop     chan struct{}
	stopped  sync.Once
	done     chan struct{}
	slowNS   int64
	sampleAt float64
}

var (
	current   *Agent
	currentMu sync.RWMutex
)

func active() bool {
	currentMu.RLock()
	defer currentMu.RUnlock()
	return current != nil
}

// Init starts the agent. Idempotent: a second call returns the first agent, so a
// library that initialises defensively cannot end up with two flush loops
// writing the same window.
//
// Returns an inert agent when there is no API key, having said so once — an
// agent that cannot report is inactive rather than fatal.
func Init(config Config) *Agent {
	currentMu.Lock()
	defer currentMu.Unlock()
	if current != nil {
		return current
	}

	config = resolveConfig(config)
	if config.APIKey == "" {
		config.OnWarn("sixty: no API key found (set SIXTY_API_KEY or Config.APIKey). Agent is inactive.")
		return &Agent{config: config}
	}

	configureStack(moduleRootDir())

	client := config.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: flushTimeout}
	}
	transport := config.Transport
	if transport == nil {
		transport = defaultTransport(client)
	}

	agent := &Agent{
		config:     config,
		aggregator: newAggregator(0.01, config.OnWarn),
		exporter: &exporter{
			endpoint: strings.TrimRight(config.Endpoint, "/"),
			path:     "/v1/ingest",
			apiKey:   config.APIKey,
			resource: resource{
				Service:     config.Service,
				Environment: config.Environment,
				Release:     config.Release,
				RepoURL:     config.RepoURL,
			},
			transport: transport,
			onWarn:    config.OnWarn,
		},
		stop:     make(chan struct{}),
		done:     make(chan struct{}),
		slowNS:   int64(config.SlowTrace),
		sampleAt: config.SampleRate,
	}

	setSpanSink(func(s *Span) {
		defer func() {
			// An agent bug must never surface as an application error, and this
			// runs inside the caller's goroutine.
			if r := recover(); r != nil {
				config.OnWarn(fmt.Sprintf("sixty: internal error recording span: %v", r))
			}
		}()
		agent.aggregator.record(s)
		agent.maybeKeepExemplar(s)
	})

	go agent.loop()
	current = agent

	if config.Debug {
		config.OnWarn(fmt.Sprintf("sixty: active — service=%s env=%s release=%s",
			config.Service, config.Environment, orNone(config.Release)))
	}
	return agent
}

func (a *Agent) loop() {
	defer close(a.done)
	ticker := time.NewTicker(a.config.FlushInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			a.exporter.flush(context.Background(), a.aggregator.drain(), false)
		case <-a.stop:
			return
		}
	}
}

// Flush sends whatever has accumulated, now. Called for you on Shutdown.
func (a *Agent) Flush(ctx context.Context) {
	if a == nil || a.exporter == nil {
		return
	}
	a.exporter.flush(ctx, a.aggregator.drain(), false)
}

// Shutdown stops the flush loop and sends a final window. Safe on a nil or inert
// agent, so `defer sixty.Init(cfg).Shutdown(ctx)` is always correct.
func (a *Agent) Shutdown(ctx context.Context) {
	if a == nil || a.exporter == nil {
		return
	}
	a.stopped.Do(func() {
		close(a.stop)
		<-a.done

		if !a.exporter.giveUpAtExit() {
			a.exporter.flush(ctx, a.aggregator.drain(), true)
		}

		setSpanSink(nil)
		currentMu.Lock()
		if current == a {
			current = nil
		}
		currentMu.Unlock()
	})
}

// maybeKeepExemplar keeps the full span tree when it is worth keeping.
// Aggregates already cover "what happened"; exemplars exist to answer "show me
// one".
func (a *Agent) maybeKeepExemplar(s *Span) {
	if s.parent != nil {
		return // only complete traces
	}
	s.mu.Lock()
	isError := s.err != nil
	s.mu.Unlock()

	isSlow := int64(s.duration) > a.slowNS
	if !s.recording && !isError && !isSlow {
		return
	}

	reason := "sampled"
	switch {
	case isError:
		reason = "error"
	case isSlow:
		reason = "slow"
	}

	spans := make([]exemplarSpan, 0, 16)
	flattenSpan(s, &spans, nil)
	a.exporter.queueExemplar(exemplar{
		// Minted here rather than when the span started: this is the only place
		// an id is read, and only a few traces per thousand reach it.
		TraceID:    newTraceID(),
		StartedAt:  s.start.UnixMilli(),
		DurationMS: msOf(s.duration),
		IsError:    isError,
		Reason:     reason,
		RootKey:    spanKeyOf(s).wire(),
		Spans:      spans,
	})
}

func flattenSpan(s *Span, out *[]exemplarSpan, parentID *string) {
	id := strconv.Itoa(len(*out))
	s.mu.Lock()
	attrs, spanErr, name := s.attrs, s.err, s.name
	children := append([]*Span(nil), s.children...)
	s.mu.Unlock()

	*out = append(*out, exemplarSpan{
		ID:         id,
		ParentID:   parentID,
		Kind:       s.kind,
		Name:       name,
		DurationMS: msOf(s.duration),
		SelfMS:     msOf(s.selfTime()),
		DBCalls:    s.dbCalls.Load(),
		DBRows:     s.dbRows.Load(),
		Attrs:      attrs,
		Error:      spanErr,
	})
	for _, child := range children {
		flattenSpan(child, out, &id)
	}
}

func msOf(d time.Duration) float64 {
	return math.Round(float64(d)/float64(time.Millisecond)*1000) / 1000
}

func shouldRecord() bool {
	currentMu.RLock()
	agent := current
	currentMu.RUnlock()
	if agent == nil || agent.sampleAt <= 0 {
		return false
	}
	return mathrand.Float64() < agent.sampleAt
}

func newTraceID() string {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 16)
	}
	return hex.EncodeToString(buf[:])
}

func resolveConfig(c Config) Config {
	if c.APIKey == "" {
		c.APIKey = env("API_KEY")
	}
	if c.Endpoint == "" {
		c.Endpoint = firstNonEmpty(env("ENDPOINT"), "http://localhost:4319")
	}
	if c.Service == "" {
		c.Service = firstNonEmpty(env("SERVICE"), inferServiceName())
	}
	if c.Environment == "" {
		c.Environment = firstNonEmpty(env("ENV"), os.Getenv("ENVIRONMENT"), "development")
	}
	if c.Release == "" {
		c.Release = inferRelease()
	}
	if c.RepoURL == "" {
		c.RepoURL = firstNonEmpty(env("REPO_URL"), githubRepoURL())
	}
	if c.FlushInterval == 0 {
		c.FlushInterval = envDuration("FLUSH_MS", 15*time.Second)
	}
	if c.SampleRate == 0 {
		c.SampleRate = envFloat("SAMPLE_RATE", 0.05)
	}
	if c.SlowTrace == 0 {
		c.SlowTrace = time.Second
	}
	if c.OnWarn == nil {
		c.OnWarn = func(message string) { fmt.Fprintln(os.Stderr, message) }
	}
	if !c.Debug {
		c.Debug = env("DEBUG") == "1"
	}
	return c
}

// inferRelease finds the commit this binary was built from.
//
// ── The one thing Go makes easier than every other runtime here ──────────────
//
// Release attribution is what makes deploy-anchored detection possible, and in
// every other agent it depends on the deployment platform exporting a variable.
// The Go toolchain stamps the VCS revision into the binary itself, so a service
// built with `go build` from a git checkout knows its own commit with nothing
// configured anywhere. The environment still wins when it is set, because a
// platform that says otherwise usually has a reason.
func inferRelease() string {
	if v := env("RELEASE"); v != "" {
		return v
	}
	for _, name := range []string{
		"VERCEL_GIT_COMMIT_SHA", "RENDER_GIT_COMMIT", "RAILWAY_GIT_COMMIT_SHA",
		"HEROKU_SLUG_COMMIT", "GITHUB_SHA", "FLY_MACHINE_VERSION", "SOURCE_VERSION",
	} {
		if v := os.Getenv(name); v != "" {
			return v
		}
	}
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range info.Settings {
			if setting.Key == "vcs.revision" {
				return setting.Value
			}
		}
	}
	return ""
}

func moduleRootDir() string {
	if dir, err := os.Getwd(); err == nil {
		return dir
	}
	return ""
}

func inferServiceName() string {
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Path != "" {
		if i := strings.LastIndex(info.Main.Path, "/"); i != -1 {
			return info.Main.Path[i+1:]
		}
		return info.Main.Path
	}
	if dir, err := os.Getwd(); err == nil {
		return filepath.Base(dir)
	}
	return "unknown-service"
}

func githubRepoURL() string {
	if repo := os.Getenv("GITHUB_REPOSITORY"); repo != "" {
		return "https://github.com/" + repo
	}
	return ""
}

// env reads SIXTY_X, then DRIFT_X.
//
// The product is called sixty, so its variables are SIXTY_*. They used to be
// DRIFT_*, and that name is not ours to retire: it is set in other people's
// deployments. Emptiness is checked per name rather than after choosing one, so
// a half-filled SIXTY_X cannot shadow a working DRIFT_X.
func env(name string) string {
	if v := os.Getenv("SIXTY_" + name); v != "" {
		return v
	}
	return os.Getenv("DRIFT_" + name)
}

func envDuration(name string, fallback time.Duration) time.Duration {
	if raw := env(name); raw != "" {
		if ms, err := strconv.ParseFloat(raw, 64); err == nil && ms > 0 {
			return time.Duration(ms) * time.Millisecond
		}
	}
	return fallback
}

func envFloat(name string, fallback float64) float64 {
	if raw := env(name); raw != "" {
		if v, err := strconv.ParseFloat(raw, 64); err == nil {
			return v
		}
	}
	return fallback
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

func orNone(s string) string {
	if s == "" {
		return "(none)"
	}
	return s
}

func errorTypeName(err error) string {
	return fmt.Sprintf("%T", err)
}
