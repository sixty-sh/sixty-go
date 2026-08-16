package sixty

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"
)

// Transport. Flushes aggregate windows and exemplar traces to the collector.
//
// Rules this obeys, because an observability agent that harms the host is worse
// than no agent at all:
//   - never block the request path (the send runs on the agent's own goroutine)
//   - never grow without bound (queues are capped and drop oldest)
//   - never keep the process alive (the flush goroutine exits on Shutdown)
//   - never panic into user code (every entry point recovers)

const (
	maxQueuedExemplars = 200
	flushTimeout       = 10 * time.Second
	// The last send before the process exits runs while the process is trying to
	// leave, so it gets a short leash. A collector that has gone away must not
	// add ten seconds to every shutdown.
	finalFlushTimeout = 2 * time.Second
)

type resource struct {
	Service     string `json:"service"`
	Environment string `json:"environment"`
	Release     string `json:"release"`
	RepoURL     string `json:"repoUrl"`
}

type frame struct {
	File string `json:"file"`
	Line int    `json:"line"`
	Fn   string `json:"fn"`
}

type errorSample struct {
	Message string `json:"message"`
	Count   int64  `json:"count"`
}

type operationPayload struct {
	Key            string        `json:"key"`
	Kind           string        `json:"kind"`
	Name           string        `json:"name"`
	NormalizedSQL  *string       `json:"normalizedSql"`
	SourceFile     *string       `json:"sourceFile"`
	SourceLine     *int          `json:"sourceLine"`
	Outbound       *bool         `json:"outbound,omitempty"`
	Frames         []frame       `json:"frames"`
	Plan           *string       `json:"plan"`
	Count          int64         `json:"count"`
	Errors         int64         `json:"errors"`
	DurationSketch string        `json:"durationSketch"`
	SelfSketch     string        `json:"selfSketch"`
	RowsSketch     *string       `json:"rowsSketch"`
	RowsSum        int64         `json:"rowsSum"`
	DBCallsSum     int64         `json:"dbCallsSum"`
	DBCallsMax     int64         `json:"dbCallsMax"`
	BytesSketch    *string       `json:"bytesSketch"`
	BytesSum       int64         `json:"bytesSum"`
	ErrorSamples   []errorSample `json:"errorSamples"`
}

type edgePayload struct {
	ParentKey      string `json:"parentKey"`
	ChildKey       string `json:"childKey"`
	Count          int64  `json:"count"`
	DurationSketch string `json:"durationSketch"`
	RowsSum        int64  `json:"rowsSum"`
}

type metricsPayload struct {
	WindowStart int64              `json:"windowStart"`
	WindowEnd   int64              `json:"windowEnd"`
	Operations  []operationPayload `json:"operations"`
	Edges       []edgePayload      `json:"edges"`
}

type exemplarSpan struct {
	ID         string         `json:"id"`
	ParentID   *string        `json:"parentId"`
	Kind       string         `json:"kind"`
	Name       string         `json:"name"`
	DurationMS float64        `json:"durationMs"`
	SelfMS     float64        `json:"selfMs"`
	DBCalls    int64          `json:"dbCalls"`
	DBRows     int64          `json:"dbRows"`
	Attrs      map[string]any `json:"attrs"`
	Error      *spanError     `json:"error"`
}

type exemplar struct {
	TraceID    string         `json:"traceId"`
	StartedAt  int64          `json:"startedAt"`
	DurationMS float64        `json:"durationMs"`
	IsError    bool           `json:"isError"`
	Reason     string         `json:"reason"`
	RootKey    string         `json:"rootKey"`
	Spans      []exemplarSpan `json:"spans"`
}

type flushBody struct {
	Resource  resource        `json:"resource"`
	Metrics   *metricsPayload `json:"metrics"`
	Exemplars []exemplar      `json:"exemplars"`
	SentAt    int64           `json:"sentAt"`
}

// Transport sends one flush. Replaceable so tests can watch what would have gone
// out, and so a caller behind a proxy can supply their own client.
type Transport func(ctx context.Context, url string, headers map[string]string, body []byte) (status int, err error)

type exporter struct {
	endpoint  string
	path      string
	apiKey    string
	resource  resource
	transport Transport
	onWarn    func(string)

	mu        sync.Mutex
	exemplars []exemplar
	failures  int
	warnedAt  time.Time
}

func defaultTransport(client *http.Client) Transport {
	return func(ctx context.Context, url string, headers map[string]string, body []byte) (int, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
		if err != nil {
			return 0, err
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		res, err := client.Do(req)
		if err != nil {
			return 0, err
		}
		defer res.Body.Close()
		// Read and discard: an unread body cannot be returned to the connection
		// pool, so skipping this leaks a connection per flush.
		if res.StatusCode >= 400 {
			detail, _ := io.ReadAll(io.LimitReader(res.Body, 200))
			return res.StatusCode, fmt.Errorf("%s", bytes.TrimSpace(detail))
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 4096))
		return res.StatusCode, nil
	}
}

func (e *exporter) queueExemplar(ex exemplar) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.exemplars) >= maxQueuedExemplars {
		e.exemplars = e.exemplars[1:]
	}
	e.exemplars = append(e.exemplars, ex)
}

// giveUpAtExit reports whether the last-gasp send is worth attempting.
//
// A collector that has refused or timed out on the last few windows will refuse
// this one too, and the only observable difference is how long the process takes
// to die. Three consecutive failures is enough evidence; a single blip still
// gets its final flush.
func (e *exporter) giveUpAtExit() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.failures >= 3
}

func (e *exporter) flush(ctx context.Context, metrics *metricsPayload, final bool) {
	defer func() {
		// An agent bug must never reach the host, and this runs on a goroutine
		// the host did not start — an unrecovered panic here would take the whole
		// process down rather than one request.
		if r := recover(); r != nil {
			e.warn(fmt.Sprintf("internal error during flush: %v", r))
		}
	}()

	e.mu.Lock()
	exemplars := e.exemplars
	e.exemplars = nil
	e.mu.Unlock()

	if metrics == nil && len(exemplars) == 0 {
		return
	}

	body, err := json.Marshal(flushBody{
		Resource:  e.resource,
		Metrics:   metrics,
		Exemplars: exemplars,
		SentAt:    time.Now().UnixMilli(),
	})
	if err != nil {
		e.warn("could not encode window: " + err.Error())
		return
	}

	headers := map[string]string{"content-type": "application/json"}
	// Omitted rather than sent empty when there is no key: an empty bearer is a
	// different failure from an absent one.
	if e.apiKey != "" {
		headers["authorization"] = "Bearer " + e.apiKey
	}

	timeout := flushTimeout
	if final {
		timeout = finalFlushTimeout
	}
	sendCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	status, err := e.transport(sendCtx, e.endpoint+e.path, headers, body)
	switch {
	case err != nil && status == 0:
		e.warn("ingest unreachable: " + err.Error())
	case status >= 400:
		e.warn(fmt.Sprintf("ingest rejected payload: %d %v", status, err))
	default:
		e.mu.Lock()
		e.failures = 0
		e.mu.Unlock()
	}
}

func (e *exporter) warn(message string) {
	e.mu.Lock()
	e.failures++
	failures := e.failures
	now := time.Now()
	// Log the first failure, then at most once a minute. An agent that spams
	// stderr during a collector outage is its own incident.
	quiet := failures > 1 && now.Sub(e.warnedAt) <= time.Minute
	if !quiet {
		e.warnedAt = now
	}
	e.mu.Unlock()

	if quiet {
		return
	}
	if failures > 1 {
		message = fmt.Sprintf("%s (%d failures)", message, failures)
	}
	e.onWarn("sixty: " + message)
}
