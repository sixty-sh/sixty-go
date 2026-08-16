package sixty

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// The agent end to end: measure, roll up, and flush a payload the collector
// would accept — and keep answering requests when it would not.

type collector struct {
	mu       sync.Mutex
	payloads []flushBody
	status   int
	err      error
	block    chan struct{}
}

func (c *collector) transport(ctx context.Context, url string, headers map[string]string, body []byte) (int, error) {
	if c.block != nil {
		select {
		case <-c.block:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	var payload flushBody
	if err := json.Unmarshal(body, &payload); err != nil {
		return 0, err
	}
	c.mu.Lock()
	c.payloads = append(c.payloads, payload)
	status, err := c.status, c.err
	c.mu.Unlock()
	if status == 0 {
		status = 202
	}
	return status, err
}

func (c *collector) operations(t *testing.T) map[string]operationPayload {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	out := map[string]operationPayload{}
	for _, payload := range c.payloads {
		if payload.Metrics == nil {
			continue
		}
		for _, op := range payload.Metrics.Operations {
			out[op.Name] = op
		}
	}
	return out
}

func withCollector(t *testing.T) (*Agent, *collector) {
	t.Helper()
	c := &collector{}
	agent := startTest(t, func(cfg *Config) { cfg.Transport = c.transport })
	return agent, c
}

func TestAFlushCarriesWhatTheCollectorNeeds(t *testing.T) {
	agent, c := withCollector(t)

	for i := 0; i < 5; i++ {
		ctx, span := Start(context.Background(), "orders.GetUserOrders")
		_, query := startSpan(ctx, kindDB, "select:orders", "select * from orders where user_id = ?")
		query.Set("normalizedSql", "select * from orders where user_id = ?")
		query.Set("rows", 30)
		query.End()
		span.End()
	}
	agent.Flush(context.Background())

	c.mu.Lock()
	payload := c.payloads[0]
	c.mu.Unlock()

	if payload.Resource.Service != "go-test" || payload.Resource.Release != "v1" {
		t.Errorf("resource = %+v", payload.Resource)
	}

	ops := map[string]operationPayload{}
	for _, op := range payload.Metrics.Operations {
		ops[op.Key] = op
	}

	function, ok := ops["function\x01orders.GetUserOrders"]
	if !ok {
		t.Fatalf("no function operation in %v", keysOf(ops))
	}
	if function.Count != 5 || function.DBCallsSum != 5 || function.DBCallsMax != 1 {
		t.Errorf("function counters wrong: %+v", function)
	}
	if function.RowsSum != 150 {
		t.Errorf("function rowsSum = %d, want 150", function.RowsSum)
	}

	// Keyed by the wire form, which is what the collector fingerprints: the
	// identity with its kind in front.
	query, ok := ops["db\x01select * from orders where user_id = ?"]
	if !ok {
		t.Fatalf("no db operation in %v", keysOf(ops))
	}
	if query.Count != 5 || query.RowsSum != 150 {
		t.Errorf("query counters wrong: %+v", query)
	}

	// The edge is what turns "this function is slow" into "because of this query".
	if len(payload.Metrics.Edges) != 1 || payload.Metrics.Edges[0].Count != 5 {
		t.Errorf("edges = %+v", payload.Metrics.Edges)
	}

	// And the sketches decode to the distribution that was measured.
	rows, err := SketchFromBase64(*query.RowsSketch)
	if err != nil {
		t.Fatalf("decoding rows sketch: %v", err)
	}
	if rows.Count() != 5 {
		t.Errorf("rows sketch holds %d observations, want 5", rows.Count())
	}
	if got := rows.Quantile(0.5); got < 29 || got > 31 {
		t.Errorf("rows p50 = %v, want ~30", got)
	}
}

func TestAnHTTPRequestIsTheRootOfEverythingUnderIt(t *testing.T) {
	agent, c := withCollector(t)

	handler := Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, span := Start(r.Context(), "orders.Summary")
		for i := 0; i < 3; i++ {
			_, query := startSpan(ctx, kindDB, "select:items", "select items")
			query.Set("rows", 4)
			query.End()
		}
		span.End()
		w.Header().Set("content-type", "application/json")
		fmt.Fprint(w, "{}")
	}))

	server := httptest.NewServer(handler)
	defer server.Close()
	get(t, server.URL+"/users/42/orders")
	agent.Flush(context.Background())

	ops := c.operations(t)
	request, ok := ops["GET /users/:id/orders"]
	if !ok {
		t.Fatalf("request operation missing; have %v", keysOf(ops))
	}
	if request.DBCallsSum != 3 || request.RowsSum != 12 {
		t.Errorf("request did not inherit its children's work: %+v", request)
	}
	if request.BytesSum != 2 {
		t.Errorf("bytes = %d, want 2", request.BytesSum)
	}
}

func TestARouteFromTheRouterBeatsTheHeuristic(t *testing.T) {
	agent, c := withCollector(t)

	handler := Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		SetRoute(r.Context(), "/users/{userID}/orders")
		w.WriteHeader(http.StatusOK)
	}))
	server := httptest.NewServer(handler)
	defer server.Close()

	get(t, server.URL+"/users/42/orders")
	get(t, server.URL+"/users/9999/orders")
	agent.Flush(context.Background())

	ops := c.operations(t)
	if op, ok := ops["GET /users/{userID}/orders"]; !ok || op.Count != 2 {
		t.Errorf("two ids should be one operation named by the router; have %v", keysOf(ops))
	}
}

func TestAFailingEndpointIsRecordedAsAnError(t *testing.T) {
	agent, c := withCollector(t)

	handler := Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	server := httptest.NewServer(handler)
	defer server.Close()

	get(t, server.URL+"/products")
	agent.Flush(context.Background())

	if op := c.operations(t)["GET /products"]; op.Errors != 1 {
		t.Errorf("errors = %d, want 1", op.Errors)
	}
}

func TestAPanickingHandlerIsRecordedAndStillPanics(t *testing.T) {
	// Swallowing it would turn a crash the operator can see into a 200 they
	// cannot. The finding is a side effect; the panic is the caller's.
	agent, c := withCollector(t)

	handler := Middleware(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic("kaboom")
	}))
	server := httptest.NewServer(handler)
	server.Config.ErrorLog = quietLogger()
	defer server.Close()

	get(t, server.URL+"/explode") // the server recovers; the client sees a failure
	agent.Flush(context.Background())

	ops := c.operations(t)
	op, ok := ops["GET /explode"]
	if !ok {
		t.Fatalf("no operation for the panicking route; have %v", keysOf(ops))
	}
	if op.Errors != 1 {
		t.Errorf("errors = %d, want 1", op.Errors)
	}
	if len(op.ErrorSamples) == 0 || !strings.Contains(op.ErrorSamples[0].Message, "kaboom") {
		t.Errorf("the panic value should be in the error sample: %+v", op.ErrorSamples)
	}
}

func TestHealthChecksAreNotOperations(t *testing.T) {
	agent, c := withCollector(t)
	server := httptest.NewServer(Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "ok")
	})))
	defer server.Close()

	get(t, server.URL+"/health")
	agent.Flush(context.Background())

	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.payloads) != 0 {
		t.Errorf("a health check produced a flush: %+v", c.payloads)
	}
}

func TestStreamingStillFlushes(t *testing.T) {
	// The wrapper around ResponseWriter must not hide the flusher, or a
	// streaming endpoint stops streaming — in production, silently, which is
	// exactly what an observability package must never cause.
	startTest(t)
	handler := Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "first")
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Errorf("flush through the wrapper failed: %v", err)
		}
		fmt.Fprint(w, "second")
	}))
	server := httptest.NewServer(handler)
	defer server.Close()

	if body := get(t, server.URL+"/stream"); body != "firstsecond" {
		t.Errorf("body = %q", body)
	}
}

// ── the agent cannot break the host ──────────────────────────────────────────

func TestRequestsStillAnswerWhenNothingIsListening(t *testing.T) {
	var warnings []string
	var mu sync.Mutex
	agent := startTest(t, func(cfg *Config) {
		cfg.Endpoint = "http://" + closedPort(t)
		cfg.Transport = nil // the real one, against a socket that refuses
		cfg.OnWarn = func(m string) { mu.Lock(); warnings = append(warnings, m); mu.Unlock() }
	})

	server := httptest.NewServer(Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "ok")
	})))
	defer server.Close()

	for i := 0; i < 25; i++ {
		if body := get(t, server.URL+"/users/1/orders"); body != "ok" {
			t.Fatalf("request %d answered %q", i, body)
		}
	}
	agent.Flush(context.Background())

	mu.Lock()
	defer mu.Unlock()
	if len(warnings) == 0 || !strings.Contains(warnings[0], "unreachable") {
		t.Errorf("the outage should have been reported once: %v", warnings)
	}
}

func TestAHangingCollectorNeverReachesTheRequestPath(t *testing.T) {
	// The important one. The send runs on the agent's own goroutine, so a
	// collector that accepts and then goes silent costs the application nothing.
	blocked := &collector{block: make(chan struct{})}
	agent := startTest(t, func(cfg *Config) { cfg.Transport = blocked.transport })
	defer close(blocked.block)

	server := httptest.NewServer(Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "ok")
	})))
	defer server.Close()

	go agent.Flush(context.Background()) // parks inside the black hole
	time.Sleep(20 * time.Millisecond)

	started := time.Now()
	for i := 0; i < 100; i++ {
		get(t, server.URL+"/users/1/orders")
	}
	// Stated against the flush timeout rather than against a stopwatch figure:
	// if the request path were coupled to the send at all, this would take at
	// least as long as the timeout the flush is currently parked in. A loaded
	// machine can make 100 requests slow without making them blocked.
	if elapsed := time.Since(started); elapsed > flushTimeout/2 {
		t.Errorf("100 requests took %v against a hung collector", elapsed)
	}
}

func TestAnOutageCostsWindowsRatherThanMemory(t *testing.T) {
	rejecting := &collector{status: 500}
	agent := startTest(t, func(cfg *Config) { cfg.Transport = rejecting.transport })

	for round := 0; round < 5; round++ {
		for i := 0; i < 50; i++ {
			_, span := Start(context.Background(), fmt.Sprintf("op-%d", round))
			span.End()
		}
		agent.Flush(context.Background())
	}

	if held := agent.aggregator.size(); held != 0 {
		t.Errorf("the window was retained after a failed send: %d operations", held)
	}
}

func TestATransportThatPanicsIsContained(t *testing.T) {
	var warnings []string
	var mu sync.Mutex
	agent := startTest(t, func(cfg *Config) {
		cfg.Transport = func(context.Context, string, map[string]string, []byte) (int, error) {
			panic("the transport has a bug")
		}
		cfg.OnWarn = func(m string) { mu.Lock(); warnings = append(warnings, m); mu.Unlock() }
	})

	_, span := Start(context.Background(), "work")
	span.End()
	agent.Flush(context.Background()) // must not panic

	mu.Lock()
	defer mu.Unlock()
	if len(warnings) == 0 || !strings.Contains(warnings[0], "internal error") {
		t.Errorf("expected the panic to be reported as the agent's own: %v", warnings)
	}
}

func TestWarningsAreThrottled(t *testing.T) {
	var warnings []string
	var mu sync.Mutex
	agent := startTest(t, func(cfg *Config) {
		cfg.Transport = func(context.Context, string, map[string]string, []byte) (int, error) {
			return 401, errors.New("invalid api key")
		}
		cfg.OnWarn = func(m string) { mu.Lock(); warnings = append(warnings, m); mu.Unlock() }
	})

	for i := 0; i < 50; i++ {
		_, span := Start(context.Background(), "work")
		span.End()
		agent.Flush(context.Background())
	}

	mu.Lock()
	defer mu.Unlock()
	// An agent that logs every failed flush during an outage is its own incident.
	if len(warnings) != 1 {
		t.Errorf("logged %d warnings for one outage", len(warnings))
	}
}

func TestExitDoesNotWaitOnACollectorThatHasBeenFailing(t *testing.T) {
	var attempts int
	var mu sync.Mutex
	agent := startTest(t, func(cfg *Config) {
		cfg.Transport = func(context.Context, string, map[string]string, []byte) (int, error) {
			mu.Lock()
			attempts++
			mu.Unlock()
			return 502, errors.New("bad gateway")
		}
	})

	for i := 0; i < 3; i++ {
		_, span := Start(context.Background(), "work")
		span.End()
		agent.Flush(context.Background())
	}
	mu.Lock()
	before := attempts
	mu.Unlock()

	_, span := Start(context.Background(), "work")
	span.End()
	agent.Shutdown(context.Background())

	mu.Lock()
	defer mu.Unlock()
	if attempts != before {
		t.Errorf("the final flush was attempted against a collector that had failed %d times", before)
	}
}

func TestShutdownIsSafeOnAnInertAgent(t *testing.T) {
	// Init without a key returns something Shutdown can be deferred against, so
	// `defer sixty.Init(cfg).Shutdown(ctx)` is correct in every program.
	agent := Init(Config{APIKey: "", OnWarn: func(string) {}})
	agent.Flush(context.Background())
	agent.Shutdown(context.Background())
	var nilAgent *Agent
	nilAgent.Shutdown(context.Background())
}

// ── helpers ──────────────────────────────────────────────────────────────────

func get(t *testing.T, url string) string {
	t.Helper()
	res, err := http.Get(url)
	if err != nil {
		return ""
	}
	defer res.Body.Close()
	// ReadAll, not one Read: a flushed response arrives in several chunks, and a
	// single Read would report the first of them as the whole body.
	body, _ := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	return string(body)
}

func closedPort(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("finding a port: %v", err)
	}
	address := listener.Addr().String()
	listener.Close()
	return address
}

func quietLogger() *log.Logger {
	// httptest's server logs the deliberate panic to stderr otherwise, which
	// makes a passing run look like a failing one.
	return log.New(io.Discard, "", 0)
}

func keysOf(m map[string]operationPayload) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
