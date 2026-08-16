package sixty

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// Attribution: the numbers that make a finding actionable rather than a graph.

// collected is a sink that keeps every finished span.
type collected struct {
	mu    sync.Mutex
	spans []*Span
}

func collect(t *testing.T) *collected {
	t.Helper()
	c := &collected{}
	setSpanSink(func(s *Span) {
		c.mu.Lock()
		c.spans = append(c.spans, s)
		c.mu.Unlock()
	})
	t.Cleanup(func() { setSpanSink(nil) })
	return c
}

func (c *collected) byName(t *testing.T, name string) *Span {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, s := range c.spans {
		if s.Name() == name {
			return s
		}
	}
	t.Fatalf("no span named %q", name)
	return nil
}

// startTest brings up an agent whose flushes go nowhere, so the span sink and
// the sampling decisions are the real ones.
func startTest(t *testing.T, options ...func(*Config)) *Agent {
	t.Helper()
	cfg := Config{
		APIKey:        "sixty_sk_test",
		Service:       "go-test",
		Release:       "v1",
		FlushInterval: time.Hour,
		OnWarn:        func(string) {},
		Transport: func(context.Context, string, map[string]string, []byte) (int, error) {
			return 202, nil
		},
	}
	for _, apply := range options {
		apply(&cfg)
	}
	agent := Init(cfg)
	t.Cleanup(func() { agent.Shutdown(context.Background()) })
	return agent
}

func TestDBCallsAreCreditedToEveryAncestor(t *testing.T) {
	startTest(t)
	sink := collect(t)

	ctx, request := startSpan(context.Background(), kindHTTP, "GET /users/:id/summary", "")
	ctx, summary := Start(ctx, "orders.GetSummary")
	ctx, enrich := Start(ctx, "orders.Enrich")
	for i := 0; i < 14; i++ {
		_, query := startSpan(ctx, kindDB, "select:items", "select * from items")
		query.Set("rows", 3)
		query.End()
	}
	enrich.End()
	summary.End()
	request.End()

	// An N+1 is born in Enrich, and it must be visible on the function that
	// issues it *and* on the request, not only on the query.
	for _, s := range []*Span{enrich, summary, request} {
		if got := s.dbCalls.Load(); got != 14 {
			t.Errorf("%s: dbCalls = %d, want 14", s.Name(), got)
		}
	}
	if got := request.dbRows.Load(); got != 42 {
		t.Errorf("request dbRows = %d, want 42", got)
	}
	_ = sink
}

func TestSelfTimeExcludesChildren(t *testing.T) {
	startTest(t)
	collect(t)

	ctx, parent := Start(context.Background(), "parent")
	_, child := startSpan(ctx, kindDB, "select:orders", "select")
	time.Sleep(20 * time.Millisecond)
	child.End()
	parent.End()

	if parent.selfTime() >= parent.duration {
		t.Error("a parent's own time must exclude what its child took")
	}
	if child.duration < 15*time.Millisecond {
		t.Errorf("child duration = %v, want at least 15ms", child.duration)
	}
}

func TestConcurrentChildrenAreAllCreditedExactlyOnce(t *testing.T) {
	// The case Go has and the other agents do not. An errgroup issuing queries
	// in parallel finishes several child spans at once, on several threads,
	// crediting the same parent. Run with -race, which CI does.
	startTest(t)
	collect(t)

	ctx, parent := Start(context.Background(), "orders.Parallel")

	const goroutines, each = 8, 25
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func() {
			defer wg.Done()
			for i := 0; i < each; i++ {
				_, query := startSpan(ctx, kindDB, "select:t", "select")
				query.Set("rows", 2)
				query.End()
			}
		}()
	}
	wg.Wait()
	parent.End()

	if got, want := parent.dbCalls.Load(), int64(goroutines*each); got != want {
		t.Errorf("dbCalls = %d, want %d — a lost update means a wrong fanout number", got, want)
	}
	if got, want := parent.dbRows.Load(), int64(goroutines*each*2); got != want {
		t.Errorf("dbRows = %d, want %d", got, want)
	}
}

func TestAnErrorIsRecorded(t *testing.T) {
	startTest(t)
	sink := collect(t)

	_, span := Start(context.Background(), "explodes")
	span.Error(errors.New("nope"))
	span.End()

	got := sink.byName(t, "explodes")
	if got.err == nil || got.err.Message != "nope" {
		t.Fatalf("error not recorded: %+v", got.err)
	}
}

func TestCaptureRecordsADeferredError(t *testing.T) {
	startTest(t)
	sink := collect(t)

	failing := func(ctx context.Context) (err error) {
		_, span := Start(ctx, "orders.Failing")
		defer span.Capture(&err)
		return errors.New("deadlock detected")
	}
	if err := failing(context.Background()); err == nil {
		t.Fatal("the error must still reach the caller")
	}

	span := sink.byName(t, "orders.Failing")
	if span.err == nil || span.err.Message != "deadlock detected" {
		t.Fatalf("Capture did not record the error: %+v", span.err)
	}
}

func TestEndIsIdempotent(t *testing.T) {
	startTest(t)
	sink := collect(t)

	_, span := Start(context.Background(), "once")
	span.End()
	span.End()

	sink.mu.Lock()
	defer sink.mu.Unlock()
	if len(sink.spans) != 1 {
		t.Errorf("emitted %d spans for one operation", len(sink.spans))
	}
}

func TestOnePathologicalRequestCannotExhaustMemory(t *testing.T) {
	startTest(t)
	collect(t)

	ctx, root := startSpan(context.Background(), kindHTTP, "GET /runaway", "")
	for i := 0; i < maxSpansPerTrace+200; i++ {
		_, query := startSpan(ctx, kindDB, "select:t", "select")
		query.Set("rows", 1)
		query.End()
	}
	root.End()

	if !root.truncated.Load() {
		t.Error("the retained tree should have been truncated")
	}
	// Counts stay exact past the retention cap; only the tree is capped.
	if got, want := root.dbCalls.Load(), int64(maxSpansPerTrace+200); got != want {
		t.Errorf("dbCalls = %d, want %d", got, want)
	}
	root.mu.Lock()
	children := len(root.children)
	root.mu.Unlock()
	if children > maxSpansPerTrace {
		t.Errorf("retained %d children, want at most %d", children, maxSpansPerTrace)
	}
}

func TestAnUninitialisedAgentIsANoOp(t *testing.T) {
	// Import the package, instrument everything, never call Init — the case of a
	// test suite, a CLI, or a service whose key is not set.
	ctx, span := Start(context.Background(), "work")
	if span != nil {
		t.Error("Start should return a nil span when the agent is inactive")
	}
	span.End()          // must not panic
	span.Set("rows", 1) // nor this
	span.Error(errors.New("x"))
	if SpanFromContext(ctx) != nil {
		t.Error("an inactive agent should not put a span in the context")
	}
}

func TestSetRouteFindsTheRequestSpan(t *testing.T) {
	startTest(t)
	collect(t)

	ctx, request := startSpan(context.Background(), kindHTTP, "GET", "")
	request.Set("method", "GET")
	ctx, inner := Start(ctx, "handler.Work")

	SetRoute(ctx, "/users/{id}/orders")
	if got := request.attr("route"); got != "/users/{id}/orders" {
		t.Errorf("route = %v, want the pattern set from a descendant", got)
	}
	inner.End()
	request.End()
}
