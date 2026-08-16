package sixty

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// Span lifecycle and context propagation.
//
// The important property here: EVERY call is measured, but only a few are
// *transmitted* as traces. Spans are cheap structs that feed a local aggregator;
// full span trees are serialized only for sampled traces, errors and latency
// outliers. That is what keeps both agent overhead and ingest cost proportional
// to cardinality rather than traffic.
//
// Attribution rules, which are the whole reason this file exists:
//   - self time  = duration - sum(direct children duration).  "Did MY code get
//     slower, or did something I called get slower?"
//   - db calls   = count of ALL descendant db spans, credited to every ancestor.
//     A function going from 3 to 47 db calls is an N+1 being born, and it must
//     be visible on the function, not just on the query.
//   - rows       = same transitive credit. This is the 30 -> 30,000 signal.
//
// ── Why this file has atomics and the other agents do not ────────────────────
//
// The Node agent runs on one thread and the Python agent runs behind a GIL, so
// in both of them a parent's counters are only ever touched by one goroutine's
// worth of execution at a time. Go has no such luxury: an errgroup issuing four
// queries at once has four goroutines finishing four child spans and crediting
// the same parent in parallel, which is a data race and, worse, a silently
// wrong fanout number. The rollup fields are therefore atomic, and the child
// list is behind a mutex. tracer_test.go runs that case under -race.
//
// ── Why the context is explicit ──────────────────────────────────────────────
//
// Node has AsyncLocalStorage and Python has contextvars; Go has context.Context
// and a strong convention that you pass it. There is a well-known trick for
// faking goroutine-local storage, and it is not worth what it costs: it breaks
// on every runtime change, it cannot survive a goroutine boundary the caller did
// not tell us about, and it would make this package the only one in the binary
// that lies about how Go works. So spans are threaded, the way everything else
// in Go is threaded, and a caller who forgets loses a parent edge rather than
// getting a wrong one.

const (
	kindHTTP     = "http"
	kindFunction = "function"
	kindDB       = "db"
)

// A single pathological request (the N+1 we exist to detect) can emit tens of
// thousands of spans. Aggregates must still count every one of them, but the
// retained tree is capped so one bad request cannot exhaust memory.
const maxSpansPerTrace = 500

type spanError struct {
	Type    string `json:"type"`
	Message string `json:"message"`
}

// Span is one measured operation. Create one with Start and finish it with End.
// opKey is an operation's identity: what it *is*, rather than what it is called.
//
// For a query that is the normalized statement and for everything else it is the
// name, which is why this is not simply the name — improving a display label must
// not re-identify an operation and orphan its history.
//
// A struct rather than the "kind\x01identity" string the wire uses, because that
// string had to be built on every measured call: a concatenation, an allocation,
// and 7% of the agent's CPU spent producing a value that is thrown away after one
// map lookup. Both halves are already strings the caller holds, so a struct key
// hashes what exists. The wire form is built once per operation at drain.
type opKey struct {
	kind     string
	identity string
}

func (k opKey) wire() string { return k.kind + "\x01" + k.identity }

type Span struct {
	kind string
	name string
	// The identity half of opKey. Usually the same string as name — the same
	// pointer, not a copy — and the normalized statement on a query.
	identity string

	// The context this span was started in. Holding it is what lets a Span *be*
	// a context.Context rather than being wrapped in one: context.WithValue
	// allocates a node per span, and this replaces it with a field.
	ctx context.Context

	parent *Span
	root   *Span

	start    time.Time
	duration time.Duration

	// Touched by whichever goroutine finishes a child, which in Go can be
	// several at once. See the note at the top of this file.
	childDuration atomic.Int64 // nanoseconds
	dbCalls       atomic.Int64
	dbRows        atomic.Int64
	spanCount     atomic.Int64 // root only
	truncated     atomic.Bool  // root only

	mu       sync.Mutex
	attrs    map[string]any
	children []*Span
	err      *spanError

	recording bool
	ended     atomic.Bool
}

type spanContextKey struct{}

// SpanFromContext returns the span this context is running inside, or nil.
func SpanFromContext(ctx context.Context) *Span {
	if ctx == nil {
		return nil
	}
	span, _ := ctx.Value(spanContextKey{}).(*Span)
	return span
}

// A Span is also the context its work runs in.
//
// The obvious implementation returns context.WithValue(ctx, key, span), which
// allocates a node per measured call to hold one pointer — 43 bytes and an
// allocation on the hottest path this package has, for something the span could
// answer itself. So the span carries its parent context and forwards the three
// questions a context is asked, intercepting only the lookup of itself.
//
// Deadline, Done and Err are the context's, not the span's. Err in particular is
// context cancellation, and has nothing to do with Error, which records that the
// operation failed — an unfortunate collision inherited from the interface, and
// the reason this comment exists.

func (s *Span) Deadline() (time.Time, bool) {
	if s == nil || s.ctx == nil {
		return time.Time{}, false
	}
	return s.ctx.Deadline()
}

func (s *Span) Done() <-chan struct{} {
	if s == nil || s.ctx == nil {
		return nil
	}
	return s.ctx.Done()
}

func (s *Span) Err() error {
	if s == nil || s.ctx == nil {
		return nil
	}
	return s.ctx.Err()
}

func (s *Span) Value(key any) any {
	if _, ok := key.(spanContextKey); ok {
		return s
	}
	if s == nil || s.ctx == nil {
		return nil
	}
	return s.ctx.Value(key)
}

func startSpan(ctx context.Context, kind, name, identity string) (context.Context, *Span) {
	return startSpanWithAttrs(ctx, kind, name, identity, nil)
}

func startSpanWithAttrs(ctx context.Context, kind, name, identity string, attrs map[string]any) (context.Context, *Span) {
	if ctx == nil {
		ctx = context.Background()
	}
	parent := SpanFromContext(ctx)
	s := &Span{
		kind:     kind,
		name:     name,
		identity: identity,
		ctx:      ctx,
		attrs:    attrs,
		parent:   parent,
		start:    time.Now(),
	}
	if parent == nil {
		s.root = s
		s.spanCount.Store(1)
	} else {
		s.root = parent.root
		if n := s.root.spanCount.Add(1); n > maxSpansPerTrace {
			s.root.truncated.Store(true)
		}
	}
	return s, s
}

// Start begins a measured operation and returns a context carrying it. The
// returned context must be passed to everything the operation does, or that work
// is measured as somebody else's.
//
//	ctx, span := sixty.Start(ctx, "orders.GetUserOrders")
//	defer span.End()
func Start(ctx context.Context, name string) (context.Context, *Span) {
	if !active() {
		return ctx, nil
	}
	// The name is its own identity for a function, so this passes the same string
	// twice rather than building a key out of it.
	return startSpan(ctx, kindFunction, name, name)
}

// End finishes the span and hands it to the aggregator. Safe to call twice; the
// second call does nothing, so `defer span.End()` beside an explicit End is not
// a double count.
func (s *Span) End() {
	if s == nil || !s.ended.CompareAndSwap(false, true) {
		return
	}
	s.duration = time.Since(s.start)

	if parent := s.parent; parent != nil {
		parent.childDuration.Add(int64(s.duration))
		if !s.root.truncated.Load() {
			parent.mu.Lock()
			parent.children = append(parent.children, s)
			parent.mu.Unlock()
		}
	}

	// credit db work to every ancestor, not just the immediate parent
	if s.kind == kindDB {
		rows := s.rowsAttr()
		for a := s.parent; a != nil; a = a.parent {
			a.dbCalls.Add(1)
			a.dbRows.Add(rows)
		}
	}

	emitSpan(s)
}

// Error records that this operation failed.
//
// The type name is kept as it is; the message goes through the redactor, because
// an error's text is exactly where values end up. Applications interpolate them,
// and Postgres writes the offending row into the error unprompted — see
// redact.go.
func (s *Span) Error(err error) {
	if s == nil || err == nil {
		return
	}
	s.mu.Lock()
	s.err = &spanError{Type: errorTypeName(err), Message: normalizeMessage(err.Error())}
	s.mu.Unlock()
}

// Capture records a failure from a deferred call, which is where Go puts them:
//
//	func GetOrders(ctx context.Context) (err error) {
//	    ctx, span := sixty.Start(ctx, "orders.Get")
//	    defer span.Capture(&err)
//	    ...
//	}
//
// It ends the span too, so it replaces `defer span.End()` rather than joining it.
func (s *Span) Capture(err *error) {
	if s == nil {
		return
	}
	if err != nil && *err != nil {
		s.Error(*err)
	}
	s.End()
}

// Set records a value observed inside this operation — the size of a result the
// caller cares about, a row count a driver did not report.
func (s *Span) Set(key string, value any) {
	if s == nil {
		return
	}
	s.mu.Lock()
	if s.attrs == nil {
		s.attrs = make(map[string]any, 4)
	}
	s.attrs[key] = value
	s.mu.Unlock()
}

// Name reports the operation name, which SetRoute may have improved.
func (s *Span) Name() string {
	if s == nil {
		return ""
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.name
}

func (s *Span) setName(name, identity string) {
	s.mu.Lock()
	s.name, s.identity = name, identity
	s.mu.Unlock()
}

// unset removes an attribute that was only ever needed while the span was
// running. Attributes are transmitted with exemplars, so "we used it to compute
// the name" is not the same as "it may be sent".
func (s *Span) unset(key string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	delete(s.attrs, key)
	s.mu.Unlock()
}

func (s *Span) attr(key string) any {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.attrs == nil {
		return nil
	}
	return s.attrs[key]
}

func (s *Span) rowsAttr() int64 {
	switch v := s.attr("rows").(type) {
	case int64:
		return v
	case int:
		return int64(v)
	default:
		return 0
	}
}

func (s *Span) selfTime() time.Duration {
	own := s.duration - time.Duration(s.childDuration.Load())
	if own < 0 {
		return 0
	}
	return own
}

// SetRoute upgrades the current request's span to a framework-supplied route
// pattern, so /users/42 and /users/43 collapse into one operation. A real
// pattern always beats the path heuristic; the middleware calls this for you
// where the router exposes one.
func SetRoute(ctx context.Context, route string) {
	if route == "" {
		return
	}
	for s := SpanFromContext(ctx); s != nil; s = s.parent {
		if s.kind == kindHTTP {
			s.Set("route", route)
			return
		}
	}
}

// The sink, set by Init once the aggregator exists. The indirection keeps this
// file free of configuration and IO, and gives every instrumentation one place
// to hand a finished span to.
var sink atomic.Pointer[func(*Span)]

func setSpanSink(fn func(*Span)) {
	if fn == nil {
		sink.Store(nil)
		return
	}
	sink.Store(&fn)
}

func emitSpan(s *Span) {
	if fn := sink.Load(); fn != nil {
		(*fn)(s)
	}
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

// spanKeyOf is the identity of a span whose caller did not already have it.
func spanKeyOf(span *Span) opKey {
	span.mu.Lock()
	identity, name := span.identity, span.name
	span.mu.Unlock()
	if identity == "" {
		identity = name
	}
	return opKey{kind: span.kind, identity: identity}
}
