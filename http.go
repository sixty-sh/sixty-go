package sixty

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/http"
	"regexp"
	"strconv"
	"strings"
)

// Inbound HTTP for anything that speaks net/http — the standard library's mux,
// chi, gorilla/mux, echo behind its adapter, or a handwritten handler.
//
//	http.ListenAndServe(":8080", sixty.Middleware(mux))
//
// Wrapping http.Handler rather than any one router is the same choice the Node
// agent makes in patching http.Server instead of Express: there is one interface
// underneath all of them, and an adapter per router is an adapter that is
// missing for whichever router the next user has.
//
// ── Why the name is decided at the end ───────────────────────────────────────
//
// Templating a path — turning /users/42/orders into /users/:id/orders — is a
// guess, and for a router that knows its own patterns it is a guess that gets
// thrown away: chi, gorilla and echo can all say what the route was, but only
// *after* they have matched it. So the span carries the raw path while it runs
// and takes its name on the way out, from whichever source turned out to exist.

// The default set of paths not worth measuring: health checks and static files,
// which would otherwise dominate the call counts of every service.
//
// Prefix comparisons rather than a regex, because this runs on every request and
// a profile of the middleware found a fifth of its samples inside regexp. A
// caller who wants a different rule passes one to MiddlewareWithIgnore, which
// takes a regex because that is the knob people expect — the cost then applies
// to them and not to everybody.
func defaultIgnored(path string) bool {
	return strings.HasPrefix(path, "/static/") ||
		strings.HasPrefix(path, "/_next/") ||
		strings.HasPrefix(path, "/health") ||
		strings.HasSuffix(path, "favicon.ico")
}

// Middleware measures every request the handler serves.
func Middleware(next http.Handler) http.Handler {
	return middleware(next, defaultIgnored)
}

// MiddlewareWithIgnore is Middleware with a different set of paths passed
// through unmeasured.
func MiddlewareWithIgnore(next http.Handler, ignore *regexp.Regexp) http.Handler {
	if ignore == nil {
		return middleware(next, func(string) bool { return false })
	}
	return middleware(next, ignore.MatchString)
}

func middleware(next http.Handler, ignored func(string) bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !active() || ignored(r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}

		// The attributes are handed over at construction rather than set one at
		// a time: three Set calls is three lock/unlock pairs and a map that
		// grows twice, per request, to record two strings known up front.
		ctx, span := startSpanWithAttrs(r.Context(), kindHTTP, r.Method, "", map[string]any{
			"method": r.Method,
			"path":   r.URL.Path,
		})
		// Head sampling decides whether an *uneventful* trace is retained.
		// Errors and slow outliers are kept regardless, decided at finish time.
		span.recording = shouldRecord()

		recorder := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		defer func() {
			finishRequest(span, recorder, recover())
		}()
		next.ServeHTTP(recorder, r.WithContext(ctx))
	})
}

// finishRequest names the span, records the outcome and re-panics if the handler
// did. A panic that reached here is the application's, and swallowing it would
// turn a crash the operator can see into a 200 they cannot.
func finishRequest(span *Span, recorder *statusRecorder, recovered any) {
	// This runs in a defer, sometimes while the stack is already unwinding from
	// the handler's own panic. A panic from in here would replace that one — the
	// operator would get this package's stack instead of the bug's, for a crash
	// this package did not cause. So the agent's half is guarded, and the
	// application's panic is re-raised below whatever happens.
	defer func() {
		_ = recover()
		if recovered != nil {
			panic(recovered)
		}
	}()

	// A hijacked connection stopped being a request the moment it was taken
	// over: what follows is a WebSocket or a raw protocol whose lifetime is
	// measured in minutes, and recording that as the duration of "GET /ws" would
	// put a thirty-minute observation into that route's latency distribution and
	// file a "slow request" finding for a connection behaving exactly as
	// designed. The span is dropped rather than reported.
	if recorder.hijacked {
		return
	}

	status, written := recorder.status, recorder.written
	span.Set("status", status)
	if written > 0 {
		span.Set("bytes", written)
	}

	method, _ := span.attr("method").(string)
	if method == "" {
		method = "GET"
	}
	route, _ := span.attr("route").(string)
	if route == "" {
		path, _ := span.attr("path").(string)
		route = TemplatePath(path)
	}
	name := method + " " + route
	span.setName(name, kindHTTP+"\x01"+name)

	// The raw path has done its job and must not leave the process.
	//
	// The operation *name* has been a shape since the day this was written, but
	// the attributes travel too — an exemplar carries them verbatim — so
	// /reset-password/SECRET-TOKEN and /users/alice@example.com reached the
	// collector intact on any request that was sampled, errored, or ran slow.
	// The product's front page says every address is reduced to its shape before
	// anything is sent. Now it is.
	span.unset("path")

	switch {
	case recovered != nil:
		span.Error(panicError{recovered})
	case status >= 500:
		span.Error(httpError(status))
	}
	span.End()
}

// statusRecorder is the smallest thing that can answer "what did the handler
// actually send".
//
// ── Why it implements interfaces it does not need ────────────────────────────
//
// A handler asks its ResponseWriter what it can do by type-asserting:
//
//	f, ok := w.(http.Flusher)   // every server-sent-events handler ever written
//	h, ok := w.(http.Hijacker)  // gorilla/websocket, and every WebSocket upgrade
//
// Against a wrapper that does not implement them, `ok` is false — and the
// handler takes its "this server cannot stream" branch. SSE endpoints stop
// flushing and WebSocket upgrades fail outright, in production, because an
// observability package was installed. `http.ResponseController` and the Unwrap
// method below fix this for code written against Go 1.20 or later; a great deal
// of code is not, and none of it is ours to rewrite.
//
// So the wrapper carries the interfaces and forwards them. Where the writer
// underneath does not support one, the answer is the one net/http would have
// given: ErrNotSupported rather than a panic.
type statusRecorder struct {
	http.ResponseWriter
	status   int
	written  int64
	wrote    bool
	hijacked bool
}

func (r *statusRecorder) WriteHeader(status int) {
	if !r.wrote {
		r.status = status
		r.wrote = true
	}
	r.ResponseWriter.WriteHeader(status)
}

func (r *statusRecorder) Write(b []byte) (int, error) {
	r.wrote = true
	n, err := r.ResponseWriter.Write(b)
	r.written += int64(n)
	return n, err
}

// Unwrap lets http.ResponseController reach the deadline setters and anything
// else of the writer underneath that is not forwarded explicitly below.
func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

// Flush is what every server-sent-events handler reaches for.
func (r *statusRecorder) Flush() {
	if f, ok := r.ResponseWriter.(http.Flusher); ok {
		r.wrote = true
		f.Flush()
	}
}

// Hijack is what every WebSocket upgrade reaches for.
func (r *statusRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	hj, ok := r.ResponseWriter.(http.Hijacker)
	if !ok {
		// The same error net/http gives for a writer that cannot be hijacked —
		// an HTTP/2 response, for instance. Callers handle it; a panic from
		// inside an agent they did not know was there, they do not.
		return nil, nil, http.ErrNotSupported
	}
	conn, buffered, err := hj.Hijack()
	if err == nil {
		r.hijacked = true
	}
	return conn, buffered, err
}

// ReadFrom keeps the sendfile path available to io.Copy. Losing it is only a
// performance regression, which is exactly the sort this package must not cause.
func (r *statusRecorder) ReadFrom(src io.Reader) (int64, error) {
	r.wrote = true
	if rf, ok := r.ResponseWriter.(io.ReaderFrom); ok {
		n, err := rf.ReadFrom(src)
		r.written += n
		return n, err
	}
	// Copying to the bare writer rather than to r, so this does not call itself.
	n, err := io.Copy(struct{ io.Writer }{r.ResponseWriter}, src)
	r.written += n
	return n, err
}

func (r *statusRecorder) Push(target string, opts *http.PushOptions) error {
	if p, ok := r.ResponseWriter.(http.Pusher); ok {
		return p.Push(target, opts)
	}
	return http.ErrNotSupported
}

// panicError carries a recovered value into the span's error, so a handler that
// panicked is a finding rather than an absence.
type panicError struct{ value any }

func (p panicError) Error() string {
	return strings.TrimSpace(truncate(fmt.Sprint(p.value), 500))
}

type httpError int

func (e httpError) Error() string { return "HTTP " + strconv.Itoa(int(e)) }
