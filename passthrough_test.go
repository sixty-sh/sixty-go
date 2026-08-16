package sixty

import (
	"bufio"
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

// Everything here is a way this package could take a working application down.
//
// A wrapper is a liar by default. database/sql and net/http both ask what they
// are holding by type-asserting for optional interfaces, and a wrapper that does
// not implement one has quietly removed a capability from the thing underneath
// it — no error, no log, no failing test unless somebody writes this file. The
// failures are all of the same shape: the application worked, the agent was
// installed, and now it does not.
//
// Each test below runs the same operation through a bare driver or handler and
// through a wrapped one, and requires them to agree.

// ── database/sql ─────────────────────────────────────────────────────────────

// capableDriver implements the optional interfaces a real Postgres driver does:
// NamedValueChecker (arrays, JSON, custom types) and the column-type interfaces
// that sql.Rows.ColumnTypes() reads.
type capableDriver struct{}

func (d *capableDriver) Open(string) (driver.Conn, error) { return &capableConn{}, nil }

type capableConn struct{}

func (c *capableConn) Prepare(string) (driver.Stmt, error) { return &capableStmt{}, nil }
func (c *capableConn) Close() error                        { return nil }
func (c *capableConn) Begin() (driver.Tx, error)           { return nil, driver.ErrSkip }

// CheckNamedValue accepts anything, the way pgx does because it encodes values
// itself rather than through database/sql's converter.
func (c *capableConn) CheckNamedValue(*driver.NamedValue) error { return nil }

func (c *capableConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return &capableRows{remaining: 2}, nil
}

type capableStmt struct{}

func (s *capableStmt) Close() error                               { return nil }
func (s *capableStmt) NumInput() int                              { return -1 }
func (s *capableStmt) Exec([]driver.Value) (driver.Result, error) { return fakeResult(0), nil }
func (s *capableStmt) Query([]driver.Value) (driver.Rows, error)  { return &capableRows{}, nil }

type capableRows struct {
	remaining int
	set       int
}

func (r *capableRows) Columns() []string { return []string{"id"} }
func (r *capableRows) Close() error      { return nil }
func (r *capableRows) Next(dest []driver.Value) error {
	if r.remaining == 0 {
		return io.EOF
	}
	r.remaining--
	dest[0] = int64(r.remaining)
	return nil
}

func (r *capableRows) ColumnTypeScanType(int) reflect.Type   { return reflect.TypeOf(int64(0)) }
func (r *capableRows) ColumnTypeDatabaseTypeName(int) string { return "INT8" }
func (r *capableRows) ColumnTypeNullable(int) (bool, bool)   { return true, true }
func (r *capableRows) ColumnTypeLength(int) (int64, bool)    { return 8, true }
func (r *capableRows) ColumnTypePrecisionScale(int) (int64, int64, bool) {
	return 10, 2, true
}

func (r *capableRows) HasNextResultSet() bool { return r.set == 0 }
func (r *capableRows) NextResultSet() error {
	if r.set > 0 {
		return io.EOF
	}
	r.set++
	r.remaining = 3
	return nil
}

func openBoth(t *testing.T, label string) (bare, wrapped *sql.DB) {
	t.Helper()
	bareName := fmt.Sprintf("bare-%s-%d", label, fakeDriverSeq.Add(1))
	wrappedName := fmt.Sprintf("wrapped-%s-%d", label, fakeDriverSeq.Add(1))
	sql.Register(bareName, &capableDriver{})
	sql.Register(wrappedName, WrapDriver(&capableDriver{}))

	bare, err := sql.Open(bareName, "")
	if err != nil {
		t.Fatal(err)
	}
	wrapped, err = sql.Open(wrappedName, "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { bare.Close(); wrapped.Close() })
	return bare, wrapped
}

func TestASliceArgumentSurvivesTheWrapper(t *testing.T) {
	// The one that would have taken a site down. pgx and lib/pq accept Postgres
	// arrays through NamedValueChecker; without it database/sql's own converter
	// refuses a slice, and every `where id = any($1)` in the application starts
	// returning an error the moment the agent is installed.
	startTest(t)
	collect(t)
	bare, wrapped := openBoth(t, "slice")

	ctx, caller := Start(context.Background(), "orders.ByIDs")
	defer caller.End()

	for name, db := range map[string]*sql.DB{"bare": bare, "wrapped": wrapped} {
		rows, err := db.QueryContext(ctx, "select id from orders where id = any($1)", []int64{1, 2, 3})
		if err != nil {
			t.Fatalf("%s driver refused a slice argument: %v", name, err)
		}
		rows.Close()
	}
}

func TestColumnTypesSurviveTheWrapper(t *testing.T) {
	// sql.Rows.ColumnTypes() is how an ORM or a generic query runner learns what
	// it is holding. A wrapper that does not forward these turns every column
	// into an opaque `any` with no database type name.
	startTest(t)
	collect(t)
	bare, wrapped := openBoth(t, "coltypes")

	ctx, caller := Start(context.Background(), "orders.Describe")
	defer caller.End()

	describe := func(db *sql.DB) (string, reflect.Type, bool) {
		rows, err := db.QueryContext(ctx, "select id from orders")
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		types, err := rows.ColumnTypes()
		if err != nil {
			t.Fatal(err)
		}
		nullable, _ := types[0].Nullable()
		return types[0].DatabaseTypeName(), types[0].ScanType(), nullable
	}

	wantName, wantType, wantNullable := describe(bare)
	gotName, gotType, gotNullable := describe(wrapped)

	if gotName != wantName || gotType != wantType || gotNullable != wantNullable {
		t.Errorf("column types differ through the wrapper:\n bare: %s %v nullable=%v\n ours: %s %v nullable=%v",
			wantName, wantType, wantNullable, gotName, gotType, gotNullable)
	}
}

func TestMultipleResultSetsSurviveTheWrapper(t *testing.T) {
	// A driver that supports several result sets, behind a wrapper that does not,
	// means the second half of the caller's query silently does not exist.
	startTest(t)
	collect(t)
	bare, wrapped := openBoth(t, "resultsets")

	ctx, caller := Start(context.Background(), "orders.Multi")
	defer caller.End()

	count := func(db *sql.DB) int {
		rows, err := db.QueryContext(ctx, "select id from orders; select id from items")
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		sets := 1
		for rows.NextResultSet() {
			sets++
		}
		return sets
	}

	if got, want := count(wrapped), count(bare); got != want {
		t.Errorf("wrapped saw %d result sets, bare saw %d", got, want)
	}
}

// ── net/http ─────────────────────────────────────────────────────────────────

func TestServerSentEventsCanStillFlush(t *testing.T) {
	// Every SSE handler ever written does `f, ok := w.(http.Flusher)`. Against a
	// wrapper that does not implement it, ok is false and the handler takes its
	// "this server cannot stream" branch — for the whole endpoint, in production.
	startTest(t)
	collect(t)

	var asserted, flushed bool
	handler := Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f, ok := w.(http.Flusher)
		asserted = ok
		if ok {
			fmt.Fprint(w, "data: one\n\n")
			f.Flush()
			flushed = true
		}
	}))

	server := httptest.NewServer(handler)
	defer server.Close()
	get(t, server.URL+"/events")

	if !asserted {
		t.Error("w.(http.Flusher) failed — SSE handlers would stop streaming")
	}
	if !flushed {
		t.Error("the flush never happened")
	}
}

func TestWebSocketUpgradesCanStillHijack(t *testing.T) {
	// gorilla/websocket and friends do `h, ok := w.(http.Hijacker)` and fail the
	// upgrade outright when it is false. This is the shape of that call.
	startTest(t)
	sink := collect(t)

	var hijacked bool
	handler := Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hj, ok := w.(http.Hijacker)
		if !ok {
			http.Error(w, "websocket: not a hijacker", http.StatusInternalServerError)
			return
		}
		conn, buffered, err := hj.Hijack()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		hijacked = true
		// Speak just enough to look like an upgrade, then close.
		buffered.WriteString("HTTP/1.1 101 Switching Protocols\r\n\r\n")
		buffered.Flush()
		conn.Close()
	}))

	server := httptest.NewServer(handler)
	defer server.Close()

	conn, err := net.DialTimeout("tcp", strings.TrimPrefix(server.URL, "http://"), 2*time.Second)
	if err != nil {
		t.Fatalf("dialling: %v", err)
	}
	defer conn.Close()
	fmt.Fprint(conn, "GET /ws HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n")
	status, _ := bufio.NewReader(conn).ReadString('\n')

	if !hijacked {
		t.Fatal("w.(http.Hijacker) failed — every WebSocket upgrade would break")
	}
	if !strings.Contains(status, "101") {
		t.Errorf("upgrade response was %q", status)
	}

	// And the connection is not reported as a request: its lifetime is a
	// connection's, and filing that as the duration of GET /ws would poison the
	// route's latency and raise a slow-request finding for healthy behaviour.
	sink.mu.Lock()
	defer sink.mu.Unlock()
	for _, s := range sink.spans {
		if s.kind == kindHTTP {
			t.Errorf("a hijacked connection was reported as request %q", s.Name())
		}
	}
}

func TestReadFromStillReachesTheWriterUnderneath(t *testing.T) {
	// io.Copy to a ResponseWriter uses ReadFrom when it is available, which is
	// how large responses avoid a second buffer. Losing it is a silent
	// performance regression rather than a break, and this package must not
	// cause those either.
	startTest(t)
	collect(t)

	body := strings.Repeat("x", 64*1024)
	handler := Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := io.Copy(w, strings.NewReader(body)); err != nil {
			t.Errorf("copy: %v", err)
		}
	}))

	server := httptest.NewServer(handler)
	defer server.Close()
	if got := get(t, server.URL+"/download"); len(got) != len(body) {
		t.Errorf("body is %d bytes, want %d", len(got), len(body))
	}
}
