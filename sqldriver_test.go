package sixty

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
)

// The database/sql wrapper, without a database.
//
// A real Postgres is the only way to prove the numbers are right — that is what
// apps/demo-go is for. What can be proved here is the part that is pure control
// flow and easy to break silently: that a query becomes a span parented to the
// operation that issued it, that the row count comes from iteration rather than
// from a number the driver never gave us, and that an abandoned or failing query
// still closes its span.

type fakeDriver struct {
	mu       sync.Mutex
	queries  []string
	rows     int
	failWith error
}

func (d *fakeDriver) Open(string) (driver.Conn, error) { return &fakeConn{driver: d}, nil }

type fakeConn struct{ driver *fakeDriver }

func (c *fakeConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("use context") }
func (c *fakeConn) Close() error                        { return nil }
func (c *fakeConn) Begin() (driver.Tx, error)           { return nil, errors.New("no transactions") }

func (c *fakeConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	c.driver.mu.Lock()
	c.driver.queries = append(c.driver.queries, query)
	failure := c.driver.failWith
	rows := c.driver.rows
	c.driver.mu.Unlock()

	if failure != nil {
		return nil, failure
	}
	return &fakeRows{remaining: rows}, nil
}

func (c *fakeConn) ExecContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	c.driver.mu.Lock()
	c.driver.queries = append(c.driver.queries, query)
	failure := c.driver.failWith
	rows := c.driver.rows
	c.driver.mu.Unlock()

	if failure != nil {
		return nil, failure
	}
	return fakeResult(rows), nil
}

type fakeRows struct{ remaining int }

func (r *fakeRows) Columns() []string { return []string{"id"} }
func (r *fakeRows) Close() error      { return nil }
func (r *fakeRows) Next(dest []driver.Value) error {
	if r.remaining == 0 {
		return io.EOF
	}
	r.remaining--
	dest[0] = int64(r.remaining)
	return nil
}

type fakeResult int64

func (r fakeResult) LastInsertId() (int64, error) { return 0, nil }
func (r fakeResult) RowsAffected() (int64, error) { return int64(r), nil }

// database/sql panics on a second Register of a name, and `go test -count=2` —
// which is how you check a suite for flakes — runs every test twice in one
// process. So the name carries a counter rather than the test's name.
var fakeDriverSeq atomic.Int64

func openFake(t *testing.T, rows int, failure error) (*sql.DB, *fakeDriver) {
	t.Helper()
	fake := &fakeDriver{rows: rows, failWith: failure}
	name := fmt.Sprintf("sixty-fake-%s-%d", t.Name(), fakeDriverSeq.Add(1))
	sql.Register(name, WrapDriver(fake))
	db, err := sql.Open(name, "")
	if err != nil {
		t.Fatalf("opening: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	return db, fake
}

func TestAQueryBecomesASpanWithItsShapeAndRowCount(t *testing.T) {
	startTest(t)
	sink := collect(t)
	db, fake := openFake(t, 30, nil)

	ctx, caller := Start(context.Background(), "orders.GetUserOrders")
	rows, err := db.QueryContext(ctx,
		"select id, total from orders where user_id = $1 and status = 'paid'", 7)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	for rows.Next() {
	}
	rows.Close()
	caller.End()

	query := sink.byName(t, "select:orders")
	// The shape only: no literal, no parameter value.
	normalized, _ := query.attr("normalizedSql").(string)
	if normalized != "select id,total from orders where user_id = ? and status = ?" {
		t.Errorf("unexpected shape: %q", normalized)
	}
	if got := query.rowsAttr(); got != 30 {
		t.Errorf("rows = %d, want 30 — counted from iteration, not from the driver", got)
	}
	// And it is credited to the function that issued it.
	if got := caller.dbCalls.Load(); got != 1 {
		t.Errorf("caller dbCalls = %d, want 1", got)
	}
	if got := caller.dbRows.Load(); got != 30 {
		t.Errorf("caller dbRows = %d, want 30", got)
	}

	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.queries) != 1 || fake.queries[0] == "" {
		t.Errorf("the statement must still reach the driver unchanged: %v", fake.queries)
	}
}

func TestTheRowCountIsWhatTheCallerActuallyRead(t *testing.T) {
	// The 30 -> 30,000 signal exists because this number is real. A caller that
	// stops early has read fewer rows, and that is the truth about the call.
	startTest(t)
	sink := collect(t)
	db, _ := openFake(t, 1000, nil)

	ctx, caller := Start(context.Background(), "orders.Peek")
	rows, err := db.QueryContext(ctx, "select id from orders")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	for i := 0; i < 3 && rows.Next(); i++ {
	}
	rows.Close()
	caller.End()

	if got := sink.byName(t, "select:orders").rowsAttr(); got != 3 {
		t.Errorf("rows = %d, want 3", got)
	}
}

func TestAnExecReportsRowsAffected(t *testing.T) {
	startTest(t)
	sink := collect(t)
	db, _ := openFake(t, 12, nil)

	ctx, caller := Start(context.Background(), "orders.Archive")
	if _, err := db.ExecContext(ctx, "update orders set status = 'archived' where id = $1", 1); err != nil {
		t.Fatalf("exec: %v", err)
	}
	caller.End()

	span := sink.byName(t, "update:orders")
	if got := span.rowsAttr(); got != 12 {
		t.Errorf("rows = %d, want 12", got)
	}
}

func TestAFailingQueryIsRecordedAndReturned(t *testing.T) {
	startTest(t)
	sink := collect(t)
	boom := errors.New("connection reset")
	db, _ := openFake(t, 0, boom)

	ctx, caller := Start(context.Background(), "orders.Broken")
	_, err := db.QueryContext(ctx, "select * from orders")
	caller.End()

	if err == nil {
		t.Fatal("the driver's error must reach the caller")
	}
	span := sink.byName(t, "select:orders")
	if span.err == nil {
		t.Fatal("the failure was not recorded on the span")
	}
}

func TestAQueryOutsideAnyOperationIsNotAnOrphanSpan(t *testing.T) {
	// A query with no parent tells nobody which code issued it, and filing one
	// per statement would fill the feed with rows nobody can act on.
	startTest(t)
	sink := collect(t)
	db, _ := openFake(t, 5, nil)

	rows, err := db.QueryContext(context.Background(), "select * from orders")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	rows.Close()

	sink.mu.Lock()
	defer sink.mu.Unlock()
	if len(sink.spans) != 0 {
		t.Errorf("expected no spans, got %d", len(sink.spans))
	}
}

func TestTheWrapperIsInertWhenTheAgentIs(t *testing.T) {
	// No Init: the driver wrapper must be a pass-through, not a panic.
	sink := collect(t)
	db, _ := openFake(t, 5, nil)

	rows, err := db.QueryContext(context.Background(), "select * from orders")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	for rows.Next() {
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	sink.mu.Lock()
	defer sink.mu.Unlock()
	if len(sink.spans) != 0 {
		t.Errorf("an inactive agent recorded %d spans", len(sink.spans))
	}
}

func TestConcurrentQueriesUnderOneOperation(t *testing.T) {
	// database/sql hands each goroutine its own connection; the spans they
	// produce all credit one parent. Run under -race.
	startTest(t)
	collect(t)
	db, _ := openFake(t, 4, nil)

	ctx, caller := Start(context.Background(), "orders.FanOut")
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rows, err := db.QueryContext(ctx, "select id from orders where user_id = $1", 1)
			if err != nil {
				return
			}
			for rows.Next() {
			}
			rows.Close()
		}()
	}
	wg.Wait()
	caller.End()

	if got := caller.dbCalls.Load(); got != 16 {
		t.Errorf("dbCalls = %d, want 16", got)
	}
	if got := caller.dbRows.Load(); got != 64 {
		t.Errorf("dbRows = %d, want 64", got)
	}
}
