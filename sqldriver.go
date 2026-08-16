package sixty

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"reflect"
	"sync"
)

// database/sql instrumentation.
//
//	db, err := sixty.Open("pgx", dsn)          // or
//	sql.Register("sixty-postgres", sixty.WrapDriver(&pq.Driver{}))
//
// What we capture beyond timing — and this is the point of the product:
//
//	rows    : how many the query actually returned. The 30 -> 30,000 signal.
//	bytes   : nothing, deliberately — see below.
//
// Never transmits SQL text or parameter values, only the normalized shape.
//
// ── Why the row count needs a wrapper around Rows ────────────────────────────
//
// This is the part that makes the Go version harder than the others. psycopg
// hands Python a row count when the query returns; node-postgres hands
// JavaScript the whole result set. database/sql hands back a cursor, and the
// rows arrive as the caller iterates — possibly long after QueryContext
// returned, possibly not at all. So the count is not knowable at the point the
// query "finishes", and an agent that measured only QueryContext would report
// duration and nothing else, missing the single most valuable signal here.
//
// The wrapper therefore keeps the span open across iteration: rowsSpan counts
// Next() calls and ends the span on Close(), which database/sql guarantees. A
// caller who abandons a *sql.Rows without closing it leaks a connection with or
// without this agent, and their span ends when the finalizer closes it.
//
// ── Why so much of this file is delegation ───────────────────────────────────
//
// database/sql asks a driver what it can do by type-asserting for a dozen
// optional interfaces, and a wrapper that does not implement one has *removed*
// that capability from the driver underneath it. None of that fails loudly. The
// worst of them is NamedValueChecker: pgx and lib/pq use it to accept Postgres
// arrays, JSON and custom types, and without it database/sql falls back to its
// default converter, which refuses a slice. Installing this agent would then
// turn working queries into
//
//	sql: converting argument $1 type: unsupported type []int64, a slice of int64
//
// in production, at runtime, on the queries a real application actually writes.
// An observability package that does that has caused the outage it was installed
// to catch. sqldriver_test.go runs the same query through a bare driver and a
// wrapped one and requires both to behave identically.
//
// So every optional interface is either forwarded to the driver underneath or
// answered exactly as database/sql would have answered it had the wrapper not
// been there.
//
// ── Why not measure bytes ────────────────────────────────────────────────────
//
// The driver hands over []driver.Value, and totalling their sizes would mean
// walking every column of every row — turning a signal that exists to be cheap
// into work proportional to the data. The Node agent estimates from a sample
// because it already holds the whole result; here the equivalent would be
// touching data the application may never look at. Response size is measured at
// the HTTP layer instead.

// WrapDriver returns a driver that measures every statement executed through it.
//
// Two types come back rather than one, because in Go an interface is either
// implemented or it is not. database/sql checks whether a driver implements
// DriverContext and calls OpenConnector when it does — so a wrapper that always
// has the method, and reports "not supported" from inside it, fails every
// sql.Open against a driver that lacks it. The capability has to be mirrored,
// not answered.
func WrapDriver(d driver.Driver) driver.Driver {
	base := tracedDriver{wrapped: d}
	if _, ok := d.(driver.DriverContext); ok {
		return &tracedDriverContext{base}
	}
	return &base
}

type tracedDriverContext struct{ tracedDriver }

func (d *tracedDriverContext) OpenConnector(name string) (driver.Connector, error) {
	connector, err := d.wrapped.(driver.DriverContext).OpenConnector(name)
	if err != nil {
		return nil, err
	}
	return &tracedConnector{wrapped: connector, driver: d}, nil
}

// Open registers a measured copy of an already-registered driver and opens a
// pool through it. The registration happens once per driver name, so calling
// this from several places is safe.
//
//	db, err := sixty.Open("postgres", os.Getenv("DATABASE_URL"))
func Open(driverName, dsn string) (*sql.DB, error) {
	name, err := registerTraced(driverName)
	if err != nil {
		return nil, err
	}
	return sql.Open(name, dsn)
}

var (
	registeredMu sync.Mutex
	registered   = map[string]string{}
)

func registerTraced(driverName string) (string, error) {
	registeredMu.Lock()
	defer registeredMu.Unlock()
	if name, ok := registered[driverName]; ok {
		return name, nil
	}

	// database/sql has no way to look a driver up by name without opening
	// something, so a throwaway pool is opened purely to read its Driver back.
	// It makes no connection: sql.Open is lazy.
	base, err := sql.Open(driverName, "")
	if err != nil {
		return "", fmt.Errorf("sixty: cannot wrap driver %q: %w", driverName, err)
	}
	underlying := base.Driver()
	_ = base.Close()

	name := "sixty-" + driverName
	sql.Register(name, WrapDriver(underlying))
	registered[driverName] = name
	return name, nil
}

type tracedDriver struct{ wrapped driver.Driver }

func (d *tracedDriver) Open(name string) (driver.Conn, error) {
	conn, err := d.wrapped.Open(name)
	if err != nil {
		return nil, err
	}
	return &tracedConn{wrapped: conn}, nil
}

type tracedConnector struct {
	wrapped driver.Connector
	driver  driver.Driver
}

func (c *tracedConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.wrapped.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &tracedConn{wrapped: conn}, nil
}

func (c *tracedConnector) Driver() driver.Driver { return c.driver }

type tracedConn struct{ wrapped driver.Conn }

func (c *tracedConn) Prepare(query string) (driver.Stmt, error) {
	stmt, err := c.wrapped.Prepare(query)
	if err != nil {
		return nil, err
	}
	return &tracedStmt{wrapped: stmt, query: query, conn: c}, nil
}

// CheckNamedValue forwards the driver's own opinion of what it can accept.
//
// Returning ErrSkip when the driver has no opinion is not a guess: it is the
// word database/sql defines as "fall through to the default converter", which is
// exactly what would happen if this wrapper were not here.
func (c *tracedConn) CheckNamedValue(nv *driver.NamedValue) error {
	if checker, ok := c.wrapped.(driver.NamedValueChecker); ok {
		return checker.CheckNamedValue(nv)
	}
	return driver.ErrSkip
}

func (c *tracedConn) Close() error { return c.wrapped.Close() }

func (c *tracedConn) Begin() (driver.Tx, error) {
	//lint:ignore SA1019 the interface requires it; BeginTx is preferred below.
	return c.wrapped.Begin()
}

func (c *tracedConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if btx, ok := c.wrapped.(driver.ConnBeginTx); ok {
		return btx.BeginTx(ctx, opts)
	}
	//lint:ignore SA1019 fallback for drivers that predate ConnBeginTx.
	return c.wrapped.Begin()
}

func (c *tracedConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	if pc, ok := c.wrapped.(driver.ConnPrepareContext); ok {
		stmt, err := pc.PrepareContext(ctx, query)
		if err != nil {
			return nil, err
		}
		return &tracedStmt{wrapped: stmt, query: query, conn: c}, nil
	}
	return c.Prepare(query)
}

func (c *tracedConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	qc, ok := c.wrapped.(driver.QueryerContext)
	if !ok {
		// Not an error: database/sql falls back to Prepare + Query, which this
		// wrapper measures through tracedStmt.
		return nil, driver.ErrSkip
	}
	span := beginQuery(ctx, query)
	rows, err := qc.QueryContext(ctx, query, args)
	return finishQuery(span, rows, err)
}

func (c *tracedConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	ec, ok := c.wrapped.(driver.ExecerContext)
	if !ok {
		return nil, driver.ErrSkip
	}
	span := beginQuery(ctx, query)
	result, err := ec.ExecContext(ctx, query, args)
	finishExec(span, result, err)
	return result, err
}

func (c *tracedConn) Ping(ctx context.Context) error {
	if pinger, ok := c.wrapped.(driver.Pinger); ok {
		return pinger.Ping(ctx)
	}
	return nil
}

func (c *tracedConn) ResetSession(ctx context.Context) error {
	if r, ok := c.wrapped.(driver.SessionResetter); ok {
		return r.ResetSession(ctx)
	}
	return nil
}

func (c *tracedConn) IsValid() bool {
	if v, ok := c.wrapped.(driver.Validator); ok {
		return v.IsValid()
	}
	return true
}

type tracedStmt struct {
	wrapped driver.Stmt
	query   string
	conn    *tracedConn
}

// CheckNamedValue reproduces database/sql's own resolution order, which it can
// no longer perform for itself: it asks the statement, and only if the statement
// has no checker does it ask the connection. Because this wrapper always
// implements the interface, database/sql stops looking after asking it — so the
// chain has to be walked here or the connection's checker becomes unreachable.
func (s *tracedStmt) CheckNamedValue(nv *driver.NamedValue) error {
	if checker, ok := s.wrapped.(driver.NamedValueChecker); ok {
		return checker.CheckNamedValue(nv)
	}
	if s.conn != nil {
		return s.conn.CheckNamedValue(nv)
	}
	return driver.ErrSkip
}

// ColumnConverter is deprecated and still implemented by drivers in the wild,
// and it is consulted only when no NamedValueChecker answered.
func (s *tracedStmt) ColumnConverter(idx int) driver.ValueConverter {
	//lint:ignore SA1019 mirroring a driver that still implements it.
	if cc, ok := s.wrapped.(driver.ColumnConverter); ok {
		return cc.ColumnConverter(idx)
	}
	return driver.DefaultParameterConverter
}

func (s *tracedStmt) Close() error  { return s.wrapped.Close() }
func (s *tracedStmt) NumInput() int { return s.wrapped.NumInput() }

func (s *tracedStmt) Exec(args []driver.Value) (driver.Result, error) {
	//lint:ignore SA1019 the interface requires it.
	result, err := s.wrapped.Exec(args)
	return result, err
}

func (s *tracedStmt) Query(args []driver.Value) (driver.Rows, error) {
	//lint:ignore SA1019 the interface requires it.
	return s.wrapped.Query(args)
}

func (s *tracedStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	span := beginQuery(ctx, s.query)
	if ec, ok := s.wrapped.(driver.StmtExecContext); ok {
		result, err := ec.ExecContext(ctx, args)
		finishExec(span, result, err)
		return result, err
	}
	values, err := namedToValues(args)
	if err != nil {
		finishExec(span, nil, err)
		return nil, err
	}
	//lint:ignore SA1019 fallback for drivers that predate StmtExecContext.
	result, err := s.wrapped.Exec(values)
	finishExec(span, result, err)
	return result, err
}

func (s *tracedStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	span := beginQuery(ctx, s.query)
	if qc, ok := s.wrapped.(driver.StmtQueryContext); ok {
		rows, err := qc.QueryContext(ctx, args)
		return finishQuery(span, rows, err)
	}
	values, err := namedToValues(args)
	if err != nil {
		return finishQuery(span, nil, err)
	}
	//lint:ignore SA1019 fallback for drivers that predate StmtQueryContext.
	rows, err := s.wrapped.Query(values)
	return finishQuery(span, rows, err)
}

func beginQuery(ctx context.Context, query string) *Span {
	if !active() {
		return nil
	}
	// Do not create orphan db spans. A query outside any traced operation is
	// still executed, of course, but its identity is only useful in context: a
	// root-level db span tells nobody which code issued it.
	if SpanFromContext(ctx) == nil {
		return nil
	}

	shape := describeSQL(query)
	_, span := startSpan(ctx, kindDB, shape.name, shape.key)
	span.Set("normalizedSql", shape.normalized)
	// Once per distinct query, never again: the call site is a property of the
	// query, not of the call.
	if frames := captureFrames(shape.key); frames != nil {
		span.Set("frames", frames)
	}
	return span
}

func finishExec(span *Span, result driver.Result, err error) {
	if span == nil {
		return
	}
	if err != nil {
		span.Error(err)
	} else if result != nil {
		if affected, rerr := result.RowsAffected(); rerr == nil && affected >= 0 {
			span.Set("rows", affected)
		}
	}
	span.End()
}

// finishQuery keeps the span open for as long as the caller is reading. See the
// note at the top of this file.
func finishQuery(span *Span, rows driver.Rows, err error) (driver.Rows, error) {
	if span == nil {
		return rows, err
	}
	if err != nil {
		span.Error(err)
		span.End()
		return rows, err
	}
	if rows == nil {
		span.End()
		return rows, err
	}
	return &tracedRows{wrapped: rows, span: span}, nil
}

type tracedRows struct {
	wrapped driver.Rows
	span    *Span
	count   int64
	closed  bool
}

func (r *tracedRows) Columns() []string { return r.wrapped.Columns() }

func (r *tracedRows) Next(dest []driver.Value) error {
	err := r.wrapped.Next(dest)
	if err == nil {
		r.count++
		return nil
	}
	if !errors.Is(err, io.EOF) {
		r.span.Error(err)
	}
	return err
}

func (r *tracedRows) Close() error {
	if !r.closed {
		r.closed = true
		r.span.Set("rows", r.count)
		r.span.End()
	}
	return r.wrapped.Close()
}

// The column-type interfaces, forwarded. sql.Rows.ColumnTypes() is how an ORM,
// a migration tool or a generic query runner learns what it is holding; a
// wrapper that does not forward these turns every column into an opaque `any`
// with no database type name. Each fallback below is the value database/sql
// itself substitutes when a driver does not implement the interface.

func (r *tracedRows) ColumnTypeScanType(index int) reflect.Type {
	if t, ok := r.wrapped.(driver.RowsColumnTypeScanType); ok {
		return t.ColumnTypeScanType(index)
	}
	return reflect.TypeOf(new(any)).Elem()
}

func (r *tracedRows) ColumnTypeDatabaseTypeName(index int) string {
	if t, ok := r.wrapped.(driver.RowsColumnTypeDatabaseTypeName); ok {
		return t.ColumnTypeDatabaseTypeName(index)
	}
	return ""
}

func (r *tracedRows) ColumnTypeLength(index int) (int64, bool) {
	if t, ok := r.wrapped.(driver.RowsColumnTypeLength); ok {
		return t.ColumnTypeLength(index)
	}
	return 0, false
}

func (r *tracedRows) ColumnTypeNullable(index int) (nullable, ok bool) {
	if t, ok := r.wrapped.(driver.RowsColumnTypeNullable); ok {
		return t.ColumnTypeNullable(index)
	}
	return false, false
}

func (r *tracedRows) ColumnTypePrecisionScale(index int) (precision, scale int64, ok bool) {
	if t, ok := r.wrapped.(driver.RowsColumnTypePrecisionScale); ok {
		return t.ColumnTypePrecisionScale(index)
	}
	return 0, 0, false
}

// Multi-result statements. A driver that supports them and a wrapper that does
// not means sql.Rows.NextResultSet() reports there is nothing more, and the
// second half of the caller's query silently does not exist.
func (r *tracedRows) HasNextResultSet() bool {
	if next, ok := r.wrapped.(driver.RowsNextResultSet); ok {
		return next.HasNextResultSet()
	}
	return false
}

func (r *tracedRows) NextResultSet() error {
	next, ok := r.wrapped.(driver.RowsNextResultSet)
	if !ok {
		return io.EOF
	}
	// Each result set is its own count: rows already read belong to the one
	// being left behind, and carrying them forward would report the last set as
	// having returned everything.
	r.count = 0
	return next.NextResultSet()
}

func namedToValues(named []driver.NamedValue) ([]driver.Value, error) {
	values := make([]driver.Value, len(named))
	for i, nv := range named {
		if nv.Name != "" {
			return nil, errors.New("sixty: named parameters need a driver that supports them")
		}
		values[i] = nv.Value
	}
	return values, nil
}
