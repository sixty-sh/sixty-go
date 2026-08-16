package sixty

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

// What the agent costs, measured rather than asserted.
//
//	go test -bench=. -benchmem
//
// The unit that matters is the span, not the request: an endpoint with one query
// and three measured functions pays for four of them.

func benchAgent(b *testing.B) *Agent {
	b.Helper()
	agent := Init(Config{
		APIKey:        "bench",
		Service:       "bench",
		FlushInterval: time.Hour,
		OnWarn:        func(string) {},
		Transport: func(context.Context, string, map[string]string, []byte) (int, error) {
			return 202, nil
		},
	})
	b.Cleanup(func() { agent.Shutdown(context.Background()) })
	return agent
}

func BenchmarkSpan(b *testing.B) {
	benchAgent(b)
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, span := Start(ctx, "bench.Operation")
		span.End()
	}
}

func BenchmarkSpanWithParent(b *testing.B) {
	benchAgent(b)
	ctx, parent := Start(context.Background(), "bench.Parent")
	defer parent.End()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, span := Start(ctx, "bench.Child")
		span.End()
	}
}

func BenchmarkSpanInactive(b *testing.B) {
	// The cost of having the package linked in and never calling Init.
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, span := Start(ctx, "bench.Operation")
		span.End()
	}
}

// The aggregator is the one place goroutines meet, and Go is the only one of the
// three agents where that is a real question — Node has one thread and Python has
// a GIL. Two benchmarks, because the two cases behave differently and only one of
// them is what a service looks like:
//
//	ParallelSpansOneOperation  every goroutine measuring the same operation, which
//	                           is one endpoint under load and the worst case for a
//	                           structure keyed by operation.
//	ParallelSpans              spans spread across operations, which is what a
//	                           service with more than one endpoint does.
func BenchmarkParallelSpansOneOperation(b *testing.B) {
	benchAgent(b)
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, span := Start(ctx, "bench.Operation")
			span.End()
		}
	})
}

func BenchmarkParallelSpans(b *testing.B) {
	benchAgent(b)
	ctx := context.Background()
	names := make([]string, 64)
	for i := range names {
		names[i] = fmt.Sprintf("orders.Operation%02d", i)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			_, span := Start(ctx, names[i%len(names)])
			span.End()
			i++
		}
	})
}

func BenchmarkNormalizeSQL(b *testing.B) {
	const query = `select o.id, o.user_id, o.total_cents, o.status, o.created_at
	                 from demo.orders o
	                where o.user_id = $1
	                order by o.created_at desc
	                limit 30`
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		NormalizeSQL(query)
	}
}

func BenchmarkDescribeSQLCached(b *testing.B) {
	const query = `select o.id from demo.orders o where o.user_id = $1 limit 30`
	describeSQL(query)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		describeSQL(query)
	}
}

func BenchmarkTemplatePath(b *testing.B) {
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		TemplatePath("/users/12345/orders")
	}
}

// database/sql panics on a second Register of the same name, and a benchmark
// body runs many times.
var registerBenchDriver = sync.OnceFunc(func() {
	sql.Register("sixty-bench-driver", WrapDriver(&fakeDriver{rows: 30}))
})

func BenchmarkQuery(b *testing.B) {
	benchAgent(b)
	registerBenchDriver()
	db, err := sql.Open("sixty-bench-driver", "")
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	ctx, caller := Start(context.Background(), "bench.Caller")
	defer caller.End()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := db.QueryContext(ctx, "select id from orders where user_id = $1", 1)
		if err != nil {
			b.Fatal(err)
		}
		for rows.Next() {
		}
		rows.Close()
	}
}

// The same query through the unwrapped driver, so the wrapper's share can be
// read off rather than guessed at.
var registerBareDriver = sync.OnceFunc(func() {
	sql.Register("bench-bare-driver", &fakeDriver{rows: 30})
})

func BenchmarkQueryBare(b *testing.B) {
	registerBareDriver()
	db, err := sql.Open("bench-bare-driver", "")
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := db.QueryContext(context.Background(), "select id from orders where user_id = $1", 1)
		if err != nil {
			b.Fatal(err)
		}
		for rows.Next() {
		}
		rows.Close()
	}
}

// The wrapper counts rows as the caller reads them, so part of its cost is
// proportional to the result set rather than to the query. This says how much.
func BenchmarkQueryRowScaling(b *testing.B) {
	benchAgent(b)
	for _, rows := range []int{1, 30, 300} {
		name := fmt.Sprintf("sixty-scale-%d", rows)
		registerScaleDriver(name, rows)
		db, err := sql.Open(name, "")
		if err != nil {
			b.Fatal(err)
		}
		ctx, caller := Start(context.Background(), "bench.Caller")
		b.Run(fmt.Sprintf("rows=%d", rows), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				r, err := db.QueryContext(ctx, "select id from orders where user_id = $1", 1)
				if err != nil {
					b.Fatal(err)
				}
				for r.Next() {
				}
				r.Close()
			}
		})
		caller.End()
		db.Close()
	}
}

var scaleDrivers sync.Map

func registerScaleDriver(name string, rows int) {
	if _, loaded := scaleDrivers.LoadOrStore(name, true); !loaded {
		sql.Register(name, WrapDriver(&fakeDriver{rows: rows}))
	}
}

func BenchmarkHTTPRequest(b *testing.B) {
	benchAgent(b)
	handler := Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "ok")
	}))
	request := httptest.NewRequest(http.MethodGet, "/users/42/orders", nil)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		handler.ServeHTTP(httptest.NewRecorder(), request)
	}
}

func BenchmarkHTTPRequestBare(b *testing.B) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "ok")
	})
	request := httptest.NewRequest(http.MethodGet, "/users/42/orders", nil)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		handler.ServeHTTP(httptest.NewRecorder(), request)
	}
}

func BenchmarkDrainFullWindow(b *testing.B) {
	// Runs on the agent's own goroutine, never the caller's.
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		agg := newAggregator(0.01, func(string) {})
		for op := 0; op < maxOperations; op++ {
			s := &Span{kind: kindFunction, name: fmt.Sprintf("op-%d", op), identity: fmt.Sprintf("op-%d", op)}
			s.duration = time.Millisecond
			agg.record(s)
		}
		b.StartTimer()
		agg.drain()
	}
}
