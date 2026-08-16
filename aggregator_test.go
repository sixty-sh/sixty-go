package sixty

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

// The rollup is striped across shards by a random stripe per span, so one
// operation's window is assembled from several accumulators at drain. That is a
// correctness surface the single-locked agents do not have: every count, sum and
// distribution has to come out of the merge exactly as it went in, or the numbers
// the detector compares are quietly short.

func finishedSpan(name string, duration time.Duration, rows int64) *Span {
	s := &Span{kind: kindFunction, name: name, identity: name}
	s.duration = duration
	s.dbRows.Store(rows)
	s.dbCalls.Store(1)
	return s
}

func TestOneOperationSpreadAcrossStripesMergesExactly(t *testing.T) {
	agg := newAggregator(0.01, func(string) {})

	const goroutines, each = 8, 500
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func() {
			defer wg.Done()
			for i := 0; i < each; i++ {
				agg.record(finishedSpan("orders.Hot", 2*time.Millisecond, 3))
			}
		}()
	}
	wg.Wait()

	window := agg.drain()
	if len(window.Operations) != 1 {
		t.Fatalf("one operation measured on many stripes came back as %d", len(window.Operations))
	}

	op := window.Operations[0]
	const total = goroutines * each
	if op.Count != total {
		t.Errorf("count = %d, want %d — a lost stripe is a window that under-reports", op.Count, total)
	}
	if op.RowsSum != total*3 {
		t.Errorf("rowsSum = %d, want %d", op.RowsSum, total*3)
	}
	if op.DBCallsSum != total {
		t.Errorf("dbCallsSum = %d, want %d", op.DBCallsSum, total)
	}

	// The distribution has to survive the merge too: DDSketch merges losslessly,
	// which is the property the striping depends on.
	duration, err := SketchFromBase64(op.DurationSketch)
	if err != nil {
		t.Fatalf("decoding: %v", err)
	}
	if duration.Count() != total {
		t.Errorf("duration sketch holds %d observations, want %d", duration.Count(), total)
	}
	if got := duration.Quantile(0.5); got < 1.9 || got > 2.1 {
		t.Errorf("p50 = %v, want ~2ms", got)
	}
}

func TestAnUncontendedOperationStaysInOneShard(t *testing.T) {
	// This is what bounds the memory. Spreading every span across stripes
	// unconditionally would give every operation an accumulator in every shard —
	// sketches included — whether or not anything was ever contended. Trying the
	// operation's own shard first means the long tail of a service, which is most
	// of it, occupies exactly one.
	agg := newAggregator(0.01, func(string) {})
	for i := 0; i < 5000; i++ {
		agg.record(finishedSpan("orders.Quiet", time.Millisecond, 1))
	}

	occupied := 0
	for _, sh := range agg.shards {
		sh.mu.Lock()
		if _, ok := sh.ops[opKey{kindFunction, "orders.Quiet"}]; ok {
			occupied++
		}
		sh.mu.Unlock()
	}
	if occupied != 1 {
		t.Errorf("an uncontended operation occupies %d shards, want 1", occupied)
	}
}

func TestStripedEdgesMergeExactly(t *testing.T) {
	agg := newAggregator(0.01, func(string) {})

	parent := &Span{kind: kindFunction, name: "orders.Parent", identity: "orders.Parent"}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				child := &Span{
					kind:     kindDB,
					name:     "select:orders",
					identity: "select * from orders",
					parent:   parent,
					attrs:    map[string]any{"rows": 2},
				}
				child.duration = time.Millisecond
				agg.record(child)
			}
		}()
	}
	wg.Wait()

	window := agg.drain()
	if len(window.Edges) != 1 {
		t.Fatalf("one edge came back as %d", len(window.Edges))
	}
	if window.Edges[0].Count != 800 {
		t.Errorf("edge count = %d, want 800", window.Edges[0].Count)
	}
	if window.Edges[0].RowsSum != 1600 {
		t.Errorf("edge rowsSum = %d, want 1600", window.Edges[0].RowsSum)
	}
}

func TestErrorSamplesMergeAcrossStripes(t *testing.T) {
	agg := newAggregator(0.01, func(string) {})
	for i := 0; i < 200; i++ {
		s := finishedSpan("orders.Failing", time.Millisecond, 0)
		s.err = &spanError{Type: "*errors.errorString", Message: "deadlock detected"}
		agg.record(s)
	}

	window := agg.drain()
	op := window.Operations[0]
	if op.Errors != 200 {
		t.Errorf("errors = %d, want 200", op.Errors)
	}
	if len(op.ErrorSamples) != 1 || op.ErrorSamples[0].Count != 200 {
		t.Errorf("error samples did not merge: %+v", op.ErrorSamples)
	}
}

func TestTheCardinalityCapCountsNamesNotEntries(t *testing.T) {
	// Striping means one name can occupy several shards. The ceiling is on what
	// the service has learned, so those must not each count against it — or a
	// service with 250 operations on an 8-core box would "reach" a 2000 cap.
	var warnings []string
	agg := newAggregator(0.01, func(m string) { warnings = append(warnings, m) })

	// Every name measured many times, so each lands on most stripes.
	const names = 300
	for round := 0; round < 40; round++ {
		for i := 0; i < names; i++ {
			agg.record(finishedSpan(fmt.Sprintf("orders.Op%03d", i), time.Millisecond, 1))
		}
	}

	window := agg.drain()
	if len(window.Operations) != names {
		t.Errorf("drained %d operations, want %d", len(window.Operations), names)
	}
	if len(warnings) != 0 {
		t.Errorf("the cardinality cap fired at %d names: %v", names, warnings)
	}
	for _, op := range window.Operations {
		if op.Count != 40 {
			t.Errorf("%s counted %d, want 40", op.Name, op.Count)
		}
	}
}

func TestOverflowStillCapsWhatIsLearned(t *testing.T) {
	var warnings []string
	agg := newAggregator(0.01, func(m string) { warnings = append(warnings, m) })

	for i := 0; i < maxOperations+500; i++ {
		agg.record(finishedSpan(fmt.Sprintf("op-%d", i), time.Millisecond, 0))
	}

	window := agg.drain()
	var overflow *operationPayload
	named := 0
	for i := range window.Operations {
		if window.Operations[i].Name == overflowKey.identity {
			overflow = &window.Operations[i]
		} else {
			named++
		}
	}

	if named != maxOperations {
		t.Errorf("learned %d names, want %d", named, maxOperations)
	}
	if overflow == nil {
		t.Fatal("the operations past the ceiling vanished instead of overflowing")
	}
	if overflow.Count != 500 {
		t.Errorf("overflow counted %d, want 500 — every call is still counted", overflow.Count)
	}
	if len(warnings) != 1 {
		t.Errorf("expected exactly one warning, got %d", len(warnings))
	}
}

func TestADrainedWindowStartsTheNextOneEmpty(t *testing.T) {
	agg := newAggregator(0.01, func(string) {})
	agg.record(finishedSpan("orders.Once", time.Millisecond, 1))
	agg.drain()

	if window := agg.drain(); window != nil {
		t.Errorf("a second drain returned %d operations", len(window.Operations))
	}
	if held := agg.size(); held != 0 {
		t.Errorf("%d operations survived the drain", held)
	}

	// And the ceiling is per window: a name learned before the drain does not
	// count against what the next window may learn.
	agg.record(finishedSpan("orders.Again", time.Millisecond, 1))
	if got := agg.knownCount.Load(); got != 1 {
		t.Errorf("knownCount = %d after a drain and one span, want 1", got)
	}
}
