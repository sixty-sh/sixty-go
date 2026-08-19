package sixty

import "testing"

func TestPerformanceBudgets(t *testing.T) {
	t.Run("active span", func(t *testing.T) {
		result := testing.Benchmark(BenchmarkSpan)
		if result.NsPerOp() >= 100_000 { t.Fatalf("active span costs %d ns/op; budget is 100000", result.NsPerOp()) }
		if result.AllocsPerOp() >= 40 { t.Fatalf("active span allocates %d objects/op; budget is 40", result.AllocsPerOp()) }
	})
	t.Run("inactive span", func(t *testing.T) {
		result := testing.Benchmark(BenchmarkSpanInactive)
		if result.NsPerOp() >= 10_000 { t.Fatalf("inactive span costs %d ns/op; budget is 10000", result.NsPerOp()) }
		if result.AllocsPerOp() >= 4 { t.Fatalf("inactive span allocates %d objects/op; budget is 4", result.AllocsPerOp()) }
	})
}
