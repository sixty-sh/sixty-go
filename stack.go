package sixty

import (
	"path/filepath"
	"runtime"
	"strings"
	"sync"
)

// Where in your code did this operation come from.
//
// A finding you cannot locate in your own repository is much less actionable —
// "select:orders returns 30,000 rows" is only useful once you know which file
// writes that query.
//
// ── Why this is affordable ───────────────────────────────────────────────────
//
// runtime.Callers costs a microsecond or two and is unacceptable per call. But a
// call site is a property of the *operation*, not of the call: the same query is
// issued from the same place every time. So the stack is captured on the first
// sighting of a key and never again. Cost amortises to nothing over a process
// lifetime and is bounded by operation cardinality, which is already capped.
//
// ── Why several frames, not one ──────────────────────────────────────────────
//
// Most applications funnel queries through a helper — a repository, a store, a
// sqlx wrapper. The top application frame is therefore that helper, for every
// query, which is useless. Rather than guess which frame is "the real caller"
// with a heuristic that will often be wrong, we keep the top few application
// frames and show them.

const (
	maxFrames  = 4
	maxTracked = 2000 // matches the aggregator's operation cap
)

var (
	seenMu sync.Mutex
	seen   = make(map[string]bool, 128)
	// The module root, stripped from absolute paths so a frame is comparable
	// across machines: /home/runner/work/app/orders.go and /Users/me/app/orders.go
	// are the same line, and only the relative half of either is meaningful to a
	// reader or linkable to a commit.
	moduleRoot string
)

func configureStack(root string) {
	moduleRoot = root
}

// captureFrames returns the application frames above it, once per key.
func captureFrames(key string) []frame {
	if key == "" {
		return nil
	}
	seenMu.Lock()
	if seen[key] || len(seen) >= maxTracked {
		seenMu.Unlock()
		return nil
	}
	seen[key] = true
	seenMu.Unlock()

	// Skipping runtime.Callers and captureFrames themselves; the caller's own
	// frame is the first thing worth looking at.
	pcs := make([]uintptr, 24)
	n := runtime.Callers(3, pcs)
	if n == 0 {
		return nil
	}

	out := make([]frame, 0, maxFrames)
	frames := runtime.CallersFrames(pcs[:n])
	for {
		f, more := frames.Next()
		if isUserCode(f.File, f.Function) {
			out = append(out, frame{
				File: relativise(f.File),
				Line: f.Line,
				Fn:   shortFunc(f.Function),
			})
			if len(out) >= maxFrames {
				break
			}
		}
		if !more {
			break
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// Frames from the runtime, this agent, and installed modules are never the
// answer — the caller wants their own code.
func isUserCode(file, function string) bool {
	if file == "" {
		return false
	}
	if strings.Contains(file, "/pkg/mod/") || strings.Contains(file, "/go/src/runtime/") {
		return false
	}
	if strings.HasPrefix(function, "runtime.") || strings.HasPrefix(function, "database/sql.") ||
		strings.HasPrefix(function, "net/http.") {
		return false
	}
	// This package's own frames, however it was vendored.
	if strings.Contains(function, "drift/packages/go.") || strings.Contains(file, "/packages/go/") {
		return false
	}
	return true
}

func relativise(file string) string {
	if moduleRoot != "" && strings.HasPrefix(file, moduleRoot) {
		if rel, err := filepath.Rel(moduleRoot, file); err == nil {
			return filepath.ToSlash(rel)
		}
	}
	return filepath.ToSlash(file)
}

// shortFunc turns "github.com/acme/app/orders.(*Store).GetUserOrders" into
// "(*Store).GetUserOrders" — a label a person reads, not an identifier we
// resolve.
func shortFunc(function string) string {
	if i := strings.LastIndex(function, "/"); i != -1 {
		function = function[i+1:]
	}
	if i := strings.Index(function, "."); i != -1 {
		function = function[i+1:]
	}
	return truncate(function, 80)
}

func resetStackCache() {
	seenMu.Lock()
	seen = make(map[string]bool, 128)
	seenMu.Unlock()
}
