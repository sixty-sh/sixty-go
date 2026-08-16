package sixty

import (
	"math/rand/v2"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// In-process rollup.
//
// Instead of shipping one record per call, the agent maintains sketches keyed by
// operation and flushes them on an interval. A service doing 50k req/s with 400
// distinct operations sends 400 rows per flush, not 50k per second.
//
// Cardinality is capped here, not on the server. Once maxOperations distinct
// operations are seen in a window, further new ones collapse into a single
// __overflow__ bucket and a warning is emitted once. Silently dropping them
// would make the numbers quietly wrong; unbounded growth would take the host
// down. Overflow is visible and bounded.

const (
	maxOperations = 2000
	maxEdges      = 5000
)

type opStats struct {
	kind          string
	name          string
	normalizedSQL string
	sourceFile    string
	sourceLine    int
	// Something we call, not something we serve — see the note in the JS
	// aggregator. Without it the detector holds a third-party API to the rules
	// written for our own routes.
	outbound      bool
	frames        []frame

	count        int64
	errors       int64
	duration     *DDSketch
	self         *DDSketch
	rows         *DDSketch
	rowsSum      int64
	dbCallsSum   int64
	dbCallsMax   int64
	bytes        *DDSketch
	bytesSum     int64
	errorSamples map[string]int64
}

type edgeKey struct{ parent, child opKey }

type edgeStats struct {
	count    int64
	duration *DDSketch
	rowsSum  int64
}

// ── Why this is sharded ──────────────────────────────────────────────────────
//
// The Node and Python aggregators are one map behind one lock, and that is right
// for them: neither runtime runs two spans' worth of work at the same instant.
// Go does. A service on a 32-core box has 32 goroutines finishing spans in
// genuine parallel, and a single mutex turns the agent into a queue they all
// stand in.
//
// It showed up as soon as it was measured. With one lock the parallel benchmark
// went 276ns at one core, 215 at two and 394 at eight — *worse* than
// single-threaded, which is the signature of contention rather than work. An
// agent whose cost grows with the machine it is installed on punishes the
// services that need it most.
//
// ── Why the stripe is random and not the operation's key ─────────────────────
//
// Sharding by key was the first attempt, and it fixed the ordinary case — spans
// spread across a service's operations land in different shards — while leaving
// the case that matters most untouched. One endpoint under saturation is one
// key, one shard, one mutex, and every goroutine in the process standing behind
// it. That is not an exotic shape; it is what a service looks like when it is
// busy, which is when this agent's overhead is worth caring about at all.
//
// So the stripe is chosen per span rather than per key: rand.Uint64 from
// math/rand/v2, which is per-processor and lock-free, so goroutines spread
// across shards whatever they are measuring. The same operation then has an
// accumulator in several shards, and drain merges them — losslessly, because
// merging is what DDSketch is for and every other field is a sum, a max or a
// first sighting.
//
// ── What that costs, and why it is affordable ────────────────────────────────
//
// Memory. An operation measured on every stripe holds a set of sketches per
// stripe, so the agent's high-water mark multiplies by the shard count in the
// worst case. Three things keep it bounded: the shard count is capped at 16
// however many cores there are, an operation only occupies a shard a goroutine
// actually measured it on — so the multiplication applies to hot operations,
// which are few, and not to the long tail, which is most of them — and the
// cardinality ceiling still counts *distinct operations* rather than entries, so
// the number of names the service can learn is what it always was.
type shard struct {
	mu sync.Mutex
	// Set the first time a goroutine finds this shard taken, and cleared by
	// drain. See acquire: it is what keeps a hot operation's spans off one
	// contended cache line.
	busy  atomic.Bool
	ops   map[opKey]*opStats
	edges map[edgeKey]*edgeStats
	_     [64]byte // keeps neighbouring shards off one cache line
}

// maxShards bounds the memory the striping can multiply. Sixteen is past the
// point where more shards buy measurable throughput on the machines this runs
// on, and well short of where holding sixteen copies of a hot operation's
// sketches is worth thinking about.
const maxShards = 16

type aggregator struct {
	alpha  float64
	onWarn func(string)

	shards []*shard
	mask   uint64

	// The cardinality ceiling, which is about distinct operation names and so
	// cannot live in a shard. Consulted only when a shard sees a name for the
	// first time, never per span.
	known      atomic.Pointer[sync.Map]
	knownCount atomic.Int64
	overflowed atomic.Bool

	startMu     sync.Mutex
	windowStart time.Time
}

func newAggregator(alpha float64, onWarn func(string)) *aggregator {
	// A power of two, so a stripe is a mask rather than a division.
	count := 1
	for count < runtime.GOMAXPROCS(0) && count < maxShards {
		count *= 2
	}

	a := &aggregator{
		alpha:       alpha,
		onWarn:      onWarn,
		shards:      make([]*shard, count),
		mask:        uint64(count - 1),
		windowStart: time.Now(),
	}
	for i := range a.shards {
		a.shards[i] = &shard{
			ops:   make(map[opKey]*opStats, 16),
			edges: make(map[edgeKey]*edgeStats, 16),
		}
	}
	a.known.Store(&sync.Map{})
	return a
}

// acquire locks a shard to record this operation into, and returns it locked.
//
// Three states, and the whole design is in which one an operation is in.
//
//	Quiet     Its own shard, taken without waiting. That is the shard the last
//	          span of this operation used, so its map and its sketches are in
//	          cache and no randomness is consulted. Spreading unconditionally
//	          cost 38ns a span here — a sixth of the whole measurement — and gave
//	          every operation in the process an accumulator in every shard.
//
//	Becoming  The try failed: something else is recording right now. Waiting
//	          behind it is the queue this exists to avoid, so this span goes to a
//	          random stripe, and the shard is marked.
//
//	Busy      Marked, so the home shard is not even tried. This is the part that
//	          matters: a failed TryLock is still a compare-and-swap on one cache
//	          line, and every core in the process doing that to the same line is
//	          the contention, mutex or no mutex. Reading a flag is a shared load,
//	          which does not invalidate anything.
//
// The mark is cleared by drain, so an operation that goes quiet collapses back
// to one shard and one cache line within a window.
func (a *aggregator) acquire(key opKey) *shard {
	if a.mask == 0 {
		sh := a.shards[0]
		sh.mu.Lock()
		return sh
	}

	home := a.shards[hashKey(key)&a.mask]
	if !home.busy.Load() {
		if home.mu.TryLock() {
			return home
		}
		home.busy.Store(true)
	}

	sh := a.shards[rand.Uint64()&a.mask]
	sh.mu.Lock()
	return sh
}

// hashKey is FNV-1a over both halves of the identity: a few instructions, no
// allocation, and even enough. It runs on every measured call, so it is not asked
// to be anything more.
func hashKey(key opKey) uint64 {
	var h uint64 = 14695981039346656037
	for i := 0; i < len(key.kind); i++ {
		h ^= uint64(key.kind[i])
		h *= 1099511628211
	}
	for i := 0; i < len(key.identity); i++ {
		h ^= uint64(key.identity[i])
		h *= 1099511628211
	}
	return h
}

// learn reports whether this operation name may be recorded under its own name,
// or has to go to the overflow bucket. Called on a shard's first sighting of a
// name — a few thousand times over a process's life, not per span.
func (a *aggregator) learn(key opKey) bool {
	known := a.known.Load()
	if _, seen := known.LoadOrStore(key, struct{}{}); seen {
		return true
	}
	if a.knownCount.Add(1) <= maxOperations {
		return true
	}
	// Over the ceiling: give the name back, so the count stays the truth about
	// what was learned rather than about how many times it was asked.
	known.Delete(key)
	a.knownCount.Add(-1)
	if a.overflowed.CompareAndSwap(false, true) {
		a.onWarn("sixty: operation cardinality cap (2000) reached; further operations are " +
			"grouped as __overflow__. This usually means a route or query is not being normalized.")
	}
	return false
}

func (a *aggregator) record(s *Span) {
	s.mu.Lock()
	identity, kind, name := s.identity, s.kind, s.name
	spanErr := s.err
	attrs := s.attrs
	s.mu.Unlock()

	if identity == "" {
		identity = name
	}
	key := opKey{kind: kind, identity: identity}

	durationMS := float64(s.duration) / float64(time.Millisecond)
	selfMS := float64(s.selfTime()) / float64(time.Millisecond)

	sh := a.acquire(key)
	defer sh.mu.Unlock()

	op := sh.ops[key]
	if op == nil {
		op, key = a.newOp(sh, key, kind, name, attrs)
	}

	op.count++
	op.duration.Add(durationMS)
	op.self.Add(selfMS)

	if spanErr != nil {
		op.errors++
		sig := truncate(spanErr.Type+": "+spanErr.Message, 200)
		if op.errorSamples == nil {
			op.errorSamples = make(map[string]int64, 4)
		}
		op.errorSamples[sig]++
	}

	// rows: on a db span it is what the query returned; on a function or http
	// span it is everything its descendants pulled back.
	if kind == kindDB {
		if rows, ok := attrInt(attrs, "rows"); ok {
			op.rows.Add(float64(rows))
			op.rowsSum += rows
		}
	} else {
		rows := s.dbRows.Load()
		op.rows.Add(float64(rows))
		op.rowsSum += rows
		calls := s.dbCalls.Load()
		op.dbCallsSum += calls
		if calls > op.dbCallsMax {
			op.dbCallsMax = calls
		}
	}

	if size, ok := attrInt(attrs, "bytes"); ok {
		op.bytes.Add(float64(size))
		op.bytesSum += size
	}

	if s.parent != nil {
		// Deliberately inside the child's shard lock. An edge is keyed by both
		// ends, so it could live anywhere; keeping it with the child means one
		// lock per span rather than two, and the drain does not care which shard
		// an edge came from.
		a.recordEdge(sh, s.parent, s, key, durationMS, attrs)
	}
}

// newOp is this shard's first sighting of an operation in this window. Off the
// hot path, so it is where everything derived from the span's attributes
// happens. The caller holds sh.mu.
//
// Returns the key it was actually filed under, which is the overflow bucket's
// when the service has run out of names to learn.
func (a *aggregator) newOp(sh *shard, key opKey, kind, name string, attrs map[string]any) (*opStats, opKey) {
	if !a.learn(key) {
		// Every stripe keeps its own overflow bucket, merged with the rest at
		// drain like any other operation. Reaching across to one shared bucket
		// would put every overflowing goroutine back behind a single lock — and
		// overflow is, by definition, the moment there are a lot of them.
		if existing := sh.ops[overflowKey]; existing != nil {
			return existing, overflowKey
		}
		op := a.blankOp(kindFunction, overflowKey.identity)
		sh.ops[overflowKey] = op
		return op, overflowKey
	}

	op := a.blankOp(kind, name)
	if sql, ok := attrs["normalizedSql"].(string); ok {
		op.normalizedSQL = sql
	}
	if file, ok := attrs["file"].(string); ok {
		op.sourceFile = file
	}
	if line, ok := attrs["line"].(int); ok {
		op.sourceLine = line
	}
	// Captured on the first sighting only, so it is absent on later spans.
	if frames, ok := attrs["frames"].([]frame); ok {
		op.frames = frames
	}
	if dir, ok := attrs["direction"].(string); ok && dir == "outbound" {
		op.outbound = true
	}
	sh.ops[key] = op
	return op, key
}

// mergeFrom folds one stripe's accumulators into another's. Exact: the sketches
// merge losslessly, the counters are sums, and the descriptive fields are the
// same on both because they describe the operation rather than the window.
func (op *opStats) mergeFrom(other *opStats) {
	op.count += other.count
	op.errors += other.errors
	op.duration.Merge(other.duration)
	op.self.Merge(other.self)
	op.rows.Merge(other.rows)
	op.rowsSum += other.rowsSum
	op.dbCallsSum += other.dbCallsSum
	if other.dbCallsMax > op.dbCallsMax {
		op.dbCallsMax = other.dbCallsMax
	}
	op.bytes.Merge(other.bytes)
	op.bytesSum += other.bytesSum

	// Whichever stripe saw the operation first has the frames and the source
	// location; the others carry nothing to lose.
	if op.normalizedSQL == "" {
		op.normalizedSQL = other.normalizedSQL
	}
	if op.sourceFile == "" {
		op.sourceFile, op.sourceLine = other.sourceFile, other.sourceLine
	}
	if op.frames == nil {
		op.frames = other.frames
	}
	for message, count := range other.errorSamples {
		if op.errorSamples == nil {
			op.errorSamples = make(map[string]int64, len(other.errorSamples))
		}
		op.errorSamples[message] += count
	}
}

func (e *edgeStats) mergeFrom(other *edgeStats) {
	e.count += other.count
	e.duration.Merge(other.duration)
	e.rowsSum += other.rowsSum
}

var overflowKey = opKey{kind: kindFunction, identity: "__overflow__"}

func (a *aggregator) blankOp(kind, name string) *opStats {
	return &opStats{
		kind:     kind,
		name:     name,
		duration: NewSketch(a.alpha),
		self:     NewSketch(a.alpha),
		rows:     NewSketch(a.alpha),
		bytes:    NewSketch(a.alpha),
	}
}

func (a *aggregator) recordEdge(sh *shard, parent, child *Span, childKey opKey, durationMS float64, childAttrs map[string]any) {
	key := edgeKey{spanKeyOf(parent), childKey}
	edge := sh.edges[key]
	if edge == nil {
		// Per shard rather than global: the ceiling exists to bound memory, and
		// a global count would need a second atomic on the hot path to enforce a
		// limit nothing real approaches.
		if len(sh.edges) >= maxEdges/len(a.shards)+1 {
			return
		}
		edge = &edgeStats{duration: NewSketch(a.alpha)}
		sh.edges[key] = edge
	}
	edge.count++
	edge.duration.Add(durationMS)
	if rows, ok := attrInt(childAttrs, "rows"); ok {
		edge.rowsSum += rows
	}
}

// drain serializes and resets. Returns nil when there is nothing to send.
func (a *aggregator) drain() *metricsPayload {
	// Each shard is swapped under its own lock rather than all of them under one:
	// a flush must never be a barrier that every measuring goroutine queues
	// behind. The cost is that a window's edges are a moment apart from its
	// operations, which is a distinction no reader of a five-minute bucket can
	// make.
	ops := make(map[opKey]*opStats, 64)
	edges := make(map[edgeKey]*edgeStats, 64)
	for _, sh := range a.shards {
		sh.mu.Lock()
		for key, op := range sh.ops {
			if existing := ops[key]; existing != nil {
				existing.mergeFrom(op)
			} else {
				ops[key] = op
			}
		}
		for key, edge := range sh.edges {
			if existing := edges[key]; existing != nil {
				existing.mergeFrom(edge)
			} else {
				edges[key] = edge
			}
		}
		if len(sh.ops) > 0 {
			sh.ops = make(map[opKey]*opStats, len(sh.ops))
		}
		if len(sh.edges) > 0 {
			sh.edges = make(map[edgeKey]*edgeStats, len(sh.edges))
		}
		sh.busy.Store(false)
		sh.mu.Unlock()
	}

	if len(ops) == 0 {
		return nil
	}

	// The names learned belong to the window that carried them. A new map rather
	// than a Clear, so a goroutine still holding the old one during this swap
	// writes into something nobody will read rather than into the next window.
	a.known.Store(&sync.Map{})
	a.knownCount.Store(0)
	a.overflowed.Store(false)

	a.startMu.Lock()
	windowStart := a.windowStart
	a.windowStart = time.Now()
	a.startMu.Unlock()

	out := &metricsPayload{
		WindowStart: windowStart.UnixMilli(),
		WindowEnd:   time.Now().UnixMilli(),
		Operations:  make([]operationPayload, 0, len(ops)),
		Edges:       make([]edgePayload, 0, len(edges)),
	}

	for key, op := range ops {
		// The wire form of the identity, built here — once per operation per
		// window — rather than on every measured call.
		out.Operations = append(out.Operations, operationPayload{
			Key:            key.wire(),
			Kind:           op.kind,
			Name:           op.name,
			NormalizedSQL:  emptyToNil(op.normalizedSQL),
			SourceFile:     emptyToNil(op.sourceFile),
			SourceLine:     zeroToNil(op.sourceLine),
			Outbound:       trueToNil(op.outbound),
			Frames:         op.frames,
			Count:          op.count,
			Errors:         op.errors,
			DurationSketch: op.duration.Base64(),
			SelfSketch:     op.self.Base64(),
			RowsSketch:     sketchOrNil(op.rows),
			RowsSum:        op.rowsSum,
			DBCallsSum:     op.dbCallsSum,
			DBCallsMax:     op.dbCallsMax,
			BytesSketch:    sketchOrNil(op.bytes),
			BytesSum:       op.bytesSum,
			ErrorSamples:   topErrors(op.errorSamples),
		})
	}

	for key, edge := range edges {
		out.Edges = append(out.Edges, edgePayload{
			ParentKey:      key.parent.wire(),
			ChildKey:       key.child.wire(),
			Count:          edge.count,
			DurationSketch: edge.duration.Base64(),
			RowsSum:        edge.rowsSum,
		})
	}
	return out
}

func topErrors(samples map[string]int64) []errorSample {
	if len(samples) == 0 {
		return nil
	}
	out := make([]errorSample, 0, len(samples))
	for message, count := range samples {
		out = append(out, errorSample{Message: message, Count: count})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Count > out[j].Count })
	if len(out) > 5 {
		out = out[:5]
	}
	return out
}

func attrInt(attrs map[string]any, key string) (int64, bool) {
	if attrs == nil {
		return 0, false
	}
	switch v := attrs[key].(type) {
	case int64:
		return v, true
	case int:
		return int64(v), true
	default:
		return 0, false
	}
}

func sketchOrNil(s *DDSketch) *string {
	if s.Count() == 0 {
		return nil
	}
	encoded := s.Base64()
	return &encoded
}

// Only ever true or absent. A false on every inbound operation would be a byte
// per operation per flush to say the ordinary thing.
func trueToNil(b bool) *bool {
	if !b {
		return nil
	}
	return &b
}

func emptyToNil(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func zeroToNil(n int) *int {
	if n == 0 {
		return nil
	}
	return &n
}

// size reports how many operations are held across every shard. A test seam,
// and the honest way to ask a sharded structure a question about the whole.
func (a *aggregator) size() int {
	total := 0
	for _, sh := range a.shards {
		sh.mu.Lock()
		total += len(sh.ops)
		sh.mu.Unlock()
	}
	return total
}
