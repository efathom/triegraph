package arena_test

import (
	"runtime"
	"sort"
	"testing"
	"time"

	"triegraph/internal/arena"
)

// M0-3 GC-pause baseline harness (plan §3.3 M0-3, spec NFR-12 gate).
//
// A 10M-edge graph is built (a) entirely from Go-heap maps and (b) off-heap
// in an arena. Both are fully written (pages resident) and kept reachable.
// We force full GC cycles and sample the stop-the-world pause via
// MemStats.PauseNs. The arena build keeps the Go heap small, so pauses must
// stay far below the heap build's — that gap is the number this harness
// reports and is archived in docs/m0-gc-baseline.md.
//
// Run:  cd core && go test -run '^$' -bench GCPause -benchtime=30x -benchmem ./arena/

const (
	benchVerts = 1_000_000 // 1M vertices
	benchDeg   = 10        // => 10M edges
)

// heapGraph is the reference Go-heap representation: one slice per vertex.
type heapGraph [][]uint64

func buildHeapGraph(verts, deg int) heapGraph {
	g := make(heapGraph, verts)
	for v := 0; v < verts; v++ {
		dsts := make([]uint64, 0, deg)
		for k := 0; k < deg; k++ {
			dsts = append(dsts, uint64((v+k+1)%verts))
		}
		g[v] = dsts
	}
	return g
}

// arenaGraph is the off-heap representation: 2 words/vertex header
// [count, offset] plus a flat dst array, both in one 128 MiB arena.
type arenaGraph struct {
	a   *arena.Arena
	hdr []uint64
	dst []uint64
}

func buildArenaGraph(verts, deg int) (*arenaGraph, error) {
	a, err := arena.New("gcbench", 128<<20)
	if err != nil {
		return nil, err
	}
	hdrOff, err := a.Alloc(verts * 16) // 2 x uint64 per vertex
	if err != nil {
		return nil, err
	}
	dstOff, err := a.Alloc(verts * deg * 8)
	if err != nil {
		return nil, err
	}
	hdr := a.Uint64s(hdrOff, verts*2)
	dst := a.Uint64s(dstOff, verts*deg)
	for v := 0; v < verts; v++ {
		hdr[2*v] = uint64(deg)
		hdr[2*v+1] = uint64(v * deg)
		for k := 0; k < deg; k++ {
			dst[v*deg+k] = uint64((v + k + 1) % verts)
		}
	}
	a.Pin() // benchmark owns a reference independent of the constructor
	return &arenaGraph{a: a, hdr: hdr, dst: dst}, nil
}

// close releases the benchmark's Pin and the owner reference; the mapping
// is unmapped once both are dropped (refs 2 -> 1 on Close, 1 -> 0 on
// Unpin, then destroy because closed is set — see arena.go).
func (g *arenaGraph) close() {
	_ = g.a.Close()
	g.a.Unpin()
}

// sampleForcedGCPauses forces n full GC cycles. For each cycle it records:
//   - stw: the stop-the-world portion, from MemStats.PauseNs (on modern
//     concurrent Go this is heap-independent, dominated by mark/sweep
//     termination — recorded for completeness).
//   - cycle: the full wall-clock duration of runtime.GC(), which includes
//     the concurrent mark work. THIS is the number that scales with heap
//     size and is the meaningful GC-cost delta for the NFR-12 gate.
func sampleForcedGCPauses(n int) (stw, cycle []time.Duration, heapAlloc uint64) {
	for i := 0; i < n; i++ {
		start := time.Now()
		runtime.GC()
		cycle = append(cycle, time.Since(start))
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		stw = append(stw, time.Duration(ms.PauseNs[(ms.NumGC-1)%256]))
		heapAlloc = ms.HeapAlloc
	}
	return stw, cycle, heapAlloc
}

func percentile(p []time.Duration, q float64) time.Duration {
	if len(p) == 0 {
		return 0
	}
	s := append([]time.Duration(nil), p...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	return s[int(q*float64(len(s)-1))]
}

func report(b *testing.B, stw, cycle []time.Duration, heapAlloc uint64) {
	b.ReportMetric(float64(percentile(stw, 0.5).Microseconds()), "stw-p50-µs")
	b.ReportMetric(float64(percentile(stw, 0.999).Microseconds()), "stw-p999-µs")
	b.ReportMetric(float64(percentile(cycle, 0.5).Microseconds()), "cycle-p50-µs")
	b.ReportMetric(float64(percentile(cycle, 0.99).Microseconds()), "cycle-p99-µs")
	b.ReportMetric(float64(percentile(cycle, 0.999).Microseconds()), "cycle-p999-µs")
	b.ReportMetric(float64(heapAlloc)/1e6, "heap-alloc-MB")
	b.ReportMetric(float64(len(cycle)), "gc-samples")
}

func BenchmarkGCPause_Heap10M(b *testing.B) {
	g := buildHeapGraph(benchVerts, benchDeg)
	defer runtime.KeepAlive(g)

	runtime.GC() // settle: drop any prior test garbage before timing
	b.ResetTimer()
	var stw, cycle []time.Duration
	var heapAlloc uint64
	for i := 0; i < b.N; i++ {
		var s, c []time.Duration
		s, c, heapAlloc = sampleForcedGCPauses(10)
		stw = append(stw, s...)
		cycle = append(cycle, c...)
	}
	report(b, stw, cycle, heapAlloc)
}

func BenchmarkGCPause_Arena10M(b *testing.B) {
	g, err := buildArenaGraph(benchVerts, benchDeg)
	if err != nil {
		b.Fatal(err)
	}
	defer g.close()

	runtime.GC() // settle: drop any prior test garbage before timing
	b.ResetTimer()
	var stw, cycle []time.Duration
	var heapAlloc uint64
	for i := 0; i < b.N; i++ {
		var s, c []time.Duration
		s, c, heapAlloc = sampleForcedGCPauses(10)
		stw = append(stw, s...)
		cycle = append(cycle, c...)
	}
	report(b, stw, cycle, heapAlloc)
}
