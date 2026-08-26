# M0-3 — GC-Pause Baseline (NFR-12 gate)

**Date:** 2026-08-17 · **Machine:** Apple M3 Pro (darwin/arm64) · **Go:** 1.26.5
**Harness:** `internal/arena/gc_bench_test.go` (`BenchmarkGCPause_Heap10M` / `BenchmarkGCPause_Arena10M`)

## What is measured

A **10M-edge graph** (1M vertices, degree 10) is built two ways, both fully
written so all pages are resident and both kept reachable for the duration:

| Build | Representation | Go heap footprint |
|---|---|---|
| Heap | `[][]uint64` — one slice per vertex | **104.3 MB** (scanned by GC) |
| Arena | 2×uint64 header + flat dst array in one 128 MiB mmap | **0.31 MB** (96 MB off-heap, invisible to GC) |

1000 forced full GC cycles are sampled per build:

- **`cycle`** — full wall-clock duration of `runtime.GC()` (includes
  concurrent mark work). **This is the number that scales with heap size.**
- **`stw`** — the stop-the-world portion from `MemStats.PauseNs`
  (mark/sweep termination only).

## Results

```
BenchmarkGCPause_Heap10M-11     100   2621 cycle-p50-µs   3374 cycle-p99-µs   7700 cycle-p999-µs  104.3 heap-alloc-MB   23 stw-p50-µs   96 stw-p999-µs
BenchmarkGCPause_Arena10M-11    100     98 cycle-p50-µs    152 cycle-p99-µs    196 cycle-p999-µs    0.31 heap-alloc-MB   24 stw-p50-µs   53 stw-p999-µs
```

| Metric | Heap build | Arena build | Delta |
|---|---|---|---|
| Go heap footprint | 104.3 MB | 0.31 MB | **−99.7%** |
| GC cycle p50 | 2621 µs | 98 µs | **27× lower** |
| GC cycle p99 | 3374 µs | 152 µs | **22× lower** |
| GC cycle p999 | 7700 µs | 196 µs | **39× lower** |
| STW p50 | 23 µs | 24 µs | ≈ (heap-independent) |
| STW p999 | 96 µs | 53 µs | ≈ (heap-independent) |

## Interpretation (binding for NFR-12)

1. **Off-heap arenas keep the Go heap flat.** The graph lives in mmap'd
   memory; the GC never scans it. Median full-GC-cycle cost drops **27×**,
   worst-case (p999) **39×**, as heap size grows.
2. **Modern Go's STW is heap-independent** (mark/sweep termination only) —
   both builds pause ~24 µs. The arena win is not about STW, it is about
   **total GC work (CPU) and allocation**: every cycle is 20–40× cheaper and
   the mark phase has ~nothing to traverse.
3. This is the *preamble* to spec §5 (Memory Management): query/analytics
   hot paths must stay on arena memory so per-query GC cost is O(query), not
   O(graph). The arena delta grows with graph size — 10M edges already shows
   27×; at 100M+ edges the gap widens further.

## Regression

Run in CI to catch accidental heap-placement of topology:

```
cd core && go test -run '^$' -bench GCPause -benchtime=100x -benchmem ./arena/
```

Gate: arena `cycle-p50` < 10% of heap `cycle-p50` (currently 3.7%).