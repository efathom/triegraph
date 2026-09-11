# M3 exit gate

**Date:** 2026-09-09
**Gate:** Graphalytics PageRank match; FORA top-k@20 recall ≥ 0.95; zero
W1 p99 regression under W2 load.

Run with:

```
triegraph-bench gate --data <db> [--sources N] [--iters N] [--tolerance T]
go test ./test/cluster/ -run TestW1IsNotDisturbedByW2OnLearners
```

## Summary

| Leg | Status |
|---|---|
| 1. Graphalytics PageRank | **PASS** at 31,768 and 87,586 vertices, after fixing a real defect |
| 2. FORA top-k@20 recall | **PASS**, excluding sources that cannot reach 20 vertices |
| 3. W1 p99 under W2 load | **Structural half PASS.** The resource half cannot be settled on one machine |

## Leg 1 — Graphalytics PageRank

Scored by epsilon match, `|s-r| <= eps*|r|` at `eps = 1e-4`, against a
dense power iteration written independently of the production code
(`algo.PowerIterationPageRank`) — different data structures, different
iteration scheme, so the two can only agree by both being right. The
engine's answer comes through `CALL triegraph.pagerank.global`, the path
a client takes, rather than through the algorithm package in isolation.

| | 31,768 vertices | 87,586 vertices |
|---|---|---|
| Mass (should be 1) | 0.999972740 | 0.999939926 |
| Worst relative error | 6.29e-05 | 7.82e-05 |
| Band | 1e-4 | 1e-4 |
| Engine wall time | 33.6 s | 4 m 50 s |
| Reference (200 iterations) | 0.38 s | 1.58 s |

Both pass, and both pass with **less than a factor of two of headroom**
against the band. That is worth knowing rather than rounding to "PASS":
the margin is set by the default tolerance, so a graph a few times larger
would need a tighter one to stay inside 1e-4.

### The defect this found: an absolute tolerance

**PageRank's `Tolerance` was a flat per-vertex quantity, so it stopped
meaning anything as the graph grew.** A typical score *is* 1/N, so at
N=5 a tolerance of 1e-6 is 5e-6 of a score and at N=87,586 it is nine
percent of one.

It is used twice: the convergence test, and the cutoff below which
residue stops being propagated. The cutoff is where it did damage. Its
own comment bounds the discarded mass at `Tolerance*d/(1-d)` **per
vertex** and calls that "the accuracy the caller asked for" — but the
total is N times that:

| Vertices | Predicted loss | Measured |
|---|---|---|
| 5 | 2.8e-5 | — |
| 87,586 | 0.496 | 0.477 (mass 0.523) |

And the run reported **success**, because it did satisfy its stated
stopping condition.

Both uses are now relative to the mean score, bounding the loss at
`tol*d/(1-d)` at any size. No unit test could have caught this: every
PageRank fixture is five vertices, where the two forms differ by a factor
of five and both look correct.

**It cost about 17× in runtime.** At 87,586 vertices a default-tolerance
run went from 16 s to 4 m 50 s, because the residue cutoff no longer
prunes aggressively. That is the price of converging to the accuracy the
tolerance names; the tolerance is the knob for trading it back.

*(This was first recorded as 67×, from an 18 m 33 s run. That number was
inflated by a harness defect — see below — and about three quarters of
the apparent slowdown was the harness, not the fix.)*

### The harness was measuring a cold path

**The Tier-1 Ring is arena-resident, so it does not survive the process
that built it.** `triegraph-bench load` builds one and exits; every other
subcommand reopened the directory and read raw Badger, with no snapshot
at all. `load`'s own comment said it built the snapshot "so `query`
measures the tiered read path rather than a cold Badger-only one" — which
the process boundary defeated, and nothing checked.

Profiling the real run is what exposed it, after a benchmark pointed the
wrong way. An in-memory fragment profiled as 80% map operations; the real
run profiled as **93% scheduler churn** — `pthread_cond_signal` 53%,
`usleep` 26% out of `runqgrab` and `osyield` — with cursor work in single
digits. That is tens of millions of Badger iterator opens, one per edge
type per vertex per push round, because PIE was reading adjacency from
the store rather than from the snapshot.

Routing PIE through the tiered source first gave 2 m 8 s → 2 m 2 s, and
that near-zero result is what proved the snapshot was nil rather than
slow. Rebuilding it on open:

| | before | after | rebuild cost |
|---|---|---|---|
| 31,768 vertices | 2 m 2 s | **33.6 s** | 36 ms |
| 87,586 vertices | 18 m 53 s | **4 m 50 s** | 187 ms |

Results are identical to every digit — mass and worst relative error
unchanged — so this is purely the read path.

**Every `cmd/bench` number taken before this was a cold-path number**,
including the Interactive query latencies in `docs/m1-6-snb-baseline.md`.

### A correction to the first diagnosis

After the tolerance fix, 9,442 of 87,586 vertices were still outside the
band, worst relative error 0.00337. Sweeping the engine's tolerance ruled
convergence out:

| Engine tolerance | Mass | Worst rel err | Outside band |
|---|---|---|---|
| 1e-6 | 0.999972740 | 0.00336 | 5,260 |
| 1e-8 | 0.999999630 | 0.00337 | 4,836 |
| 1e-10 | 0.999999995 | 0.00337 | 4,831 |

Mass converges to machine precision while the error stays pinned — two
implementations agreeing to different fixpoints, not one failing to
converge.

**The reference was wrong, not the engine.** An adjacency cursor
collapses parallel edges, so a vertex with two edges to the same
neighbour under different types has out-degree one to the engine; the
reference counted them separately and divided that vertex's rank by two.
Only 90 of 55,538 pairs are affected, but a mis-divided source propagates
to everything downstream — enough for 15% of vertices to sit up to 0.34%
off. Deduplicating `(src, dst)` in the reference took the worst relative
error from 0.00337 to 6.29e-05.

## Leg 2 — FORA top-k@20 recall

Scored against `analytics.ExactPPR` over sources sampled at even stride
across the vertex keyspace — not the first N, which are the hubs.

Sources that cannot reach 20 vertices are **counted and skipped**, not
failed. `RecallAtK` returns 0 for them by design ("a gate cannot pass by
having too few candidates to be wrong about"), so scoring them would
measure the source's degree rather than the estimator. On the synthetic
dataset most low-id vertices are Tags and Places with tiny reachable
sets, which is why the skip count is high.

The distribution is reported, not just the mean: the gate is ≥ 0.95, and
a mean that passes while a quarter of sources fail is not a pass.

At 87,586 vertices, over 20 sampled sources:

| | |
|---|---|
| Scored | 15 |
| Skipped (fewer than 20 reachable) | 5 |
| recall@20 | min **0.950**, p50 1.000, mean 0.997, max 1.000 |

**The minimum is exactly the gate line.** One source in fifteen scored
0.950 — it passes, and it passes by nothing. A mean of 0.997 would have
looked comfortable; reporting the minimum is what makes the margin
visible, and there is none.

## Leg 3 — W1 under W2 load

**Read the gate's wording and the spec's as two different claims.**

Spec §7.5 says learners exist so that "W2/W3 load physically cannot stall
W1 commit quorum". That is *structural* — W2 does not participate in the
quorum W1 commits through — and it is settled here:

- A learner never becomes leader, even with every voter killed: the group
  loses availability instead.
- Killing a learner does not move the leader or block a write.
- PIE runs land on learners when they exist, and the gate test fails if
  they land on voters.

The gate's own wording, "zero W1 p99 regression under W2 load", is a
*resource* claim, and **it cannot be settled on one machine**. Every node
in the harness is a goroutine set in one process, so W1 and W2 share every
core no matter which replica the work is addressed to.

Measured anyway, for the record, on a 3-voter + 1-learner cluster:

| | p50 | p95 | p99 | reads |
|---|---|---|---|---|
| W1 alone | 92 µs | 143 µs | 172 µs | 31,985 |
| W1 with W2 on the learners | 92 µs | 141 µs | 166 µs | 32,112 |

W2 completed 36 runs during the loaded phase and no W1 read failed. The
p99 delta is −3.5%, which is noise: **this is evidence about goroutine
scheduling, not about resource isolation.** A green number here would not
prove the gate and a red one would not disprove it. Settling it needs W2
on separate hardware.

## What this does not cover

- **The datasets are synthetic** (`internal/snbgen`), not LDBC's own, and
  not Graphalytics' reference graphs with published expected output. The
  epsilon match is against our own independent reference, which is a real
  cross-check and is not the same as matching a published result.
- **The 87,586-vertex leg-1 run is the largest scored.** The SF10 dataset
  exists but a dense reference over 31M vertices is not affordable.
- **NFR-6** (SSPPR p99 < 100 ms at 10B edges) is untouched; see the
  arithmetic in `internal_docs/IMPLEMENTATION-STATUS.md`, which argues the
  target is unreachable as literally stated.
