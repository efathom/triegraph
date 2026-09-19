# M4 exit gate

**Date:** 2026-09-17
**Gate:** ogbn-products ≥ 1M sampled edges/s per node; zero-copy
memory-profile proof; 10× quota stampede holds the W1 SLOs.
**Dataset:** ogbn-products, OGB's release (RELEASE_v1, members dated
2020-05-04), loaded by `internal/ogb`.
**Hardware:** Apple M3 Pro, 11 cores, 18 GiB RAM, APFS on internal NVMe.
One process for every leg.

Run with:

```
triegraph-bench ogb fetch --out <dir>
triegraph-bench ogb load  --input <dir> --data <db> --workers 4
triegraph-bench sample   --data <db> --label Product --type CO_PURCHASED --seeds 1024 --fanout 25,10 --rounds 300 [--direct]
cd sidecar && uv run --extra test python -m triegraph.selftest --addr A --features-dir D \
  --seeds 1024 --rounds 100 --fanout 25,10 --dims 100 --group emb --etype <CO_PURCHASED id> --no-check-rows
triegraph-bench stampede --data <db> --factor 10 --duration 60s
```

## Summary

| Leg | Status |
|---|---|
| 1. ogbn-products sampling ≥ 1M edges/s/node | **PASS**: 11.8M loopback, 15.1M in-process. The baseline's p99 < 10 ms local target is **not met** on this graph: 24.2 ms loopback, 16.9 ms in-process |
| 2. Zero-copy proof | **PASS** on products (three selftest runs, exit 0, no per-batch row copy under memray), after fixing a client that could not receive a products block at all; the scale-1 proof is `docs/m4-sidecar-zero-copy.md` |
| 3. 10× stampede holds W1 SLOs | **PASS** by the bench's verdict, with 6 ms of margin on NFR-4 in one run and 12 ms in the other, on one laptop whose cores the stampede saturates. Not settled as a resource claim on one machine |

Three defects were found and fixed on the way; each is described in its
leg. Everything below is what the runs printed.

## The dataset and the load

`products.zip` is 1,480,993,786 bytes; its sha256 is
`5ea0a112edaec2141c0a2a612dd4aed58df97ff3e1ab1a0ca8238f43cbbb50a8`,
recorded in `internal/ogb/fetch.go` as `ProductsSHA256`. `Fetch` refused
to run until it was (`ErrNoDigest`), so the first download was by hand
(`curl -fL`, about 7 minutes from snap.stanford.edu); with the digest in
place `bench ogb fetch` found the zip, verified it and extracted `raw/` in
1 s without downloading:

| raw file | bytes |
|---|---|
| `node-feat.csv.gz` | 1,158,090,752 |
| `edge.csv.gz` | 301,171,605 |
| `node-label.csv.gz` | 1,578,600 |
| `num-node-list.csv.gz` | 52 (`2449029`) |
| `num-edge-list.csv.gz` | 53 (`61859140`) |

`bench ogb load --workers 4` (batch 10,000):

```
loaded 2449029 vertices, 61859140 undirected edges in 8m49s (vertices 35s, edges 6m47s)
snapshot: 123718152 out-edges in 1m27s
```

| | |
|---|---|
| Vertices (label `Product`, `emb` 100 × float32, `label` int) | 2,449,029 |
| Undirected edges (`CO_PURCHASED`, written both ways) | 61,859,140 |
| Snapshot out-edges | 123,718,152 — 128 fewer than 2 × 61,859,140: a run holds each `(src, dst)` once, so a repeated or self-loop edge in the raw list counts once |
| Store on disk | 4.6 GB, 490 files |
| Load | 8 m 49 s: vertices 35 s, edges 6 m 47 s, snapshot 1 m 27 s |

Every later open of the store rebuilds the Ring in 1 m 11 s – 1 m 13 s
and then builds the walk table in a further 2 m 09 s (see leg 1).

## Leg 1 — sampling on products

1024 seeds × [25, 10], uniform with replacement, `CO_PURCHASED` only,
300 timed rounds, 4,096 seed vertices sampled at even stride from
`Product`. A mini-batch on this graph is **167,756 sampled edges**
(25,600 at hop 0 and ~142k at hop 1: mean degree ~50, so nearly every
hop-1 frontier vertex has 10 neighbours to draw), against 122k on the
scale-1 SNB graph the baseline was measured on.

| Run | sampled edges/s | p50 | p95 | p99 |
|---|---|---|---|---|
| loopback gRPC, as found | 11.78M | 12.46 ms | 23.48 ms | 27.51 ms |
| loopback gRPC, after the wait fix | 11.23M | 13.83 ms | 24.40 ms | 26.50 ms |
| in-process, after the wait fix | 14.41M | 10.78 ms | 17.73 ms | 18.40 ms |
| in-process, after the closure fix | **15.11M** | 10.12 ms | 16.50 ms | 16.91 ms |
| loopback gRPC, after the closure fix | **11.76M** | 13.29 ms | 22.13 ms | 24.24 ms |

**Throughput passes the gate by 11× over loopback and 15× in-process.**
Per edge it is slower than at scale 1: 66 ns in-process against the
baseline's 52 ns (19.4M/s), and 85 ns over loopback against 69 ns
(14.4M/s) — about 25% more per edge. Products holds 61.9M undirected
edges (123.7M snapshot out-edges) against scale 1's 15.8M, 4–8×
depending on which count is compared, and the one type sampled here is
~300× KNOWS's ~200k; at 8 bytes a key the snapshot's run keys are about
1 GB — arithmetic, not a measurement — which does not fit in cache the
way KNOWS did.

**The p99 < 10 ms local target from `docs/m4-sampling-baseline.md` is
not met here, and neither is the p50.** A mini-batch is 37% more edges
than the baseline's and the loopback moves 8 MB per hop-1 block
(326 MB/s of blocks at 11.8M edges/s); the in-process p50 of 10.1 ms is
the server's own cost for 168k edges, and the loopback adds 3 ms of p50
and 7 ms of p99 on top. The target was written for the scale-1 batch; on
products a [25, 10] batch of 1024 seeds is simply a bigger batch, and
this is what it costs. Nothing here rounds that to a pass.

### What was fixed

**The bench timed its rounds while the walk table was still being
built.** `sample` and `stampede` waited for the walk tables that follow
`openForRead`'s snapshot rebuild — but for at most two minutes, and then
ran regardless. On products the build takes 2 m 09 s, so the first run
(the "as found" row) shared the cores with the last nine seconds of it;
its CPU profile was 51% `index.BuildWalkTable`. `Node.WaitWalkTables(ctx)`
now blocks on the in-flight build (or the context), the bench calls it
and logs the wait, and a test pins the behaviour. The numbers moved
little — the overlap was short — but a bench that may or may not be
sharing the machine with a background build is not a measurement.

**Two heap allocations per frontier vertex in `sampleHop`.** The `emit`
and draw closures were built inside the frontier loop; both escape
through the `LocalSampler` interface, so a [25, 10] batch's 26,624
frontier vertices (1,024 at hop 0, 25,600 at hop 1) allocated ~53k
closures. `runtime.newobject` called from `sampleHop` was 0.34 s of the
3.57 s in-process profile (10%); `mallocgc` from every caller was 23%
and `memclrNoHeapPointers` (zeroing fresh spans) 18%. Hoisting them
to one pair per hop, over variables the loop updates, took the in-process
run from 14.41M to 15.11M edges/s and its p99 from 18.4 to 16.9 ms.

What the in-process profile before the closure fix showed, for the
record (flat, of 3.57 s): `pthread_cond_signal` 30.5% under
`runtime.ready` (the scheduler waking a parked thread — Darwin's wakeup
is a syscall — attributed the same way `docs/m3-exit-gate.md` saw it),
`memclrNoHeapPointers` 18.5%, `RunView.At` 9.5% and `Ring.entry` 7.6%
(the random reads into the arena), `slices.BinarySearch` 3.1%, called from
`nextFrontier`, which is 7.8% in the profile's cumulative view. The
per-vertex `*RunView` and `[]TypedRunView` allocations in `OutRuns` and
the closure in `runWithViews` are the next allocations to remove; they
were not removed here.

### The sidecar on products

A throwaway host (`cluster.Open` over a copy of the store, the sampling
service bound to a `Serving` with `FeaturesDir`, `Refresh(1)` in
1 m 26 s; the `emb` group file is 4,917,650,264 bytes) served the
selftest with `--etype 1` (`CO_PURCHASED`'s id in this catalog) and the
seeds 1..1024:

| Run | rounds | rss growth | edge bytes/round | bound (4× + 2 MiB) | views checked | exit |
|---|---|---|---|---|---|---|
| 1 | 100 | −102,907,904 | 7,048,485 | 30,291,092 | 40 | 0 |
| 2 | 100 | 2,867,200 | 7,048,485 | 30,291,092 | 40 | 0 |
| 3 | 100 | 5,324,800 | 7,048,485 | 30,291,092 | 40 | 0 |

**PASS.** Growth is −103 MB to +5 MB over 100 rounds against a 30 MB
bound; 40 views (20 warm-up rounds × 2 hops) checked for pointer
containment in the mapped group file. `--no-check-rows` because the rows
are OGB's, not the `[v, v/2, ...]` form assertion 1 expects.

memray over 50 measured rounds (70 in all): 575,347 allocations,
9.535 GB allocated, peak 5.082 GB of which 4.918 GB is the one mapping
of the group file (`arenas.py:84`). The largest per-round site in the
client is `client.py:204`, the `covered` set of a ref's vids as Python
ints — 1.08 GB over 70 rounds, 15 MB a round. **No site allocates rows ×
dims × 4 per batch**: a copy of the hop-1 view would be ~40 MB a round,
2.8 GB at a `_features` line, and none is there. The remaining 1.2 GB +
614 MB + 507 MB are grpc's read of the wire bytes, protobuf's
deserialisation, and the one `bytes` the edge views alias — the transport,
as at scale 1.

### What was fixed

**The Python client could not receive a products block.** The first
selftest died on its first round:

```
triegraph.errors.QuotaExceeded: Stream removed (CLIENT: Received message larger than max (8044838 vs. 4194304))
```

`Client` opened its channel with grpc's defaults, whose receive cap is
4 MiB; the server's cap (`internal/rpc.MaxMessageBytes`, spec §11.4) is
32 MiB, and the Go client mirrors it in `DialOptions`. Every scale-1
block was ~3.3 MB and fit. The channel now carries the server's cap
(`CHANNEL_OPTIONS` in `client.py`), and a test streams a 300k-edge block
through the fake server. The error's surface is worth noting too: grpc
reports the overrun as `RESOURCE_EXHAUSTED`, which `status_to_error`
types as `QuotaExceeded` — a trainer retrying on that would have retried
forever.

## Leg 3 — W1 under a 10× stampede

`bench stampede --factor 10 --duration 60s` on the products store: a
20 s W1-only baseline (alternating a point read of a `Product` with its
`emb` and `label`, and a 2-hop `CO_PURCHASED` expansion capped at 1000
per hop, over the 4,096 seeds), then 60 s of the same W1 loop while
164 goroutines each offer a 1024 × [25, 10] mini-batch back to back —
10 × the node's 4M-draw quota, in one process.

Run 1:

```
W1 alone (20s):     point read p50 16µs p99 342µs   2-hop p50 1.07ms p99 15.21ms
W1 under stampede: point read p50 14µs p99 151µs   2-hop p50 1.69ms p99 43.835ms   (12223 reads, 12223 hops)
stampede: 164 goroutines x 1,024 seeds x [25 10] (10x the 4M-draw quota) for 1m0s
sampler:  served 17,705   exhausted 0   failed 0   edges/s 50,107,233
verdict: PASS (NFR-1 p99 < 5ms, NFR-4 p99 < 50ms under stampede; only quota refusals)
```

Run 2:

```
W1 alone (20s):     point read p50 10µs p99 437µs   2-hop p50 1.064ms p99 14.847ms
W1 under stampede: point read p50 12µs p99 105µs   2-hop p50 1.592ms p99 37.789ms   (13676 reads, 13676 hops)
stampede: 164 goroutines x 1,024 seeds x [25 10] (10x the 4M-draw quota) for 1m0s
sampler:  served 15,317   exhausted 0   failed 0   edges/s 43,299,377
verdict: PASS (NFR-1 p99 < 5ms, NFR-4 p99 < 50ms under stampede; only quota refusals)
```

| | run 1 alone | run 1 under stampede | run 2 alone | run 2 under stampede |
|---|---|---|---|---|
| point read p50 / p99 | 16 µs / 342 µs | 14 µs / 151 µs | 10 µs / 437 µs | 12 µs / 105 µs |
| 2-hop p50 / p99 | 1.07 ms / 15.21 ms | 1.69 ms / **43.8 ms** | 1.06 ms / 14.85 ms | 1.59 ms / **37.8 ms** |
| sampler served / exhausted / failed | | 17,705 / 0 / 0 | | 15,317 / 0 / 0 |
| sampled edges/s (all clients) | | 50.1M | | 43.3M |

**PASS by the verdict, and read the margin.** NFR-1 holds with room:
the point-read p99 under load is 105–151 µs against 5 ms (lower than the
"alone" window's, whose 20 s starts on a store just opened and includes
the first touch of each page). NFR-4's 2-hop p99
goes from 15 ms alone to 44 ms under the stampede in run 1 and to
38 ms in run 2 — **2.5–2.9×, and 6–12 ms under the 50 ms line**. The 2-hop expansion on this graph
touches up to 1000 × 1000 adjacency entries and is CPU, not I/O; the
stampede serves 43–50M edges/s across 16 admitted batches at a time, which
is every core on this laptop busy, and the W1 goroutine gets its share
of them. That is what `docs/m3-exit-gate.md` said of its own leg 3: on
one machine every node is a goroutine set in one process, so a number
here is evidence about goroutine scheduling under CPU saturation, not
about resource isolation. Whether the quota holds W1's p99 when the
stampede is other processes on other cores needs the multi-process run,
and this leg is **not settled** as that claim.

`exhausted 0` is correct and means less than it looks. The quota queues
a request that does not fit rather than refusing it, until the request's
own deadline (30 s here); with 16 batches admitted at a time and 255–295
served a second, a queued request waits about half a second, so nothing
reaches its deadline and the "only quota refusals" clause of the verdict
is satisfied by there being no refusals at all. The quota did its job —
16 in flight, never 164 — and the verdict's third clause did not test
anything. A request queued past its deadline surfaces client-side as
`DEADLINE_EXCEEDED` (grpc ends the stream on the client's timer before the
server's `RESOURCE_EXHAUSTED` arrives) and now counts as `exhausted`; the
pasted runs predate that change, so their `failed 0` must not be read as
covering the deadline case — it never arose.

## Not measured

- **Multi-node p99** (NFR-7's distributed target, p99 < 50 ms across
  nodes with fan-out): single node, single partition, loopback only.
- **A multi-process stampede.** The stampede's clients are goroutines in
  the bench's process, sharing its cores and its Go scheduler with W1.
- **mag240M** or any graph larger than products; the store's run keys
  here are ~1 GB by arithmetic (123.7M × 8 B) and fit in memory with
  room.
- **A DistDGL / PyG comparison** on the same graph and batch shape.
- **Assertion 1 of the selftest** (row equality against a known
  function) is skipped on products by design; the rows are OGB's.
- **Cross-node feature pulls, the delta consumer, DGL/PyG block
  construction and the DCI cache** remain M4-6b/6c.
