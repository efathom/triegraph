# M4-4: the Python sidecar's zero-copy proof

**Date:** 2026-09-16
**Milestone:** M4 (Python sidecar: `sidecar/triegraph`)
**Design:** `2026-09-14-m4-4-python-sidecar`
**Server:** PR #57's sampling service (`internal/sampling`, `internal/features`), measured in `docs/m4-sampling-baseline.md`
**Dataset:** the synthetic scale-1 SNB graph of that baseline, 64-dim float32 Person features

## What this is, and what it is not

The `triegraph` Python package is the trainer-facing client of the
sampling service: `Client.sample(seeds, fanout, groups=...)` yields one
`Hop` per block of the `SampleNeighbors` stream, and every tensor a hop
carries is a view -- the edge columns (`seed`, `src`, `dst`, `etype`,
`frontier`) over the gRPC message's bytes, the feature rows over the
node's mapped group file at the offset the block's `FeatureRef` names.
No feature byte is copied into Python by the client.

This records the proof of that claim, the M4 exit gate's "zero-copy
memory-profile proof": three assertions run by a Go test against a real
node, the same assertions run at scale 1, a memray allocation profile of
the scale-1 run, and what moving a view to the GPU costs. It is a single
node, single partition, loopback; every feature the trainer holds an edge
for is local, so every ref resolves to a span and nothing falls back to
`GetFeatures`.

## The contract (design §5)

The server gathers a group's rows for a hop into a scratch region of the
group file and holds that span until the `SampleNeighbors` stream ends;
the next request over the same group may reuse the region. So:

- A `FeatureView` from `sample()` is valid while that generator is open;
  `sample_all()`'s views are valid until the next `sample()` on the
  client.
- A hop kept longer (a prefetch queue, a replay buffer) is
  `hop.materialize()`d first: every view is cloned out of the mapping and
  `copied` is set.
- `tensor.to(device)` is a copy and is safe on its own; nothing on the
  device aliases the file.
- A second `sample()` while one is open is `ConcurrentSample`: that is
  exactly the case in which a span in use could be overwritten.

Edge tensors have no such limit; they view Python-owned bytes, and each
`Hop` holds the bytes its views alias.

Two things the list above does not say by itself:

- **Every tensor a hop carries is read-only.** The group file is mapped
  `ACCESS_READ`, and the edge columns view `bytes`; torch's read-only
  warning is suppressed in `as_tensor` because the client never writes.
  An in-place op on a feature view -- `tensor.add_(1.0)`, `tensor[0] = 0`
  -- is a SIGBUS that kills the process, not a Python exception. Call
  `hop.materialize()` (or `.clone()` the tensor) before any in-place op.
- **The lifetime contract holds with one trainer per node.**
  `ConcurrentSample` guards one client; the server's gather region is per
  group, not per stream. It releases a stream's spans when the handler
  returns and rewinds to the start as soon as nothing is held -- full or
  not -- and the next gather by any stream then lands on the released bytes --
  so with a second trainer process on the same node, that process's
  `sample()` can overwrite this one's `sample_all()` views, or the last
  hop's view of an open `sample()`, with no error on either side. With
  more than one trainer on a node, `materialize()` every hop used after
  the stream's last block.

## The three assertions

`python -m triegraph.selftest` (design §8) asserts, per round of
`sample(seeds, fanout, groups=[group])`:

1. **correctness** -- every vertex's feature row equals the vector the
   node holds. The Go test wrote `[v, v/2, v/4, ...]` for vertex v, a
   truth the Python side did not make; `--no-check-rows` skips this one
   where the store's rows are not of that form.
2. **no copy** -- no `FeatureView` is `copied`, and every view's
   `data_ptr()` lies inside the mapped group file (`GroupFile.contains`).
3. **no accumulation** -- after 20 warm-up rounds, resident memory does
   not grow over the measured rounds beyond `4 × edge bytes per round +
   2 MiB` (the edge bytes are Python-owned per hop; the slack is the
   allocators' arenas).

The exit status is the verdict; the numbers go to stdout.

### Task 6: the Go-driven test (`internal/server/sidecar_test.go`)

One-voter cluster node, 256 vertices with 4-dim rows and 4 edges each,
`--seeds 64 --rounds 500 --fanout 4,2`, all three assertions:

```
selftest: rounds=500 rss_growth_bytes=0 edge_bytes_per_round=19278 views_checked=40
--- PASS: TestPythonSidecarReadsFeaturesZeroCopy (2.62s)
```

Zero bytes of growth over 500 rounds; 40 views (20 warm-up rounds × 2
hops) checked for pointer containment and row equality.

### Scale 1

A throwaway host (a copy of the test's harness over a copy of the
bench-loaded store: `cluster.Open` on the data directory, sampling
service registered, `Serving.Refresh(1)`) served the scale-1 store, and
the selftest ran against it with the KNOWS edge type (id 1 in that
store's catalog) and the seeds `1..1024`. Those vids are all Persons
(`person_0_0` is the first vertex file the loader reads, and vids are
dense from 1), and every one of the 1024 has KNOWS edges: hop 0 sampled
25,600 edges from 1024 distinct seeds.

```
cd sidecar && uv run --extra test python -m triegraph.selftest --addr $ADDR --features-dir $DIR \
  --seeds 1024 --rounds 200 --fanout 25,10 --dims 64 --group emb --etype 1 --no-check-rows
```

| Run | rounds | rss growth | edge bytes/round | bound (4× + 2 MiB) | views checked | exit |
|---|---|---|---|---|---|---|
| 1 | 200 | 720,896 | 3,294,540 | 15,275,312 | 40 | 0 |
| 2 | 200 | 4,243,456 | 3,294,540 | 15,275,312 | 40 | 0 |
| 3 | 200 | 4,964,352 | 3,294,540 | 15,275,312 | 40 | 0 |

**PASS.** Growth is 0.7-5 MB over 200 rounds against a 15 MB bound, and
it does not scale with the rounds: the same run at 50 rounds showed
-5 MB. A mini-batch here is 122,020 sampled edges (25,600 at hop 0,
96,420 at hop 1: Person has 11k vertices and ~200k KNOWS edges, so the
hop-1 frontier of ~25k vertices does not have 10 neighbours each), and
the hop-1 feature view is the whole Person label, 10,998 rows × 64 ×
4 B = 2.8 MB -- the rows a `[25, 10]` batch touches on this graph, not the
256k the fan-out bound would give on a larger label.

Assertion 1 was skipped by flag, since the scale-1 rows are random
normals, but the same check was made another way: every row of every
view, hop 0 and hop 1, is bit-equal to `person_0_0_features.npy[vid - 1]`,
the file the loader read (`np.array_equal` over 1024 and 10,998 rows).

Before Task 7 the runs showed growth of -16 MB to -135 MB: the client
read `block.edges` twice per hop (once to decode, once to hold), and
protobuf copies a `bytes` field out of the message on every access, so
each hop carried a second 2.6 MB copy of its edge column that the
allocator returned in bulk. `Client._hop` now reads each bytes field
once; the numbers above are with that fix.

## memray

50 measured rounds (plus the 20 warm-up rounds, 70 in all) under
`memray run`, after the fix:

```
uv run --extra test --with memray python -m memray run -o sidecar.bin -m triegraph.selftest \
  --addr $ADDR --features-dir $DIR --seeds 1024 --rounds 50 --fanout 25,10 --dims 64 --group emb --etype 1 --no-check-rows
uv run --with memray memray stats -n 15 sidecar.bin
```

| | |
|---|---|
| Total allocations | 535,054 |
| Total memory allocated | 1.749 GB (1.990 GB before the double-read fix) |
| Peak resident | 154.2 MB |
| Largest single allocation | 35.4 MB (the histogram's top bucket, `<=35.445MB`, holds 2 allocations) |

Top allocation sites by total bytes:

| Site | Total | What it is |
|---|---|---|
| `grpc/_channel.py:1725 channel_spin` | 489 MB | the wire bytes of 140 blocks, read by grpc's core |
| `<stack trace unavailable>` | 248 MB | native (torch/grpc) allocations memray cannot attribute |
| `grpc/_common.py:87 _transform` | 246 MB | protobuf deserialisation of those blocks |
| `triegraph/client.py:206 _hop` | 237 MB | `block.edges`: the one copy of each hop's edge column out of the message (70 × 3.3 MB) |
| `importlib get_data` + `_compile_bytecode` | 224 MB | importing torch |
| `dataclasses add_fns_to_class` | 55 MB | torch's import |
| `triegraph/client.py:167 _features` | 52 MB | the `covered` set of a ref's vids (12k Python ints per hop) |
| `triegraph/arenas.py:80 GroupFile.__init__` | 14 MB | the group file's mapping, once |
| `triegraph/client.py:166 _features` | 7 MB | a ref's vids column (96 KB per hop) |

No site allocates `rows × dims × 4` per batch: 70 rounds of a 2.8 MB
hop-1 copy would be 197 MB at a `_features` line, and the largest
`_features` site is the vid set. The feature bytes the trainer sees are
the mapping, mapped once. The per-batch allocation is the transport's --
the message read and its deserialisation, then the one `bytes` the edge
views alias -- about three copies of the 3.3 MB edge column per
mini-batch, all Python-owned and freed with the hop. Peak resident is
torch's import plus that.

## Moving a view to the GPU

torch 2.14, MPS, the hop-1 view of a scale-1 batch (10,998 × 64 float32,
2.8 MB), 20 repeats with `torch.mps.synchronize()` after each:

| Transfer | median | min | max |
|---|---|---|---|
| `view.to("mps")` (the mapped rows) | 0.57 ms | 0.54 | 0.65 |
| `view.clone().to("mps")` (a heap copy first) | 0.40 ms | 0.25 | 0.58 |
| `view.clone()` alone (CPU) | 0.04 ms | 0.03 | 0.05 |
| `view[dst_index].to("mps")` (one row per hop-1 edge: 96,420 × 64, 24.7 MB) | 1.49 ms | 1.35 | 2.50 |
| `view.to("mps")[dst_index_mps]` (gather on the device) | 1.65 ms | 1.55 | 5.20 |
| a 250k × 64 heap tensor `.to("mps")` (64 MB, for scale) | 1.89 ms | 1.83 | 2.17 |

`.to("mps")` copies -- the device tensor does not alias the file -- and
from the mapping it costs about 0.2 ms more than from the heap for this
size, a page-cache read rather than a heap read. Either is small next to
the batch (below).

## What a batch costs end to end

200 rounds of `sample(1..1024, [25, 10], etypes=[KNOWS])` from Python
over loopback, after warm-up, wall time per round in the client:

| Configuration | edges/round | sampled edges/s | p50 | p95 | p99 |
|---|---|---|---|---|---|
| `groups=[]` (edges only) | 121,677 | 14.75M | 8.2 ms | 8.6 ms | 11.8 ms |
| `groups=["emb"]` (edges + feature views) | 121,675 | 6.62M | 18.4 ms | 19.2 ms | 19.7 ms |

The edges-only row matches the Go bench's loopback number (14.4M, p50
7.3 ms), so the Python client's decode adds under a millisecond: its own
CPU per round is ~2.5 ms under cProfile, most of it the `covered` set
above, and the rest of the round is spent waiting on the server.

Asking for features doubles the batch, and that cost is the server's, not
the sidecar's. A CPU profile of the host during the `groups=["emb"]`
rounds: 12 ms of server CPU per round, of which `nextFrontier` is 7.2 ms
-- the dedup-sort of the last hop's 96k dsts plus a binary search per
edge, which the baseline skips when no features are asked for because
"dedup-sorting a quarter of a million edges is a third of a mini-batch",
and which runs here because the last hop's leaves need refs -- and 1.8 ms
is zero-filling the fresh `EncodeEdges` output buffer per hop. The
gather itself (`Group.Gather`, 12k rows of 256 B, a map lookup and a
`copy` each) does not appear in the top of the profile. Pooling the
encode buffer and replacing the last-hop sort with something cheaper
(the refs need the distinct leaves, not the seed attribution) are the
two changes that would bring the with-features batch toward the
edges-only one; they are in `internal/sampling`, PR #57's code, and are
not made here.

## Not covered

- **Remote partitions' features.** The coordinator gathers spans only for
  the partitions it hosts; a frontier vertex on another node has no ref,
  and the client's `GetFeatures` for it answers `UNIMPLEMENTED`
  (`FeaturesUnavailable`). Cross-node feature pulls are M4-6.
- **The delta consumer** (`SubscribeDeltas` client-side, and the resync
  protocol): M4-6.
- **DGL/PyG block construction** and the DCI dual cache: M4-6. The
  sidecar hands out edge columns and feature views; what a trainer builds
  from them is its own.
- **The multi-partition fallback path** (a group whose refs do not all
  resolve to spans is one copied tensor: refs in order, then
  `GetFeatures` rows) is covered by the unit tests against the fake
  server, not measured here.
- **Concurrent trainers over one group.** The gather region is sized for
  one stream's spans and then some; enough streams in flight over one
  group get `RESOURCE_EXHAUSTED` (`QuotaExceeded`) to retry. One client
  at a time is what was measured.
