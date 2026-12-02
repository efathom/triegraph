# M4-6c gate: PyG batches and the feature cache, on ogbn-products

Recorded 2026-11-30 on one Apple Silicon laptop (macOS, MPS), against
`triegraph-bench train-host` serving ogbn-products. Design:
`internal_docs/superpowers/specs/2026-11-30-m4-6c-pyg-batches-and-feature-cache-design.md`.

**What is claimed: correctness only.** The trainer-side pieces —
`triegraph.pyg` (NeighborLoader-shaped batches from `sample()`),
`triegraph.cache` (a statically admitted feature cache kept coherent by the
delta stream) — give the same answers as the path without them. Nothing
here measures or claims speed. DCI's speedup comes from avoiding
host-to-device copies over PCIe, which this unified-memory machine does not
have.

## How it was run

```
triegraph-bench ogb fetch --out OGB
triegraph-bench ogb load --input OGB --data DB --workers 4 --managed   # 17 m 27 s
triegraph-bench train-host --data DB --listen 127.0.0.1:47100          # no churn
python -m triegraph.gate6c --addr 127.0.0.1:47100 --labels OGB/raw/node-label.csv.gz \
    --check batches,transparency --device cpu --steps 50
python -m triegraph.gate6c ... --check accuracy --device mps --epochs 1 --min-accuracy 0.80
python -m triegraph.gate6c ... --emit-hot hot.txt                      # the cache's 200,000 admitted vids
triegraph-bench train-host --data DB --listen 127.0.0.1:47100 \
    --churn-rate 50 --churn-vids hot.txt --churn-log churn.log         # fresh churn seed per run
python -m triegraph.gate6c ... --check coherence --hot hot.txt --churn-log churn.log --device cpu --steps 60
```

Defaults: fanout `[15, 10]`, batch 1024 seeds, cache capacity 200,000 rows
of the 100-dim `emb` group, admission from 200 batches of the training
seeds; a fixed-seed random 80/10/10 split of the labelled nodes (the
official split files are not extracted by `bench ogb fetch`).

## Results

| Check | Verdict | Detail |
|---|---|---|
| batches | **PASS** | 20 batches: the PyG batch's edge set equals the raw hops', and every row equals a fresh `GetFeatures` read (16 s) |
| transparency | **PASS** | 50 training steps (GraphSAGE, Adam) on CPU through the cache vs without it: identical losses (max \|Δloss\| 0) and identical parameters; hit rate 0.323 (144 s) |
| coherence | **PASS** | 50 row replacements/s on the hot set during training: 1,907,610 hot-set rows served over 60 batches, 1,820,933 of them cache hits, 0 stale; 1 resync, which emptied the cache; 11,204 evictions of cached rows by live writes (151 s) |
| accuracy | **PASS** | GraphSAGE (2 layers, hidden 256), 1 epoch on MPS: validation accuracy 0.8574 (620 s); floor then set at 0.80 and confirmed by a second run at 0.8489 (599 s). MPS training is not bit-reproducible, hence the spread |

Coherence, precisely: every hot-set row the trainer was served equals the
latest logged write at or before the position it was served at — the
sample's snapshot for a miss, the cache's watermark for a hit — or the
loaded row when there is none. The check fails without cache hits, without
live writes evicting cached rows, or if the phase-1 resync does not empty
the cache, so it cannot pass on fresh reads alone. Phase 1 forces a resync (a subscription
older than the host's rings) and the cache empties; phase 2 re-admits with
the follower stopped and follows from the new snapshot.

## What the gate found and fixed

- **A products partition could not be served over RPC.** Every RPC is
  capped at 30 s (`rpc.MaxDeadline`), and building a products snapshot
  takes about 1.5 min, so `RefreshSnapshot` — and the first sample — were
  cancelled mid-build on every try. Builds now outlive the call that starts
  them (`internal/server/serving.go`, `detached`); a caller that gives up
  only stops waiting. Earlier M4 gates refreshed in-process and never met it.
- **The coherence check first passed vacuously.** A small ring's resync
  emptied the cache and every checked row was a fresh read. The check now
  requires hits.
- **Churn with a repeated seed looked like stale reads.** The store
  persists across host runs; seed 1 rewrote identical rows, which the check
  then matched to later writes. The host's churn seed is now fresh per run.

## Not covered

- Speed, and hit-rate targets.
- A resync from ring overflow on products (forced by subscription age
  instead: with a ~1.5 min refresh, a ring small enough to overflow in
  phase 1 overflowed again in phase 2). The cache's handling of range and
  floorless resyncs is unit-tested.
- MPS bit-identity: transparency runs on CPU; on MPS the check compares
  within `--atol` (default 1e-5).
- Multiple partitions or nodes: one partition on one node.
