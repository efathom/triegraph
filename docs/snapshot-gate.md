# Streaming snapshot gate: a 4 GiB partition moved by one streamed copy

Recorded 2026-12-16 on an Apple M3 Pro laptop (11 cores, 18 GiB RAM, 494 GB SSD, about 315 GiB free), macOS 26.7.3, Go 1.26.5. Branch `streaming-snapshots` @ `35f5fff`.
The design is in `internal_docs/superpowers/specs/2026-12-12-chunked-snapshots-design.md`.

**Claimed:**
- A partition of 4 GiB moves onto a new store through one streamed copy at the production chunk and batch sizes (1 MiB on the wire, 4 MiB batches in the file), and every replica ends with the same bytes.
- The copy's own memory is bounded. Badger's block caches and memtables stayed within their configured sizes. The process's physical footprint during the move rose by about the same amount at 1 GiB and at 4 GiB.

**Not met in the recorded run:** the live-heap half of the size-independence check. The rise above idle was 112 MiB at 1 GiB and 402 MiB at 4 GiB, and the check allows 256 MiB between them. The peaks were 832 MiB and 768 MiB, so the heap during the move was no larger at 4 GiB. The two moves started from different idle levels (720 MiB and 365 MiB); see "Open question" below.

## The bound

The spec says: *memory stays bounded on both sides and does not grow with partition size.*

The gate tests that directly. It moves a 1 GiB partition and a 4 GiB one, each on a fresh cluster. The 4 GiB move's peak above idle may exceed the 1 GiB move's by at most 256 MiB, for two measures:
- the process's physical footprint;
- the Go heap's live bytes (`/gc/heap/live:bytes`).

The heap in use (`HeapInuse`) is logged but not judged, because it includes garbage the collector has not yet freed. Badger's own caches are checked separately against their configured sizes:
- each block cache is at most `BlockCacheSize`;
- the memtables of all stores are at most (`NumMemtables`+1) memtable arenas per store.

Each move starts from a steady state:
- the fill has been applied on every voter;
- the sender's block cache has been warmed by one full read of the partition;
- no Badger store has a compaction due for 10 s;
- the fill's garbage has been collected and returned to the OS.

Idle is then the mean of 10 one-second readings.

All nodes run in one process (the test/cluster harness), so every figure covers the whole process: sender, receiver and the other two nodes together.

## How it was run

```
SNAPSHOT_GATE_GIB=4 GOMAXPROCS=4 nohup caffeinate -dims go test -tags gate -v \
    -run TestSnapshotGate -timeout 3h ./test/cluster/ > gate.log 2>&1
```

- **Cluster:** 3 managed voters and a spare store (`WithSpareNode`). Partition 1 is moved from a follower onto the spare with `MOVE_REPLICA`.
- **Data:** random, incompressible 900-byte values, 512 rows to a raft entry, 4 writers. The values are below Badger's 1 KiB value-log threshold, so they live in the LSM tree, where `kv.PartitionSize` counts them.
- **Store sizes, per node, smaller than production on purpose:**
  - These are small fixed caches. They make memory that grows with the data stand out instead of hiding behind caches filling.
  - They also keep the 4-node process within a laptop's means: the test stops itself if its footprint passes 4 GiB.

| Store | Block cache | Memtable | Memtables before a stall | Compactors |
|---|---|---|---|---|
| data (`kv.Options`) | 64 MiB | 16 MiB (arena 20.8 MiB) | 2 | 2 |
| raft log (`raftdb.Sizes`) | 64 MiB | 16 MiB | 2 | Badger default |

Production keeps a 1 GiB data block cache and Badger's defaults (64 MiB memtables, 5 of them).

- **Measures:**
  - **Footprint:** `proc_pid_rusage` `ri_phys_footprint`, sampled every second.
  - **Go heap:** `runtime/metrics` and `runtime.ReadMemStats`.
  - **Memtables:** the runtime heap profile, by `skl.newArena`.
  - **Block caches:** Badger's cache metrics.
  - **Copy files:** each node's `snapshots/` directory.
  - **Timings:** from the nodes' log lines.
- `ps` RSS is logged for comparison but not used. On macOS it leaves out compressed pages, so a process under memory pressure looks as if it is shrinking while it grows. It also counts Badger's memory-mapped table files, which are clean file cache.

## Results

| | 1 GiB | 4 GiB |
|---|---|---|
| fill (`kv.PartitionSize`) | 1098 MiB | 4394 MiB, written in 5m14s |
| copy | 1,154,739,334 bytes | 4,619,535,886 bytes |
| build | 2.35 s | 9.55 s |
| transfer | 1.01 s | 3.69 s |
| install | 28.4 s (24.2 s waiting for compaction), 276 batches | 2m46s (2m25s waiting for compaction), 1102 batches |
| operator to caught up | 32 s | 2m59s |
| footprint: idle / peak / **delta** | 794 / 1949 / **1155 MiB** | 699 / 1710 / **1011 MiB** |
| live heap: idle / peak / **delta** | 720 / 832 / **112 MiB** | 366 / 768 / **402 MiB** |
| heap in use: idle / peak / delta (not judged) | 736 / 1523 / 787 MiB | 400 / 1352 / 952 MiB |
| block cache, largest store | 64.0 of 64.0 MiB | 64.0 of 64.0 MiB |
| memtables, all 8 stores | 187 of at most 499 MiB | 208 of at most 499 MiB |
| receiver's level 0 (stall at 15) | 6 tables | 6 tables |
| `snapshots/` peak: sender / receiver | 1101 / 1101 MiB | 4406 / 4406 MiB; the other nodes 0 |
| replicas converged, voters as moved | yes, 3,579,143 rows | yes, 14,316,560 rows |

`go test -tags gate`: FAIL in 696.6 s. Both subtests passed. The size comparison failed on the live heap only: 402 MiB against 112 + 256.

## What the gate found

**The install outran compaction, so its memory grew with the partition** (fixed in `697269c`).
- **Before the fix** (production store sizes, measured with a forced collection before each reading):
  - **Live heap:** rose about 1.6 GiB installing a 1 GiB copy and 3.5–4.5 GiB installing a 4 GiB one.
  - **At 4 GiB:** the receiver's level 0 sat at Badger's stall count of 15 tables for the whole install, with memtables (1.2 GiB) and flush and compaction table builders (1.3 GiB) queued behind it.
  - **Where the memory was:** heap profiles at the peak put 97% of it in Badger. The copy code held one batch at a time.
- **The fix:**
  - `kv.Store.PaceWrites` holds the install before each batch while level 0 holds as many tables as starts a compaction (5).
  - Level 0 now peaks at 5 or 6 tables at either size, and the memtables stay flat.
  - The install is slower, because it goes at compaction's pace: most of its time is spent waiting for compaction (the table above).

**The first measurements were misleading.** Each of these was fixed in the gate before the recorded run:
- **Cold block cache:** the sender's cache filled to its configured size during the build. A busy node has a full cache, so the gate now warms it before idle.
- **Leftover garbage:** the fill left gigabytes of garbage on the heap. The gate now collects it before idle.
- **`ps` RSS:** with production cache sizes and the process past physical memory, RSS read 2.4 GiB above idle while vmmap showed 6.2 GiB compressed.

## Open question: the idle level

The live-heap check compares rises above idle, and the two idle levels differed by 355 MiB on the same configuration: 720 MiB before the 1 GiB move and 366 MiB before the 4 GiB one.
- The peaks during the moves were 832 MiB and 768 MiB. So the heap the move ran in was no larger at 4 GiB, but the 4 GiB rise is measured from a lower floor.
- A 1 GiB run earlier in the day, with the same sizes, idled at 485 MiB and rose 131 MiB.
- A likely source of the variation is what Badger keeps in its allocator pools between flushes, which depends on recent write activity, not on the partition. This is not yet shown.

Two ways to settle it:
- judge the peak live heap of the two moves, or the rise above an idle taken right after a forced collection with Badger's write pools drained;
- repeat the run to see the spread.

Either needs another 4 GiB run (about 12 minutes).

## Known limits

- One process holds all four nodes, so these figures are not per node.
- The store sizes are the gate's, not production's. With production sizes, the block cache filling to 1 GiB on the sender is expected and bounded.
- `kv.PartitionSize` counts only LSM tables. A partition of large values (stored in the value log) reads as small, which is why the gate uses 900-byte values.
