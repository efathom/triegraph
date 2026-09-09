# NFR-1 / NFR-4 baseline on a synthetic SNB dataset

**Date:** 2026-09-08
**Milestone:** M1-6 (LDBC SNB loader + driver), SF10 chain link 2/3
**Generator:** `internal/snbgen`, driven by `triegraph-bench gen`

## What this is, and what it is not

This records the first measurement of NFR-1 and NFR-4 against a graph of
realistic size. **It is not the LDBC SF10 gate.** The dataset is
synthetic: `internal/snbgen` reproduces the shape the storage engine sees
— file set, label cardinalities, degree skew, temporal ordering, byte
volume — and nothing about why. LDBC's own generator simulates a social
network, with correlated attributes and a friendship graph grown from
clustered interests; this one draws every attribute from a hash of
`(kind, id, seed)`.

What that means for these numbers:

- **They are real measurements of this engine**, on a graph with the right
  vertex and edge counts and a heavy-tailed degree distribution.
- **They are not comparable to published LDBC results**, and they do not
  close the M1 exit gate, which asks for LDBC SNB Interactive SF10.
- The scale factor is a linear multiplier on this generator's SF1 base
  table, which approximates published SF1 cardinalities. LDBC's own person
  count scales sublinearly, so "scale 10" here is not LDBC's SF10.

Every dataset is reproducible from two integers — a scale and a seed.

## Hardware

Apple Silicon laptop, 11 cores, 18 GiB RAM, APFS on internal NVMe.
Single process, single partition (`PID: 1`), no cluster. Badger with
`internal/kv`'s defaults: 64 MiB memtable, 1 GiB block cache, 4
compactors, `SyncWrites` off.

The NFR table in the system design specification targets a 30-node
storage tier on NVMe and 25 GbE. These are single-node numbers and are
that much easier; they are a floor, not a substitute.

## Commands

```
triegraph-bench gen   --out <csv-dir> --scale <N> --seed 42
triegraph-bench load  --data <db-dir> --input <csv-dir>
triegraph-bench nfr   --data <db-dir> --samples 1000 [--label L] [--type T]
```

## Dataset

| | scale 1 | scale 10 |
|---|---|---|
| Vertices | 3,126,566 | 31,035,566 |
| Edges | 15,824,003 | 158,074,566 |
| CSV on disk | 588 MiB | 6,146 MiB |
| Generation | 0.90 s | 9.23 s |
| Badger directory after load | 923 MiB | 9.2 GiB |

Generation is ~3.5M vertices/s and ~650 MiB/s of CSV, across 31 files
written concurrently.

## Load

| | scale 1 | scale 10 |
|---|---|---|
| Wall time | 2 m 30 s | 29 m 41 s |
| Vertices/s | 20,850 | 17,400 |
| Edges/s | 105,500 | 88,700 |
| CSV MiB/s | 3.9 | 3.5 |
| Snapshot build | 17.4 s for 15,820,092 edges | 21 m 59 s for 158,068,769 edges |

Throughput degrades by about 16% from scale 1 to scale 10, which is
better than linear in the graph size and is consistent with the cost being
per-row rather than per-graph.

The load is the slow half by two orders of magnitude, and it is not I/O
bound at 3.9 MiB/s. Every row goes through `server.Node.Write`, which
serialises writes per partition to keep read-then-write closures sound
(see the M2-5 notes in `internal_docs/IMPLEMENTATION-STATUS.md`), and
every property is an individual `Set`. A bulk ingest path that bypasses
the latch is not in scope here, but this is the number that says one is
worth building.

## NFR-1 — point vertex/property read

Target: p50 < 1 ms, p99 < 5 ms. Measured over 1000 seed vertices sampled
at even stride across the label index (not the first 1000, which are the
lowest vids and, in a skewed graph, the hubs). One measurement reads
*every* property of the vertex, not one column.

### scale 1

| Label | Properties | p50 | p99 | Verdict |
|---|---|---|---|---|
| Person | 7 | 23 µs | 35 µs | PASS |
| Post | 7 | 23 µs | 98 µs | PASS |
| Comment | 5 | 17 µs | 25 µs | PASS |

### scale 10

| Label | Properties | p50 | p99 | Verdict |
|---|---|---|---|---|
| Person | 7 | 21 µs | 202 µs | PASS |

Ten times the graph moves the p50 by nothing and the p99 from 35 µs to
202 µs — still a factor of 25 inside the target. The p50 not moving is the
expected shape for an LSM point read: the extra data adds levels, not
work per lookup, and the p99 is where the extra levels show up.

Post's p99 is four times its p50 because Post bodies are full size: the
generator draws lengths from an exponential with mean 120 capped at 2000,
so the tail of the latency distribution is the tail of the value-size
distribution.

## NFR-4 — 2-hop bounded expansion, fan-out ≤ 1k

Target: p99 < 50 ms.

### scale 1

| Edge type | Seeds | p50 | p99 | Reached / seed | Verdict |
|---|---|---|---|---|---|
| KNOWS from :Person | 1000 | 435 µs | 2.04 ms | 1398.7 | PASS |

### scale 10

| Edge type | Seeds | p50 | p99 | Reached / seed | Verdict |
|---|---|---|---|---|---|
| KNOWS from :Person | 1000 | 527 µs | 2.20 ms | 1671.2 | PASS |

The measurement is bounded by the fan-out cap, not by the graph, which is
the point of the NFR: ten times the vertices costs 21% more because each
seed reaches 19% more vertices, not because the graph got bigger.

Only a homogeneous edge type gives a real two-hop measurement. `HAS_TAG`
from `:Post` reaches Tags on the first hop and nothing on the second,
because Tags have no outgoing `HAS_TAG` — those runs measure one hop and
are not recorded as NFR-4.

## Why `nfr` is a separate subcommand from `query`

`triegraph-bench query` runs IC-*shaped* queries, and they are unseeded:
`MATCH (p:Person)-[:KNOWS]->(f:Person)<-[:HAS_CREATOR]-(m:Post)` joins
every person against every friend's messages. Its cost is the size of that
output, which grows without bound with the dataset — 7 s on a 87k-vertex
graph, and roughly linearly in the scale factor from there.

NFR-4 is explicitly a *bounded* expansion from a seed vertex, which is the
shape an interactive read actually has. Measuring it through an unseeded
scan would report a number with nothing to do with the target. The real
LDBC Interactive complex reads are all seeded on a `$personId`; the
harness cannot express that yet, because `id()` is not implemented in the
planner and no property carries a unique key. That gap is why `query`'s
shapes are unseeded, and it is the next thing to fix if these queries are
to be run at scale.

## Memory: what the scale-10 run cost, and what it exposed

The first scale-10 attempt was **killed by the OS for memory pressure** —
after the load had finished, during the snapshot rebuild. Three structures
grow with the graph on that path; two were defects and are fixed, and the
third is inherent to the current design and is the real number.

**Fixed — the rebuild's distinct-vertex counters.** `RebuildSnapshot`
counts distinct sources and distinct destinations per edge type in order
to write two statistics the cost model reads. It held those as
`map[uint64]struct{}`, roughly fifty bytes a member, tens of millions of
members, several edge types, for the length of the scan. They are now
chunked bitmaps (`internal/server/vidset.go`): one bit per id where ids
are dense, one 8 KiB chunk per occupied block where they are sparse, so
neither regime degenerates. The counts are unchanged.

Scanning the in-adjacency index instead — which would make both counts
streaming and need no set at all — was considered and rejected:
`internal/ingest` writes only the half of a crossing edge that the local
partition owns, so the in-index is not a complete mirror of the out-index
and the statistic would quietly start counting something else.

**Fixed — the dirty set during a bulk load.** `Node.dirty` records every
vertex written since the snapshot, so that a Tier-1 read knows to fall
through to Badger. It is only ever consulted when a snapshot exists, so a
bulk load into a fresh node was recording an entry per vertex it touched
for no reader at all. Writes are no longer tracked when no snapshot is
published *and* no rebuild is in flight — the second half matters, because
a write landing between a rebuild clearing the set and publishing its Ring
may be missing from that Ring and must re-mark itself.

**Not fixed — `index.RingBuilder`.** With both of the above fixed, the
rebuild ran to completion, and the numbers say where the memory actually
goes:

| | |
|---|---|
| Resident during the KV scan | 4.2 – 5.8 GiB |
| Go `HeapAlloc` after `Build` | 18,801 MiB |
| Go `Sys` after `Build` | 22,033 MiB |
| Maximum resident set (`time -l`) | 6.76 GiB |
| Swaps | 0 |
| Heap bytes per edge | ~119 |

`RingBuilder` accumulates the whole snapshot on the Go heap before packing
it into the arena: two `map[uint64][]uint64`, one entry per run, each
slice grown by `append`. That is a map entry and a slice header per run
plus doubling slack per run, and the arena is allocated while all of it is
still live. The Ring's *final* form is about 16 bytes an edge; the builder
allocates seven times that.

**Read the two memory figures carefully — they differ by 12 GiB and both
are correct.** The process allocated 18.8 GiB of live heap objects while
never exceeding 6.76 GiB resident, and `time -l` reports zero swaps: this
is macOS memory compression, and the contents compress well because they
are `[]uint64` of small vertex ids, mostly zero bytes. On a platform
without compression the allocation figure is the one that must fit, in RAM
or in swap.

That is the binding constraint on snapshot size today, and it is a
build-time cost rather than a serving one — the Ring itself is fine. It
is also what killed the *first* scale-10 attempt, before the two fixes
above: those added several more gigabytes on top of this, and the total
did not fit even with compression.

The out-direction does not need the buffer at all: the KV scan visits
adjacency-out keys in `(src, etype, dst)` order, so out-runs arrive
contiguous and could stream straight into the arena. Only the in-direction
genuinely needs to accumulate, and that could be a flat array sorted once
rather than tens of millions of individually grown slices. That is a
redesign of a core index structure rather than a fix, so it is written
down here rather than done in passing.

## What these numbers do not cover

- **The LDBC gate.** Interactive SF10 correctness against reference output
  remains unmet; so does everything requiring LDBC's own distributions.
- **NFR-2/3/8** (write and ingest latency) and **NFR-6** (SSPPR) are not
  measured here.
- **Distribution.** One partition, one process. The cluster-wide label
  scan still materialises every partition's share on the coordinator.
- **Attribute correlation.** Nothing in this dataset correlates a person's
  location with their friends', or their interests with their forums, so a
  query whose selectivity depends on such a correlation would be measured
  wrong.
