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
every property is an individual `Set`.

**Revisited (bulk-ingest).** Profiled, the loader's own work was 26 s of
the 148 s: the rest was the one goroutine parsing a batch, handing it to
Badger's writer, and waiting -- nothing parsed batch k+1 while batch k
committed. The edge phase now parses on one goroutine and commits on
four, with the per-edge-type counters deferred and applied once (inline,
every batch bumps the same key and every commit conflicts). Scale 1 is
**1 m 31 s**: vertices 33 s, edges 58 s, output byte-identical to the
serial load.

What did not help, and why, so it is not tried again:

- *Pipelining vertices the same way* (vids reserved ahead in file order,
  workers committing) measured 37 s against 33 s serial. The phase is
  bound by Badger's single writer goroutine, not by the loader: vertex
  rows carry the values, and putting ~1.3 GB of them through the
  memtable and its mmap'd WAL is ~40 s of that goroutine's time however
  it is fed. Edge rows carry no values, which is why overlap paid there.
- *More edge workers.* 8 is the same as 4; 2 is 86 s. Four saturates the
  writer.
- *A read-write transaction with tens of thousands of reads is expensive
  to commit under concurrency*: Badger checks every recorded read against
  every transaction committed since it began, under one lock. In the
  pipelined-vertex experiment that check alone was 39 s.

The remaining cost is Badger's write path. Going under it means the
StreamWriter (sorted SSTables, no memtable, no WAL), which needs the
whole keyspace sorted up front and cannot run beside ordinary writes --
a different loader, not a faster one.

## NFR-1 — point vertex/property read

Target: p50 < 1 ms, p99 < 5 ms. Measured over 1000 seed vertices sampled
at even stride across the label index (not the first 1000, which are the
lowest vids and, in a skewed graph, the hubs). One measurement reads
*every* property of the vertex, not one column.

### scale 1

| Label | Properties | p50 | p99 | Verdict |
|---|---|---|---|---|
| Person | 7 | 20 µs | 29 µs | PASS |
| Post | 7 | 20 µs | 28 µs | PASS |
| Comment | 5 | 17 µs | 25 µs | PASS |

### scale 10

| Label | Properties | p50 | p99 | Verdict |
|---|---|---|---|---|
| Person | 7 | 89–317 µs | 1.49–2.27 ms | PASS |

Read cold (no snapshot in memory), ten times the graph moves the p50 by
nothing and the p99 from 35 µs to 213 µs — the expected shape for an LSM
point read: the extra data adds levels, not work per lookup, and the p99
is where the extra levels show up. The warm figure in the table is worse
for a different reason; see "These are warm numbers" below.

The scale-1 rows are from 2026-11-27, each the second run on a warm OS
page cache. The first run of a label after the SF10 store had been read
was 6–9× slower at p50 (Post 132 µs, Comment 160 µs) — the store's files
had been evicted, and that is what a cold page cache costs, not the
engine. The 2026-09-08 run had put Post's p99 at 98 µs, four times its
p50, and attributed it to full-size Post bodies; that tail did not
reproduce here (28 µs).

## NFR-4 — 2-hop bounded expansion, fan-out ≤ 1k

Target: p99 < 50 ms.

### scale 1

| Edge type | Seeds | p50 | p99 | Reached / seed | Verdict |
|---|---|---|---|---|---|
| KNOWS from :Person | 1000 | 46 µs | 196 µs | 1398.7 | PASS |

### scale 10

| Edge type | Seeds | p50 | p99 | Reached / seed | Verdict |
|---|---|---|---|---|---|
| KNOWS from :Person | 1000 | 95–370 µs | 2.33–3.36 ms | 1671.2 | PASS |

The measurement is bounded by the fan-out cap, not by the graph, which is
the point of the NFR: each seed reaches 19% more vertices at ten times the
vertices. The p99 at scale 10 is memory, as for NFR-1 below.

### These are warm numbers, and at scale 10 the snapshot is not free

Every figure above is taken with the Tier-1 snapshot rebuilt on open. The
earlier set was not — see the note under the query workload — and the
expansion additionally read raw adjacency cursors rather than the tiered
path a query takes, which is the path NFR-4 is a claim about.

Re-measured 2026-11-27 on the same machine, 1000 seeds, both builds back
to back on one store each; "warm" also waits for the walk-table build to
finish before timing (45 s at SF1, 9 m 8 s at SF10), so no round shares
the cores with it.

| | cold | warm |
|---|---|---|
| NFR-1 p50 / p99 @ SF1 | 19 µs / 52 µs | 20 µs / 29 µs |
| NFR-4 p50 / p99 @ SF1 | 389 µs / 2.96 ms | **46 µs / 196 µs** |
| NFR-1 p50 / p99 @ SF10 | 24 µs / 213 µs | **317 µs / 1.49 ms**; 89 µs / 2.27 ms |
| NFR-4 p50 / p99 @ SF10 | 1.36 ms / 17.35 ms | **95 µs / 3.36 ms**; 370 µs / 2.33 ms |

The two warm SF10 figures are two runs of the same build on the same
store (walk-table waits 9 m 8 s and 8 m 27 s). They disagree by up to 4×
at p50, which is what a memory-bound machine looks like; one run is not
a number at this scale.

The vertices reached are identical in every case — 1,398,654 at SF1 and
1,671,173 at SF10 — so the tiered path returns the same neighbours, not
merely faster ones.

An earlier warm set (2026-09-10: NFR-4 324 µs / 1.14 ms at SF1, 455 µs /
2.95 ms at SF10) was taken through the FORA sampler's old pin eviction,
which scanned every pinned run on each open past a 1024 cap. Eviction is
now O(1) and the default cap 65,536 (`internal/server/sampler.go`), which
is most of the difference.

**NFR-1 got worse at scale 10, and it does not read the snapshot at all.**
A point property read goes straight to Badger; the Ring holds only
adjacency. What changed is memory: a snapshot of 158M edges plus its walk
tables is a multi-gigabyte arena competing with Badger's block cache on
an 18 GiB machine, so point reads fault to disk more often. The p50 moved
24 µs → 89–317 µs and the p99 213 µs → 1.5–2.3 ms, and NFR-4's p99 is
held up by the same pressure even as its p50 fell four- to fourteen-fold.

That is the trade the Ring makes at this size, and it is worth stating
plainly: **adjacency-heavy work gets much faster, point reads get slower,
and the crossover depends on how much memory the machine has.** Both
NFRs still pass — NFR-1's p99 by a factor of two — so it does not
change a verdict here, but on a machine with less headroom, or a
snapshot larger relative to it, it would be the first thing to measure.

Only a homogeneous edge type gives a real two-hop measurement. `HAS_TAG`
from `:Post` reaches Tags on the first hop and nothing on the second,
because Tags have no outgoing `HAS_TAG` — those runs measure one hop and
are not recorded as NFR-4.

## The Interactive query workload

`triegraph-bench query` runs LDBC IC-*shaped* queries. Every LDBC
Interactive complex read seeds on one person (`person.id = $personId`),
and the numbers below are with that seed: each repeat draws a different
person from a parameter set sampled at even stride across the label
index, the way the LDBC driver works. Repeating one vertex would measure
that vertex, and in a power-law graph the answer depends enormously on
which one.

### scale 1, p50 / p95 / p99 over 20 repeats

| Query | p50 | p95 | p99 |
|---|---|---|---|
| IC2 friends' recent messages | 42.7 ms | 190 ms | 2.424 s |
| IC3 friends in a country | 258 µs | 414 µs | 1.92 ms |
| IC7 who liked my posts | 1.34 ms | 3.61 ms | 135 ms |
| IC8 replies to my posts | 2.73 ms | 9.90 ms | 941 ms |
| IC11 friends working at companies | 426 µs | 1.00 ms | 29.3 ms |
| *global* tag counts on posts | 4.85 s | 4.87 s | 4.97 s |
| *global* triangle count (WCOJ) | 1.32 s | 1.33 s | 1.33 s |

### These replace a set of cold-path numbers

**The Tier-1 Ring is arena-resident and does not survive the process that
built it.** `triegraph-bench load` builds one and exits; every other
subcommand reopened the directory and read raw Badger with no snapshot at
all. `load`'s own comment claimed it built the snapshot "so `query`
measures the tiered read path rather than a cold Badger-only one", which
the process boundary defeated and nothing checked. Every subcommand that
reads now rebuilds it on open — 9.8 s for this dataset's 15.8M edges — and
reports the cost.

What that changes depends entirely on the query:

| | cold | warm |
|---|---|---|
| IC2 p50 | 44.1 ms | 42.7 ms |
| IC7 p50 | 1.34 ms | 1.34 ms |
| IC11 p50 | 642 µs | 426 µs |
| *global* triangle p50 | 36.7 s | **1.32 s** |

The seeded Interactive queries barely move. They are seeded — they touch
one person's neighbourhood — so the per-cursor cost of the cold path is
amortised over very little work, and the differences here are within the
run-to-run noise their p99s already show.

The triangle count is **28× faster**, and that is the result worth
reading: it intersects adjacency repeatedly, which is precisely the
access pattern an arena-resident snapshot exists to serve. NFR-5 is that
query's shape.

The two marked *global* are not Interactive reads and are labelled so
they are not mistaken for them: no LDBC complex read scans a whole label.
The triangle count is NFR-5's shape and is meant to be global.

### What each step was worth

Three changes landed between the first seeded run and the table above,
and each was measured before the next was written.

| | unseeded | seeded | + anchor rule | + ext-id seek |
|---|---|---|---|---|
| IC3 @ SF1 | — | 4.234 s | 13.4 ms | **481 µs** |
| IC7 @ SF1 | — | 24.8 ms | 24.8 ms | **1.34 ms** |
| IC11 @ SF1 | — | 24.1 ms | 24.1 ms | **642 µs** |
| IC2 @ 87k vertices | 7.13 s | 24.9 ms | 26.9 ms | 23.8 ms |
| IC7 @ 87k vertices | — | 207 ms | 1.24 ms | 870 µs |

**Seeding.** Unseeded, the IC patterns join every person against every
friend's messages, so their cost is the size of that output and grows
with the dataset without bound. That is not a slower version of the LDBC
query; it is a different question.

**The anchor rule.** A variable pinned by an equality predicate now
anchors the scan ahead of any unpinned one, whatever the labels say.
Pinning collapses everything downstream — the scan yields one row — so
the anchor costs a label scan and nothing more, while an unpinned anchor
pays its own scan *and* the fan-out of every expansion off it.

This was written first as a tiebreak that fired only on equal
cardinality, and the SF1 measurement corrected it: IC3 came back at
4.2 s because `:City` (1,343) is rarer than `:Person` (11,000), so the
anchor went to City and the query expanded every entity located in every
city before applying a predicate that selects one person.

**The ext-id seek.** Anchoring correctly still left the pinned scan
reading the whole label, which is the flat ~24 ms that IC7, IC8 and IC11
all sat at: 11,000 Persons at a property read each. IC3 escaped it only
because `LIMIT` with no `ORDER BY` lets the pipeline stop early. The
ext-id dictionary already maps (label, external id) to a vid exactly, so
that scan is now a point lookup.

### What is left

IC2's p99 of 2.0 s against a 44 ms p50 is data skew, not a plan problem:
a hub person has both many friends and many posts per friend, and the
query sorts all of them. A per-parameter breakdown would show it as the
few hub seeds in the set, which is exactly what the LDBC driver's
parameter curation exists to control.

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

**Fixed — `index.RingBuilder`.** With the two fixes above the rebuild
completed, and the measurement said the builder itself was the dominant
cost: it held two `map[uint64][]uint64` — a map entry, a slice header and
append slack per run — plus intermediate key and value slices, all live
while the arena was being mapped. It now holds one flat array of
`(run key, value)` pairs, 16 bytes per direction per edge and nothing per
run until `Build` walks it sorted, compacting in place so there is never a
second copy of the snapshot at the moment the arena is also mapped.
`RebuildSnapshot` sizes it from the per-edge-type counters `SetEdgeOut`
already maintains, which removes append doubling; a wrong hint or none
builds exactly the same snapshot.

Measured on the same 158,068,769-edge database, same machine:

| | before | after |
|---|---|---|
| Rebuild wall time | 21 m 59 s | **1 m 50 s** |
| Peak Go `HeapAlloc` | ≥ 18,801 MiB | **11,593 MiB** |
| Live heap after a forced GC | — | 3,280 MiB |
| Maximum resident set | 6.76 GiB | 9.93 GiB |
| Swaps | 0 | 0 |

**The resident figure went up, and that is the fix working.** The old run
was resident-capped because macOS was compressing about 12 GiB it did not
need to hold, and paying heavily in CPU to do it; the new run keeps its
working set in real pages instead. That compression traffic, not the
sorting, is where the twelve-fold time difference comes from — which is
also a warning about the earlier figure in this document: a low resident
number under memory pressure is a symptom, not a result.

The 11.6 GiB peak is above the ~7.6 GiB the flat array alone implies. The
remainder is the run table, Badger's 1 GiB block cache, the rebuild's
distinct-vertex bitmaps, and `GOGC=100` allowing the heap to reach roughly
twice its live size before collecting. Constraining that is a matter of a
`GOMEMLIMIT` during rebuild rather than a further structural change.

What is left is a serving cost rather than a build one: `Ring.runs` is a
Go-heap slice with one 16-byte entry per run, so a snapshot of this size
holds about a gigabyte outside the arena for the life of the Ring. Moving
the run table into the arena is the next structural step if that matters.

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
