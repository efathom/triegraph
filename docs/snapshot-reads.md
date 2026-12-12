# Snapshot-consistent reads

**Date:** 2026-09-10
**Debt item:** "The Cypher engine is not on the transactional keyspace"
(M2-5/M2-7)
**Spec:** `internal_docs/superpowers/specs/2026-09-10-engine-snapshot-reads-design.md`

## What was wrong

Each partition answered from its own applied index, so a traversal
spanning partitions could see a write that landed mid-traversal. M2-7's
expansion gate quiesces the graph before asserting anything for exactly
this reason.

## What changed

A query takes **one read timestamp** and uses it for every partition it
touches: the local read transaction, the per-partition cursor sources, and
the expansion RPCs, which previously had no way to carry one. The Ring is
built at a timestamp too, so analytics does not inherit the inconsistency
queries just shed.

This runs on Badger's **managed mode**, which was implemented in
`internal/kv` and had never been switched on. It was off by default when
this was written; since M5-1 it is the default for a **new** directory —
see [The `managed_store` setting](#the-managed_store-setting) below. An
unmanaged store behaves as before, with zero meaning "latest" throughout.

## The `managed_store` setting

Cypher write transactions commit at timestamps, so they need a managed
store. A data directory's mode is fixed when it is created and recorded
in a `store-mode` file inside it (`managed` or `unmanaged`; a `MANAGED`
file from an older `triegraph-bench load --managed` counts as `managed`).

- **A new directory** on a node that is the whole cluster (one peer, the
  only voter of every partition) is managed when there is a timestamp
  source — PD (`pd` in the config, or `--pd`), or exactly one partition —
  and unmanaged otherwise. Single-node `triegraphd` (no
  `--cluster-config`) creates managed directories, and an in-memory store
  is managed.
- **A new directory on a node with peers** has no default: it could be
  joining an existing cluster in either mode, and replicas of one
  partition must share it. Such a node refuses to start until
  `managed_store` is set in its cluster config — to the mode of the
  cluster's existing stores, which is `false` for stores created before
  the marker. A replica that meets the other mode anyway (a command or a
  snapshot from it) stops its group with an error naming `managed_store`
  rather than diverging.
- **An existing directory keeps its mode.** One with data and no marker —
  every directory created before M5-1, including single-node
  `triegraphd --data` directories — stays **unmanaged**: it serves reads
  and Go-API writes, and refuses Cypher write statements with
  `Neo.ClientError.Statement.NotSupported`. Setting `managed_store`
  against a directory's marker is refused at startup.
- **Migrating** an unmanaged directory means reloading its data into a
  new directory: start the new one managed (the default, or
  `"managed_store": true`) and load through the loaders
  (`triegraph-bench load --managed`, `ogb load --managed`). There is no
  in-place conversion. Setting `"managed_store": true` on an unmarked
  directory that holds data is honoured only because some directories
  were loaded managed before the marker existed (`bench load --managed`
  wrote `MANAGED`); set it only on a directory you know was written
  managed — on unmanaged data it is the wrong-mode open the marker exists
  to prevent.

## Why not the transactional keyspace

The debt item's title and its symptom are different requirements. The
title asks for Percolator semantics on every graph row; the symptom asks
for one consistent read timestamp. `BenchmarkReadCost` in `internal/txn`
priced the first:

| Committed versions | Direct read | Snapshot read | Ratio |
|---|---|---|---|
| 1 | 778 ns | 2.28 µs | 2.9× |
| 4 | 579 ns | 4.35 µs | 7.5× |
| 16 | 469 ns | 8.10 µs | 17× |
| 64 | 454 ns | 20.3 µs | 45× |

A Percolator read is a lock check, a walk of write records newest-first,
then a data read — so it grows linearly in how often a key has been
written. On 158M adjacency rows a full scan goes from ~71 s to ~6 min at
one version and ~21 min at sixteen. That is 3–45× on every traversal row
to buy conflict detection on rows nothing ever conflicts on.

Badger is internally MVCC already, so reading at an explicit timestamp
costs essentially nothing: the version machinery is on the path either
way.

## The recorded objection, resolved

M2-5 wrote that "managed mode conflicts with the replication path plan 1
established". **The conflict was two `ErrManaged` guards.** `ApplyOps` and
`Simulate` refused a managed store outright; `ApplyOpsAt` already existed
for the first, and `Simulate` gained a managed form reading at
`MaxUint64` — the right read timestamp for it precisely because the caller
holds a per-partition write lock across Simulate and the propose, so that
state cannot move underneath it.

The real constraint is subtler and is what shapes the design: replicas
must stay byte-for-byte identical, so the commit timestamp cannot be
chosen per replica at apply time. It is chosen once by the proposer and
travels in `WriteBatch.commit_ts`.

## What the spike found that the design had not

**A managed store keeps every version forever unless told a discard
timestamp.** Badger cannot know which past timestamp a future read might
name, so it must assume all of them. Twenty rewrites leave all twenty
versions readable. That is unbounded read cost — the exact property the
Percolator route was rejected for, arriving by a different door.

`kv.Store.SetDiscardBelow` wires Badger's `SetDiscardTs`, `ViewAt` refuses
a read below the safe point with `ErrSnapshotTooOld` rather than answering
from whichever versions survived, and `server.SafePoint` owns the policy:
the discard timestamp follows the oldest read still in flight.

A registration that is never released — a crashed query, a coordinator
that died mid-traversal — expires on a TTL. That is the case that matters
in production: **a safe point held by a dead reader is indistinguishable
from one working correctly until the disk fills.** The TTL errs toward the
recoverable failure (a very long reader finds its snapshot gone and
retries) over the unrecoverable one.

## The PD coupling this introduces

A managed write needs a timestamp that orders **across** partitions, which
means PD. Today `cluster.Node.Write` needs no PD at all.

- A managed **multi-partition** cluster without PD is **refused**, loudly.
  A local counter cannot order against another partition's, and the
  resulting failure is silent: the write succeeds and the snapshot read it
  was meant to support returns the wrong moment.
- A managed **single-partition** cluster falls back to a local counter,
  which is sound because there is nothing to order against. It is seeded
  from the store's highest existing version at open — starting from zero
  over data written at PD timestamps would stamp new writes *below*
  everything already there, where no current read can see them: accepted,
  acknowledged, and gone.

## Cost on the path everything currently runs

Managed mode is off by default, so the change must cost an unmanaged
cluster nothing. Measured on the SF1 synthetic dataset against the warm
baseline in `docs/m1-6-snb-baseline.md`, p50 per query:

| Query | baseline | after |
|---|---|---|
| IC2 | 42.7 ms | 33.8 ms |
| IC3 | 258 µs | 200 µs |
| IC7 | 1.34 ms | 1.22 ms |
| IC8 | 2.73 ms | 2.91 ms |
| IC11 | 426 µs | 356 µs |
| *global* tag counts | 4.85 s | 3.84 s |
| *global* triangle | 1.32 s | 1.13 s |

Every query is the same or marginally faster, which is what a no-op
should look like: on an unmanaged store the read timestamp is zero and
every path takes the branch it always took. The spread is run-to-run
noise on a laptop — these same queries show p99s an order of magnitude
above their p50s — and none of it should be read as an improvement.

## What this does not give

- **No serializability.** Write skew stays possible (ADR-5).
- **Repeatability holds per partition, not across partitions.** A managed
  read at `ts` used to be unrepeatable: a write's timestamp is taken before
  it is proposed, so two nodes could apply ts 11 after ts 12 and a later
  read at 12 would see a write that an earlier one did not. Since M4-6b
  Task 1 (`8cbe4e7`) a partition refuses a write at or below its newest
  applied timestamp and the proposer retries with a fresh one, and idle
  leaders close time, so a partition's state at `ts` is final once its
  closed time passes `ts` -- except that a split or merge moves rows between
  partitions at their original versions, so a read at `ts` of a range that
  moved after `ts` finds the rows on the new owner (`Node.Settle` waits
  for that before a snapshot rebuild). Test: `TestConcurrentWritersFromEveryNodeLandInTimestampOrder`.
  Two partitions are still read at the same `ts` independently; nothing
  makes a write that spans them atomic (see below).
- **No write-conflict detection on graph rows.** `internal/txn` remains
  the answer for cross-partition atomic *writes*; this is about reads.
- **The race itself is not directly gated.** The test asserts the
  mechanism end to end — take a timestamp, write to both partitions after
  it, and a read at that timestamp sees neither while a read at latest
  sees both, proven against the break. Constructing the actual race needs
  a write landing atomically on two partitions, or "saw one and not the
  other" is a legitimate observation of a real intermediate state rather
  than an inconsistency, and the engine does not write through 2PC.
- **Ext-id entries dropped by earlier merges are not recovered.** Before
  `8260bd4` (2026-12-05) a split or merge never moved the external-id
  dictionary (tag 0x0A): each entry stayed in the partition that created
  its vertex, and was dropped with that partition when it merged away as
  the donor. Those entries are gone, and nothing rebuilds them. The
  vertices are intact and still found by a label scan, but `MATCH (n:L
  {id: k})` no longer finds them, and `k` can be given to another vertex.
  Entries that survived, still in their creating partition, keep
  resolving: a seek asks every partition's dictionary. From that commit
  on, entries move with their vertex. See
  `internal_docs/2026-12-05-cypher-bank-split-loss-investigation.md`.
- **Managed mode is measured at SF1 only, single node.** See below. A
  cluster adds a PD round trip per write that a single node does not pay;
  that is not measured here.

## Managed mode at scale 1

Same synthetic dataset, same machine, both loads and every read warm.
`triegraph-bench load --managed` marks the directory so the read-only
subcommands open it the way it was loaded.

| | unmanaged | managed | delta |
|---|---|---|---|
| Load wall time | 2 m 30 s | 2 m 39 s | +6% |
| Directory on disk | 923 MiB | 982 MiB | +6% |
| NFR-1 point read p50 / p99 | 19 µs / 64 µs | 22 µs / 33 µs | noise |
| NFR-4 2-hop p50 / p99 | 324 µs / 1.14 ms | 419 µs / 1.71 ms | +29% / +50% |
| IC2 p50 | 33.8 ms | 39.0 ms | +15% |
| IC7 p50 | 1.22 ms | 829 µs | noise |
| IC11 p50 | 356 µs | 405 µs | noise |
| *global* triangle p50 | 1.13 s | 1.33 s | +18% |

Vertices reached by the 2-hop expansion are identical (1,398,654), so
the managed read returns the same neighbours.

The pattern is the one to expect: point reads and seeded queries are in
the noise, and the two adjacency-heavy shapes — NFR-4 and the triangle —
pay a modest premium for seeking past a version suffix on every key. No
verdict changes; both NFRs still pass by more than an order of magnitude.

What this does not measure: a cluster's PD round trip per write, which a
single node does not pay, and the storage profile once writes accumulate
versions between safe-point advances — this load wrote every key once.
