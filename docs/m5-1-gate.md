# M5-1 gate: Cypher writes and real Bolt transactions, through the official driver

Recorded 2026-12-06 on one Apple Silicon laptop, on branch `m5-1-cypher-writes` @ `f66935b`.
The design is in `internal_docs/superpowers/specs/2026-12-01-m5-1-cypher-write-transactions-design.md`, which lists verification items 1–6.

**Claimed:** correctness. Application code using a stock Neo4j driver (neo4j-go-driver v5.24.0, `bolt://`, Bolt 4.4) can write through Bolt with real transactions:
- A transaction commits all or nothing across partitions, a coordinator killed mid-commit included.
- Its reads see one snapshot plus its own writes.
- Of two conflicting writers one loses with a code the driver retries on its own.
- No update is lost, whether it comes from Cypher or from `Node.Write`.
- Conservation holds under the chaos nemesis.

**Not claimed:** throughput or latency. Nothing here measures speed, and the transfer counts below show the run exercised the system, not how fast it is.

## How it was run

```
go test -count=1 -tags boltgate ./test/bolt/ -v    # make bolt-gate
make chaos                                         # both banks, 90 s of nemesis each
```

- **Gate cluster:** three managed nodes run in-process (test/cluster harness), each with its own Bolt listener and driver.
- **Placement:** partition 1 on node 1 only, partition 2 on all three nodes. A node CREATEs into its lowest hosted partition, so plain Cypher writes put a relationship's two ends in different partitions.
- **Spec 2's kill test:** real `triegraphd` processes, with partition 1 on nodes 1–2 and partition 2 on nodes 2–3.
  - Node 3, the coordinator, is built with the `crashpoints` tag. When armed, it stops its commit before or after the primary commits and writes a marker.
  - The chaos supervisor then SIGKILLs it, restarts it disarmed, and every node checks the outcome.
- **Cypher bank:** six managed daemons, each a voter of every partition.
  - 128 accounts are created through Bolt in a narrow partition 1 ([0,256)), which is then split until the accounts span several partitions.
  - One worker per node transfers through its own node's Bolt port as `ExecuteWrite`. Each transfer is `MATCH` ×2 and `SET` ×2 and must return exactly one row.
  - This runs under the existing nemesis: kill, pause, isolate, split and merge.
  - A transfer whose outcome is unknown (`TransactionCommitFailed`, or a connection lost during COMMIT) is replayed as "landed or not". Conservation must still hold exactly.

## Results

| Spec item | Test | Verdict |
|---|---|---|
| smoke (handshake, HELLO, RUN/PULL in `ExecuteRead`) | `TestTheDriverConnectsAndReads` | **PASS** 2.7 s |
| 1 clauses round-trip, incl. cross-partition relationships | `TestEveryWriteClauseRoundTrips`: CREATE nodes/rels; SET prop, `+=`, `= map`, label; REMOVE; MERGE node and rel with ON CREATE / ON MATCH; DELETE of a connected node refused (`ConstraintValidationFailed`); DELETE; DETACH DELETE | **PASS** 3.3 s |
| 2 rollback leaves nothing | `TestARolledBackTransactionLeavesNothing` | **PASS** 2.7 s |
| 2 coordinator SIGKILLed mid-commit | `TestACoordinatorKilledMidCommitEndsAllOrNothing`: before-primary ends fully absent, after-primary ends fully present, on every node | **PASS** 21.2 s + 11.8 s |
| 3 two reads in one transaction agree | `TestTwoReadsInATransactionAgree` | **PASS** 2.9 s |
| 3 read-your-writes | `TestReadYourWritesThroughTheDriver` | **PASS** 2.7 s |
| 4 concurrent increments exact | `TestConcurrentIncrementsAreExact`: 8 sessions × 50 `ExecuteWrite` = 400 | **PASS** 9.5 s |
| 5 Cypher bank under the nemesis | `TestNemesisCypherBankLosesNothing`, seed 1796545345670348000: 39 faults, topology changed 8 times; 3186 transfers, 3162 committed, 0 aborted, 24 unknown; total and count conserved; replicas identical | **PASS** 136.7 s |
| 6 `Node.Write` churn with Cypher | `TestNodeWriteChurnLosesNothing`: 100 direct + 4 × 25 Cypher = 200 | **PASS** 9.4 s |
| (regression) Percolator bank | `TestNemesisLosesNothing`, seed 1796545191210386000: 9 splits/merges requested, 8 directory changes, 5980 committed | **PASS** 146.8 s |

`go test -tags boltgate ./test/bolt/`: ok in 66.6 s. `make chaos`: ok in 327.5 s.

## What the gate found (all fixed before this record)

**Bolt and the driver.** The handshake, HELLO, bookmarks in BEGIN, and the tx-function retry loop worked first time. Three error codes were wrong (`8b3276c`):
- DELETE of a connected node was a non-retried `DatabaseError`. It is now `Neo.ClientError.Schema.ConstraintValidationFailed`, as in Neo4j.
- The parser's own syntax errors and unsupported-feature errors also came back as `DatabaseError`. They are now `Neo.ClientError.Statement.SyntaxError`.

**Vertex ids collided across partitions** (`b7eb786`).
- Before a partition adopted its range from PD, a CREATE allocated from "the whole keyspace". Those ids belong to another partition, which then hands out the same ids itself.
- Ids now come only from a partition's recorded range. Before adoption the client gets a transient error, as it does for a raft proposal dropped for want of a leader.

**A remote transaction lost its snapshot** (`dd8149c`).
- A node pinned only its own readers, so a local query let its discard timestamp pass the start of a transaction coordinated elsewhere. That transaction's second read then failed.
- The discard now stays `RemoteReadGrace` (1 minute) below the oldest local read.

**The Cypher bank lost accounts after splits and merges.** There were three root causes. Details are in `internal_docs/2026-12-05-cypher-bank-split-loss-investigation.md`.
- **A. A merge back was shadowed by the split's tombstones** (`8260bd4`). A split tombstones the moved rows in the parent at its timestamp. A merge back copied the donor's rows in at their older versions, so the tombstones hid every row not written since the split. `kv.MergeRange` now lands the donor's history over the acceptor's leftover tombstones.
- **B. External-id entries never moved** (`8260bd4`). The dictionary rows name their vertex in the value, so splits and merges left them behind, and they were dropped with a merged-away donor. They now move with the vertex they name.
- **C. Reads were routed by a directory older than their snapshot** (`81c0aa8`, `8d8289a`).
  - A cached PD directory from before a split never asks the child, and the parent answers with tombstones: a short scan, with no error.
  - A Cypher transaction now checks each partition's range record against the directory at its start timestamp. `Distributed.Run` checks every partition before compiling and, on an unmanaged store, again after the last row (pinned by `f66935b`).
  - A mismatch is a transient error, and the cached directory is invalidated.
  - A partition the directory lists that has **no** range record at the read's timestamp is a mismatch too, unless the directory has only one partition. Without this, a donor merged away before the snapshot was never judged. It stays readable, sealed, for the donor retention window, so a seek by id that reached it first returned its balance from the seal: a stale answer, not a short one.

## Known limits

- Snapshot isolation, not serializable: write skew is allowed, as in Neo4j's default. There are no uniqueness constraints.
- A transaction coordinated on one node that first reads another node's partition more than `RemoteReadGrace` after it started gets `Outdated`, which the driver retries. It never gets a wrong answer.
- After a topology change, readers get transient errors until PD learns of it, instead of a short or stale answer. If PD never learned of a change, the readers of that range would keep failing rather than answer wrongly.
- Ext-id entries that merges dropped before `8260bd4` are not recovered. Split and merge do not move label-cardinality counters; these are planner statistics only.
