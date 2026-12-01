# M4-6b: cross-node features and deltas

**Date:** 2026-11-29
**Branch:** `m4-6b-features-deltas` (base `f84693a`, head `b081730` plus this commit)
**Spec:** `internal_docs/superpowers/specs/2026-11-28-m4-6b-cross-node-features-and-deltas-design.md`
**Gate:** `TestContinualTrainingReplicaMatchesTheGraph` (`test/cluster/m4_6b_gate_test.go`)

Every figure below is from a pasted run in "The gate, three runs", from a
commit message, or from a named test.

## What a trainer can now rely on

**The invariant.** A replica that applies the merged delta stream, honours
every resync, and resumes from its `ResumePoint` holds exactly the graph's
edges and feature rows as of any timestamp T at or below the stream's
watermark, even while the cluster splits, merges, restarts a node and drops
a slow subscriber. The gate checks this with a digest comparison against a
direct store read at T.

What makes that true:

- **Per-partition timestamps are strictly increasing in log order** (Task 1,
  `8cbe4e7`). A write's timestamp is taken before it is proposed, so two
  nodes can race and apply ts 11 after ts 12. The apply path now refuses a
  write whose ts is at or below the partition's newest applied ts
  (`ErrStaleTimestamp`); the proposer retries with a fresh ts. Idle leaders
  propose closes so that "time has passed" is also in the log. Without this
  rule `Ring.Since` (which resumes by ts but scans in apply order) can skip
  a change silently. Test:
  `TestConcurrentWritersFromEveryNodeLandInTimestampOrder` (it fails with
  "apply order breaks timestamp order" when the rule is disabled), with unit
  tests in `internal/cluster/monotonic_ts_test.go`.
- **A delta ring bounded in bytes** records edge changes, feature changes,
  topology events and the closed ts (Task 4). Default 64 MiB
  per partition (`DeltaRingBytes`, `triegraphd --delta-ring-bytes`); a node
  hosting many partitions can hold that many rings full, so size it against
  the partition count. A partition's ring is dropped when its group is. `Ring.Since` never splits a timestamp.
- **A merged cluster-wide stream with a watermark** (Task 8, `8eee79a`).
  The watermark W is the lowest closed ts over every followed partition. It
  means every change with ts <= W in every subscribed partition has been
  delivered. It never regresses, and a partition with no source holds it.
- **Topology events instead of moved rows** (Task 3): a split or merge is
  one event (`split`, `born`, `merged_from`, `merged_into`), not a re-send
  of the rows.

**Resume.** `ResumePoint` (`sidecar/triegraph/deltas.py`): feed it every
delta, call `resync_done` when a re-read finishes, resubscribe from
`since_ts()`. `since_ts()` is the lower of the last watermark and the
snapshot floor of every pending resync. `state()`/`from_state()` carry it
across a process restart; `triegraph.replica` does so.

**Resync.** A resync says that changes after `since_ts` were lost for a
range. The trainer re-reads that range by vid at a snapshot at or above
`snapshot_ts`.

- It can repeat: an undated loss, then a dated one. Each is tracked, and
  `resync_done(partition=p)` clears all of p's.
- A resync for a partition that no longer exists (a retired merge donor) is
  cleared by its range, not its partition. The re-read goes to the range's
  current owner. This is the "retired-donor range re-read": the merger
  resyncs a donor's range when the donor's retained ring is gone
  (`TestAMergeWhoseRetainedRingIsGoneResyncsTheDonorsRange`,
  `TestALostDonorWhoseAcceptorIsGoneFollowsTheRangesOwner`), and when the
  ring is still retained it reads the donor's tail instead
  (`TestAMergeMissedWhileTheDonorWasDownIsCaughtUpFromTheRetainedRing`).
- A resync with `snapshot_ts` 0 names no floor. It does not move
  `since_ts()`, but it stays in `pending()` and is still owed.
- A re-read must be dated by the snapshot it read at. The gate's replica
  keeps the newest timestamp per key (last writer wins, removals kept as
  dated tombstones), so re-delivery after a resume, re-reads and any
  interleaving of partitions all converge.

## The sidecar API

`sidecar/triegraph/client.py`, `deltas.py`:

- `Client.subscribe(since_ts, *, partitions=(), groups=())` yields `Delta`
  objects from one merged stream (empty `partitions` means every partition
  in the cluster; empty `groups` means edges and topology, no feature rows). It keeps no state.
  A broken stream raises the typed error. No deadline: it is long-lived.
- `Delta`: `edges` (`src`, `dst`, `etype`), `features[group]` (a list of
  `FeatureRows`, one per dtype/dims), `feature_deletes[group]`,
  `closed_ts` (per chunk: advance a clock only on the chunk that carries
  one at or above the ts), `watermark` (merged stream only), `resync`,
  `range`, `snapshot_ts`, `topology`.
- `Client.features(group, vids)` returns `(vids, rows, origins)`. The node
  relays rows from any partition (Task 6); `origins` lists
  `(partition_id, snapshot_ts, start, stop)`, so a consumer can tell which
  deltas already apply to a row.
- `ResumePoint`: `observe`, `resync_done`, `pending`, `since_ts`, `state`,
  `from_state`.

## Defects found and fixed

Found by the gate (Task 10) and by its review rounds. Each has a test that
failed first.

| Defect | Fix commit | Test |
|---|---|---|
| `RefreshSnapshot` refused a partition the node did not host, so a replica's re-read of a remote partition looped on NOT_FOUND | `8f21a83` (relays to the owner; additive wire flag `RefreshRequest.peer`) | `TestRefreshSnapshotReachesAPartitionOnAnotherNode` |
| A snapshot rebuilt at a fresh ts missed a write stamped just below it that was still in the log from another node (spec §5.0 hazard) | `5ed4ba6` (`Node.Settle` closes time through the read ts before a rebuild scans) | `TestSettleClosesTimeThroughTheReadTimestamp` |
| A rebuild lock ignored its waiters' contexts | `f00dabd` | `TestAWaitForARebuildInProgressHonoursTheContext` |
| raftx follower stuck in `StateSnapshot` when the leader compacted past the snapshot it was installing: every write through that follower timed out forever (about 1 in 15 gate runs hung, one run took 484 s) | `29bcb19` (report the snapshot finished on the follower's ack) | `TestAReplicaCaughtUpBySnapshotTakesWrites` (3 of 5 runs failed before, 5 of 5 pass after), later made deterministic as `TestASnapshotOvertakenByCompactionBeforeItsAckIsResent` |
| A snapshot the transport could not deliver left the follower in `StateSnapshot` | `eff70a5` (drop paths report failure and unreachable, never blocking the group loop) | `TestADroppedSnapshotIsReportedAndResent` (raftx), `TestADroppedSnapshotIsReportedToItsGroup` (rpc) |
| A snapshot written but lost in flight, or refused by the receiver, did the same | `09f5fb1` (report sent after the write; the receiver names refused groups in `RaftAck.refused_snapshots`) | `TestASnapshotLostAfterItsSendIsRecovered`, `TestASentSnapshotIsReportedSent`, `TestASnapshotTheReceiverRefusedIsReportedFailed` |
| The gate's forced lap assumed the node had dropped the stalled replica after its send timeout; under `-race` on a loaded machine nothing was dropped and no resync followed. The test was wrong, not the server | `b081730` (waits on the new metric `triegraph_delta_subscribers_dropped_total{stream}` and on the ring evicting past the stall's start) | the gate itself |

Related, not duplicated here: cluster-wide catalog ids through PD and the
seal recovery that fell out of the same review are recorded in
`internal_docs/2026-11-28-catalog-id-divergence.md` (RESOLVED).

## The gate, three runs

`go test -count=1 -v -run ContinualTraining ./test/cluster/`, run
sequentially on the same machine on 2026-11-29. Three nodes, managed store,
partition 1 on {1,2,3}, partition 2 on {2}, the replica attached to node 1
with a 64 KiB delta ring. Writers on every node. Mid-run: split 2 to 3,
merge 3 to 2, restart node 2, SIGKILL and resume the replica from its
checkpoint, then SIGSTOP the replica until the node has dropped it and the
ring has evicted past the stall's start. The comparison is the replica's
digest against a store read at T.

```
run 1
    stall of 10.602s: dropped, ring evicted through 470811216106487808 (stall from 470811213971849216); replica resyncs 2 -> 3
    write rates: 2643 edge changes/s, 158 feature changes/s over 22.1s
    writes: 58525 edge changes, 3496 feature changes (0 abandoned); 250 stale-timestamp retries
    replica: 6690 deltas over 2 starts, 3 resyncs (3 re-read), topology [[split 2 3 1.099511627852e+12] [merged_into 3 2 0] [merged_from 2 3 0]], watermark 470811216789110784 >= 470811216752672768
    resync re-read [partition, range, at least, snapshots]: [1, [0, 1099511627776], 470811212650643456, [470811212651167744]]
    resync re-read [partition, range, at least, snapshots]: [2, [1099511627776, 0], 470811212648808448, [470811212653527040]]
    resync re-read [partition, range, at least, snapshots]: [1, [0, 1099511627776], 470811215434088448, [470811215434874880]]
    graph at 470811216752672768: 2813 edges, 210 rows; replica: 2813 edges, 210 rows
--- PASS: TestContinualTrainingReplicaMatchesTheGraph (26.10s)

run 2
    stall of 10.597s: dropped, ring evicted through 470811223392518144 (stall from 470811221270462464); replica resyncs 1 -> 2
    write rates: 2514 edge changes/s, 153 feature changes/s over 22.7s
    writes: 57011 edge changes, 3478 feature changes (0 abandoned); 235 stale-timestamp retries
    replica: 7253 deltas over 2 starts, 2 resyncs (2 re-read), topology [[split 2 3 1.099511627852e+12] [merged_from 2 3 0] [merged_into 3 2 0]], watermark 470811224076713984 >= 470811224049713152
    resync re-read [partition, range, at least, snapshots]: [2, [1099511627776, 0], 470811219072385025, [470811219468746752]]
    resync re-read [partition, range, at least, snapshots]: [1, [0, 1099511627776], 470811222732701696, [470811222734536704]]
    graph at 470811224049713152: 2853 edges, 210 rows; replica: 2853 edges, 210 rows
--- PASS: TestContinualTrainingReplicaMatchesTheGraph (26.65s)

run 3
    stall of 10.541s: dropped, ring evicted through 470811230607507457 (stall from 470811228493316098); replica resyncs 1 -> 2
    write rates: 2575 edge changes/s, 149 feature changes/s over 22.6s
    writes: 58201 edge changes, 3365 feature changes (0 abandoned); 213 stale-timestamp retries
    replica: 6519 deltas over 2 starts, 2 resyncs (2 re-read), topology [[split 2 3 1.099511627852e+12] [merged_from 2 3 0] [merged_into 3 2 0]], watermark 470811231297732608 >= 470811231258411008
    resync re-read [partition, range, at least, snapshots]: [2, [1099511627776, 0], 470811226084999168, [470811226485817344]]
    resync re-read [partition, range, at least, snapshots]: [1, [0, 1099511627776], 470811229942710272, [470811229943234560]]
    graph at 470811231258411008: 2830 edges, 200 rows; replica: 2830 edges, 200 rows
--- PASS: TestContinualTrainingReplicaMatchesTheGraph (26.46s)
```

Reading them:

- Each run exercised the 6b surface: a split and a merge, a node restart, a
  replica restart, a forced lap of partition 1's ring (the last resync
  entry for partition 1 is the lap; its floor is at or after the stall
  start), and stale-timestamp retries (213 to 250), so the §5.0 rule was
  live under the load.
- Run 1 shows a repeated resync (3 resyncs, two of them partition 1's).
- The stall lasts 10.5 to 10.6 s because it holds until the node has
  dropped the replica and the ring has evicted past the stall's start, not
  for a fixed time.
- The digests are exact matches in all three runs (the figure after
  "replica:" equals the figure after "graph at"). The test fails if it
  sees no retry, no observed and re-read resync, no split, no merge, or
  fewer than 2 replica starts, and it fails on any abandoned write or any
  per-partition out-of-order delta (`replica.OrderGuard`).

## What this does not cover

- **Zero-copy for remote rows.** `GetFeatures` for a partition on another
  node is relayed and copied; the zero-copy proof in
  `docs/m4-sidecar-zero-copy.md` covers local group files only.
- **Edge properties.** Deltas carry edges and feature rows; edge property
  changes are not part of the stream.
- **Unmanaged stores.** The invariant, snapshots at a timestamp and the
  gate need `ManagedStore`. An unmanaged store has no per-partition ts
  floor (`NewestAppliedTS` returns 0).
- **Mixed-version rolling upgrade.** This branch adds Raft commands, proto
  fields (`RefreshRequest.peer`, `RaftAck.refused_snapshots`, the delta
  and topology fields) and a 16-byte applied-state value. Upgrade a
  cluster all at once. An 8-byte applied-state value still decodes (as
  L = 0).
- **Honouring `pending()`.** The stream reports a loss; it does not repair
  it. A trainer that resumes from `since_ts()` but does not redo
  `pending()` (floorless resyncs are not reflected in `since_ts()`) can
  diverge. The gate's replica does so; the re-read in `triegraph.replica`
  is one sample RPC per batch of 128 vertices, one per vertex when a batch
  spans partitions. That is enough for the gate, not a production re-read
  path.
- **A merge missed while the donor's source was down and its ring is
  gone** resyncs the donor's range rather than replaying it; the
  re-read is on the trainer.
- **Not measured as a throughput claim.** The write rates above are the
  gate's own, on one laptop, and say nothing about production.
