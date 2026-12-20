# Partition copies (snapshots)

**Date:** 2026-12-14
**Spec:** `internal_docs/superpowers/specs/2026-12-12-chunked-snapshots-design.md`
**Replaces:** `docs/partition-size-limits.md`, which described the 32 MiB
snapshot limit. That limit is gone.

A replica that falls behind its partition's Raft log, so far that the
entries it needs have been truncated, is caught up with a **copy**: every
version of every row of the partition, as of one Raft index. A copy is a
file. It is built when a follower needs one, sent in pieces over a stream of
its own, and installed batch by batch. Nothing holds a whole copy in memory,
in one gRPC message or in one store transaction, so a partition of any size
can be copied; disk space is the practical limit.

## How a copy is made, sent and installed

**Made, on the leader.**

- raft asks for a snapshot when a follower needs an entry the leader's log
  no longer holds. If the leader has a copy whose index the log still
  reaches, that copy is sent. Otherwise one is built, and raft is told the
  snapshot is not ready yet; it asks again on the follower's next heartbeat.
- At most one copy of a partition is built at a time. The read is fixed on
  the partition's apply loop, between two entries, at index N, so the copy
  holds exactly what was applied through N. On a managed store the read is
  at the partition's newest applied timestamp (L) as of N.
- The rows are then written off the apply loop, in batches of about 4 MiB,
  to a file under `<data_dir>/snapshots/` (or `snapshot_dir`, if set). The
  file is written as `.tmp` and renamed to `<partition>-<index>-<term>.snap`
  when it is complete, so a crash never leaves a file that looks finished.
- One built copy serves every follower that needs one while the log still
  reaches back to its index. A copy nobody has opened for 10 minutes is
  deleted; the leader forgets one it has not used for 5 minutes, before that
  happens, and builds afresh if it needs one later.

**Sent.**

- Raft's message names the copy by a small descriptor (id, size, checksum,
  store mode). The transport does not put it on the raft stream: it opens a
  separate stream to the follower, so heartbeats and appends keep flowing
  while a copy is on the wire.
- The receiver answers with how much of that copy it already holds, and the
  sender starts there. A transfer broken by a lost connection or a restart
  resumes; it does not start again from the first byte.
- The file goes in 1 MiB chunks, each with its offset and a CRC32C. The
  receiver writes them to `<id>.part`, recording now and then how much of it
  is durable, and checks the whole file against the descriptor's checksum
  when the last chunk lands. Only then is the file renamed `<id>.staged` and
  raft's message handed to the follower's group.
- A receiver keeps only the newest copy of a partition, ordered by term,
  then index. When a newer copy arrives, the partition's older partial and
  staged files are deleted before its space is checked, so a copy that can
  never be installed does not keep a newer one off a tight disk. A staged
  file an install may still read stays: the one raft has accepted (named by
  raftdb's snapshot record), and any while the partition's install marker
  is set, since a cut-off install is redone from it.

**Installed, on the follower.**

- raft records the snapshot's metadata (index, term, membership, descriptor)
  in raftdb. No rows go there.
- The install checks the staged file's header (partition, index, store mode)
  before anything is dropped, then sets an install marker, drops the
  partition's rows, and applies the copy's batches one at a time, each in a
  store write of its own. It then rebuilds the partition's locks, records the
  applied state, clears the marker, syncs the data store, and sets L.
- The staged file is deleted only after the marker is cleared and the store
  is synced. A follower killed during an install starts with the marker set:
  it drops the torn rows and installs again from the staged file, without a
  new transfer.
- The follower then goes on from the log at N+1. The leader keeps the log
  from N (see the pin below) until the follower has acknowledged N.

**PD.** PD's own Raft group is small and bounded, and keeps the old way: it
snapshots its whole state in memory and sends it in line on the raft stream.
Only partitions use copy files.

## Limits

| Limit | Value | Where |
|---|---|---|
| Copies sent at once, per node | 2; a third waits for a slot | `rpc.TransportOptions.MaxSnapshotSends` |
| Copies received at once, per node | 2; a third is refused, and raft retries | `rpc.NewSnapshotServer` |
| Bandwidth | off by default; one cap for all of a node's outgoing copies | `snapshot_bytes_per_sec` in the cluster config |
| Disk margin | a copy must leave `max(256 MiB, size/10)` free | `snapfile.Margin` |
| Log pin per copy | 30 minutes | `raftx.CopyPinFor` |
| Hold for a slow follower | 5 minutes since the leader last heard from it | `raftx.GroupConfig.HoldLaggingFor` |
| Log kept behind the applied index | 1024 entries, truncated every 30 s | `raftdb.GCConfig` |
| A transfer with no progress | abandoned after 30 s, on either end | `rpc.SnapshotStallTimeout` |
| A write waiting out another partition's drop | 30 s | `blockedwrite.MaxWait` |

**Two in, two out.** A node sends at most two copies and receives at most
two at a time. A further send waits its turn; a further receive is refused
("too many copies are arriving") and raft sends again later. This keeps a
burst of lagging replicas from saturating one node's disk and network.

**Bandwidth.** `snapshot_bytes_per_sec` caps the bytes per second of all a
node's outgoing copies together. Set it when copies share a link with client
traffic. A 16 GiB partition at 100 MiB/s takes about three minutes to send.

**Disk.** A copy needs its own size in free space on each side while it is
in flight, plus the margin:

- The leader estimates the copy's size from the partition's table metadata
  and its share of the value log, and refuses the build up front if the copy
  and the margin would not fit. The estimate is only an estimate, so the
  build checks free space again before every batch, and gives up, deleting
  its file, while the margin is still free.
- The receiver refuses a copy, before any chunk is sent, when what it still
  has to receive plus the margin exceeds the free space less what other
  receives in progress have yet to write. Other writers on the disk can
  take the room while the copy lands, so the receiver checks again before
  every chunk. If the next chunk would leave less than the margin, it gives
  up, deletes the partial (a resume could only fill the disk again), and
  tells the sender, which reports the copy failed to raft.
- **Leave headroom beyond the margin.** A build holds its store read open
  until it finishes, and Badger cannot delete table files that compaction
  replaced while a read still uses them. On a busy partition those files
  stay on disk for the length of the build, and neither check counts them.

**The 30-minute pin.** From the moment a copy is built for a follower until
that follower acknowledges it, the leader truncates its log no further than
the copy's index. Without the pin, a busy partition would apply more than
the kept tail during a long transfer, and the follower would install the
copy only to find the next entry gone, and need another copy, for ever. The
cost is that the log grows by the write rate times the transfer time while a
copy is in flight. The pin is a flat 30 minutes per attempt, counted from
when the follower first needed the copy: a resend does not restart it. A
follower that has not installed its copy by then is backed off: no copy is
built for it for 30 minutes, then for an hour after each further failure. A
copy built for another follower in the meantime is still shared with it.

**The 5-minute hold.** Before any copy is involved, the leader does not
truncate past what a follower still needs if it has heard from that follower
in the last 5 minutes. A follower that is slow but alive (a loaded disk, a
pause) is caught up from the log, which is far cheaper than a copy of a
large partition. A follower silent for longer is presumed gone and stops
holding the log; when it comes back it gets a copy.

**Data store sync before truncation.** The data store does not fsync its
writes; raftdb does. Each truncation pass therefore reads how far the data
store has applied, then syncs it, then truncates no further than what it
read. The read comes first because the applied index keeps moving: a value
read after the sync could count writes the sync never saw, while one read
before it is durable once the sync returns. A node that loses unsynced
writes in a power failure comes back with its data at or past the log's
first index, and replays the rest from its log. That costs one fsync per
pass.

**Dropping a partition's log stalls the node's raft writes.** raftdb keeps
every partition's log on the node in one store, and dropping one
partition's log (a merged-away donor retired, or a replica moved off the
node) blocks writes to the whole store while it runs. Rather than fail,
and stop the groups whose log writes fail, every raft write on the node
waits for the drop, for up to 30 s (`blockedwrite.MaxWait`). Meanwhile no
group on the node can append or persist its state: its leaders stop
heartbeating and may lose leadership, and its writes stall. A drop is
normally short; the 30 s is the worst case before a write gives up and its
group stops.

## What an operator sees in the logs

On the leader:

    raftx: partition 7: building a copy at 120934 (term 5) for a follower behind the log
    raftx: partition 7: copy at 120934 built in 41.2s
    rpc: copy 7-120934-5 sent to node 3: 8613920512 bytes, from offset 0, in 3m12s

`from offset` above zero means the transfer resumed one broken earlier.
Failures:

    rpc: copy 7-120934-5 to node 3 failed: <reason>
    raftx: partition 7: build the copy at 120934: <reason>; the next copy waits 2s
    raftx: partition 7: follower 3 has not installed the copy at 120934 in 30m0s; no copy is built for it for 30m0s
    raftx: partition 7: copy at 120934 abandoned
    raftx: partition 7: a follower needs a copy at 120934, and none can be built yet: ...

A build refused for want of disk names the free space and the size it
needed. A receiver's refusal comes back as the reason in the `failed` line:
not enough space, too many copies arriving, a copy that did not verify, or
a stall ("no chunk arrived for 30s"). "Abandoned" means the node stopped
leading, or stopped, during the build. "None can be built yet" is a managed
partition that has never applied a timestamped command: it gets one from
the closer within a second, and the copy follows.

On the follower:

    cluster: partition 7: installed copy 7-120934-5, 8613920512 bytes in 2054 batches, in 1m48s

Each node also counts its copies (`cluster.Node.CopyStats`: built, sent,
resumed and installed).

## A stopped replica

A replica whose data store is behind its own log's first index when it
starts (disk damage, a lost or skipped sync) cannot be caught up from its
log, and its raftdb record names no copy it still has. Its partition's group
does not start:

    raftx: partition 7 STOPPED and will not recover: ... is covered by no snapshot

The rest of the node runs. The replica is not repaired in place: throwing
away its raft log or hard state to ask for a copy would forget its term and
vote, and risk voting twice in one term. Instead the node reports the
replica as stopped to PD, and PD replaces it: it adds a replica on another
store and then removes the stopped one. The new replica is caught up by a
copy like any other. When there is no other store to add to, PD rebuilds
any stopped replica in place, not only a merge acceptor's (below): it
removes the stopped replica, if the voters left keep a live quorum, and
adds it back on the same store from a copy.

**Known gap (2026-12-14).** A store starts a partition's group only for a
partition its configuration lists. A replica that PD adds on a store that
did not host the partition is therefore never started there: the store
answers every message for it with "partition is not hosted on this node",
and the partition runs on its other voters. Until that is fixed, a stopped
replica is replaced only onto a store whose configuration already lists the
partition.

A replica killed part way through an install is not stopped: it starts with
its install marker set and installs again from its staged file.

A merge acceptor replica whose own copy of the donor can catch up only by a
copy stops too. That copy is built after the leader applied the merge, so it
lacks the donor's range record, and applying the merge from it would absorb
none of the donor's rows. The acceptor waits 30 s for its donor, then stops
and is reported. PD replaces it like any stopped replica. With no free store
(three stores, three replicas), PD removes the stopped replica first, as
long as the voters left still have a live quorum, and then adds it back on
the same store from a copy of the acceptor. When the node drops the removed
acceptor, it also retires the donor it was stuck on, in the same synced
write as the acceptor's tombstone, so the re-add is not refused for
overlapping it.


## Upgrading from a release before copy files

A data directory written by the earlier release may hold, in raftdb, a
snapshot record with a whole dump of the partition in it. Such a directory
starts on this release unchanged. If the data store is behind the record,
the dump is installed once, the way the earlier release installed every
snapshot (such dumps are at most 32 MiB), and the record is then rewritten
to keep only its metadata. If the data store is already current, the record
is left as it is, dump included, until a later snapshot replaces it. That is
harmless: the dump is neither installed again nor sent, and costs at most 32 MiB of
raftdb per partition. Old and new releases cannot exchange
copies: upgrade the whole cluster together.

## Testing notes

- `test/cluster` copies partitions of 40 MiB in 64 KiB chunks and 256 KiB
  batches (`WithSnapshotSizes`), throttled where a test must act part way
  through a transfer (`WithSnapshotBytesPerSec`). The upgrade test uses a
  28 MiB partition instead: its old-format record is one dump, and the old
  release capped a dump at 32 MiB. See `streaming_snapshot_test.go`.
- `make chaos` runs its nodes with a 256-entry log tail, truncation every
  half second, a 1-second hold and 64 KiB chunks, and pads the bank's partitions
  to about 10 MiB each, so copies are sent while faults are injected. Each
  nemesis run reports how many copies were sent whole, and fails if none
  was. The knobs reach the nodes through `TRIEGRAPH_CHAOS_*` variables,
  which only a binary built with the `chaos` tag reads
  (`internal/cluster/knobs_chaos.go`).
- `CHAOS_ARTIFACTS=<dir>` keeps every node's log from a failed chaos test
  under that directory; `CHAOS_KEEP_LOGS=always` keeps them from a passing
  one too.
