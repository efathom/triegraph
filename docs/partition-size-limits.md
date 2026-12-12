# Partition size limit: 32 MiB snapshots

**Date:** 2026-12-11

## The limit

A replica that falls behind its partition's Raft log is caught up with a
snapshot: a dump of the whole partition, sent as **one** gRPC message. The
message cap is 32 MiB (`rpc.MaxMessageBytes`), so a partition whose dump
would be larger cannot be sent. Chunked snapshots are not implemented.

## What happens to a partition over it

- The dump is abandoned as soon as it passes the limit
  (`cluster.Config.MaxSnapshotBytes`, just under 32 MiB). Nothing over the
  limit is recorded or kept in memory.
- It is tried again only after the partition has applied twice as many
  entries as last time (8192, 16384, ... up to 64 x 8192), so a partition
  that stays over the limit costs a scan of 32 MiB now and then, not one
  every 8192 entries.
- Its Raft log is still truncated, to 1024 entries behind what the node
  has applied. The log stays bounded.
- A snapshot recorded before the partition grew is not sent once the log
  has been truncated past it.

The cost: **a replica of such a partition that falls more than about 1024
entries behind (down, partitioned, or new) cannot be caught up.** It stays
behind, and the partition runs on its other replicas. The server logs

    raftx: partition N: snapshot over the M-byte limit; ... a replica that
    falls behind the log cannot be caught up

once each time the partition goes over the limit.

## What an operator should do

Keep partitions well under 32 MiB, including every MVCC version and
tombstone not yet garbage-collected: let PD split them (`split_size` in the
PD config, or `RequestOperator` SPLIT). A replica already stuck behind an
oversize partition needs the partition split until each half fits, after
which a snapshot reaches it.
