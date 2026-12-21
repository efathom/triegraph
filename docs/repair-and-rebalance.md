# Replica repair and rebalancing

**Date:** 2026-12-20
**Spec:** `internal_docs/superpowers/specs/2026-12-19-replica-repair-and-rebalance-design.md`

With PD running, a cluster looks after its own redundancy:

- When a store dies, PD rebuilds its replicas on other stores.
- When an operator adds an empty store, PD moves replicas onto it until
  the stores hold about the same data.

No config file is edited for either. Clusters without PD keep their config
file as their only topology, and none of this applies to them.

## How repair works

**When.** A store that has not heartbeated for `store_down_after` (30
minutes) is down. Every partition it voted in is short a voter, and PD adds
one on another store. A store that is only disconnected (no heartbeat for
20 s) is left alone, so a rolling restart moves nothing. A replica that
stopped (see [snapshots.md](snapshots.md), "A stopped replica") is repaired
the same way, without waiting.

**Every add goes learner first.** Repair, a rebalance move and a stopped
replica's replacement all take the same steps, one at a time, each
confirmed before the next:

1. `CREATE_REPLICA` on the target store. The store writes a
   **placeholder** record and starts the partition's group, empty. Done
   when its heartbeat reports the placeholder.
2. `ADD_LEARNER` on the leader. The learner gets no votes.
3. The leader sends the learner a full copy of the partition. A
   placeholder is filled only by a copy, never by replaying the log: no
   partition's log reaches back to its first entry, so raft must send one.
4. When the learner holds the copy and is within 64 entries of the
   leader's commit, `ADD_REPLICA` promotes it to voter.
5. For a repair or a move, `REMOVE_REPLICA` removes the dead voter or the
   source.

An empty replica never votes. If a step fails, it is retried. If the
partition's membership changed under it, or the add stops making progress
for `add_timeout` (20 minutes), the add is abandoned: the learner is
removed, and PD avoids that store for the partition for a while (at least
10 s) before trying again elsewhere. The placeholder is dropped by its
store (see "When a placeholder is dropped" below).

**What counts as progress.** Until `ADD_LEARNER` is issued, the add has
`add_timeout` from when it began to get its placeholder listed. From
`ADD_LEARNER` on, the clock starts again whenever the learner gets
further: its copy reaches a byte, or installs a batch, beyond the
furthest that copy has reached (every heartbeat reports which copy and how
far it got), the store reports it filled, or the leader reports its match
index advancing. A newer copy -- a rebuild after one failed -- restarts
the clock once when it first reports, and is then judged by how far it
gets itself; at most 3 rebuilds per add do (`MaxCopyRestarts`), after
which a copy counts only once it passes the furthest any copy got. An add
whose copy is moving forward is never abandoned, so a 16 GiB partition
copied at 10 MiB/s (about 27 minutes) completes, even after a failed
attempt. A copy that keeps starting again from its first byte moves bytes
but makes no progress, and is abandoned after `add_timeout`, as is an
endless chain of failing rebuilds.

**How many at once.** At most 2 adds wait on any one target store
(`MaxAddsPerStore`, matching the 2 copies a store takes in at once). When a
dead store held hundreds of partitions, the rest wait their turn unstarted,
rather than start together and time out.

**When a placeholder is dropped.** A placeholder holds no data and never
votes, so its store may drop it whenever it is not a member; PD makes it
again if it still wants the add. PD has no order that drops one: the store
drops it itself, from PD's directory, when the directory leaves it out of
the partition's voters and learners and

- shows the partition at a conf_ver past the one the placeholder was
  ordered at (the add was abandoned after its learner landed, or went
  elsewhere); or
- no longer lists the partition at all, in a fresh read (it was merged
  away; ids are never reused); or
- in a fresh read, when the placeholder was made more than `add_timeout`
  plus two heartbeat intervals ago (the add was abandoned before
  `ADD_LEARNER` landed, or a new PD leader found the partition healthy).
  The store learns `add_timeout` from PD's heartbeat responses. A
  placeholder made before the store's last restart is aged from the
  restart.

A learner is never dropped this way. PD also never merges a partition that
any store (other than a retired one) lists as a placeholder: merged away,
the placeholder's range would overlap the acceptor's there and refuse its
`CREATE_REPLICA`.

**Replica records.** Each store keeps one record per partition in its data
store: `normal`, `placeholder` or `tombstone`. They decide what the store
hosts when it starts; the `partitions` in its config are read only on the
first start of a data directory, and ignored after that, with a warning.

**Removal on proof only.** A store drops a replica only when it has proof
that it was removed:

- it applied its own removal, or
- PD's directory shows the partition at a higher conf_ver, with this store
  in neither its voters nor its learners.

Before dropping the data and log, it writes a synced tombstone holding the
conf_ver of the removal, so a crash midway cannot bring the replica back.
A `CREATE_REPLICA` below the tombstone's conf_ver is refused. A re-add at
or above it starts a new placeholder, filled by a full copy.

**A merge acceptor that stops for its donor** is replaced like any stopped
replica. With no free store, PD removes it first and adds it back on the
same store from a copy. The node retires the leftover donor at the same
time, so the re-add does not overlap it.

## Store identity and retirement

A store's id is used once:

- On its first start, a node writes an identity record (its id and a
  random incarnation) to both its data store and its raft log store.
- PD refuses a heartbeat from a known id with a different incarnation. The
  node logs the refusal and stops.
- A node refuses to start when only one of its two directories holds its
  identity, or when they hold different ones: one of them was re-created.
- A store down for a further `store_retire_after` (30 minutes) is retired,
  about an hour after its last heartbeat with the defaults, **but only once
  it holds nothing**: no voter or learner of any partition, and no add
  under way to it. A retired id is refused for good and never handed out
  again.

**Maintenance windows.** A store that is down but still holds replicas is
never retired, however long it is away. It stays Down: PD places nothing
on it, and repair moves its voters (and removes its learners) onto other
stores as room allows. Only when everything has been moved off it is it
retired. So if two stores of three are down for longer than the timers
(a maintenance window that overran), neither is retired: their replicas
may be the only copies, and when the stores come back they rejoin and
serve. A store PD cannot repair away from (no free store to add to) stays
Down until it returns, and holds rebalancing off meanwhile. If it is not
coming back, either add a node (with a new id), so repair moves the
replicas onto it, empties the dead store and retires it; or force-retire
it (below).

**Force-retiring a store (dangerous).** For a store that will never come
back, an operator can retire it at once, whatever it holds:

    triegraphd --pd=1=pd1:2379,2=pd2:2379,3=pd3:2379 --force-retire-store=4

(or the `ForceRetireStore` RPC). A store PD still sees as up or
disconnected is refused, and the refusal logged, unless
`--force-retire-live` confirms it. A retirement is logged at PD with the
partitions the store still held. Those replicas are lost to their partitions for good; a
partition that needed them for a quorum stays without one. Use it only
when the store's disks are gone, and never as a way to speed repair up.

So a node whose disk was wiped cannot come back under its old id. It
would rejoin with an empty raft log, losing its votes, which is unsafe.

## Peer addresses

A node dials a peer at the address in its own config's `peers`, if it is
there. For any other store it asks PD's directory, where every store's
heartbeat registers its `advertise_addr` (or `addr` when unset). Addresses
are cached and looked up again when a connection fails. A retired store's
address is never dialled. A config's `peers` therefore only needs this
node.

## Rebalancing

**Score.** A store's score is the total size of the partitions it votes
in, as each partition's leader measures it.

**When.** When some store scores more than `replica_imbalance` (0.2) above
the mean, or less than that below it, PD moves one replica from the
fullest store to the emptiest. Both sides count, so a new empty store is
filled even when no other store is far above the mean.

**Which replica.** Each move must narrow the gap: the replica moved must
be smaller than the difference between the two stores' scores, and must
not put the target over the limit. Otherwise the move could swap which
store is fullest, and the next pass would move it back. The largest such
replica goes, preferring one the source doesn't lead; if it leads, its
leadership is moved off first. A store that already holds the partition,
or hasn't room for the copy, is never a target.

**No flapping.** With sizes standing still, every move lowers the spread
of the scores, so moves never come back round. Sizes do change with
writes, so a partition moved off a store is also not moved back onto it
for 30 minutes (`MoveBackHold`).

**Limits.** At most `max_moves_per_store` (1) moves touch any one store,
and `max_moves` (2) run in the cluster at once. A move's copy paces itself
like any other.

**Repair first.** PD rebalances only when every store is up (or
retired), no partition is short of voters or has a stopped replica, and no
repair is under way. A dead store therefore holds rebalancing off until it
is retired: once repair has moved every replica off it, and it has been
down for `store_down_after` plus `store_retire_after`, whichever comes
later. A dead store repair cannot empty (no free store to add to) holds
rebalancing off until it returns, a node is added, or it is force-retired
(see "Store identity and retirement"). A move never takes a store's
last operator slot, so a repair that starts during moves has one. A move is
recorded in PD's replicated state, so a new PD leader carries it on.

**Turning it off.** `replica_imbalance: 0` turns rebalancing off.

**Full targets.** PD places a replica only on a store reporting free
space for its copy: the partition's size plus the margin a store keeps
when it takes one. A store that reports no capacity is tried last. If a
target fills up anyway, its store refuses the copy (covered by the
snapshot tests, `TestTooLittleDiskRefusesBeforeAnyChunk` and
`TestACopyIsRefusedUpFrontWhenTheDiskIsShort`); the add makes no progress
and is abandoned after `add_timeout`, and PD tries another store.
`TestAFullTargetIsAbandonedForAnother` checks that last step at PD only.

**What a PD leader change forgets.** `MoveBackHold` is kept in the PD
leader's memory, so a failover forgets it. What keeps the new leader from
undoing a recent move is the narrowing rule above; the hold only guards
against sizes that shift with writes.

**Analytics learners.** While a partition is short of voters, PD takes a
learner it already has as the add to finish, and promotes it to voter once
it is filled and caught up. A learner added for analytics can therefore
become a voter when its partition is under-replicated: durability comes
before the read capacity it gave.

## Upgrade notes

- **Upgrade the whole cluster.** This release changes the copy descriptor
  and the heartbeat. Upgrade every store and every PD node; don't run a
  mixed cluster longer than the rolling restart takes.
- **Rebalancing turns on at upgrade, and data starts moving.** With no
  `replica_imbalance` in the PD config it takes 0.2, so a cluster that is
  out of balance starts moving replicas as soon as PD runs the new
  release. To hold that off, set `replica_imbalance: 0` in every PD
  config before upgrading, and turn it on when you are ready.
- **`Config.Partitions` is read only once.** On the first start of the new
  release a store records the replicas it holds, and from then on its
  records, not the `partitions` in its config, say what it hosts. Later
  edits to `partitions` are ignored, with a warning in the log.

## What an operator does

**A node's disk dies.** Do nothing in a hurry. After `store_down_after`, PD
rebuilds the node's replicas on the other stores, if there is room for
them. To replace the machine, start a new node with an empty data
directory and a **new id**: the old id is refused. Don't reuse the old
directories, even half of them: a node that has lost either its data
directory or its raft directory must also come back under a new id.

**Adding a node.** Give it a new id, an empty data directory, and a config
that names only itself in `peers` and PD in `pd`. Set `advertise_addr` if
other nodes can't dial its `addr` (a wildcard address, or behind NAT). The
node registers with PD on its first heartbeat, the other nodes find it
through PD, and rebalancing moves replicas onto it until it is within
`replica_imbalance` of the mean.

**What to watch.** PD logs a store's retirement, an abandoned add, and a
move it carries on after a leader change:

    pd: store 4 has been down for longer than 30m0s; retired, and its id is never reused
    pd: store 4 has been down for longer than 1h0m0s, but is still a replica of partitions [3 7]; not retired until they are repaired off it
    pd: partition 7: adding store 5 has made no progress in 20m0s; abandoned
    pd: partition 7: carrying on the move of its replica on store 2 to store 5

## Tunables

PD config (`--pd-config`):

| Key | Default | What |
|---|---|---|
| `replicas` | 3 | Voters per partition |
| `store_down_after` | `"30m"` | A duration string. No heartbeat this long: the store is down and its replicas are rebuilt elsewhere |
| `store_retire_after` | `"30m"` | A duration string. Down this much longer: the store id is retired for good |
| `add_timeout` | `"20m"` | A duration string. An add that makes no progress this long is abandoned (see "What counts as progress") |
| `replica_imbalance` | 0.2 | How far from the mean score a store may be; 0 turns rebalancing off |
| `max_moves_per_store` | 1 | Moves in flight touching one store |
| `max_moves` | 2 | Moves in flight in the cluster |

Store config (`--cluster-config`):

| Key | Default | What |
|---|---|---|
| `advertise_addr` | `addr` | The address other nodes dial this one at, from PD's directory |
| `heartbeat_interval` | `5000000000` (5 s) | An integer number of nanoseconds, not a duration string. How often the store reports to PD; each add step waits for one |

Fixed in code (`internal/pd/scheduler.go`):

| Name | Value | What |
|---|---|---|
| `MaxAddsPerStore` | 2 | Adds waiting for a placeholder or a copy on one target store |
| `PromoteLag` | 64 entries | How close to the leader's commit a filled learner must be to vote |
| `AvoidHold` | 10 s | Least time an abandoned target is avoided for the partition |
| `MoveBackHold` | 30 min | A partition moved off a store is not moved back for this long |
| disconnect timeout | 20 s | No heartbeat this long: disconnected, which the scheduler ignores |

## Known limitations

- **Balancing is coarse for small partitions.** A partition's size comes
  from `kv.PartitionSize`, which counts only flushed tables lying wholly
  inside the partition. Data still in memtables, in the value log (values
  over 1 KiB), or in tables shared with a neighbour is not counted. A
  partition of a few MiB can read as much smaller than it is, or zero. The
  size also depends on which store leads it, since each store's tables fall
  differently. Stores of small partitions may stay further apart than
  `replica_imbalance` suggests.
- **A PD leader change restarts adds.** An add's progress is kept in the
  PD leader's memory. After a leader change, `add_timeout` starts again, and
  a learner's progress is known again only from the next heartbeats. A
  rebalance move survives, from its replicated record.
- **An old directory with a lost raft directory.** A data directory from a
  release before store identity, whose raft directory was lost before the
  upgrade, holds no identity record. On its first open it looks like a new
  node under its configured id and is not detected.
- **One directory lost means a new id.** A node that loses its data
  directory or its raft directory, but not both, is refused at start. The
  operator must wipe both and re-add the node under a new id; it can't be
  repaired in place.
- **No placement rules.** Placement doesn't consider zones, racks or hosts,
  and balancing is by data size only, not by load.

## Testing notes

- `make chaos` replaces one node per nemesis run of the Percolator bank: its
  directories are wiped, and a fresh node joins under a new id with only
  itself in its config. The run fails unless PD rebuilds every partition
  on the new node, by copies, with the bank's total unchanged and every
  replica identical. Its PD config sets `store_down_after` to 15 s.
- `TestRebalanceSettles` (in `make chaos`) adds an empty node to a loaded
  3-node cluster, waits until every store is within 20% of the mean, then
  watches for two minutes that no replica moves, and that no partition ever
  went back to a store it was moved off. `CHAOS_SOAK_MINUTES=10` runs the
  design's 10-minute soak.
