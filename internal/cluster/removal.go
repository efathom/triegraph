package cluster

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"slices"
	"time"

	"triegraph/internal/kv"
	"triegraph/internal/pd"
	"triegraph/internal/raftx"
)

// removalStrikes is how many consecutive PD checks must agree that this
// node is out of a partition before it is treated as removed.
const removalStrikes = 2

// A node removed from a partition's configuration learns it by applying
// the removal. It may never get to: once the leader applies the removal it
// stops sending to the node, so a node that missed the commit (down, cut
// off, or the message lost) keeps a replica that will never apply another
// entry, and keeps serving it and holding its delta ring. Restarting does
// not help: its log does not hold the removal either.
//
// checkRemovals closes that gap through PD. Only partitions whose local
// group has no leader (or has stopped) are checked -- a member hears from its leader, a
// removed node never does -- so a healthy node costs PD nothing.
//
// On a node that keeps replica records, PD's directory showing the
// partition at a conf_ver above the group's own, with this node in neither
// its voters nor its learners, is proof of the removal: conf_ver only
// rises, and PD takes it from committed conf changes. The replica is then
// dropped (dropRemoved). Nothing weaker drops it -- the same or a lower
// conf_ver (a PD behind the group), a partition PD does not know, PD not
// answering, or a group whose own count is provisional and so may be
// short. A placeholder PD's membership leaves out, at a conf_ver past the
// one it was ordered at, is an add that was abandoned, and is dropped as
// one (dropPlaceholder). A group that applied its own removal but whose
// drop did not finish is dropped again here.
//
// Short of that proof the replica stays, and the older, softer verdict
// applies: a partition PD's directory places elsewhere (a leader that is
// not this node, and a membership without it) on removalStrikes
// consecutive checks is treated as removed -- RemovedFrom reports it and
// the drop listeners fire -- but keeps its group, rows and log. The
// verdict is withdrawn if the group hears a leader again or PD lists this
// node again; its ring is then reset, so a subscriber resyncs rather than
// miss what it lost while dropped.
func (n *Node) checkRemovals(ctx context.Context, c *pd.Client) {
	type cand struct {
		pid     uint32
		g       *raftx.Group
		leader  uint64
		verdict bool
		strikes int
	}
	var (
		cands        []cand
		placeholders []uint32
	)
	records := n.cfg.keepsRecords()
	for _, pid := range n.Partitions() {
		g, err := n.group(pid)
		if err != nil {
			continue // not running
		}
		cs := g.ConfState()
		switch {
		case records && n.isUnfilled(pid):
			placeholders = append(placeholders, pid)
			continue
		case !isMember(cs, n.cfg.NodeID):
			if records && !emptyConf(cs) {
				n.dropRemovedNow(pid, g.ConfVer(), "it applied its removal")
			}
			continue // the removal applied here already
		}
		n.mu.RLock()
		verdict, strikes := n.pdRemoved[pid], n.pdStrikes[pid]
		n.mu.RUnlock()
		lead := leaderHeard(g)
		if lead != 0 && !verdict && strikes == 0 {
			continue
		}
		cands = append(cands, cand{pid, g, lead, verdict, strikes})
	}
	var leftovers []leftoverMark
	if records {
		var err error
		if leftovers, err = n.leftoverDonors(); err != nil {
			log.Printf("cluster: node %d: read leftover donors: %v", n.cfg.NodeID, err)
		}
	}
	if len(cands) == 0 && len(placeholders) == 0 && len(leftovers) == 0 {
		return
	}
	d, err := c.Directory(ctx)
	if err != nil {
		return // next tick
	}
	n.retireLeftoverDonors(leftovers, d)
	self := n.cfg.NodeID
	n.checkPlaceholders(ctx, c, placeholders, d)
	for _, cd := range cands {
		p, ok := d.Partitions[cd.pid]
		listed := slices.Contains(p.Voters, self) || slices.Contains(p.Learners, self)
		if records && ok && !listed && cd.leader == 0 && p.ConfVer > cd.g.ConfVer() {
			if cd.g.ConfVerProvisional() {
				log.Printf("cluster: node %d: partition %d: PD shows it at conf_ver %d without this node, "+
					"but this replica's own conf_ver is provisional; not dropped", self, cd.pid, p.ConfVer)
			} else {
				n.dropRemovedNow(cd.pid, p.ConfVer, fmt.Sprintf("PD shows it at conf_ver %d (this replica is at %d) on %v",
					p.ConfVer, cd.g.ConfVer(), p.Voters))
				continue
			}
		}
		elsewhere := ok && p.Leader != 0 && p.Leader != self && !listed
		switch {
		case cd.verdict && (cd.leader != 0 || !elsewhere):
			n.withdrawRemoval(cd.pid)
		case !cd.verdict && elsewhere && cd.leader == 0:
			if cd.strikes+1 < removalStrikes {
				n.mu.Lock()
				n.pdStrikes[cd.pid] = cd.strikes + 1
				n.mu.Unlock()
				continue
			}
			n.mu.Lock()
			delete(n.pdStrikes, cd.pid)
			n.pdRemoved[cd.pid] = true
			n.mu.Unlock()
			log.Printf("cluster: node %d: partition %d: PD places it on %v (leader %d) and its group "+
				"has no leader here; treating this replica as removed", self, cd.pid, p.Voters, p.Leader)
			n.notifyDropped(cd.pid)
		case !cd.verdict:
			n.mu.Lock()
			delete(n.pdStrikes, cd.pid)
			n.mu.Unlock()
		}
	}
}

// dropRemovedNow drops pid as removed at confVer, on proof of why, and
// logs a failure: the next check tries again.
func (n *Node) dropRemovedNow(pid uint32, confVer uint64, why string) {
	log.Printf("cluster: node %d: partition %d: removed from it (%s); dropping this replica",
		n.cfg.NodeID, pid, why)
	if err := n.dropRemoved(pid, confVer); err != nil {
		log.Printf("cluster: node %d: partition %d: drop after its removal: %v", n.cfg.NodeID, pid, err)
	}
}

// checkPlaceholders drops each placeholder in pids that is an add PD no
// longer runs. A placeholder holds no data and never votes, so dropping one
// that is not a member is always safe (PD makes it again if it still wants
// it); one that is a learner in PD's directory is never dropped here.
// Dropped, when PD's directory leaves this node out of the partition:
//   - at a conf_ver past the one the placeholder was ordered at: the add
//     was abandoned after its learner landed, or went elsewhere (d, the
//     directory as cached, will do: conf_ver only rises);
//   - not listing the partition at all, in a fresh read: merged away (ids
//     are never reused). Left, its range would refuse every CREATE_REPLICA
//     of the partition that absorbed it;
//   - in a fresh read, when it was made longer ago than PD's add timeout
//     and a margin of two heartbeats: the add was abandoned before its
//     learner landed, or a new PD leader found the partition healthy, and
//     nothing else would ever drop it.
func (n *Node) checkPlaceholders(ctx context.Context, c *pd.Client, pids []uint32, d *pd.Directory) {
	every := time.Duration(n.pdEvery.Load())
	if every <= 0 {
		every = 5 * time.Second
	}
	stale := c.AddTimeout() + 2*every
	var fresh *pd.Directory
	for _, pid := range pids {
		r, held, err := n.replicaRecord(pid)
		if err != nil || !held || r.State != ReplicaPlaceholder {
			continue
		}
		p, ok := d.Partitions[pid]
		if ok && n.leftOut(p) && p.ConfVer > r.ConfVer {
			n.dropPlaceholderNow(pid, fmt.Sprintf("PD shows it at conf_ver %d without this node; it was ordered at %d",
				p.ConfVer, r.ConfVer))
			continue
		}
		n.mu.RLock()
		since, known := n.placeholderSince[pid]
		n.mu.RUnlock()
		old := known && time.Since(since) >= stale
		if ok && !old {
			continue
		}
		// Absent, or old: decided on a fresh read, never on a cached one
		// that may predate the partition or its learner.
		if fresh == nil {
			if fresh, err = c.RefreshDirectory(ctx); err != nil {
				return // next tick
			}
		}
		switch p, ok := fresh.Partitions[pid]; {
		case !ok:
			n.dropPlaceholderNow(pid, "PD's directory no longer has the partition")
		case old && n.leftOut(p):
			n.dropPlaceholderNow(pid, fmt.Sprintf("it was made %v ago, past PD's add timeout and a margin (%v), "+
				"and PD shows it at conf_ver %d without this node", time.Since(since).Round(time.Second), stale, p.ConfVer))
		}
	}
}

// leftOut reports whether p's membership leaves this node out.
func (n *Node) leftOut(p pd.PartitionMeta) bool {
	return !slices.Contains(p.Voters, n.cfg.NodeID) && !slices.Contains(p.Learners, n.cfg.NodeID)
}

// dropPlaceholderNow drops placeholder pid, for why, and logs a failure:
// the next check tries again.
func (n *Node) dropPlaceholderNow(pid uint32, why string) {
	log.Printf("cluster: node %d: partition %d: %s; dropping the placeholder", n.cfg.NodeID, pid, why)
	if err := n.dropPlaceholder(pid); err != nil {
		log.Printf("cluster: node %d: partition %d: drop placeholder: %v", n.cfg.NodeID, pid, err)
	}
}

// leaderHeard is the leader g hears from, 0 for none. A stopped group hears
// nobody, though it still remembers whom it last heard -- possibly itself.
func leaderHeard(g *raftx.Group) uint64 {
	if g.Err() != nil {
		return 0
	}
	return g.LeaderID()
}

// withdrawRemoval clears a removal verdict PD's view led to. The ring was
// dropped meanwhile, so it is reset as lost through L: a subscriber behind
// that resyncs instead of reading a gap as quiet.
func (n *Node) withdrawRemoval(pid uint32) {
	n.mu.Lock()
	was := n.pdRemoved[pid]
	delete(n.pdRemoved, pid)
	delete(n.pdStrikes, pid)
	n.mu.Unlock()
	if !was {
		return
	}
	ts, err := n.closedTS(pid)
	if err != nil {
		ts = 0
	}
	log.Printf("cluster: node %d: partition %d: removal withdrawn; resetting its delta ring at %d",
		n.cfg.NodeID, pid, ts)
	n.notifyInstalled(pid, ts)
}

// pdSaysRemoved reports a standing removal verdict from checkRemovals.
func (n *Node) pdSaysRemoved(pid uint32) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.pdRemoved[pid]
}

// dropRemoved drops this node's replica of pid, removed from the
// partition at confVer: it stops the group, writes and syncs a tombstone
// at confVer, then drops the partition's rows and raft log. The tombstone
// goes before the wipe, so a crash midway leaves a tombstone over what is
// left -- never started again, and dropped at the next Open
// (dropLeftoverRemoved) -- not a replica that comes back.
//
// A merge acceptor that stopped short of a merge leaves its donor here:
// the donor is retired with it, tombstoned in the same synced batch and
// dropped after it, so the acceptor can be added back here from a copy;
// or, while PD's directory does not prove the merge yet, marked for
// checkRemovals to retire once it does (leftoverDonor).
//
// Its callers hold proof of the removal: the group applied a conf change
// without this node (OnConfChange), or PD's directory shows the partition
// at a conf_ver above the local one without it (checkRemovals). It
// refuses a placeholder, which is dropped as one (dropPlaceholder), and a
// replica created here after that removal.
//
// It takes the placeholder lock as dropPlaceholder does: dropping marks
// pid while the group stops, so a CREATE_REPLICA or a second drop is
// refused meanwhile, and placeMu is never held across the stop, so an
// install on the group's loop can finish rather than deadlock it.
func (n *Node) dropRemoved(pid uint32, confVer uint64) error {
	if !n.cfg.keepsRecords() {
		return fmt.Errorf("cluster: node %d keeps no replica records, so it cannot tombstone partition %d",
			n.cfg.NodeID, pid)
	}
	n.placeMu.Lock()
	r, ok, err := n.replicaRecord(pid)
	switch {
	case err != nil:
	case ok && r.State == ReplicaTombstone && r.ConfVer >= confVer:
		n.placeMu.Unlock()
		return nil // dropped already
	case ok && r.State == ReplicaPlaceholder:
		// It holds nothing, and raft takes no configuration into it that
		// leaves it out: PD's view drops it (checkPlaceholders).
		err = fmt.Errorf("cluster: partition %d is a placeholder here; it is dropped as one", pid)
	case ok && r.State != ReplicaTombstone && r.ConfVer > confVer:
		// Created here after that removal: the removal is not this
		// replica's.
		err = fmt.Errorf("cluster: partition %d was created here at conf_ver %d, after its removal at %d; not dropped",
			pid, r.ConfVer, confVer)
	case n.dropping[pid]:
		// A nested drop: OnConfChange's and checkRemovals' at once, or
		// one from a removal replayed as the re-add check below restarts
		// the group. It is refused and logged, not waited for; the drop
		// under way finishes the job, or, if it restarts the group
		// instead, a removal still standing is a group out of its own
		// configuration, which the next checkRemovals pass drops.
		err = fmt.Errorf("cluster: partition %d is being dropped already", pid)
	}
	if err != nil {
		n.placeMu.Unlock()
		return err
	}
	n.dropping[pid] = true
	n.placeMu.Unlock()
	defer func() {
		n.placeMu.Lock()
		delete(n.dropping, pid)
		n.placeMu.Unlock()
	}()

	g, _ := n.group(pid)
	n.stopGroup(pid)
	// A group that went on, past confVer, to a configuration holding this
	// node again was re-added before it stopped: it is a member, and is
	// started again, not wiped.
	if g != nil && g.ConfVer() > confVer && isMember(g.ConfState(), n.cfg.NodeID) {
		if err := n.startGroup(pid, Partition{}); err != nil {
			return fmt.Errorf("cluster: partition %d was re-added while it was dropped, and restarting it failed: %w", pid, err)
		}
		return fmt.Errorf("cluster: partition %d was re-added here at conf_ver %d; not dropped", pid, g.ConfVer())
	}
	// A donor this replica stopped short of absorbing goes with it:
	// retired in the tombstone's own batch when PD's directory proves the
	// merge, and otherwise left marked for checkRemovals to retire once it
	// does. Its group is stopped only once that batch is synced. See
	// leftoverDonor.
	var (
		donorOps []kv.Op
		retire   bool
		donor    uint32
	)
	if q, ok := n.stuckDonorFor(pid, g); ok {
		donor = q
		var d *pd.Directory
		if c := n.pd.Load(); c != nil {
			d = c.CachedDirectory()
		}
		switch n.leftoverDonor(d, pid, donor, confVer) {
		case donorRetire:
			retire = true
			donorOps = append(n.retiredOps(donor, 0), kv.Op{Key: kv.LeftoverDonorKey(donor), Delete: true})
		case donorUnproven:
			donorOps = []kv.Op{leftoverDonorOp(donor, pid, confVer)}
			log.Printf("cluster: node %d: partition %d stopped short of absorbing partition %d, and PD's directory "+
				"does not prove the merge yet; the donor is kept, and retired once it does", n.cfg.NodeID, pid, donor)
		case donorMoot:
			donorOps = []kv.Op{{Key: kv.LeftoverDonorKey(donor), Delete: true}}
		}
	}
	tomb := ReplicaRecord{State: ReplicaTombstone, ConfVer: confVer}
	// The group's count may be short -- a provisional one -- and a
	// tombstone below what PD has seen would let a stale order make a
	// placeholder here. PD's last reported conf_ver, from the cached
	// directory (no call to PD), is a floor: it only rises. Only the
	// stamp takes it; the re-add check above is the group's own.
	if c := n.pd.Load(); c != nil {
		if v, ok := c.CachedConfVer(pid); ok {
			tomb.ConfVer = max(tomb.ConfVer, v)
		}
	}
	n.placeMu.Lock()
	if r, ok, err := n.replicaRecord(pid); err == nil && ok && r.State == ReplicaTombstone {
		tomb.ConfVer = max(tomb.ConfVer, r.ConfVer)
	}
	if hook := n.removalBatchHook; hook != nil {
		err = hook(pid)
	}
	if err == nil {
		err = n.writeMeta(append([]kv.Op{replicaOp(pid, tomb)}, donorOps...))
	}
	if err == nil {
		err = n.data.Sync()
	}
	n.placeMu.Unlock()
	if err != nil {
		// Nothing was decided: the group runs again, so the next check
		// finds it -- and, stuck on a donor, the donor -- again, rather
		// than a replica no check looks at until the node restarts.
		if g != nil {
			if serr := n.startGroup(pid, Partition{}); serr != nil {
				log.Printf("cluster: node %d: partition %d: restart after a failed drop: %v", n.cfg.NodeID, pid, serr)
			}
		}
		return fmt.Errorf("cluster: tombstone removed partition %d: %w", pid, err)
	}
	if hook := n.removalTombstonedHook; hook != nil {
		if err := hook(pid); err != nil {
			return err
		}
	}
	// The donor retired in the batch is dropped whatever becomes of the
	// acceptor's drop: its mark went with the batch, so nothing else
	// would stop its group. Rows either leaves are dropped at the next
	// Open (dropLeftoverRemoved), both being tombstoned.
	stateErr := n.dropReplicaState(pid)
	if retire {
		if err := n.dropRetired(donor); err != nil {
			log.Printf("cluster: node %d: drop partition %d's leftover donor %d: %v", n.cfg.NodeID, pid, donor, err)
		}
	}
	if stateErr != nil {
		return fmt.Errorf("cluster: drop removed partition %d: %w", pid, stateErr)
	}
	n.mu.Lock()
	delete(n.pdRemoved, pid)
	delete(n.pdStrikes, pid)
	n.mu.Unlock()
	n.notifyDropped(pid)
	log.Printf("cluster: node %d: partition %d: removed from it at conf_ver %d; tombstoned, rows and raft log dropped",
		n.cfg.NodeID, pid, tomb.ConfVer)
	return nil
}

// stuckDonorOf reports the donor a merge acceptor's replica of pid
// stopped short of absorbing: its group g stopped waiting for it
// (applyMerge's donorWaitError). Such a replica leaves the donor's group,
// range record and rows behind. Their range overlaps pid's, so once pid
// is dropped they would refuse its re-add here, and nothing else retires
// them: the donor's peers retire their own replicas after the merge.
func stuckDonorOf(g *raftx.Group, pid uint32) (uint32, bool) {
	var stuck *donorWaitError
	if g == nil || !errors.As(g.Err(), &stuck) || stuck.into != pid {
		return 0, false
	}
	return stuck.from, true
}

// stuckDonorFor is the donor pid's replica here stopped short of
// absorbing: from the mark applyMerge left as it stopped (markStuck),
// which survives a restart that stops the group before it reaches the
// merge entry again, or else from g's own error.
func (n *Node) stuckDonorFor(pid uint32, g *raftx.Group) (uint32, bool) {
	marks, err := n.leftoverDonors()
	if err != nil {
		log.Printf("cluster: node %d: partition %d: read leftover donors: %v", n.cfg.NodeID, pid, err)
	}
	for _, m := range marks {
		if m.acceptor == pid {
			return m.donor, true
		}
	}
	return stuckDonorOf(g, pid)
}

// markStuck records, synced, that acceptor's replica here stopped short of
// absorbing donor at confVer. applyMerge calls it as it stops; the mark is
// what dropRemoved and checkRemovals act on (see markFate).
func (n *Node) markStuck(acceptor, donor uint32, confVer uint64) error {
	if !n.cfg.keepsRecords() {
		return nil
	}
	if err := n.writeMeta([]kv.Op{leftoverDonorOp(donor, acceptor, confVer)}); err != nil {
		return err
	}
	return n.data.Sync()
}

// marksAtCreate settles, for a CREATE_REPLICA of acceptor, the marks of
// donors an earlier replica of acceptor here stopped short of absorbing.
// cur is acceptor's record here, if held. It returns the ops for the
// placeholder's batch and the donors they retire.
//
// A mark is the earlier replica's only while acceptor's record is its
// tombstone, at or past the mark's conf_ver. Then:
//   - PD's cached directory proves the merge (leftoverDonor): the donor
//     is retired in the placeholder's batch, and the mark deleted;
//   - nothing is left of the donor: the mark is deleted;
//   - not proven: the mark is kept. A donor overlapping the order's range
//     then refuses it (the overlap check), PD sends it again, and a
//     check retires the donor once the directory proves the merge.
//
// Any other record of acceptor here is a live replica of it, which may yet
// absorb the donor for real: the mark is moot, and deleted.
func (n *Node) marksAtCreate(acceptor uint32, cur ReplicaRecord, held bool) ([]kv.Op, []uint32, error) {
	marks, err := n.leftoverDonors()
	if err != nil {
		return nil, nil, err
	}
	var (
		ops    []kv.Op
		retire []uint32
		d      *pd.Directory
	)
	if c := n.pd.Load(); c != nil {
		d = c.CachedDirectory()
	}
	for _, m := range marks {
		if m.acceptor != acceptor {
			continue
		}
		unmark := kv.Op{Key: kv.LeftoverDonorKey(m.donor), Delete: true}
		if !held || cur.State != ReplicaTombstone || cur.ConfVer < m.confVer {
			ops = append(ops, unmark)
			continue
		}
		switch n.leftoverDonor(d, acceptor, m.donor, cur.ConfVer) {
		case donorRetire:
			ops = append(ops, n.retiredOps(m.donor, 0)...)
			ops = append(ops, unmark)
			retire = append(retire, m.donor)
		case donorMoot:
			ops = append(ops, unmark)
		case donorUnproven:
			log.Printf("cluster: node %d: partition %d: CREATE_REPLICA finds partition %d left by its earlier "+
				"replica here, and PD's directory does not prove the merge yet; the donor is kept",
				n.cfg.NodeID, acceptor, m.donor)
		}
	}
	return ops, retire, nil
}

// donorFate is what leftoverDonor decides for a donor left behind.
type donorFate int

const (
	// donorUnproven: the donor is held here and the merge is not proven
	// yet; it is kept, and asked about again.
	donorUnproven donorFate = iota
	// donorRetire: the merge is proven; the donor is retired.
	donorRetire
	// donorMoot: nothing of the donor is left here to retire.
	donorMoot
)

// leftoverDonor decides the fate of donor, left here by acceptor's
// replica, removed at confVer, which stopped short of absorbing it.
//
// The proof is PD's record of acceptor in d at confVer or past it. The
// removal came after the merge in acceptor's log -- the replica applied
// everything before the merge entry, and the removal raised the conf_ver
// past the replica's -- so that record has acceptor's range after the
// merge. The donor's own range record must lie inside it, and d must not
// list the donor. Short of that nothing is retired on a guess: the
// directory may be older than the merge's record in it, or the merge may
// have been rejected and the donor live on.
//
// acceptor's tombstone must be written before the donor is retired, or in
// one batch with it, as dropRemoved does: a donor retired while acceptor
// could still start here would have it apply the merge from a donor that
// is gone, and absorb nothing.
func (n *Node) leftoverDonor(d *pd.Directory, acceptor, donor uint32, confVer uint64) donorFate {
	if r, ok, err := n.replicaRecord(donor); err == nil && (!ok || r.State != ReplicaNormal) {
		return donorMoot
	}
	if has, err := n.hasRangeRecord(donor); err == nil && !has {
		return donorMoot
	}
	if d == nil {
		return donorUnproven
	}
	p, ok := d.Partitions[acceptor]
	if _, listed := d.Partitions[donor]; !ok || listed || p.ConfVer < confVer || p.Range.Empty() {
		return donorUnproven
	}
	qr, err := n.Range(donor)
	if err != nil || qr.Empty() || qr.Lo < p.Range.Lo || qr.Hi > p.Range.Hi {
		return donorUnproven
	}
	log.Printf("cluster: node %d: partition %d stopped short of absorbing partition %d, whose range [%d,%d) "+
		"is inside its range [%d,%d) in PD's directory at conf_ver %d; the donor is retired",
		n.cfg.NodeID, acceptor, donor, qr.Lo, qr.Hi, p.Range.Lo, p.Range.Hi, p.ConfVer)
	return donorRetire
}

// leftoverDonorOp marks donor as left here by acceptor's replica, stopped
// or removed at confVer. See kv.TagLeftoverDonor.
func leftoverDonorOp(donor, acceptor uint32, confVer uint64) kv.Op {
	v := binary.BigEndian.AppendUint32(nil, acceptor)
	return kv.Op{Key: kv.LeftoverDonorKey(donor), Val: binary.BigEndian.AppendUint64(v, confVer)}
}

// leftoverMark is one donor an acceptor replica here stopped short of
// absorbing.
type leftoverMark struct {
	donor, acceptor uint32
	confVer         uint64
}

// leftoverDonors reads every leftover-donor mark.
func (n *Node) leftoverDonors() ([]leftoverMark, error) {
	var out []leftoverMark
	err := n.data.ViewAt(0, func(x *kv.Txn) error {
		return x.ScanPrefix(kv.LeftoverDonorPrefix(), func(k, v []byte) error {
			if len(v) != 12 {
				return fmt.Errorf("cluster: leftover donor %d's mark is %d bytes, want 12", kv.MetaPIDOf(k), len(v))
			}
			out = append(out, leftoverMark{
				donor: kv.MetaPIDOf(k), acceptor: binary.BigEndian.Uint32(v),
				confVer: binary.BigEndian.Uint64(v[4:]),
			})
			return nil
		})
	})
	return out, err
}

// markFate decides a mark checkRemovals finds. It is acted on only for
// the replica of the acceptor that stopped:
//   - its record a tombstone at or past the mark's conf_ver: removed, so
//     the donor's fate is leftoverDonor's, with PD's record of the
//     acceptor needed at the tombstone's conf_ver or past it;
//   - still running here stuck on that donor, or being dropped: kept,
//     for its removal;
//   - anything else -- running again, a placeholder made here since, or
//     no record -- is a different replica of the acceptor, which may yet
//     absorb the donor for real: the mark is moot, and the donor is kept.
func (n *Node) markFate(m leftoverMark, d *pd.Directory) donorFate {
	r, ok, err := n.replicaRecord(m.acceptor)
	switch {
	case err != nil:
		return donorUnproven
	case ok && r.State == ReplicaTombstone && r.ConfVer >= m.confVer:
		return n.leftoverDonor(d, m.acceptor, m.donor, r.ConfVer)
	case ok && r.State == ReplicaNormal:
		g, _ := n.group(m.acceptor)
		if q, stuck := stuckDonorOf(g, m.acceptor); stuck && q == m.donor {
			return donorUnproven
		}
		n.placeMu.Lock()
		dropping := n.dropping[m.acceptor]
		n.placeMu.Unlock()
		if dropping {
			return donorUnproven // its drop decides, or leaves the mark
		}
	}
	return donorMoot
}

// retireLeftoverDonors asks again, of PD's directory d, about each marked
// donor (markFate): one now proven is retired, its mark deleted in the
// same synced batch, and its group stopped only after that; a moot mark
// is deleted, and its donor kept; any other is asked about at the next
// check.
func (n *Node) retireLeftoverDonors(marks []leftoverMark, d *pd.Directory) {
	for _, m := range marks {
		var ops []kv.Op
		retire := false
		switch n.markFate(m, d) {
		case donorUnproven:
			continue
		case donorRetire:
			ops, retire = n.retiredOps(m.donor, 0), true
		}
		ops = append(ops, kv.Op{Key: kv.LeftoverDonorKey(m.donor), Delete: true})
		n.placeMu.Lock()
		err := n.writeMeta(ops)
		if err == nil {
			err = n.data.Sync()
		}
		n.placeMu.Unlock()
		if err == nil && retire {
			err = n.dropRetired(m.donor)
		}
		if err != nil {
			log.Printf("cluster: node %d: retire partition %d, left by partition %d: %v",
				n.cfg.NodeID, m.donor, m.acceptor, err)
		}
	}
}

// dropRemovedLater runs dropRemoved off the group's apply loop, which
// OnConfChange runs on and which the drop's stop waits for. Counted in
// loops, so Close waits for it; not started once Close has begun, and the
// next start's checkRemovals (or OnConfChange, on a replay) finds the
// removal again.
//
// A group applying its removal as it starts -- a replay -- is not yet one
// of groups, and a drop now would wipe the rows under it and leave it
// running: the removal waits in removedPending, and startGroup drops it
// once the group is there to stop.
func (n *Node) dropRemovedLater(pid uint32, confVer uint64) {
	n.mu.Lock()
	select {
	case <-n.gcOff:
		n.mu.Unlock()
		return
	default:
	}
	if _, running := n.groups[pid]; !running {
		n.removedPending[pid] = max(n.removedPending[pid], confVer)
		n.mu.Unlock()
		return
	}
	n.loops.Add(1)
	n.mu.Unlock()
	go func() {
		defer n.loops.Done()
		if err := n.dropRemoved(pid, confVer); err != nil {
			log.Printf("cluster: node %d: partition %d: drop after its removal: %v", n.cfg.NodeID, pid, err)
		}
	}()
}

// dropLeftoverRemoved drops, at Open, the rows and raft log a tombstoned
// partition left: a crash between dropRemoved's tombstone and its wipe
// leaves them. Each is looked for first, so a clean store costs a seek
// per tombstone.
func (n *Node) dropLeftoverRemoved() error {
	recs, err := n.replicaRecords()
	if err != nil {
		return err
	}
	for pid, r := range recs {
		if r.State != ReplicaTombstone {
			continue
		}
		var rows bool
		if err := n.data.ViewAt(0, func(x *kv.Txn) error {
			_, _, ok, err := x.FirstAndLastKeys(kv.PartitionPrefix(pid))
			rows = ok
			return err
		}); err != nil {
			return err
		}
		logHeld, err := n.raft.HoldsGroup(uint64(pid))
		if err != nil {
			return err
		}
		if !rows && !logHeld {
			continue
		}
		if err := n.dropReplicaState(pid); err != nil {
			return fmt.Errorf("cluster: drop tombstoned partition %d's leftovers: %w", pid, err)
		}
		log.Printf("cluster: node %d: partition %d is tombstoned at conf_ver %d; dropped the rows (%v) and raft log (%v) it left",
			n.cfg.NodeID, pid, r.ConfVer, rows, logHeld)
	}
	return nil
}
