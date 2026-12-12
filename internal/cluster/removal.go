package cluster

import (
	"context"
	"log"
	"slices"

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
// removed node never does -- so a healthy node costs PD nothing. A
// partition PD's directory places elsewhere (a leader that is not this
// node, and a membership without it) on removalStrikes consecutive checks
// is treated as removed: RemovedFrom reports it and the drop listeners
// fire. The verdict is withdrawn if the group hears a leader again or PD
// lists this node again; its ring is then reset, so a subscriber resyncs
// rather than miss what it lost while dropped.
func (n *Node) checkRemovals(ctx context.Context, c *pd.Client) {
	type cand struct {
		pid     uint32
		leader  uint64
		verdict bool
		strikes int
	}
	var cands []cand
	for _, pid := range n.Partitions() {
		g, err := n.group(pid)
		if err != nil || !isMember(g.ConfState(), n.cfg.NodeID) {
			continue // not running, or the removal applied here already
		}
		n.mu.RLock()
		verdict, strikes := n.pdRemoved[pid], n.pdStrikes[pid]
		n.mu.RUnlock()
		lead := leaderHeard(g)
		if lead != 0 && !verdict && strikes == 0 {
			continue
		}
		cands = append(cands, cand{pid, lead, verdict, strikes})
	}
	if len(cands) == 0 {
		return
	}
	d, err := c.Directory(ctx)
	if err != nil {
		return // next tick
	}
	self := n.cfg.NodeID
	for _, cd := range cands {
		p, ok := d.Partitions[cd.pid]
		elsewhere := ok && p.Leader != 0 && p.Leader != self &&
			!slices.Contains(p.Voters, self) && !slices.Contains(p.Learners, self)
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
