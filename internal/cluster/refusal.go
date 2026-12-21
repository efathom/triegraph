package cluster

import (
	"errors"
	"log"

	"triegraph/internal/raftx"
)

// refuse stops this node for good on PD's refusal of its store: a retired
// id, or a data directory PD does not know under this id (see
// pd.ErrStoreRefused). Every PD gives the same answer, so there is nothing
// to retry, and a node that went on running would vote in its groups
// under an id whose earlier votes it has lost.
//
// It stops every group, so the node neither votes nor serves, and closes
// PDRefused, on which the process exits non-zero (see triegraphd). The
// stores stay open for Close. The groups are stopped from a goroutine of
// their own: refuse runs on the heartbeat loop, which Close waits for, and
// must not wait on anything in turn.
func (n *Node) refuse(err error) {
	n.refuseOnce.Do(func() {
		log.Printf("cluster: node %d: ERROR: PD refuses this store; stopping it: %v", n.cfg.NodeID, err)
		n.refusal = err
		close(n.refused)
		go n.stopGroups()
	})
}

// stopGroups stops and forgets every group this node runs.
func (n *Node) stopGroups() {
	n.mu.Lock()
	groups := make([]*raftx.Group, 0, len(n.groups))
	for _, g := range n.groups {
		groups = append(groups, g)
	}
	n.groups = map[uint32]*raftx.Group{}
	n.mu.Unlock()
	for _, g := range groups {
		g.Stop()
	}
}

// PDRefused is closed once PD has refused this store; the node has then
// stopped its groups and should be closed, and the process should exit
// with an error. PDRefusal says why.
func (n *Node) PDRefused() <-chan struct{} { return n.refused }

// PDRefusal is PD's refusal of this store, or nil if there has been none.
func (n *Node) PDRefusal() error {
	select {
	case <-n.refused:
		return n.refusal
	default:
		return nil
	}
}

// ErrRefused refuses work, a group's start among it, once PD has refused
// this store.
var ErrRefused = errors.New("cluster: PD refused this store")
