package server

import (
	"context"

	"triegraph/internal/index"
	"triegraph/internal/kv"
)

// RebuildSnapshot scans every TagAdjOut key in the partition and builds a
// fresh Tier-1 Ring, swapping it in under a mutex and closing the previous
// one. Readers hold their own arena pin per cursor, so the old snapshot
// stays mapped until the last in-flight query is done with it.
//
// The dirty set is cleared BEFORE the scan, not after. A write that commits
// while the scan is running would otherwise fall in the gap: too late for
// the scan to see it, too early to survive the clear, and the vertex would
// look clean while the snapshot was missing its newest edge. Clearing first
// means such a write re-marks itself and the worst case is a vertex that
// reads through to Badger unnecessarily.
//
// M1 rebuilds on demand (tests and triegraph-bench load); wiring it to
// Badger's compaction callback is M2 work.
func (n *Node) RebuildSnapshot(ctx context.Context) error {
	n.snapMu.Lock()
	n.dirty = map[uint64]struct{}{}
	n.snapMu.Unlock()

	var b index.RingBuilder
	// The scan visits every edge once, so it is also where the per-direction
	// degree statistics are recomputed: counting distinct sources per edge
	// type needs a full pass, and this is the only one the node makes.
	outSrc := map[uint16]map[uint64]struct{}{}
	inSrc := map[uint16]map[uint64]struct{}{}
	note := func(m map[uint16]map[uint64]struct{}, etype uint16, vid uint64) {
		s := m[etype]
		if s == nil {
			s = map[uint64]struct{}{}
			m[etype] = s
		}
		s[vid] = struct{}{}
	}
	if err := n.store.ViewAt(0, func(x *kv.Txn) error {
		return x.ScanPrefix(kv.AdjOutPrefix(n.pid, 0, 0)[:kv.HdrLen], func(k, v []byte) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}
			if len(k) < kv.AdjKeyLen {
				return nil
			}
			pid, tag, src, etype, dst, _ := kv.ParseAdjKey(k)
			if pid != n.pid || tag != kv.TagAdjOut {
				return nil
			}
			b.Add(src, etype, dst)
			note(outSrc, etype, src)
			note(inSrc, etype, dst)
			return nil
		})
	}); err != nil {
		return err
	}

	if err := n.store.Update(func(x *kv.Txn) error {
		for et, s := range outSrc {
			if err := x.SetCounter(kv.OutSourceCountKey(n.pid, et), uint64(len(s))); err != nil {
				return err
			}
		}
		for et, s := range inSrc {
			if err := x.SetCounter(kv.InSourceCountKey(n.pid, et), uint64(len(s))); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}

	ring, err := b.Build()
	if err != nil {
		return err
	}

	n.snapMu.Lock()
	old := n.snapshot
	n.snapshot = ring
	oldDelta := n.delta
	n.delta = nil
	n.snapMu.Unlock()

	if oldDelta != nil {
		oldDelta.Close()
	}
	if old != nil {
		old.Close()
	}
	return nil
}

// SnapshotEdges reports how many edges the current snapshot holds.
func (n *Node) SnapshotEdges() int {
	n.snapMu.RLock()
	defer n.snapMu.RUnlock()
	if n.snapshot == nil {
		return 0
	}
	return n.snapshot.Edges()
}

// DirtyVertices reports how many vertices have been written since the last
// snapshot rebuild — the vertices that must read through to Badger.
func (n *Node) DirtyVertices() int {
	n.snapMu.RLock()
	defer n.snapMu.RUnlock()
	return len(n.dirty)
}
