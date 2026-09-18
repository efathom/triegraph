package server

import (
	"context"
	"math/rand/v2"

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
// writeDerived writes state the rebuild recomputed -- the per-direction
// degree counters -- which is derived from the graph rather than part of
// it.
//
// On a managed store it needs a commit timestamp. MaxVersion+1 is the
// conservative choice rather than a demonstrated requirement, and the
// distinction is worth recording: writing at a low fixed version still
// reads back correctly today, because the planner reads these at latest
// (localStats uses ViewAt(0), which on a managed store is MaxUint64) and
// Badger lets a later write at the same version win.
//
// What it protects against is reclamation. A derived value written at a
// low version becomes eligible for collection as soon as the safe point
// passes it, and the planner would then find no counter at all rather
// than a stale one. That failure needs compaction to actually run, so it
// is argued rather than tested -- but a counter above every live read is
// free to produce (one MaxVersion call per rebuild, next to a full scan)
// and cannot be collected out from under a reader.
func (n *Node) writeDerived(fn func(*kv.Txn) error) error { return n.store.UpdateAuto(fn) }

// RebuildSnapshot rebuilds the Tier-1 snapshot from the latest state.
func (n *Node) RebuildSnapshot(ctx context.Context) error {
	return n.RebuildSnapshotAt(ctx, 0)
}

// RebuildSnapshotAt rebuilds the Tier-1 snapshot as of readTS.
//
// The timestamp matters because the rebuild SCANS: with none, a managed
// store reads each key at whatever was latest when the scan reached it,
// and the resulting Ring is a graph that never existed -- one edge as of
// one instant, another as of a later one. That is the inconsistency this
// work removes from queries, and a snapshot without a timestamp would
// hand it to every analytics run instead.
//
// Zero means latest, which is what an unmanaged store has and what every
// caller predating managed mode wants.
func (n *Node) RebuildSnapshotAt(ctx context.Context, readTS uint64) error {
	n.snapMu.Lock()
	n.dirty = map[uint64]struct{}{}
	// Writes landing between here and the publish below may be missing
	// from the Ring this builds, so they must keep marking themselves even
	// though no snapshot is published yet. See Node.tracksDirt.
	n.rebuilding = true
	n.snapMu.Unlock()
	defer func() {
		n.snapMu.Lock()
		n.rebuilding = false
		n.snapMu.Unlock()
	}()

	var b index.RingBuilder
	// Size the builder from the edge counters before scanning. The hint
	// only saves append doubling -- a wrong hint builds the same snapshot
	// -- but at 158M edges that slack is gigabytes, and the counters are
	// already maintained per edge type by SetEdgeOut. A failure to read
	// them is not worth failing a rebuild for: the builder grows anyway.
	if etypes, err := n.edgeTypes(); err == nil {
		if edges, err := n.rawEdgeCount(etypes); err == nil {
			b.Grow(int(edges))
		}
	}

	// The scan visits every edge once, so it is also where the per-direction
	// degree statistics are recomputed: counting distinct sources per edge
	// type needs a full pass, and this is the only one the node makes.
	//
	// The two counters are held as bitmaps, not as maps of vids: a
	// map[uint64]struct{} costs about fifty bytes a member, and at 31M
	// vertices across a handful of edge types that is several gigabytes
	// held for the whole scan. It is what ran a scale-10 rebuild out of
	// memory after the load itself had finished.
	outSrc := map[uint16]*vidSet{}
	inSrc := map[uint16]*vidSet{}
	note := func(m map[uint16]*vidSet, etype uint16, vid uint64) {
		s := m[etype]
		if s == nil {
			s = newVIDSet()
			m[etype] = s
		}
		s.add(vid)
	}
	if err := n.store.ViewAt(readTS, func(x *kv.Txn) error {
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

	writeCounters := func(x *kv.Txn) error {
		for et, s := range outSrc {
			if err := x.SetCounter(kv.OutSourceCountKey(n.pid, et), uint64(s.len())); err != nil {
				return err
			}
		}
		for et, s := range inSrc {
			if err := x.SetCounter(kv.InSourceCountKey(n.pid, et), uint64(s.len())); err != nil {
				return err
			}
		}
		return nil
	}
	if err := n.writeDerived(writeCounters); err != nil {
		return err
	}

	ring, err := b.Build()
	if err != nil {
		return err
	}

	n.snapMu.Lock()
	old := n.snapshot
	n.snapshot = ring
	n.snapshotTS = readTS
	oldDelta := n.delta
	n.delta = nil
	// The table belongs to the snapshot it was sampled from, so it goes out
	// with that snapshot rather than being left to answer for a graph it has
	// never seen. Until the follow-on build publishes a new one, walks are
	// live -- correct, and slower.
	oldWalks := n.walks
	n.walks = nil
	n.walkEpoch++
	epoch := n.walkEpoch
	n.snapMu.Unlock()

	if oldDelta != nil {
		oldDelta.Close()
	}
	if old != nil {
		old.Close()
	}
	for _, t := range oldWalks {
		t.Close()
	}

	// The Ring is published FIRST and the walk table is built after it, in a
	// goroutine, because a rebuild is something queries wait on and a cache
	// is not worth lengthening it for. Queries served in between find no
	// table and walk live, which is safe for exactly the reason the miss path
	// exists: an absent table and a stale one are indistinguishable to a
	// caller, and both resolve to a live walk. So an in-progress build is a
	// longer miss window, not a new failure mode.
	n.startWalkTableBuild(ring, epoch)
	return nil
}

// SnapshotTS is the read timestamp the current Tier-1 snapshot was built
// at; 0 when there is none, or when it was built at latest (which is all
// an unmanaged store can offer).
func (n *Node) SnapshotTS() uint64 {
	n.snapMu.RLock()
	defer n.snapMu.RUnlock()
	return n.snapshotTS
}

// WalkTableWalks is how many endpoints are pre-sampled per start vertex, and
// WalkTableAlpha the termination probability they are sampled at.
//
// Alpha must match what the reader uses. A table sampled at a different alpha
// estimates a different quantity and nothing downstream can tell, so it is a
// constant here rather than a knob until there is a reader that needs to
// negotiate it.
const (
	WalkTableWalks = 64
	WalkTableAlpha = 0.2
)

// startWalkTableBuild samples a walk table for ring and publishes it when it
// is done, unless the node has been closed or the snapshot has moved on
// underneath it.
//
// A build that fails does NOT fail the rebuild and does not roll anything
// back. It leaves the node with no table, which is the same state a query
// sees while a build is still running, and every walk resolves live. That is
// the whole design: degrading to correct-and-slower is the only failure mode
// a walk table is allowed to have.
func (n *Node) startWalkTableBuild(ring *index.Ring, epoch uint64) {
	done := make(chan struct{})

	n.snapMu.Lock()
	if n.closed {
		n.snapMu.Unlock()
		close(done)
		return
	}
	build := n.walkBuild
	n.walkDone = done
	n.snapMu.Unlock()

	if build == nil {
		build = buildWalkTables
	}

	go func() {
		defer close(done)
		tbls, err := build(ring, epoch)

		n.snapMu.Lock()
		defer n.snapMu.Unlock()
		// Drop the table if the node closed, or if another rebuild has
		// already moved the snapshot on: publishing it then would answer
		// walks over a graph that no longer exists, which is the one thing
		// worse than a miss.
		if err != nil || n.closed || n.walkEpoch != epoch {
			n.walkErr = err
			for _, t := range tbls {
				t.Close()
			}
			return
		}
		n.walkErr = nil
		n.walks = tbls
	}()
}

// buildWalkTables samples one table per edge type the snapshot actually
// holds. A partial failure fails the whole set: half a set is a graph where
// some edge types answer from a table and others do not, which is a
// difference in accuracy no caller asked for and none can see.
func buildWalkTables(r *index.Ring, epoch uint64) (map[uint16]*index.WalkTable, error) {
	out := map[uint16]*index.WalkTable{}
	for _, et := range r.OutEtypes() {
		t, err := index.BuildWalkTable(r, index.WalkTableConfig{
			Etype: et, Alpha: WalkTableAlpha, WalksPerVertex: WalkTableWalks, Epoch: epoch,
		}, newSeededRand(epoch))
		if err != nil {
			for _, done := range out {
				done.Close()
			}
			return nil, err
		}
		out[et] = t
	}
	return out, nil
}

// newSeededRand seeds a table build from its epoch, per the project rule that
// randomness is always seeded: the same snapshot rebuilt at the same epoch
// samples the same walks, so a surprising estimate can be reproduced rather
// than blamed on the sampler.
func newSeededRand(epoch uint64) *rand.Rand {
	return rand.New(rand.NewPCG(epoch, 0x5115_a1c0))
}

// WalkTable returns the current snapshot's pre-sampled walk table for one
// edge type, or nil when there is none -- no rebuild yet, a build still
// running, a build that failed, or no edges of that type. Nil is an ordinary
// answer and the caller's response to it is to walk live.
func (n *Node) WalkTable(etype uint16) *index.WalkTable {
	n.snapMu.RLock()
	defer n.snapMu.RUnlock()
	return n.walks[etype]
}

// WalkTables reports how many edge types the current snapshot has a table for.
func (n *Node) WalkTables() int {
	n.snapMu.RLock()
	defer n.snapMu.RUnlock()
	return len(n.walks)
}

// setWalkBuild replaces the table builder. Test-only, and under the lock
// because a build goroutine reads the field.
func (n *Node) setWalkBuild(f func(*index.Ring, uint64) (map[uint16]*index.WalkTable, error)) {
	n.snapMu.Lock()
	defer n.snapMu.Unlock()
	n.walkBuild = f
}

// walkTableSettled returns a channel closed when the in-flight build
// finishes, or nil when none is running. Unexported: production has no reason
// to wait on a cache, and tests need to observe a build that is deliberately
// asynchronous.
func (n *Node) walkTableSettled() <-chan struct{} {
	n.snapMu.RLock()
	defer n.snapMu.RUnlock()
	return n.walkDone
}

// WaitWalkTables blocks until the walk-table build that follows the last
// RebuildSnapshot has finished -- published a table or failed -- or ctx
// ends. It returns at once when no build is in flight.
//
// A serving node never needs this: the miss path walks live. A benchmark
// does, because the build shares the cores with whatever is being timed
// and on a large graph it outlasts any fixed grace period -- on
// ogbn-products it runs for minutes after the Ring is published.
func (n *Node) WaitWalkTables(ctx context.Context) error {
	done := n.walkTableSettled()
	if done == nil {
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// walkTableErr reports the last build failure, for diagnosis only.
func (n *Node) walkTableErr() error {
	n.snapMu.RLock()
	defer n.snapMu.RUnlock()
	return n.walkErr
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
