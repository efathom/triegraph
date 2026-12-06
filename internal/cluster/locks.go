package cluster

import (
	"bytes"
	"errors"
	"fmt"
	"sort"
	"sync"

	"triegraph/internal/kv"
	"triegraph/internal/txn"
)

// This file keeps, per partition, the direct-mode transaction locks this
// replica holds, and from them the partition's PUBLISHED closed timestamp:
//
//	ClosedTS = min(newest applied store timestamp, oldest held lock's start - 1)
//
// Raw L (newestTS) promises that nothing this partition applies later is
// stamped at or below it, and requireFresh enforces that for store
// timestamps. A direct commit, though, lands its ROWS at commit_ts, which
// can be below raw L: commit_ts is minted before the commit's own entry
// reaches the log, and closes and Node.Writes keep moving raw L meanwhile.
// What makes those rows safe to land there is the lock: a transaction with
// commit_ts below a reader's timestamp r has start_ts below r too, so while
// its lock is held the published L stays below r, and a reader settled at r
// waits for it. Everything that reads "closed" — Settle, the delta stream's
// watermark, snapshot builds — reads published L. See the M5-1 design's
// "read gate".
//
// The index mirrors the lock records in the store. It is updated only at
// apply, after the batch carrying the lock writes has landed and before L
// advances past it, and rebuilt from the store wherever a partition's rows
// change wholesale: at startup, after a snapshot install, a split and a
// merge.

// HeldLock is one direct-mode lock a partition holds: the row key it locks
// and the lock record staged there.
type HeldLock struct {
	Key  []byte
	Lock txn.Lock
}

// lockIndex is a node's in-memory view of the direct locks each of its
// partitions holds.
type lockIndex struct {
	mu    sync.RWMutex
	parts map[uint32]*partLocks
}

// partLocks is one partition's locks, and how many are held at each start
// timestamp: a partition holds locks of few transactions at once, so the
// oldest is a scan of the distinct start timestamps, not of every lock.
type partLocks struct {
	byKey   map[string]txn.Lock
	byStart map[uint64]int
}

func newLockIndex() *lockIndex {
	return &lockIndex{parts: map[uint32]*partLocks{}}
}

func (ix *lockIndex) part(pid uint32) *partLocks {
	p, ok := ix.parts[pid]
	if !ok {
		p = &partLocks{byKey: map[string]txn.Lock{}, byStart: map[uint64]int{}}
		ix.parts[pid] = p
	}
	return p
}

// add records a lock on key, replacing any it held. ix.mu is held.
func (ix *lockIndex) add(pid uint32, key []byte, l txn.Lock) {
	p := ix.part(pid)
	k := string(key)
	if old, ok := p.byKey[k]; ok {
		p.dropStart(old.StartTS)
	}
	p.byKey[k] = l
	p.byStart[l.StartTS]++
}

// remove forgets key's lock, if it has one. ix.mu is held.
func (ix *lockIndex) remove(pid uint32, key []byte) {
	p, ok := ix.parts[pid]
	if !ok {
		return
	}
	k := string(key)
	old, ok := p.byKey[k]
	if !ok {
		return
	}
	delete(p.byKey, k)
	p.dropStart(old.StartTS)
}

func (p *partLocks) dropStart(ts uint64) {
	if p.byStart[ts] <= 1 {
		delete(p.byStart, ts)
		return
	}
	p.byStart[ts]--
}

// oldest is the smallest start timestamp among pid's held locks.
func (ix *lockIndex) oldest(pid uint32) (startTS uint64, ok bool) {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	p, found := ix.parts[pid]
	if !found {
		return 0, false
	}
	for ts := range p.byStart {
		if !ok || ts < startTS {
			startTS, ok = ts, true
		}
	}
	return startTS, ok
}

// held reports whether key holds a direct lock in pid.
func (ix *lockIndex) held(pid uint32, key []byte) bool {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	p, ok := ix.parts[pid]
	if !ok {
		return false
	}
	_, ok = p.byKey[string(key)]
	return ok
}

// deleting reports whether key is a row a vertex owns (its stub, a
// property, an adjacency half, a label-index row) whose vertex's stub holds
// a transaction's delete lock.
func (ix *lockIndex) deleting(pid uint32, key []byte) bool {
	vid, ok := kv.OwnerVID(key)
	if !ok {
		return false
	}
	switch kv.Tag(key[kv.PIDLen]) {
	case kv.TagVertexStub, kv.TagVertexProp, kv.TagAdjOut, kv.TagAdjIn, kv.TagLabelIndex:
	default:
		return false
	}
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	p, ok := ix.parts[pid]
	if !ok {
		return false
	}
	l, ok := p.byKey[string(kv.VertexStubKey(pid, vid))]
	return ok && l.Kind == txn.KindDelete
}

// count is how many direct locks pid holds.
func (ix *lockIndex) count(pid uint32) int {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	if p, ok := ix.parts[pid]; ok {
		return len(p.byKey)
	}
	return 0
}

// inRange reports whether pid holds a direct lock on a row owned by a
// vertex in [lo, hi): a row a split at lo would move.
//
// It cannot see a lock on an external-id entry (tag 0x0A): OwnerVID finds
// no vertex in that key, because the vertex is in the staged value. That is
// safe only because of an invariant the writers keep (internal/server
// txwrites.go): every ext-id write is buffered with a write to a row OF THE
// SAME VERTEX in the same partition, in the same transaction -- the stub
// on CREATE and DELETE, the id property on SET n.id, a label-index row on
// a label change -- so a lock that would move is always among the locks
// this sees. A writer that changed an ext-id entry alone would break that,
// and its lock would stay behind in the parent when the entry moved.
func (ix *lockIndex) inRange(pid uint32, lo, hi uint64) bool {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	p, ok := ix.parts[pid]
	if !ok {
		return false
	}
	for k := range p.byKey {
		if vid, ok := kv.OwnerVID([]byte(k)); ok && vid >= lo && vid < hi {
			return true
		}
	}
	return false
}

// list returns pid's held locks in key order. The slices are copies.
func (ix *lockIndex) list(pid uint32) []HeldLock {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	p, ok := ix.parts[pid]
	if !ok {
		return nil
	}
	out := make([]HeldLock, 0, len(p.byKey))
	for k, l := range p.byKey {
		out = append(out, HeldLock{Key: []byte(k), Lock: l})
	}
	sort.Slice(out, func(i, j int) bool { return bytes.Compare(out[i].Key, out[j].Key) < 0 })
	return out
}

// rebuild replaces pid's entries with the direct locks the store holds.
func (ix *lockIndex) rebuild(pid uint32, x *kv.Txn) error {
	fresh := &partLocks{byKey: map[string]txn.Lock{}, byStart: map[uint64]int{}}
	if err := txn.DirectLocks(x, pid, func(key []byte, l txn.Lock) error {
		fresh.byKey[string(key)] = l
		fresh.byStart[l.StartTS]++
		return nil
	}); err != nil {
		return err
	}
	ix.mu.Lock()
	defer ix.mu.Unlock()
	ix.parts[pid] = fresh
	return nil
}

// forget drops pid's entries: its rows are gone from this node.
func (ix *lockIndex) forget(pid uint32) {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	delete(ix.parts, pid)
}

// note applies a landed batch's lock writes to the index: a lock slot set
// to a direct lock adds it, a lock slot deleted (or overwritten by a
// Percolator lock) removes it. Every batch that can carry a lock goes
// through landApplied, which calls this after the batch is durable and
// before L moves past it.
func (ix *lockIndex) note(pid uint32, ops []kv.Op) error {
	prefix := kv.LockKey(pid, nil)
	ix.mu.Lock()
	defer ix.mu.Unlock()
	for _, op := range ops {
		if !bytes.HasPrefix(op.Key, prefix) {
			continue
		}
		key := op.Key[len(prefix):]
		if op.Delete {
			ix.remove(pid, key)
			continue
		}
		l, err := txn.DecodeLock(op.Val)
		if err != nil {
			// The batch has landed; an index that skipped this lock would
			// publish an L the lock should be holding back.
			return fmt.Errorf("cluster: partition %d: lock on %x: %w", pid, key, err)
		}
		if !l.Direct {
			ix.remove(pid, key)
			continue
		}
		ix.add(pid, key, l)
	}
	return nil
}

// rebuildLocks reloads pid's lock index from the store, at latest.
func (n *Node) rebuildLocks(pid uint32) error {
	if err := n.data.ViewAt(0, func(x *kv.Txn) error { return n.locks.rebuild(pid, x) }); err != nil {
		return fmt.Errorf("cluster: partition %d: rebuild lock index: %w", pid, err)
	}
	return nil
}

// closedTS is pid's published closed timestamp, without the hosting check.
// Raw L is read before the locks: apply adds a lock before it advances L
// and removes one only after the commit's rows have landed, so either order
// of a concurrent apply leaves this answer safe.
//
// It never goes back. A prewrite applied after v was published has a start
// that may be below v, but its commit_ts is minted after the prewrite
// applied -- after every entry before it in the log was stamped -- so above
// v: nothing will ever land at or below a published value, and a reader
// settled at v need not wait for it. So the published value is the max of
// every answer given. Kept in memory only: after a restart it starts again
// from min(raw L, oldest lock - 1), which is as sound.
func (n *Node) closedTS(pid uint32) (uint64, error) {
	l, err := n.newestTS(pid)
	if err != nil {
		return 0, err
	}
	if oldest, ok := n.locks.oldest(pid); ok && oldest-1 < l {
		l = oldest - 1
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if p := n.published[pid]; p > l {
		return p, nil
	}
	n.published[pid] = l
	return l, nil
}

// ClosedTS is pid's published closed timestamp: everything stamped at or
// below it has applied here, and no transaction holding a lock here can
// still commit at or below it. It is raw L held back below the oldest
// held lock's start timestamp. Zero on an unmanaged store.
func (n *Node) ClosedTS(pid uint32) (uint64, error) {
	if _, err := n.group(pid); err != nil {
		return 0, err
	}
	return n.closedTS(pid)
}

// HeldLocks lists the direct-mode locks pid holds on this replica, in key
// order, as of the last entry it applied.
func (n *Node) HeldLocks(pid uint32) []HeldLock {
	return n.locks.list(pid)
}

// ErrLocksHeld is the verdict on a split or a merge's seal while a direct
// transaction holds a lock on a row that would move. A moved lock keeps
// naming its row under the old partition's key, so a commit re-routed to
// the new owner would land its row where no reader looks. Retryable: the
// lock goes when its transaction commits, rolls back or is resolved.
var ErrLocksHeld = errors.New("cluster: a transaction holds locks on rows that would move; retry once they resolve")
