package txn

import (
	"context"
	"fmt"
	"sync"

	"triegraph/internal/cluster"
	"triegraph/internal/kv"
	"triegraph/internal/pd"
)

// Router is how a coordinator reaches partitions.
//
// Every method is one replicated step. The interface exists so the
// coordinator's protocol logic can be tested against an in-memory fake:
// standing up three nodes to check that 2PC commits the primary first is a
// slow way to test a decision that has nothing to do with the network.
type Router interface {
	// RouteKey reports which partition holds a key.
	RouteKey(ctx context.Context, key []byte) (uint32, error)

	// Prewrite stages locks and versions on one partition. It returns
	// ErrWriteConflict or ErrKeyLocked without staging anything.
	Prewrite(ctx context.Context, pid uint32, muts []Mutation, primary []byte, startTS, ttlMillis uint64) error

	// Commit turns this transaction's locks into commit records.
	Commit(ctx context.Context, pid uint32, keys [][]byte, startTS, commitTS uint64) error

	// Rollback aborts this transaction's keys.
	Rollback(ctx context.Context, pid uint32, keys [][]byte, startTS uint64) error

	// Resolve decides an in-doubt key from its primary and applies the
	// outcome. nowMillis is the resolver's clock, used only for TTL expiry.
	Resolve(ctx context.Context, key []byte, l Lock, nowMillis uint64) (Status, error)

	// Get reads a key at readTS, returning ErrLockedAt when in doubt.
	Get(ctx context.Context, key []byte, readTS uint64) ([]byte, bool, error)
}

// ClusterRouter routes through PD's directory and writes through
// cluster.Node.
type ClusterRouter struct {
	Node *cluster.Node
	PD   *pd.Client

	// barriers remembers which (read timestamp, partition) pairs have
	// already had a read barrier established.
	//
	// Without this every Get pays a raft round trip, so a transaction
	// reading N keys pays N barriers where one per partition would do.
	// Measured: a 128-account balance read took long enough to blow a
	// 90-second budget on a cluster that had just healed.
	//
	// Caching per READ TIMESTAMP is what makes it sound. A barrier proves
	// the local replica has applied everything committed when it was
	// issued; the replica only moves forward, so a later read at the SAME
	// timestamp is still complete. A different transaction has a different
	// timestamp and establishes its own.
	barrierMu sync.Mutex
	barriers  map[barrierKey]struct{}
}

// barrierKey identifies one transaction's barrier on one partition.
type barrierKey struct {
	readTS uint64
	pid    uint32
}

// maxBarrierEntries bounds the cache.
//
// It is cleared wholesale rather than evicted one at a time: entries are
// only ever an optimisation, so losing them costs a round trip and never an
// answer. A long-lived router would otherwise accumulate one entry per
// transaction per partition forever.
const maxBarrierEntries = 4096

// barrier establishes a read barrier for a transaction on a partition, at
// most once per (readTS, pid).
func (r *ClusterRouter) barrier(ctx context.Context, pid uint32, readTS uint64) error {
	k := barrierKey{readTS: readTS, pid: pid}
	r.barrierMu.Lock()
	_, done := r.barriers[k]
	r.barrierMu.Unlock()
	if done {
		return nil
	}
	if err := r.Node.ReadBarrier(ctx, pid); err != nil {
		return err
	}
	r.barrierMu.Lock()
	defer r.barrierMu.Unlock()
	if r.barriers == nil {
		r.barriers = map[barrierKey]struct{}{}
	}
	if len(r.barriers) >= maxBarrierEntries {
		r.barriers = map[barrierKey]struct{}{}
	}
	r.barriers[k] = struct{}{}
	return nil
}

var _ Router = (*ClusterRouter)(nil)

// RouteKey asks PD which partition holds a key.
//
// The key's OWNING VERTEX decides, not the key's bytes: a transactional row
// belongs wherever its user key's vertex lives, and that is what a split
// moves it with.
func (r *ClusterRouter) RouteKey(ctx context.Context, key []byte) (uint32, error) {
	vid, ok := kv.OwnerVID(key)
	if !ok {
		return 0, fmt.Errorf("txn: key %x belongs to no vertex, so it cannot be routed", key)
	}
	d, err := r.PD.Directory(ctx)
	if err != nil {
		return 0, err
	}
	p, err := d.Route(vid)
	if err != nil {
		return 0, err
	}
	return p.ID, nil
}

func (r *ClusterRouter) Prewrite(ctx context.Context, pid uint32, muts []Mutation,
	primary []byte, startTS, ttl uint64) error {
	return r.Node.Write(ctx, pid, func(x *kv.Txn) error {
		return Prewrite(x, pid, muts, primary, startTS, ttl)
	})
}

func (r *ClusterRouter) Commit(ctx context.Context, pid uint32, keys [][]byte, startTS, commitTS uint64) error {
	return r.Node.Write(ctx, pid, func(x *kv.Txn) error {
		return CommitKeys(x, pid, keys, startTS, commitTS)
	})
}

func (r *ClusterRouter) Rollback(ctx context.Context, pid uint32, keys [][]byte, startTS uint64) error {
	return r.Node.Write(ctx, pid, func(x *kv.Txn) error {
		return RollbackKeys(x, pid, keys, startTS)
	})
}

// Resolve reads the primary's fate and applies it to the key.
//
// Two replicated steps, and they cannot be one: the primary and the
// secondary may be on different partitions, so they are different Raft
// groups and different logs.
//
// CheckPrimary runs inside a Write rather than a Read because its
// expired-TTL branch writes a rollback record — a read-only check would find
// the expiry and be unable to act on it.
func (r *ClusterRouter) Resolve(ctx context.Context, key []byte, l Lock, nowMillis uint64) (Status, error) {
	primaryPID, err := r.RouteKey(ctx, l.Primary)
	if err != nil {
		return StatusPending, err
	}
	var (
		st       Status
		commitTS uint64
	)
	if err := r.Node.Write(ctx, primaryPID, func(x *kv.Txn) error {
		var cerr error
		st, commitTS, cerr = CheckPrimary(x, primaryPID, l.Primary, l.StartTS, nowMillis)
		return cerr
	}); err != nil {
		return StatusPending, err
	}
	if st == StatusPending {
		return st, nil
	}
	pid, err := r.RouteKey(ctx, key)
	if err != nil {
		return st, err
	}
	return st, r.Node.Write(ctx, pid, func(x *kv.Txn) error {
		return ResolveOnPartition(x, pid, key, l, st, commitTS)
	})
}

func (r *ClusterRouter) Get(ctx context.Context, key []byte, readTS uint64) ([]byte, bool, error) {
	pid, err := r.RouteKey(ctx, key)
	if err != nil {
		return nil, false, err
	}
	var (
		val   []byte
		found bool
		gerr  error
	)
	// A read barrier first. Node.Read is LOCAL, and a replica that has not
	// applied a commit at or below readTS would silently omit it — the read
	// would return a snapshot that never existed. Worse, a transfer is
	// read-modify-write: a stale base is written back, and prewrite does
	// not object because its conflict check looks for commits AFTER
	// start_ts while the missed one committed before. That is a lost
	// update, and it is how value disappears from a bank workload.
	if err := r.barrier(ctx, pid, readTS); err != nil {
		return nil, false, err
	}
	if err := r.Node.Read(pid, func(x *kv.Txn) error {
		val, found, gerr = Get(x, pid, key, readTS)
		return nil
	}); err != nil {
		return nil, false, err
	}
	return val, found, gerr
}
