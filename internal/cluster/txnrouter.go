package cluster

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"sync"

	"triegraph/internal/kv"
	"triegraph/internal/pd"
	"triegraph/internal/rpc"
	"triegraph/internal/txn"
)

// driftDebug gates the [DEBUG-drift] traces used to reconstruct a torn
// transaction from a chaos run. They are off unless TRIEGRAPH_DEBUG_DRIFT
// is set. See internal_docs/2026-09-13-conservation-drift-investigation.md.
var driftDebug = os.Getenv("TRIEGRAPH_DEBUG_DRIFT") != ""

func driftLog(format string, args ...any) {
	if driftDebug {
		log.Printf(format, args...)
	}
}

// TxnRouter is the cluster's implementation of txn.Router: it routes through
// PD's directory and replicates each step through Raft.
//
// It lives here rather than in internal/txn because the steps are applied by
// this package's state machine — internal/txn owns what a step MEANS, this
// package owns when it runs. The dependency only goes one way.
type TxnRouter struct {
	Node *Node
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
	barriers  map[barrierKey]barrierVal
}

var _ txn.Router = (*TxnRouter)(nil)

// barrierKey identifies one transaction's barrier on one partition.
type barrierKey struct {
	readTS uint64
	pid    uint32
}

// barrierVal records the topology a cached barrier was established under.
// A barrier proves the local replica had applied everything committed when
// it was issued — but only for the partition as it then was. A split
// narrows the range (rows move to a new partition with no barrier), and a
// move/conf-change replaces the membership the barrier spoke to. Either
// makes a cached entry a silent short read, so a hit revalidates both and
// re-establishes on any doubt (fail-closed: an extra round trip, never a
// wrong answer).
type barrierVal struct {
	rng     kv.VIDRange
	confVer uint64
}

// maxBarrierEntries bounds the cache.
//
// It is cleared wholesale rather than evicted one at a time: entries are
// only ever an optimisation, so losing them costs a round trip and never an
// answer. A long-lived router would otherwise accumulate one entry per
// transaction per partition forever.
const maxBarrierEntries = 4096

// barrier establishes a read barrier for a transaction on a partition, at
// most once per (readTS, pid) while the topology is unchanged.
func (r *TxnRouter) barrier(ctx context.Context, pid uint32, readTS uint64) error {
	k := barrierKey{readTS: readTS, pid: pid}
	r.barrierMu.Lock()
	v, done := r.barriers[k]
	r.barrierMu.Unlock()
	if done && r.barrierValid(pid, v) {
		return nil
	}
	if err := r.Node.ReadBarrier(ctx, pid); err != nil {
		return err
	}
	r.barrierMu.Lock()
	defer r.barrierMu.Unlock()
	if r.barriers == nil {
		r.barriers = map[barrierKey]barrierVal{}
	}
	if len(r.barriers) >= maxBarrierEntries {
		r.barriers = map[barrierKey]barrierVal{}
	}
	r.barriers[k] = r.barrierStamp(pid)
	return nil
}

// barrierValid reports whether a cached barrier still describes this node's
// partition. Anything it cannot prove — unhosted, unreadable range,
// changed range or membership — is invalid, so the caller re-establishes.
func (r *TxnRouter) barrierValid(pid uint32, v barrierVal) bool {
	rng, err := r.Node.Range(pid)
	if err != nil || rng != v.rng {
		return false
	}
	g, err := r.Node.group(pid)
	if err != nil {
		return false
	}
	return g.ConfVer() == v.confVer
}

// barrierStamp captures the current topology for a freshly established
// barrier. On any failure it returns the zero value, which the next lookup
// treats as invalid — fail-closed towards one extra barrier round trip.
func (r *TxnRouter) barrierStamp(pid uint32) barrierVal {
	var v barrierVal
	rng, err := r.Node.Range(pid)
	if err != nil {
		return v
	}
	g, err := r.Node.group(pid)
	if err != nil {
		return v
	}
	v.rng = rng
	v.confVer = g.ConfVer()
	// A zero stamp is indistinguishable from "unknown": mark it valid by
	// construction — the range of a real partition is never the zero
	// range with confVer 0 unless nothing was captured, in which case the
	// next barrierValid re-checks against live state and re-establishes.
	return v
}

// Invalidate drops any cached barriers for one partition. Call it after a
// split, merge, move or conf-change affecting pid: the next read then pays
// one barrier round trip rather than trusting a barrier established under
// the old topology.
func (r *TxnRouter) Invalidate(pid uint32) {
	r.barrierMu.Lock()
	defer r.barrierMu.Unlock()
	for k := range r.barriers {
		if k.pid == pid {
			delete(r.barriers, k)
		}
	}
}

// InvalidateAll drops every cached barrier. Call it when the topology may
// have changed in ways this router did not observe.
func (r *TxnRouter) InvalidateAll() {
	r.barrierMu.Lock()
	defer r.barrierMu.Unlock()
	r.barriers = map[barrierKey]barrierVal{}
}

// invalidate is the internal alias used on the write path.
func (r *TxnRouter) invalidate(pid uint32) { r.Invalidate(pid) }

// RouteKey asks PD which partition holds a key.
//
// The key's OWNING VERTEX decides, not the key's bytes: a transactional row
// belongs wherever its user key's vertex lives, and that is what a split
// moves it with.
func (r *TxnRouter) RouteKey(ctx context.Context, key []byte) (uint32, error) {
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

// writeTxn replicates one step and invalidates the routing cache if the
// partition says the key was not its to hold.
//
// ErrOutOfRange is retryable BY CONSTRUCTION: it means a split moved the
// vertex, the data is intact, and the only thing wrong is this client's map.
// But retryable is only true if something corrects the map — and nothing
// did, so a coordinator re-routed against the same stale directory and
// failed identically forever. Invalidating here is what turns a permanent
// failure back into the transient one it was always described as.
//
// The transaction still fails. That is deliberate: its mutations were
// grouped by partition before any of them were sent, so a split invalidates
// the grouping and not merely one step. The caller retries the transaction,
// which re-routes against the directory this just corrected.
func (r *TxnRouter) writeTxn(ctx context.Context, pid uint32, c *rpc.TxnCommand) error {
	err := r.Node.WriteTxn(ctx, pid, c)
	if err != nil && pd.IsStaleRoute(err) {
		r.PD.InvalidateDirectory()
		// A stale route proves the topology moved under this router, so
		// any barrier cached for this partition was established under
		// the old range. Drop it: the retry re-establishes.
		r.invalidate(pid)
		// ErrMoved guarantees the step did NOT apply: the partition
		// refused it as stale-routed or sealed. The coordinator re-routes
		// by the key's fresh route and retries. See
		// internal_docs/adr/0002-topology-fence-and-reroute.md.
		return fmt.Errorf("%w: %w", txn.ErrMoved, err)
	}
	if errors.Is(err, ErrNotHosted) {
		// Not a stale route but a wrong node: this router sent a step
		// for a partition hosted elsewhere. There is no forwarding
		// path (txn steps replicate only on a hosting node's group),
		// so say exactly that — partition, this node, and holder.
		return r.notHostedError(ctx, pid)
	}
	return err
}

// notHostedError names the partition, this node, and — when the directory
// is available — the partition's current holders, so an operator sees a
// routing decision to fix rather than a bare "not hosted".
func (r *TxnRouter) notHostedError(ctx context.Context, pid uint32) error {
	var self uint64
	if r.Node != nil {
		self = r.Node.cfg.NodeID
	}
	if r.PD != nil {
		if d, derr := r.PD.Directory(ctx); derr == nil {
			if p, ok := d.Partitions[pid]; ok {
				return fmt.Errorf(
					"txn: partition %d is not hosted on this node (node %d); "+
						"directory shows voters %v leader %d — route the step to a holder: %w",
					pid, self, p.Voters, p.Leader, ErrNotHosted)
			}
			return fmt.Errorf(
				"txn: partition %d is not hosted on this node (node %d) "+
					"and the directory holds no such partition: %w",
				pid, self, ErrNotHosted)
		}
	}
	return fmt.Errorf("txn: partition %d is not hosted on this node (node %d): %w",
		pid, self, ErrNotHosted)
}

func (r *TxnRouter) Prewrite(ctx context.Context, pid uint32, muts []txn.Mutation,
	primary []byte, startTS, ttl uint64) error {
	return r.writeTxn(ctx, pid, txn.PrewriteCommand(pid, muts, primary, startTS, ttl))
}

func (r *TxnRouter) Commit(ctx context.Context, pid uint32, keys [][]byte, startTS, commitTS uint64) error {
	return r.writeTxn(ctx, pid, txn.CommitCommand(pid, keys, startTS, commitTS))
}

func (r *TxnRouter) Rollback(ctx context.Context, pid uint32, keys [][]byte, startTS uint64) error {
	return r.writeTxn(ctx, pid, txn.RollbackCommand(pid, keys, startTS))
}

// Resolve reads the primary's fate and applies it to the key.
//
// Three steps, and the first two cannot be one: CHECK_PRIMARY must be
// replicated, because an expired lock is rolled back by writing a record,
// and that write is what makes the decision final. The answer, though, is
// then in this node's own state machine — the command has applied locally by
// the time WriteTxn returns — so reading it back costs nothing and needs no
// barrier. A decision never changes once made, so even a read that races
// ahead can only turn pending into decided.
//
// The third step is a different partition, hence a different Raft group and
// a different log, so it is necessarily its own command.
func (r *TxnRouter) Resolve(ctx context.Context, key []byte, l txn.Lock, nowMillis uint64) (txn.Status, error) {
	primaryPID, err := r.RouteKey(ctx, l.Primary)
	if err != nil {
		return txn.StatusPending, err
	}
	if err := r.writeTxn(ctx, primaryPID,
		txn.CheckPrimaryCommand(primaryPID, l.Primary, l.StartTS, nowMillis)); err != nil {
		return txn.StatusPending, err
	}

	var (
		st       txn.Status
		commitTS uint64
		serr     error
	)
	if err := r.Node.Read(primaryPID, func(x *kv.Txn) error {
		st, commitTS, serr = txn.PrimaryStatus(x, primaryPID, l.Primary, l.StartTS)
		return nil
	}); err != nil {
		return txn.StatusPending, err
	}
	if serr != nil {
		return txn.StatusPending, serr
	}
	if st == txn.StatusPending {
		return st, nil
	}

	pid, err := r.RouteKey(ctx, key)
	if err != nil {
		return st, err
	}
	return st, r.writeTxn(ctx, pid, txn.ResolveCommand(pid, key, l.StartTS, st, commitTS))
}

func (r *TxnRouter) Get(ctx context.Context, key []byte, readTS uint64) ([]byte, bool, error) {
	pid, err := r.RouteKey(ctx, key)
	if err != nil {
		return nil, false, err
	}
	if vid, ok := kv.OwnerVID(key); ok {
		driftLog("[DEBUG-drift] Get vid=%d readTS=%d routed_pid=%d", vid, readTS, pid)
	}
	return r.getFrom(ctx, pid, key, readTS)
}

// getFrom reads one key from the partition a route chose.
//
// Two things have to hold, and they are different. The barrier proves the
// local replica has applied everything the partition had committed when the
// barrier was issued — freshness. Ownership is then checked two ways: the
// seal catches a merge donor, whose range record is deleted at the merge and
// which still holds pre-merge rows, and the range catches a split parent,
// whose record narrowed while the key moved to the child. Without those
// checks a read a few seconds stale returns pre-merge data, and a
// read-modify-write transfer writes that stale base back — a lost update no
// barrier can catch.
//
// The barrier also makes both checks race-free: the seal and the narrowed
// range are committed in the partition's OWN log before any topology move
// can complete, so a barrier taken after the directory moved guarantees this
// replica has applied them.
func (r *TxnRouter) getFrom(ctx context.Context, pid uint32, key []byte, readTS uint64) ([]byte, bool, error) {
	if err := r.barrier(ctx, pid, readTS); err != nil {
		return nil, false, err
	}
	if _, sealed, err := r.Node.sealIndex(pid); err != nil {
		return nil, false, err
	} else if sealed {
		return nil, false, r.refuseMoved(pid, "it is sealed for a merge")
	}
	if vid, ok := kv.OwnerVID(key); ok {
		rng, err := r.Node.Range(pid)
		if err != nil {
			return nil, false, err
		}
		// An absent record defaults to the whole keyspace: a base
		// partition that never split or merged still owns what PD
		// routes to it, and only the seal can condemn a donor.
		if !rng.Contains(vid) {
			return nil, false, r.refuseMoved(pid,
				fmt.Sprintf("vertex %d is outside its range [%d,%d)", vid, rng.Lo, rng.Hi))
		}
	}
	var (
		val   []byte
		found bool
		gerr  error
	)
	if err := r.Node.Read(pid, func(x *kv.Txn) error {
		val, found, gerr = txn.Get(x, pid, key, readTS)
		return nil
	}); err != nil {
		return nil, false, err
	}
	return val, found, gerr
}

// refuseMoved reports that the routed partition no longer owns the key as
// txn.ErrMoved, after invalidating the cached directory and any barrier
// established under the old range. The coordinator re-routes on it.
func (r *TxnRouter) refuseMoved(pid uint32, why string) error {
	r.PD.InvalidateDirectory()
	r.invalidate(pid)
	return fmt.Errorf("%w: partition %d: %s", txn.ErrMoved, pid, why)
}
