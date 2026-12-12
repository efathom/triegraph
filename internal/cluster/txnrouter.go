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

var (
	_ txn.Router       = (*TxnRouter)(nil)
	_ txn.DirectRouter = (*TxnRouter)(nil)
)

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
	if r.PD == nil {
		// No directory. A node without PD runs one partition (a second
		// would have no timestamps that order across them), so that is
		// where every key lives.
		if pids := r.Node.Partitions(); len(pids) == 1 {
			return pids[0], nil
		}
		return 0, fmt.Errorf("txn: key %x cannot be routed: no PD directory on a node hosting several partitions", key)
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
	if !r.Node.Hosts(pid) {
		// This node runs no group for the partition: there is nothing to
		// propose on and no raft message to forward. Ask a holder, whose
		// group does the replication. This is the txn-forwarding RPC the
		// status register carried as open debt.
		err := r.forward(ctx, pid, func(ctx context.Context, p *rpc.Peer) (bool, error) {
			res, err := p.TxnSteps().Step(ctx, &rpc.TxnStepRequest{Cmd: c})
			if err != nil {
				// A transport error may have hidden an apply; every step
				// is idempotent, so trying another holder is safe, and
				// not trying one is a lost transaction.
				return true, err
			}
			stepErr := stepError(res)
			return errors.Is(stepErr, ErrNotHosted), stepErr
		})
		if errors.Is(err, txn.ErrMoved) {
			r.invalidateRoute(pid) // as below: the route sent it there
		}
		return err
	}
	err := r.Node.WriteTxn(ctx, pid, c)
	if err != nil && pd.IsStaleRoute(err) {
		r.invalidateRoute(pid)
		// ErrMoved guarantees the step did NOT apply: the partition
		// refused it as stale-routed or sealed. The coordinator re-routes
		// by the key's fresh route and retries. See
		// internal_docs/adr/0002-topology-fence-and-reroute.md.
		return fmt.Errorf("%w: %w", txn.ErrMoved, err)
	}
	if errors.Is(err, ErrNotHosted) {
		return r.notHostedError(ctx, pid)
	}
	return err
}

// invalidateRoute drops the cached directory and any barrier established
// for pid under the old topology. A stale route proves both are wrong, and
// the retry re-establishes them. PD may be absent in a unit test.
func (r *TxnRouter) invalidateRoute(pid uint32) {
	if r.PD != nil {
		r.PD.InvalidateDirectory()
	}
	r.invalidate(pid)
}

// movedErr is the refusal a partition sends when it no longer owns a key:
// retryable by construction, because the data is intact on the new owner
// and only this client's route is stale.
func movedErr(pid uint32, why string) error {
	return fmt.Errorf("%w: partition %d: %s", txn.ErrMoved, pid, why)
}

// forward runs one call against the holders of pid, trying the next when a
// candidate does not host it. retry reports whether another holder is worth
// trying; a false return means the error is final for this call.
func (r *TxnRouter) forward(ctx context.Context, pid uint32,
	call func(ctx context.Context, p *rpc.Peer) (retry bool, err error)) error {
	if r.PD == nil || r.Node == nil {
		return r.notHostedError(ctx, pid)
	}
	d, err := r.PD.Directory(ctx)
	if err != nil {
		// No directory means no way to find a holder. Report it as the
		// routing failure it is, with the cause kept for the operator:
		// the caller acts on ErrNotHosted, not on a bare PD error.
		return fmt.Errorf(
			"txn: partition %d is not hosted on this node (node %d); the directory could not be read: %w: %w",
			pid, r.Node.ID(), ErrNotHosted, err)
	}
	part, ok := d.Partitions[pid]
	if !ok {
		return r.notHostedError(ctx, pid)
	}
	// Leader first: it has the freshest log, so the proposal needs no
	// raft-level hop. The rest are fallbacks for a directory that has not
	// caught up with a leader change.
	holders := make([]uint64, 0, 1+len(part.Voters))
	if part.Leader != 0 {
		holders = append(holders, part.Leader)
	}
	for _, v := range part.Voters {
		if v != part.Leader {
			holders = append(holders, v)
		}
	}
	var last error
	for _, id := range holders {
		if id == r.Node.ID() {
			continue // this node would have been the local path
		}
		peer, err := r.Node.Peers().Peer(id)
		if err != nil {
			last = err
			continue
		}
		retry, err := callPeer(ctx, peer, call)
		if err == nil {
			return nil
		}
		if !retry {
			return err
		}
		last = err
	}
	if last == nil {
		return r.notHostedError(ctx, pid)
	}
	return fmt.Errorf("%w: partition %d: %w", ErrNotHosted, pid, last)
}

// callPeer makes one forwarded call. The server refuses a unary call
// without a deadline (spec §11.4), and a transaction's context often has
// none -- a Bolt session's never does -- so one without gets rpc.MaxDeadline,
// the most the server allows a call. A deadline the caller set is kept.
func callPeer(ctx context.Context, p *rpc.Peer,
	call func(ctx context.Context, p *rpc.Peer) (bool, error)) (bool, error) {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, rpc.MaxDeadline)
		defer cancel()
	}
	return call(ctx, p)
}

// stepError reconstructs the step's error from the wire. The classes are
// preserved because the coordinator acts on them: a lock is resolved and
// retried, a move is re-routed, a conflict aborts.
func stepError(res *rpc.TxnStepResponse) error {
	switch res.GetResult() {
	case rpc.TxnStepResult_TXN_STEP_RESULT_OK:
		return nil
	case rpc.TxnStepResult_TXN_STEP_RESULT_CONFLICT:
		return fmt.Errorf("%w: %s", txn.ErrWriteConflict, res.GetError())
	case rpc.TxnStepResult_TXN_STEP_RESULT_ALREADY_ROLLED_BACK:
		return fmt.Errorf("%w: %s", txn.ErrAlreadyRolledBack, res.GetError())
	case rpc.TxnStepResult_TXN_STEP_RESULT_MOVED:
		return fmt.Errorf("%w: %s", txn.ErrMoved, res.GetError())
	case rpc.TxnStepResult_TXN_STEP_RESULT_NOT_HOSTED:
		return fmt.Errorf("%w: %s", ErrNotHosted, res.GetError())
	case rpc.TxnStepResult_TXN_STEP_RESULT_NO_LOCK:
		return fmt.Errorf("%w: %s", txn.ErrNoLock, res.GetError())
	case rpc.TxnStepResult_TXN_STEP_RESULT_TOO_LARGE:
		return fmt.Errorf("%w: %s", txn.ErrTxnTooLarge, res.GetError())
	case rpc.TxnStepResult_TXN_STEP_RESULT_MALFORMED:
		return fmt.Errorf("%w: %s", txn.ErrMalformedCommand, res.GetError())
	case rpc.TxnStepResult_TXN_STEP_RESULT_LOCKED:
		l, err := txn.DecodeLock(res.GetLock())
		if err != nil {
			return fmt.Errorf("txn: remote lock for %x: %w", res.GetLockedKey(), err)
		}
		return &txn.ErrLockedAt{Lock: l, Key: res.GetLockedKey()}
	}
	return errors.New(res.GetError())
}

// forwardRead serves a read from a holder of the partition.
func (r *TxnRouter) forwardRead(ctx context.Context, pid uint32, key []byte, readTS uint64) ([]byte, bool, error) {
	var (
		val   []byte
		found bool
	)
	err := r.forward(ctx, pid, func(ctx context.Context, p *rpc.Peer) (bool, error) {
		res, err := p.TxnSteps().Read(ctx, &rpc.TxnReadRequest{Pid: pid, Key: key, ReadTs: readTS})
		if err != nil {
			return true, err
		}
		stepErr := stepError(&rpc.TxnStepResponse{
			Result: res.GetResult(), Error: res.GetError(),
			Lock: res.GetLock(), LockedKey: res.GetLockedKey(),
		})
		if errors.Is(stepErr, ErrNotHosted) {
			return true, stepErr
		}
		if stepErr == nil {
			val, found = res.GetValue(), res.GetFound()
		}
		return false, stepErr
	})
	if errors.Is(err, txn.ErrMoved) {
		r.invalidateRoute(pid)
	}
	return val, found, err
}

// forwardCheckPrimary applies a CHECK_PRIMARY on the primary's holder and
// returns the decision read back on the same node.
func (r *TxnRouter) forwardCheckPrimary(ctx context.Context, pid uint32,
	l txn.Lock, nowMillis uint64) (txn.Status, uint64, error) {
	var (
		st       txn.Status
		commitTS uint64
	)
	err := r.forward(ctx, pid, func(ctx context.Context, p *rpc.Peer) (bool, error) {
		res, err := p.TxnSteps().CheckPrimary(ctx, &rpc.TxnCheckPrimaryRequest{
			Pid: pid, Primary: l.Primary, StartTs: l.StartTS, NowMs: nowMillis,
		})
		if err != nil {
			return true, err
		}
		stepErr := stepError(&rpc.TxnStepResponse{Result: res.GetResult(), Error: res.GetError()})
		if errors.Is(stepErr, ErrNotHosted) {
			return true, stepErr
		}
		if stepErr == nil {
			st, commitTS = txn.DecodeStatus(res.GetStatus()), res.GetCommitTs()
		}
		return false, stepErr
	})
	if errors.Is(err, txn.ErrMoved) {
		r.invalidateRoute(pid)
	}
	if err != nil {
		return txn.StatusPending, 0, err
	}
	return st, commitTS, nil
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
// then in the APPLYING node's state machine — the command has applied
// locally by the time WriteTxn returns — so reading it back costs nothing
// and needs no barrier. A decision never changes once made, so even a read
// that races ahead can only turn pending into decided. When this node does
// not host the primary, the apply and the read both go to a holder in one
// CheckPrimary call, for the same reason: the read must see the entry the
// apply just wrote, not a lagging replica's state.
//
// The third step is a different partition, hence a different Raft group and
// a different log, so it is necessarily its own command.
func (r *TxnRouter) Resolve(ctx context.Context, key []byte, l txn.Lock, nowMillis uint64) (txn.Status, error) {
	primaryPID, err := r.RouteKey(ctx, l.Primary)
	if err != nil {
		return txn.StatusPending, err
	}

	st, commitTS, err := r.checkPrimary(ctx, primaryPID, l, nowMillis)
	if err != nil {
		return txn.StatusPending, err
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

// checkPrimary applies a CHECK_PRIMARY on the primary's partition and reads
// the decision back on the node that applied it. See Resolve.
func (r *TxnRouter) checkPrimary(ctx context.Context, pid uint32, l txn.Lock, nowMillis uint64) (txn.Status, uint64, error) {
	if !r.Node.Hosts(pid) {
		return r.forwardCheckPrimary(ctx, pid, l, nowMillis)
	}
	if err := r.writeTxn(ctx, pid,
		txn.CheckPrimaryCommand(pid, l.Primary, l.StartTS, nowMillis)); err != nil {
		return txn.StatusPending, 0, err
	}
	st, commitTS, err := r.Node.primaryStatus(pid, l.Primary, l.StartTS)
	if errors.Is(err, txn.ErrMoved) {
		r.invalidateRoute(pid)
	}
	return st, commitTS, err
}

// primaryStatus reads a transaction's decision from this replica's copy of
// its primary's partition, after a CHECK_PRIMARY applied here.
//
// The command checked that the partition owned the primary, but this is a
// second step, and a split or a merge may have applied between the two:
// the record is then gone from here, which reads as "rolled back" and is
// no decision at all. So ownership is checked again, in the same read
// transaction as the record: a split narrows the range in a batch of its
// own before it drops the rows, so a read that misses the record sees the
// range without it. A merge's donor keeps its rows until it retires, which
// stops its group first; the hosting check after the read is for that.
func (n *Node) primaryStatus(pid uint32, primary []byte, startTS uint64) (txn.Status, uint64, error) {
	var (
		st       txn.Status
		commitTS uint64
	)
	if err := n.Read(pid, func(x *kv.Txn) error {
		if vid, ok := kv.OwnerVID(primary); ok {
			r, _, err := readRange(x, pid)
			if err != nil {
				return err
			}
			if !r.Contains(vid) {
				return movedErr(pid, fmt.Sprintf("vertex %d is outside its range [%d,%d)", vid, r.Lo, r.Hi))
			}
		}
		var err error
		st, commitTS, err = txn.PrimaryStatus(x, pid, primary, startTS)
		return err
	}); err != nil {
		return txn.StatusPending, 0, err
	}
	if !n.Hosts(pid) {
		return txn.StatusPending, 0, fmt.Errorf("%w: %d", ErrNotHosted, pid)
	}
	return st, commitTS, nil
}

// Status reads a transaction's decision from its primary, deciding nothing:
// committed (with its commit timestamp), rolled back, or pending while the
// primary's lock is held.
//
// It is a CHECK_PRIMARY at time zero, at which no lock has expired, so the
// command writes nothing; it is replicated only so that the read-back sees
// every decision the primary's partition had recorded when it was issued.
// A direct lock's expiry is judged by the resolver (Node.Settle), which
// then rolls back with a direct step: CHECK_PRIMARY's own rollback is the
// Percolator one.
func (r *TxnRouter) Status(ctx context.Context, primary []byte, startTS uint64) (txn.Status, uint64, error) {
	pid, err := r.RouteKey(ctx, primary)
	if err != nil {
		return txn.StatusPending, 0, err
	}
	return r.checkPrimary(ctx, pid, txn.Lock{Primary: primary, StartTS: startTS}, 0)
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
// A node that hosts the partition reads it locally; one that does not asks
// a holder. Two things have to hold either way, and they are different.
// The barrier proves the serving replica has applied everything the
// partition had committed when the barrier was issued — freshness.
// Ownership is then checked two ways: the seal catches a merge donor,
// whose range record is deleted at the merge and which still holds
// pre-merge rows, and the range catches a split parent, whose record
// narrowed while the key moved to the child. Without those checks a read a
// few seconds stale returns pre-merge data, and a read-modify-write
// transfer writes that stale base back — a lost update no barrier can
// catch.
//
// The barrier also makes both checks race-free: the seal and the narrowed
// range are committed in the partition's OWN log before any topology move
// can complete, so a barrier taken after the directory moved guarantees
// the replica has applied them.
func (r *TxnRouter) getFrom(ctx context.Context, pid uint32, key []byte, readTS uint64) ([]byte, bool, error) {
	if !r.Node.Hosts(pid) {
		return r.forwardRead(ctx, pid, key, readTS)
	}
	val, found, err := r.readLocal(ctx, pid, key, readTS)
	if errors.Is(err, txn.ErrMoved) {
		r.invalidateRoute(pid)
	}
	return val, found, err
}

// readLocal serves one key from THIS node's copy of pid. It does not touch
// the directory: the caller decides what a refusal means for its route.
func (r *TxnRouter) readLocal(ctx context.Context, pid uint32, key []byte, readTS uint64) ([]byte, bool, error) {
	if err := r.barrier(ctx, pid, readTS); err != nil {
		return nil, false, err
	}
	if _, sealed, err := r.Node.sealIndex(pid); err != nil {
		return nil, false, err
	} else if sealed {
		return nil, false, movedErr(pid, "it is sealed for a merge")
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
			return nil, false, movedErr(pid,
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

// DirectPrewrite stages a direct-mode transaction's mutations on one
// partition, validating reads without locking them and storing the
// partition's counter deltas with one of its locks. See txn.DirectPrewrite.
func (r *TxnRouter) DirectPrewrite(ctx context.Context, pid uint32, muts []txn.Mutation, reads [][]byte,
	vertices []kv.VertexRead, counters []txn.CounterDelta, carried []kv.Op, primary []byte, startTS, ttl uint64) error {
	return r.writeTxn(ctx, pid, txn.DirectPrewriteCommand(pid, muts, reads, vertices, counters, carried, primary, startTS, ttl))
}

// DirectCommit commits a direct-mode transaction's locks on one partition:
// its rows land at commitTS, its stored counter deltas and the lock removal
// at the command's store timestamp. primary marks the partition holding the
// primary key, whose commit decides the transaction.
func (r *TxnRouter) DirectCommit(ctx context.Context, pid uint32, keys [][]byte, primary bool, startTS, commitTS uint64) error {
	return r.writeTxn(ctx, pid, txn.DirectCommitCommand(pid, keys, primary, startTS, commitTS))
}

// DirectRollback aborts a direct-mode transaction's locks on one partition;
// with primary set it also records the rollback that makes the abort final.
func (r *TxnRouter) DirectRollback(ctx context.Context, pid uint32, keys [][]byte, primary bool, startTS uint64) error {
	return r.writeTxn(ctx, pid, txn.DirectRollbackCommand(pid, keys, primary, startTS))
}
