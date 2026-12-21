package cluster

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"go.etcd.io/raft/v3/raftpb"

	"triegraph/internal/catalog"
	"triegraph/internal/kv"
	"triegraph/internal/pd"
	"triegraph/internal/raftx"
	"triegraph/internal/rpc"
	"triegraph/internal/snapfile"
)

// ErrStaleOperator means PD computed an operator against a membership this
// partition has since moved past.
var ErrStaleOperator = errors.New("cluster: operator was computed against a stale epoch")

// Voters reports a partition's current membership, from raft rather than
// from PD — this node's own ConfState is the authority on where it is.
func (n *Node) Voters(pid uint32) ([]uint64, error) {
	g, err := n.group(pid)
	if err != nil {
		return nil, err
	}
	return append([]uint64(nil), g.ConfState().GetVoters()...), nil
}

// confVer is this node's local epoch for a partition: the number of
// membership changes its own log has applied.
// ConfVer is the partition group's current configuration version. An
// operator carries the version it was computed against, and
// ApplyOperator refuses one that no longer matches.
func (n *Node) ConfVer(pid uint32) (uint64, error) { return n.confVer(pid) }

func (n *Node) confVer(pid uint32) (uint64, error) {
	g, err := n.group(pid)
	if err != nil {
		return 0, err
	}
	return g.ConfVer(), nil
}

// ApplyOperator performs one PD instruction.
//
// The epoch check comes first and is not advisory. An operator computed
// against a superseded membership would UNDO the change that superseded it,
// and since both are legitimate ConfChanges, no later check would catch it.
func (n *Node) ApplyOperator(ctx context.Context, op *rpc.Operator) error {
	if op.GetKind() == rpc.Operator_NOOP {
		return nil
	}
	// Carried out by its target, which has no group to check a conf_ver
	// against: createReplica checks what this store holds instead.
	if op.GetKind() == rpc.Operator_CREATE_REPLICA {
		return n.createReplica(op)
	}
	pid := op.GetPartitionId()
	g, err := n.group(pid)
	if err != nil {
		return err
	}
	local, err := n.confVer(pid)
	if err != nil {
		return err
	}
	// A provisional count is no epoch to check against: refused until the
	// group adopts an exact one.
	if g.ConfVerProvisional() {
		return fmt.Errorf("%w: partition %d's conf_ver is provisional until its leader adopts PD's",
			ErrStaleOperator, pid)
	}
	if op.GetConfVer() != local {
		return fmt.Errorf("%w: partition %d is at conf_ver %d, the operator carries %d",
			ErrStaleOperator, pid, local, op.GetConfVer())
	}

	switch op.GetKind() {
	case rpc.Operator_ADD_LEARNER:
		typ, id := raftpb.ConfChangeAddLearnerNode, op.GetTarget()
		return g.ProposeConfChange(&raftpb.ConfChange{Type: &typ, NodeId: &id})
	case rpc.Operator_REMOVE_LEARNER:
		// The same removal raft uses for a voter: a learner is a member of
		// the configuration, just a non-voting one.
		typ, id := raftpb.ConfChangeRemoveNode, op.GetTarget()
		return g.ProposeConfChange(&raftpb.ConfChange{Type: &typ, NodeId: &id})
	case rpc.Operator_ADD_REPLICA:
		typ, id := raftpb.ConfChangeAddNode, op.GetTarget()
		return g.ProposeConfChange(&raftpb.ConfChange{Type: &typ, NodeId: &id})
	case rpc.Operator_REMOVE_REPLICA:
		typ, id := raftpb.ConfChangeRemoveNode, op.GetTarget()
		return g.ProposeConfChange(&raftpb.ConfChange{Type: &typ, NodeId: &id})
	case rpc.Operator_TRANSFER_LEADER:
		return g.TransferLeader(op.GetTarget())
	case rpc.Operator_SPLIT:
		if op.GetNewPartitionId() == 0 || op.GetSplitAt() == 0 {
			return fmt.Errorf("cluster: SPLIT for partition %d names no %s",
				pid, splitMissing(op))
		}
		if err := n.requireRangeRecord(pid); err != nil {
			return err
		}
		return n.Split(ctx, pid, op.GetNewPartitionId(), op.GetSplitAt())
	case rpc.Operator_MERGE:
		if op.GetSource() == 0 {
			return fmt.Errorf("cluster: MERGE into partition %d names no donor", pid)
		}
		if err := n.requireRangeRecord(pid); err != nil {
			return err
		}
		return n.Merge(ctx, pid, uint32(op.GetSource()))
	case rpc.Operator_MOVE_REPLICA:
		return n.moveReplica(ctx, pid, op.GetSource(), op.GetTarget())
	}
	return fmt.Errorf("cluster: unknown operator kind %v", op.GetKind())
}

// heartbeatRequest describes this node to PD.
func (n *Node) heartbeatRequest() *rpc.StoreHeartbeatRequest {
	n.mu.RLock()
	pids := make([]uint32, 0, len(n.groups))
	for pid := range n.groups {
		pids = append(pids, pid)
	}
	n.mu.RUnlock()

	req := &rpc.StoreHeartbeatRequest{
		Store: &rpc.StorePb{
			Id:             n.cfg.NodeID,
			Addr:           n.cfg.Advertise(),
			PartitionCount: int32(len(pids)),
			Incarnation:    n.incarnation,
		},
	}
	// The disk copies land on: PD places no replica on a store without
	// room for its copy. A store that cannot read it reports none, which
	// PD takes for "unknown", not "full".
	if capacity, free, err := snapfile.DiskBytes(n.snapDir); err == nil {
		req.Store.Capacity, req.Store.Available = capacity, free
	}
	req.PartitionBytes = map[uint32]uint64{}
	leaders := 0
	for _, pid := range pids {
		g, err := n.group(pid)
		if err != nil {
			continue
		}
		// A stopped group still holds its vote, and LeaderID is whatever
		// it last saw -- possibly itself. Reported like a running one, PD
		// counts a replica that never answers as healthy and never
		// replaces it; reported stopped, PD schedules the replacement.
		stopped := g.Err() != nil
		lead := leaderHeard(g)
		if lead == n.cfg.NodeID {
			leaders++
		}
		// The range is reported only when this store HAS one. With no
		// record, Range answers "everything" so a pre-split store keeps
		// working, but that is a default, not knowledge -- and reported
		// as knowledge it reads at PD as this partition having absorbed
		// every neighbour. PD treats an empty range as "unknown", and
		// adoptRanges below fills the record in from PD's directory.
		var r kv.VIDRange
		var rangeIndex uint64
		if has, err := n.hasRangeRecord(pid); err == nil && has {
			if r, rangeIndex, err = n.rangeRecord(pid); err != nil {
				continue
			}
		}
		// A provisional count is not reported: 0 is "no report" to PD,
		// which never lowers a conf_ver.
		confVer := g.ConfVer()
		if g.ConfVerProvisional() {
			confVer = 0
		}
		// On the leader, its log progress: PD promotes a learner only
		// once its match has caught up with the commit.
		var commit uint64
		var learnerMatch map[uint64]uint64
		if lead == n.cfg.NodeID {
			if c, m, ok, err := g.LearnerProgress(); err == nil && ok {
				commit, learnerMatch = c, m
			}
		}
		req.Partitions = append(req.Partitions, &rpc.PartitionMetaPb{
			Id:     pid,
			Voters: append([]uint64(nil), g.ConfState().GetVoters()...),
			// Reported from the ConfState, which is how PD learns a
			// learner exists at all: nothing else tells it.
			Learners: append([]uint64(nil), g.ConfState().GetLearners()...),
			Leader:   lead,
			ConfVer:  confVer,
			RangeLo:  r.Lo,
			RangeHi:  r.Hi,
			// The topology index: see rangeRecord.
			RangeIndex: rangeIndex,
			Stopped:    stopped,
			// An empty replica: PD knows the add's first step is done.
			Placeholder:  n.isUnfilled(pid),
			Commit:       commit,
			LearnerMatch: learnerMatch,
		})
		// How far the last copy got: an add's progress while its copy
		// moves, which its match does not show.
		if m := n.copyMarkOf(pid); m.furthest > 0 {
			last := req.Partitions[len(req.Partitions)-1]
			last.CopyProgress, last.CopyIndex, last.CopyTerm = m.furthest, m.index, m.term
		}
		if sz, err := n.data.PartitionSize(pid); err == nil {
			req.PartitionBytes[pid] = sz
		}
	}
	req.Store.LeaderCount = int32(leaders)
	return req
}

// ReportToPD heartbeats once, so PD's directory learns this node's
// current topology now rather than at the next tick. Operators PD returns
// are NOT applied: this is a report, not a scheduling round, which is
// what a test that has just split a partition and wants the directory to
// know needs -- the loop would also run PD's balancer, which merges a
// tiny new partition straight back.
func (n *Node) ReportToPD(ctx context.Context, c *pd.Client) error {
	_, err := c.Heartbeat(ctx, n.heartbeatRequest())
	return err
}

// StartPDLink registers the names this node's partitions already hold
// with PD, then runs the heartbeat loop until the node closes.
//
// The registration comes first: a store loaded before ids came from PD
// holds ids PD may give other names, so until PD has them at the ids its
// rows carry, nothing may take an id from PD. A name PD knows at another
// id, an id PD gives another name, or two hosted partitions disagreeing,
// is ErrCatalogDiverged; the node is then left unlinked (new names
// refused) and the caller must not serve it.
//
// PD not answering, or names still landing on the store while they are
// registered, is NOT a failure: registration retries, with capped backoff,
// until it succeeds, ctx ends or the node closes. Raft keeps
// running throughout, so the node's replicas keep their partitions'
// quorum. It sends no heartbeats meanwhile, which is acceptable because
// heartbeats carry nothing a node that cannot reach PD could deliver
// anyway, and an unlinked node takes no PD operator, allocates no name
// and gets no PD timestamp -- it serves nothing that needs PD to agree.
//
// Operators arrive in the heartbeat RESPONSE, so PD never dials a store.
// A failed heartbeat is logged and retried on the next tick: PD being
// briefly unreachable must not stop a store from serving traffic it already
// has the data for.
func (n *Node) StartPDLink(ctx context.Context, c *pd.Client, every time.Duration) error {
	// Refused once closing, before it touches a store. Checked again
	// under n.mu where the heartbeat is counted in loops: Close's Wait
	// must not race the Add.
	select {
	case <-n.gcOff:
		return ErrClosing
	default:
	}
	// PD judges this store's identity before the node links at all: a
	// refused store (a retired id, or a directory PD does not know under
	// this id) stops here, its groups with it, rather than vote and serve
	// under an id whose votes it has lost. Identity only: nothing is
	// planned, so no operator is handed out before the loop can run it.
	// PD unreachable is not a refusal; the loop's heartbeats judge it then.
	idReq := n.heartbeatRequest()
	idReq.IdentityOnly = true
	if _, err := c.Heartbeat(ctx, idReq); errors.Is(err, pd.ErrStoreRefused) {
		n.refuse(err)
		return fmt.Errorf("cluster: node %d: link to PD: %w", n.cfg.NodeID, err)
	} else if err != nil {
		log.Printf("cluster: node %d: PD identity check: %v; the heartbeats will check it", n.cfg.NodeID, err)
	}
	// From here peers no configuration names are found in PD's directory,
	// so a node PD placed a replica on is reached without editing every
	// other node's configuration. Not before the identity check: a refused
	// node reaches no one.
	peers := newPDResolver(n.reg, c.RefreshDirectory)
	n.reg.SetResolver(peers.resolve)
	// Local allocation stops first, even on a single store that was
	// allocating locally: a name allocated during the registration would
	// be one PD has not heard of.
	catalog.UseAllocator(n.data, unlinkedNames{})
	if err := n.registerHeldNames(ctx, c); err != nil {
		return fmt.Errorf("cluster: node %d: link to PD: %w", n.cfg.NodeID, err)
	}
	n.adoptConfVers(ctx, c)
	// Retained, not just used for heartbeats: on a managed store every
	// write needs a timestamp that orders across partitions, and PD is
	// the only thing that can supply one.
	n.pd.Store(c)
	// Catalog ids from here on are PD's, cluster-wide, and a name reaches
	// a partition through that partition's log (see writeOnce), not
	// through a local write that only this node would hold.
	catalog.UseAllocator(n.data, &pdNames{c: c})
	if every <= 0 {
		every = 5 * time.Second // spec §6.5: store heartbeats every 5s
	}
	n.pdEvery.Store(int64(every))
	n.mu.Lock()
	select {
	case <-n.gcOff:
		n.mu.Unlock()
		return ErrClosing
	default:
	}
	n.loops.Add(1)
	n.mu.Unlock()
	// After the heartbeat, on a context of its own: a slow directory read
	// must never cost a heartbeat.
	sweepPeers := func() {
		ctx, cancel := context.WithTimeout(n.stopped, rpc.ResolveTimeout)
		defer cancel()
		peers.sweep(ctx, time.Now())
	}
	go func() {
		defer n.loops.Done()
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-n.gcOff:
				return
			case <-t.C:
			}
			ctx, cancel := context.WithTimeout(n.stopped, every)
			n.adoptConfVers(ctx, c)
			ops, err := c.Heartbeat(ctx, n.heartbeatRequest())
			if errors.Is(err, pd.ErrStoreRefused) {
				cancel()
				n.refuse(err)
				return
			}
			if err != nil {
				cancel()
				log.Printf("cluster: node %d: PD heartbeat: %v", n.cfg.NodeID, err)
				sweepPeers()
				continue
			}
			// Ranges first, operators second: a SPLIT in this response
			// was computed against PD's range, which the store may be
			// about to learn for the first time.
			n.adoptRanges(ctx, c)
			n.checkRemovals(ctx, c)
			for _, op := range ops {
				if err := n.ApplyOperator(ctx, op); err != nil {
					// A stale operator included. It is expected during
					// reconfiguration, but silently dropping it is how
					// every operator PD ever issued went unrun for months:
					// PD's epoch and the group's were different numbers.
					log.Printf("cluster: node %d: operator %v on partition %d: %v",
						n.cfg.NodeID, op.GetKind(), op.GetPartitionId(), err)
				}
			}
			cancel()
			sweepPeers()
		}
	}()
	return nil
}

// pdResolverTTL is how long the resolver serves one read of PD's directory.
const pdResolverTTL = time.Second

// pdResolver looks a peer's address up in PD's directory, which every
// store's heartbeat keeps current (StorePb.Addr). A retired store is never
// answered: it keeps its entry -- its id is never reused -- but must never
// be dialled again.
type pdResolver struct {
	peers resolvedPeers
	read  func(context.Context) (*pd.Directory, error)

	// mu is held across the read, so lookups that arrive together share
	// one: every id the transport has not met asks within the same tick.
	mu  sync.Mutex
	dir *pd.Directory
	at  time.Time
	// swept is when sweep last read the directory.
	swept time.Time
}

func newPDResolver(peers resolvedPeers, read func(context.Context) (*pd.Directory, error)) *pdResolver {
	return &pdResolver{peers: peers, read: read}
}

// peerSweepEvery is how often the heartbeat loop checks the peers PD gave
// against PD's directory (sweep).
const peerSweepEvery = 10 * time.Second

// sweep re-reads PD's directory, at most every peerSweepEvery, and forgets
// every resolved peer PD has retired or no longer knows (see refreshLocked).
// It is what drops a retired peer promptly on a node that looks nothing up
// -- a lookup is the only other thing that reads the directory. A node
// whose peers are all configured has nothing to check and reads nothing.
// The heartbeat loop calls it after every heartbeat.
func (r *pdResolver) sweep(ctx context.Context, now time.Time) {
	if len(r.peers.Resolved()) == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.swept.IsZero() && now.Sub(r.swept) < peerSweepEvery {
		return
	}
	r.swept = now
	if err := r.refreshLocked(ctx); err != nil {
		log.Printf("cluster: check peers against PD's directory: %v", err)
	}
}

// resolvedPeers is what the resolver needs of the registry: rpc.Registry.
type resolvedPeers interface {
	Resolved() []uint64
	Retire(id uint64)
}

// resolve is an rpc.Resolver.
func (r *pdResolver) resolve(ctx context.Context, id uint64) (string, bool) {
	if a, ok := peerAddrOverride(id); ok {
		return a, true
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.dir == nil || time.Since(r.at) >= pdResolverTTL {
		if err := r.refreshLocked(ctx); err != nil {
			// No stale answer: the copy held may predate the store's
			// retirement. The caller drops what it meant to send, and
			// raft sends again.
			return "", false
		}
	}
	return answer(r.dir, id)
}

// refreshLocked reads PD's directory into the cache, and drops every peer
// resolved earlier that PD has since retired, or no longer knows, with its
// connection -- now, not when that connection next fails: a retired store
// must not be talked to. Configured peers are never in Resolved. r.mu is
// held.
func (r *pdResolver) refreshLocked(ctx context.Context) error {
	d, err := r.read(ctx)
	if err != nil {
		return err
	}
	r.dir, r.at = d, time.Now()
	for _, p := range r.peers.Resolved() {
		if _, ok := answer(d, p); !ok {
			r.peers.Retire(p)
		}
	}
	return nil
}

// answer is the address PD's directory gives a store others may dial: none
// for a store it does not know, or has retired.
func answer(d *pd.Directory, id uint64) (string, bool) {
	st, ok := d.Stores[id]
	if !ok || st.Explicit == pd.StoreTombstone || st.Addr == "" {
		return "", false
	}
	return st.Addr, true
}

// PDLinked reports whether StartPDLink has linked this node to PD: whether
// its heartbeat loop, which adopts partition ranges, is running.
func (n *Node) PDLinked() bool { return n.pd.Load() != nil }

// ErrNoRange means a partition has not adopted its range from PD yet.
var ErrNoRange = errors.New("cluster: partition has no range record yet")

// requireRangeRecord refuses a topology operator for a partition that has
// not adopted its range. PD computed the cut against the range it holds;
// a store with no record would cut "everything" instead, and the two
// would then disagree about what the halves are -- measured as the
// directory recording a merge that never happened. The operator is
// retried after adoptRanges, which runs before operators on every tick,
// so this fires only when adoption itself failed.
func (n *Node) requireRangeRecord(pid uint32) error {
	has, err := n.hasRangeRecord(pid)
	if err != nil {
		return err
	}
	if !has {
		return fmt.Errorf("%w: partition %d", ErrNoRange, pid)
	}
	return nil
}

// adoptRanges gives every partition this node LEADS and holds no range
// record for the range PD's directory says it owns.
//
// A node's config says which partitions it hosts, not which slice of the
// keyspace each holds; that is PD's to decide (see SetRange). Until this
// ran, nothing carried the decision back to the store: a cluster
// bootstrapped into PD with two halves had every store believing both
// partitions owned everything, so the ownership check never fired, and a
// split cut a range PD did not think the partition had. Done from the
// heartbeat loop because that is where leadership is known and PD is
// reachable, and once per partition -- a record, once written, is
// maintained by splits and merges from then on.
func (n *Node) adoptRanges(ctx context.Context, c *pd.Client) {
	var todo []uint32
	for _, pid := range n.Partitions() {
		g, err := n.group(pid)
		if err != nil || g.LeaderID() != n.cfg.NodeID {
			continue
		}
		if has, err := n.hasRangeRecord(pid); err != nil || has {
			continue
		}
		todo = append(todo, pid)
	}
	if len(todo) == 0 {
		return
	}
	d, err := c.Directory(ctx)
	if err != nil {
		return
	}
	for _, pid := range todo {
		p, ok := d.Partitions[pid]
		if !ok || p.Range.Empty() {
			continue
		}
		if err := n.SetRange(ctx, pid, p.Range); err != nil {
			log.Printf("cluster: node %d: adopt PD's range for partition %d: %v", n.cfg.NodeID, pid, err)
			continue
		}
		log.Printf("cluster: node %d: partition %d adopted range [%d,%d) from PD",
			n.cfg.NodeID, pid, p.Range.Lo, p.Range.Hi)
	}
}

// confVerDirEvery is how often adoptConfVers may read PD's directory.
const confVerDirEvery = 10 * time.Second

// adoptConfVers gives every partition this node leads whose ConfVer is
// provisional (see raftx.Group.ConfVerProvisional) the exact one: PD's,
// or its own count if that is higher, or its own when PD does not know the
// partition, since there is no other count to take. A group not yet able
// to tell which conf changes PD's count holds -- see
// raftx.Group.AdoptConfVer -- and any that fails, is tried again on the
// next tick, from the directory read then if it is due, else the one read
// last (at most confVerDirEvery old). Followers never adopt; they keep the
// mark until they lead or a copy carries an exact count.
func (n *Node) adoptConfVers(ctx context.Context, c *pd.Client) {
	var todo []uint32
	for _, pid := range n.Partitions() {
		g, err := n.group(pid)
		if err == nil && g.ConfVerProvisional() && g.LeaderID() == n.cfg.NodeID {
			todo = append(todo, pid)
		}
	}
	if len(todo) == 0 {
		return
	}
	// refresh reads PD's directory, at most once a call, failed or not;
	// read reports that it succeeded in this call.
	read, tried := false, false
	refresh := func() {
		if tried {
			return
		}
		tried = true
		d, err := c.RefreshDirectory(ctx)
		if err != nil {
			log.Printf("cluster: node %d: read PD's directory for conf_vers: %v", n.cfg.NodeID, err)
			return
		}
		n.confVerDir, n.confVerDirAt, read = d, time.Now(), true
	}
	if n.confVerDir == nil || time.Since(n.confVerDirAt) >= confVerDirEvery {
		if refresh(); n.confVerDir == nil {
			return
		}
	}
	for _, pid := range todo {
		g, err := n.group(pid)
		if err != nil {
			continue
		}
		// Unknown is final only as PD's answer in this call: a cached
		// directory may predate PD learning of the partition. Asked now
		// and still unknown, the group takes its own count (PD's 0).
		p, known := n.confVerDir.Partitions[pid]
		if !known && !read {
			if refresh(); !read {
				continue // PD did not answer: a later tick
			}
			p = n.confVerDir.Partitions[pid]
		}
		pdVer := p.ConfVer
		before := g.ConfVer()
		adopted, err := g.AdoptConfVer(pdVer)
		switch {
		case errors.Is(err, raftx.ErrAdoptLater):
		case err != nil:
			log.Printf("cluster: node %d: partition %d: adopt PD's conf_ver %d: %v", n.cfg.NodeID, pid, pdVer, err)
		case adopted:
			log.Printf("cluster: node %d: partition %d's provisional conf_ver %d is now %d (PD holds %d)",
				n.cfg.NodeID, pid, before, g.ConfVer(), pdVer)
		}
	}
}

// splitMissing names which half of a SPLIT operator the caller left out.
func splitMissing(op *rpc.Operator) string {
	if op.GetNewPartitionId() == 0 {
		return "new partition id"
	}
	return "cut point"
}
