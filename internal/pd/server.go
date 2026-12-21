package pd

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"sort"
	"strings"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"triegraph/internal/kv"
	"triegraph/internal/rpc"
)

// leaderHintPrefix marks the leader address inside a redirect error, so a
// client can extract it without a second round trip.
const leaderHintPrefix = "pd-leader="

// LeaderHint extracts the leader address a redirect error carries.
func LeaderHint(err error) (string, bool) {
	if err == nil {
		return "", false
	}
	msg := err.Error()
	i := strings.Index(msg, leaderHintPrefix)
	if i < 0 {
		return "", false
	}
	rest := msg[i+len(leaderHintPrefix):]
	if j := strings.IndexAny(rest, " )"); j >= 0 {
		rest = rest[:j]
	}
	if rest == "" {
		return "", false
	}
	return rest, true
}

// Server is the PD gRPC service.
type Server struct {
	rpc.UnimplementedPdServer
	n *Node

	// partMu serialises heartbeats' updates of the directory's entries.
	partMu sync.Mutex

	// topoMu guards topoIndex: per partition, the range_index of the last
	// heartbeat report PD acted on as a topology change (see
	// PartitionMetaPb.range_index). In memory only: after a PD failover the
	// first claim is taken, which is the state before this existed.
	topoMu    sync.Mutex
	topoIndex map[uint32]uint64
}

func NewServer(n *Node) *Server { return &Server{n: n, topoIndex: map[uint32]uint64{}} }

// topologyNews reports whether a leader's range report for pid carries a
// topology index beyond the last one PD acted on, and records it if so.
// A report with index 0 (an adopted range, or a store predating the
// index) is news only if PD has acted on nothing for pid yet.
func (s *Server) topologyNews(pid uint32, index uint64) bool {
	s.topoMu.Lock()
	defer s.topoMu.Unlock()
	if last, ok := s.topoIndex[pid]; ok && index <= last {
		return false
	}
	s.topoIndex[pid] = index
	return true
}

// requireLeader refuses on a follower and names the leader.
func (s *Server) requireLeader() error {
	lead := s.n.LeaderID()
	if lead == s.n.cfg.NodeID {
		return nil
	}
	if lead == 0 {
		return status.Error(codes.Unavailable, "pd: no leader elected yet")
	}
	addr := s.n.cfg.Peers[lead]
	return status.Errorf(codes.FailedPrecondition,
		"pd: not the leader; leader is node %d (%s%s)", lead, leaderHintPrefix, addr)
}

// Bootstrap seeds the directory. Idempotent: a retried startup returns the
// existing directory rather than an error.
//
// A store id the request names that PD has already retired is refused
// with PermissionDenied (the apply rejects the put; see admitStore), and
// the bootstrap with it: retired ids are never taken back, by a bootstrap or
// by anything else. Only a directory with no partitions bootstraps at all,
// so this needs a store retired before the first partition existed.
func (s *Server) Bootstrap(ctx context.Context, req *rpc.BootstrapRequest) (*rpc.BootstrapResponse, error) {
	if err := s.requireLeader(); err != nil {
		return nil, err
	}
	if err := s.n.readBarrier(ctx); err != nil {
		return nil, toStatus(err)
	}
	if len(s.n.State().Directory().Partitions) > 0 {
		resp := directoryToResponse(s.n.State().Directory())
		return &rpc.BootstrapResponse{
			Stores: resp.GetStores(), Partitions: resp.GetPartitions(), Already: true,
		}, nil
	}
	if len(req.GetPartitions()) == 0 {
		return nil, status.Error(codes.InvalidArgument,
			"pd: bootstrap needs at least one partition")
	}
	for _, sp := range req.GetStores() {
		st := pbToStore(sp)
		st.LastHeartbeat = s.n.now()
		b, err := EncodePutStore(st)
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		if err := s.n.Propose(ctx, b); err != nil {
			return nil, toStatus(err)
		}
	}
	for _, pp := range req.GetPartitions() {
		if pp.GetId() == 0 {
			return nil, status.Error(codes.InvalidArgument,
				"pd: partition id 0 is reserved for PD itself")
		}
		r := kv.VIDRange{Lo: pp.GetRangeLo(), Hi: pp.GetRangeHi()}
		if r.Empty() {
			// A caller that names no range means "the whole keyspace". A
			// bootstrap that left it empty would produce a directory
			// nothing routes through.
			r = kv.FullRange()
		}
		b, err := EncodePutPartition(PartitionMeta{
			ID: pp.GetId(), Voters: pp.GetVoters(), Learners: pp.GetLearners(),
			Leader: pp.GetLeader(), Range: r,
		})
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		if err := s.n.Propose(ctx, b); err != nil {
			return nil, toStatus(err)
		}
	}
	// A bad bootstrap must fail at bootstrap. A directory that does not tile
	// the keyspace is not something a later operation repairs.
	if err := s.n.State().Directory().Coverage(); err != nil {
		return nil, status.Errorf(codes.InvalidArgument,
			"pd: the bootstrapped directory does not tile the keyspace: %v", err)
	}
	resp := directoryToResponse(s.n.State().Directory())
	return &rpc.BootstrapResponse{Stores: resp.GetStores(), Partitions: resp.GetPartitions()}, nil
}

// Tso leases timestamps.
func (s *Server) Tso(ctx context.Context, req *rpc.TsoRequest) (*rpc.TsoResponse, error) {
	if err := s.requireLeader(); err != nil {
		return nil, err
	}
	n := req.GetCount()
	if n == 0 {
		return nil, status.Error(codes.InvalidArgument, "pd: count must be at least 1")
	}
	first, err := s.n.Tso(ctx, n)
	if err != nil {
		if errors.Is(err, ErrLeaseTooLarge) {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		return nil, toStatus(err)
	}
	return &rpc.TsoResponse{First: first, Count: n}, nil
}

// StoreHeartbeat folds a store's telemetry in and returns its operators.
func (s *Server) StoreHeartbeat(ctx context.Context, req *rpc.StoreHeartbeatRequest) (*rpc.StoreHeartbeatResponse, error) {
	if err := s.requireLeader(); err != nil {
		return nil, err
	}
	sp := req.GetStore()
	if sp.GetId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "pd: store id 0 is not valid")
	}
	// A retired id, or a data directory other than the one PD knows under
	// this id, is refused before anything it says is taken. The apply
	// checks again (putStoreLocked), against the replicated state; this
	// check is also the one that refuses a store that sends no
	// incarnation once PD holds one.
	cur, _ := s.n.State().Store(sp.GetId())
	if err := admitStore(cur, sp.GetId(), sp.GetIncarnation(), true); err != nil {
		return nil, toStatus(err)
	}
	// PD stamps the heartbeat with ITS clock. A store's own clock is not
	// evidence about that store's liveness.
	st := pbToStore(sp)
	st.LastHeartbeat = s.n.now()
	if pb := req.GetPartitionBytes(); len(pb) > 0 {
		st.PartitionBytes = pb
	}
	// What the store holds of each partition, from its own entries and
	// nothing else: the add sequence's steps are judged on them.
	st.Placeholders, st.Filled = heldReplicas(req.GetPartitions())
	b, err := EncodePutStore(st)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if err := s.n.Propose(ctx, b); err != nil {
		return nil, toStatus(err)
	}
	if req.GetIdentityOnly() {
		// Judged and recorded; the partitions are not read and nothing is
		// planned, so no operator is handed out and lost.
		return &rpc.StoreHeartbeatResponse{}, nil
	}
	// From here the directory is read to decide what to write to it, so this
	// node must lead and have applied what earlier leaders committed.
	term, err := s.n.leading()
	if err != nil {
		return nil, toStatus(err)
	}
	// The scheduler's term first: a new term clears what it kept from
	// the last, and the progress this heartbeat reports is this term's.
	s.n.sched.Lead(term)
	if err := s.n.readBarrier(ctx); err != nil {
		return nil, toStatus(err)
	}
	// One heartbeat at a time from here: each entry is read, changed and
	// written back whole, and two at once would undo each other's change (a
	// replica's stopped mark, say, until its next heartbeat).
	s.partMu.Lock()
	defer s.partMu.Unlock()
	for _, pp := range req.GetPartitions() {
		if cp := pp.GetCopyProgress(); cp > 0 {
			// How far a copy to this store has got: an add to it is making
			// progress while that rises (see SchedulerConfig.AddTimeout).
			s.n.sched.ObserveCopy(pp.GetId(), sp.GetId(), CopyMark{
				Index: pp.GetCopyIndex(), Term: pp.GetCopyTerm(), Furthest: cp,
			})
		}
		cur, ok := s.n.State().Directory().Partitions[pp.GetId()]
		if !ok {
			continue
		}
		// The range is carried over, always: it is PD's to decide and the
		// topology loop below is where a store's report of it is judged.
		// This used to write ID, voters and leader only, and
		// putPartitionLocked takes what it is given: the first heartbeat
		// that named a leader left the partition with the empty range
		// [0,0), which no vertex routes to. Every write in the cluster
		// then failed with "no partition holds that vertex". Unnoticed
		// because no harness both heartbeated and routed until the chaos
		// gate's worker started doing both.
		next := cur.clone()
		if pp.GetLeader() == sp.GetId() && cur.Leader == sp.GetId() && pp.GetConfVer() >= cur.ConfVer {
			// Its log progress, which a promotion waits on: only from the
			// replica the directory already has as leader, at its
			// conf_ver or past it, so a deposed leader that still
			// believes it leads cannot overwrite the real one's. Kept by
			// the scheduler, not replicated: it moves with every write.
			s.n.sched.ObserveProgress(pp.GetId(), pp.GetCommit(), pp.GetLearnerMatch())
		}
		if pp.GetLeader() == sp.GetId() {
			// The leader's own report is the authority on membership and
			// epoch: its ConfState is what an operator will be checked
			// against.
			next.Leader = pp.GetLeader()
			next.Voters = append([]uint64(nil), pp.GetVoters()...)
			next.Learners = append([]uint64(nil), pp.GetLearners()...)
			// Never lowered: conf_ver is an epoch, and a report below
			// PD's (or 0, no report: a leader whose count is still
			// provisional) is not news about it.
			next.ConfVer = max(cur.ConfVer, pp.GetConfVer())
		} else if pp.GetLeader() != 0 && cur.Leader != pp.GetLeader() {
			// A follower knows who leads; that much is worth taking
			// before the leader's own heartbeat arrives.
			next.Leader = pp.GetLeader()
		}
		// A store speaks for its OWN replica's health: one stopped (its
		// group failed for good) is recorded against it, so the scheduler
		// replaces it; one running again is cleared. Only a voter's mark
		// counts, and the leader's membership report drops marks on
		// stores that are no longer voters.
		self := sp.GetId()
		marked := slices.Contains(next.StoppedReplicas, self)
		switch {
		case pp.GetStopped() && !marked && next.HasVoter(self):
			next.StoppedReplicas = append(next.StoppedReplicas, self)
		case !pp.GetStopped() && marked:
			next.StoppedReplicas = slices.DeleteFunc(next.StoppedReplicas, func(id uint64) bool { return id == self })
		}
		next.StoppedReplicas = slices.DeleteFunc(next.StoppedReplicas, func(id uint64) bool { return !next.HasVoter(id) })
		if next.Leader == cur.Leader && next.ConfVer == cur.ConfVer &&
			slices.Equal(sortedCopy(next.Voters), sortedCopy(cur.Voters)) &&
			slices.Equal(sortedCopy(next.Learners), sortedCopy(cur.Learners)) &&
			slices.Equal(sortedCopy(next.StoppedReplicas), sortedCopy(cur.StoppedReplicas)) {
			continue
		}
		b, err := EncodePutPartition(next)
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		if err := s.n.Propose(ctx, b); err != nil {
			return nil, toStatus(err)
		}
	}
	// Topology the store reports and PD does not have. Only from the
	// partition's LEADER: a lagging follower reports the range it had
	// before a split or merge it has not applied yet, and taking that as
	// news would undo in the directory what the leader just did, until the
	// leader's next heartbeat did it again -- a directory that flaps
	// between two topologies as fast as replicas heartbeat.
	for _, pp := range req.GetPartitions() {
		if pp.GetLeader() != sp.GetId() {
			continue
		}
		reported := kv.VIDRange{Lo: pp.GetRangeLo(), Hi: pp.GetRangeHi()}
		if reported.Empty() {
			continue // the store has no range record yet: no knowledge, no news
		}
		if s.n.State().Retired(pp.GetId()) {
			// Merged away. Ids are never reused, so this is a replica that
			// has not applied the merge -- or a leader parked before it --
			// and taking its report would resurrect the donor as a "split
			// child" of the partition that absorbed it.
			continue
		}
		d := s.n.State().Directory()
		cur, known := d.Partitions[pp.GetId()]
		var b []byte
		var err error
		switch {
		case !known:
			// A partition PD does not know about is a split that has
			// already happened on disk. PD records it rather than
			// second-guessing: the data has already moved, and a
			// directory that disagrees is the thing that is wrong.
			parent, at, ok := d.splitParentOf(reported)
			if !ok {
				continue
			}
			// The child's range record carries the PARENT's log index of
			// the split, so the parent's own topology floor moves too: a
			// parent leader still reporting the pre-split range is behind
			// this, not ahead of it.
			if !s.topologyNews(parent, pp.GetRangeIndex()) {
				continue
			}
			b, err = EncodeApplySplit(parent, pp.GetId(), at)
		case cur.Range != reported:
			// A known partition reporting a wider range than PD has is a
			// merge that has already happened: it absorbed the neighbour
			// whose range makes up the difference. Same reasoning -- and
			// only from a report beyond the last topology PD acted on.
			donor, ok := d.mergeDonorOf(cur, reported)
			if !ok {
				continue
			}
			if !s.topologyNews(cur.ID, pp.GetRangeIndex()) {
				continue
			}
			b, err = EncodeApplyMerge(cur.ID, donor)
		default:
			continue
		}
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		if err := s.n.Propose(ctx, b); err != nil {
			return nil, toStatus(err)
		}
	}

	// Retire the stores down for good before planning, so the plan
	// already sees them gone. Any heartbeat does it: the dead store sends
	// none of its own.
	d := s.n.State().Directory()
	retired := false
	for _, id := range s.n.sched.RetireDue(d, s.n.now(), term) {
		// Conditional on the heartbeat this decision saw: one from the
		// store applied before this does undoes it (see RetireStore).
		b, err := EncodeRetireStore(id, d.Stores[id].LastHeartbeat)
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		if err := s.n.Propose(ctx, b); err != nil {
			return nil, toStatus(err)
		}
		retired = true
		if st, ok := s.n.State().Store(id); ok && st.Explicit == StoreTombstone {
			log.Printf("pd: store %d has been down for longer than %v; retired, and its id is never reused",
				id, s.n.sched.cfg.StoreRetireAfter)
		}
	}
	if retired {
		d = s.n.State().Directory() // the plan must see the tombstones
	}
	ops := s.n.operatorsFor(sp.GetId(), term, d)
	// A rebalance move is recorded before any of its operators leave PD,
	// and forgotten once it ends: the record is how a new leader carries
	// it on, source included (see Scheduler.MoveRecords). Heartbeats are
	// handled one at a time from partMu on, so no other heartbeat hands
	// out a move's step before its record is committed.
	puts, clears := s.n.sched.MoveRecords(d)
	for _, m := range puts {
		b, err := EncodePutMove(m)
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		if err := s.n.Propose(ctx, b); err != nil {
			return nil, toStatus(err)
		}
	}
	for _, m := range clears {
		b, err := EncodeClearMove(m)
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		if err := s.n.Propose(ctx, b); err != nil {
			return nil, toStatus(err)
		}
	}
	// A split's new id is replicated BEFORE the operator leaves PD. If the
	// leader failed over in between, the successor would otherwise re-issue
	// the same id for a different split.
	split := false
	for _, op := range ops {
		if op.GetKind() != rpc.Operator_SPLIT {
			continue
		}
		split = true
		b, err := EncodeAllocPartitionID(op.GetNewPartitionId())
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		if err := s.n.Propose(ctx, b); err != nil {
			return nil, toStatus(err)
		}
	}
	if split {
		// An id is this split's alone only if no other leader chose one
		// between its choice here and its commit.
		if err := s.n.stillLeading(ctx, term); err != nil {
			return nil, toStatus(err)
		}
	}
	return &rpc.StoreHeartbeatResponse{
		Operators: ops, AddTimeoutMs: s.n.sched.cfg.AddTimeout.Milliseconds(),
	}, nil
}

// RequestOperator queues a manual SPLIT or MERGE. See Scheduler.Request.
func (s *Server) RequestOperator(ctx context.Context, req *rpc.RequestOperatorRequest) (*rpc.RequestOperatorResponse, error) {
	if err := s.requireLeader(); err != nil {
		return nil, err
	}
	if err := s.n.readBarrier(ctx); err != nil {
		return nil, toStatus(err)
	}
	if _, ok := s.n.State().Directory().Partitions[req.GetPartitionId()]; !ok {
		return nil, status.Errorf(codes.NotFound, "pd: no partition %d", req.GetPartitionId())
	}
	if err := s.n.sched.Request(req.GetKind(), req.GetPartitionId()); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	return &rpc.RequestOperatorResponse{}, nil
}

// ForceRetireStore retires a store at once, whatever it still holds. See
// the RPC in pd.proto: DANGEROUS, the operator's override of RetireDue's
// rule that a store holding replicas is never retired. The replicas it
// held are named in the response and the log.
func (s *Server) ForceRetireStore(ctx context.Context, req *rpc.ForceRetireStoreRequest) (*rpc.ForceRetireStoreResponse, error) {
	if err := s.requireLeader(); err != nil {
		return nil, err
	}
	if err := s.n.readBarrier(ctx); err != nil {
		return nil, toStatus(err)
	}
	id := req.GetStoreId()
	d := s.n.State().Directory()
	st, ok := d.Stores[id]
	if !ok || id == 0 {
		return nil, status.Errorf(codes.NotFound, "pd: no store %d", id)
	}
	// A store PD hears from, or heard from moments ago, is alive as far as
	// PD knows: retiring it is refused unless the operator says so.
	if state := st.StateAt(s.n.now(), s.n.cfg.Timeouts); (state == StoreUp || state == StoreDisconnected) && !req.GetLive() {
		log.Printf("pd: force-retire of store %d refused: PD sees it as %v; confirm it as live to retire it anyway", id, state)
		return nil, status.Errorf(codes.FailedPrecondition,
			"pd: store %d is %v to PD, not down; confirm it as live (--force-retire-live) to retire it anyway", id, state)
	}
	held := s.n.sched.HeldPartitions(d, id)
	b, err := EncodeRemoveStore(id)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if err := s.n.Propose(ctx, b); err != nil {
		return nil, toStatus(err)
	}
	if len(held) > 0 {
		log.Printf("pd: WARNING: store %d force-retired by an operator while still a replica of partitions %v; "+
			"those replicas are lost to their partitions, and its id is never reused", id, held)
	} else {
		log.Printf("pd: store %d force-retired by an operator; its id is never reused", id)
	}
	return &rpc.ForceRetireStoreResponse{HeldPartitions: held}, nil
}

func (s *Server) GetDirectory(ctx context.Context, _ *rpc.GetDirectoryRequest) (*rpc.GetDirectoryResponse, error) {
	if err := s.requireLeader(); err != nil {
		return nil, err
	}
	// Not below a directory another leader has already served.
	if err := s.n.readBarrier(ctx); err != nil {
		return nil, toStatus(err)
	}
	return directoryToResponse(s.n.State().Directory()), nil
}

func sortedCopy(xs []uint64) []uint64 {
	out := append([]uint64(nil), xs...)
	slices.Sort(out)
	return out
}

func directoryToResponse(d *Directory) *rpc.GetDirectoryResponse {
	out := &rpc.GetDirectoryResponse{}
	for _, st := range d.Stores {
		out.Stores = append(out.Stores, storeToPb(st))
	}
	for _, p := range d.Partitions {
		out.Partitions = append(out.Partitions, partitionToPb(p))
	}
	// Deterministic order, so a test comparing two responses compares
	// content rather than map iteration order.
	sort.Slice(out.Stores, func(i, j int) bool { return out.Stores[i].GetId() < out.Stores[j].GetId() })
	sort.Slice(out.Partitions, func(i, j int) bool { return out.Partitions[i].GetId() < out.Partitions[j].GetId() })
	return out
}

func toStatus(err error) error {
	switch {
	case errors.Is(err, ErrStoreRefused):
		// Its own code, not ErrNotLeader's FailedPrecondition: every PD
		// gives the same answer, so a client must stop on it rather than
		// try the next PD (see Client.callLeader).
		var r *storeRefused
		if errors.As(err, &r) {
			return status.Error(codes.PermissionDenied, r.msg)
		}
		return status.Error(codes.PermissionDenied, err.Error())
	case errors.Is(err, ErrNotLeader):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, err.Error())
	}
	return status.Error(codes.Internal, fmt.Sprintf("pd: %v", err))
}

// RegisterName returns the cluster-wide id for a catalog name, allocating
// one on first use.
//
// The applied registry is checked first, so a known name costs no Raft
// write -- every node asks once per name it meets. Otherwise the command is
// proposed and the id is read back after THIS replica applied it: the apply
// chose it from replicated state, so the answer is the one every replica
// holds, including when a concurrent registration of the same name
// committed first. A proposal lost to a leader change ends only with ctx;
// the client's retry against the new leader is safe for the same reason.
func (s *Server) RegisterName(ctx context.Context, req *rpc.RegisterNameRequest) (*rpc.RegisterNameResponse, error) {
	if err := s.requireLeader(); err != nil {
		return nil, err
	}
	if err := validRegistration(req.GetNs(), req.GetName(), req.GetWantId()); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	ns, name := uint8(req.GetNs()), req.GetName()
	if id, ok := s.n.State().NameID(ns, name); ok {
		return &rpc.RegisterNameResponse{Id: uint32(id)}, nil
	}
	b, err := EncodeRegisterName(ns, name, uint16(req.GetWantId()))
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if err := s.n.Propose(ctx, b); err != nil {
		if errors.Is(err, ErrNamespaceFull) {
			return nil, status.Error(codes.ResourceExhausted, err.Error())
		}
		return nil, toStatus(err)
	}
	id, ok := s.n.State().NameID(ns, name)
	if !ok {
		// Propose returned nil, so this replica applied the command, and an
		// applied register_name always leaves the name registered.
		return nil, status.Errorf(codes.Internal, "pd: %q in ns %d not registered after its apply", name, ns)
	}
	return &rpc.RegisterNameResponse{Id: uint32(id)}, nil
}

// GetNames returns the whole registry, never older than a RegisterName
// that has already answered.
//
// Being leader is not enough for that: raftx reports leadership as soon as
// raft elects, before the new leader has applied the entries its
// predecessor committed, so a just-elected leader's registry can lack a
// name the old leader already handed out. A ReadIndex barrier closes the
// window -- etcd raft holds a leader's ReadIndex until it has committed an
// entry in its own term (raft.go, pendingReadIndexMessages), so the index
// returned covers everything committed before the election, and waiting
// for it to apply puts those names in the registry. RegisterName needs no
// barrier: a missed name there only costs a proposal, which the apply
// dedupes to the existing id.
func (s *Server) GetNames(ctx context.Context, _ *rpc.GetNamesRequest) (*rpc.GetNamesResponse, error) {
	if err := s.requireLeader(); err != nil {
		return nil, err
	}
	if err := s.n.readBarrier(ctx); err != nil {
		return nil, toStatus(err)
	}
	return &rpc.GetNamesResponse{Names: namesToPb(s.n.State().Names())}, nil
}

// heldReplicas sorts a heartbeat's entries into the partitions the store
// holds as placeholders and those it holds running with data. A stopped
// replica is neither: it is not the new replica an add is waiting for.
func heldReplicas(parts []*rpc.PartitionMetaPb) (placeholders, filled []uint32) {
	for _, pp := range parts {
		switch {
		case pp.GetPlaceholder():
			placeholders = append(placeholders, pp.GetId())
		case !pp.GetStopped():
			filled = append(filled, pp.GetId())
		}
	}
	return placeholders, filled
}
