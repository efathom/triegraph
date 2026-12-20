package pd

import (
	"fmt"
	"slices"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"triegraph/internal/kv"
	"triegraph/internal/raftx"
	"triegraph/internal/rpc"
)

// State is PD's replicated state machine.
//
// In memory rather than on disk: the whole directory is a few hundred stores
// and a few thousand partitions — kilobytes. It rebuilds by replaying the
// Raft log, which is snapshotted like any other group's. A second storage
// engine here would buy nothing and add a second crash-consistency story.
type State struct {
	mu        sync.RWMutex
	dir       *Directory
	watermark int64
	applied   uint64
	// nextPID is the id high-water mark. Ids are NEVER reused: a stale route
	// to a dead partition must fail rather than reach a live unrelated one.
	nextPID uint32
	// retired is every partition merged away. See PdSnapshot.retired.
	retired map[uint32]struct{}
	// names is the cluster-wide catalog name registry. See names.go.
	names names
}

func NewState() *State {
	return &State{dir: NewDirectory(), retired: map[uint32]struct{}{}, names: names{}}
}

// Retired reports whether pid was merged away.
func (s *State) Retired(pid uint32) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.retired[pid]
	return ok
}

// Apply folds one committed command in. It runs on the group's loop
// goroutine and MUST NOT call back into the Group.
func (s *State) Apply(index uint64, data []byte) error {
	var cmd rpc.PdCommand
	if err := proto.Unmarshal(data, &cmd); err != nil {
		// Not a command this build wrote. Refusing is the only safe answer:
		// skipping it leaves this replica permanently one command behind
		// every other, which is divergence, not a delay.
		//
		// Marked as a REJECTION. Every error out of this state machine is
		// deterministic — the bytes come off the Raft log and every replica
		// decodes them identically — so raftx must report it to the proposer
		// rather than treat it as a local fault and stop the group. Without
		// the marking it stopped all three PD replicas at the same instant,
		// which leaves the cluster with no timestamp oracle and no directory.
		return raftx.Reject(fmt.Errorf("pd: undecodable command at index %d: %w", index, err))
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	switch c := cmd.GetCmd().(type) {
	case *rpc.PdCommand_PutStore:
		if err := s.putStoreLocked(c.PutStore); err != nil {
			return raftx.Reject(err)
		}
	case *rpc.PdCommand_PutPartition:
		s.putPartitionLocked(c.PutPartition)
	case *rpc.PdCommand_SetWatermark:
		// Monotonic: a replayed or reordered command must never move the
		// bound backwards, or a timestamp already issued becomes issuable
		// again.
		if c.SetWatermark > s.watermark {
			s.watermark = c.SetWatermark
		}
	case *rpc.PdCommand_AllocPartitionId:
		if c.AllocPartitionId > s.nextPID {
			s.nextPID = c.AllocPartitionId
		}
	case *rpc.PdCommand_ApplySplit:
		if err := s.applySplitLocked(c.ApplySplit); err != nil {
			return raftx.Reject(err)
		}
	case *rpc.PdCommand_ApplyMerge:
		if err := s.applyMergeLocked(c.ApplyMerge); err != nil {
			return raftx.Reject(err)
		}
	case *rpc.PdCommand_RemoveStore:
		// Retired, not forgotten: a forgotten id would be taken again by
		// the next heartbeat that named it. Idempotent.
		st, ok := s.dir.Stores[c.RemoveStore]
		if !ok {
			st = &Store{ID: c.RemoveStore}
			s.dir.Stores[st.ID] = st
		}
		st.Explicit = StoreTombstone
	case *rpc.PdCommand_RetireStore:
		// The scheduler's retirement, decided by a leader on the store's
		// last heartbeat as it saw it. A heartbeat applied since, or an
		// explicit state set since, means the decision no longer holds:
		// nothing happens. The heartbeat's timestamp is the only evidence
		// of liveness the log carries, so it is what is compared.
		r := c.RetireStore
		if st, ok := s.dir.Stores[r.GetId()]; ok && st.Explicit == 0 &&
			st.LastHeartbeat.UnixMilli() == r.GetLastHeartbeatMs() {
			st.Explicit = StoreTombstone
		}
	case *rpc.PdCommand_PutMove:
		m := moveFromPb(c.PutMove)
		s.dir.Moves[m.Partition] = m
	case *rpc.PdCommand_ClearMove:
		// Only while the record is still that move: a clear decided on an
		// older one must not forget a newer.
		m := moveFromPb(c.ClearMove)
		if s.dir.Moves[m.Partition] == m {
			delete(s.dir.Moves, m.Partition)
		}
	case *rpc.PdCommand_RegisterName:
		r := c.RegisterName
		if err := validRegistration(r.GetNs(), r.GetName(), r.GetWantId()); err != nil {
			return raftx.Reject(err)
		}
		// The id is not returned: the proposer reads it back from the
		// registry once its own replica has applied this, which is the
		// same answer every replica holds.
		if _, err := s.names.register(uint8(r.GetNs()), r.GetName(), uint16(r.GetWantId())); err != nil {
			return raftx.Reject(err)
		}
	default:
		return raftx.Reject(fmt.Errorf("pd: unrecognised command at index %d", index))
	}

	s.applied = index
	return nil
}

// putStoreLocked writes a store's record, refusing one admitStore does.
//
// The check runs here, on the replicated state, and not only in the
// heartbeat handler: two heartbeats with different incarnations can both
// pass a handler's check of a directory that has neither yet, and only
// the apply orders them. A put carrying no incarnation or no explicit
// state keeps the recorded one: a bootstrap's seed, or a store from
// before incarnations, does not erase PD's record of the token, and a
// heartbeat does not undo an operator's drain.
//
// Which means no put can CLEAR an explicit state: 0 reads as "unset",
// and an unset state keeps the recorded one. Undraining a store will need
// its own command, not a put.
func (s *State) putStoreLocked(p *rpc.StorePb) error {
	next := pbToStore(p)
	if cur, ok := s.dir.Stores[next.ID]; ok {
		if err := admitStore(cur, next.ID, next.Incarnation, false); err != nil {
			return err
		}
		if next.Incarnation == 0 {
			next.Incarnation = cur.Incarnation
		}
		if next.Explicit == 0 {
			next.Explicit = cur.Explicit
		}
	}
	s.dir.Stores[next.ID] = next
	return nil
}

// putPartitionLocked writes a partition's placement.
//
// The epoch is the GROUP's: the count of membership changes its Raft log
// has applied, which the leader reports in every heartbeat and which
// cluster.ApplyOperator checks an operator's conf_ver against. A report
// that carries one is taken unless it is below PD's: an epoch is never
// lowered. PD counts for itself only when nothing
// has reported yet -- a bootstrap -- and then moves its own count on
// membership changes only, never on a heartbeat that merely replays the
// current state. PD used to own the epoch outright, starting at 1 and
// counting voter-set changes it saw; a group that bootstrapped three
// voters through three ConfChanges was at 3, and every operator PD ever
// issued was refused as stale, silently.
func (s *State) putPartitionLocked(p *rpc.PartitionMetaPb) {
	next := PartitionMeta{
		ID:              p.GetId(),
		Voters:          append([]uint64(nil), p.GetVoters()...),
		Learners:        append([]uint64(nil), p.GetLearners()...),
		Leader:          p.GetLeader(),
		Range:           kv.VIDRange{Lo: p.GetRangeLo(), Hi: p.GetRangeHi()},
		StoppedReplicas: append([]uint64(nil), p.GetStoppedReplicas()...),
	}
	slices.Sort(next.Voters) // canonical order, so equality is comparable
	slices.Sort(next.Learners)
	slices.Sort(next.StoppedReplicas)

	cur, existed := s.dir.Partitions[next.ID]
	switch {
	case p.GetConfVer() != 0:
		// An epoch: never lowered by a write that carries a smaller one.
		next.ConfVer = max(p.GetConfVer(), cur.ConfVer)
	case !existed:
		next.ConfVer = 1
	case slices.Equal(cur.Voters, next.Voters):
		next.ConfVer = cur.ConfVer // leader-only update
	default:
		next.ConfVer = cur.ConfVer + 1
	}
	s.dir.Partitions[next.ID] = next
	// Keep the allocator ahead of any id we have seen, so a directory
	// restored from a snapshot cannot re-issue one.
	if next.ID > s.nextPID {
		s.nextPID = next.ID
	}
}

// Store returns a copy of one store's record, without copying the whole
// directory to find it.
func (s *State) Store(id uint64) (*Store, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st, ok := s.dir.Stores[id]
	if !ok {
		return nil, false
	}
	return st.clone(), true
}

// NextPartitionID is the next id PD would allocate.
func (s *State) NextPartitionID() uint32 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.nextPID + 1
}

// Directory returns a deep copy, safe to read while the apply loop runs.
func (s *State) Directory() *Directory {
	s.mu.RLock()
	defer s.mu.RUnlock()
	d := s.dir.Clone()
	d.NextPID = s.nextPID + 1
	return d
}

func (s *State) Watermark() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.watermark
}

func (s *State) AppliedIndex() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.applied
}

// Snapshot serialises the whole state plus the applied index.
func (s *State) Snapshot() ([]byte, error) {
	_, b, err := s.SnapshotAt()
	return b, err
}

// SnapshotAt returns the dump and the index it corresponds to, read under
// one lock. Taking the index separately could label the payload with a
// position the apply loop reached after the dump was made.
func (s *State) SnapshotAt() (uint64, []byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	snap := &rpc.GetDirectoryResponse{}
	for _, st := range s.dir.Stores {
		snap.Stores = append(snap.Stores, storeToPb(st))
	}
	for _, p := range s.dir.Partitions {
		snap.Partitions = append(snap.Partitions, partitionToPb(p))
	}
	retired := make([]uint32, 0, len(s.retired))
	for pid := range s.retired {
		retired = append(retired, pid)
	}
	moves := make([]*rpc.Move, 0, len(s.dir.Moves))
	for _, m := range s.dir.Moves {
		moves = append(moves, moveToPb(m))
	}
	b, err := proto.Marshal(&rpc.PdSnapshot{
		Moves:     moves,
		Directory: snap,
		Watermark: s.watermark,
		Applied:   s.applied,
		NextPid:   s.nextPID,
		Retired:   retired,
		Names:     namesToPb(s.names.list()),
	})
	return s.applied, b, err
}

// Restore replaces the state with a snapshot's.
func (s *State) Restore(data []byte) error {
	var snap rpc.PdSnapshot
	if err := proto.Unmarshal(data, &snap); err != nil {
		return fmt.Errorf("pd: undecodable snapshot: %w", err)
	}
	dir := NewDirectory()
	for _, p := range snap.GetDirectory().GetStores() {
		dir.Stores[p.GetId()] = pbToStore(p)
	}
	for _, p := range snap.GetDirectory().GetPartitions() {
		dir.Partitions[p.GetId()] = PartitionMeta{
			ID:              p.GetId(),
			Voters:          append([]uint64(nil), p.GetVoters()...),
			Learners:        append([]uint64(nil), p.GetLearners()...),
			Leader:          p.GetLeader(),
			ConfVer:         p.GetConfVer(),
			Range:           kv.VIDRange{Lo: p.GetRangeLo(), Hi: p.GetRangeHi()},
			StoppedReplicas: append([]uint64(nil), p.GetStoppedReplicas()...),
		}
	}
	for _, m := range snap.GetMoves() {
		dir.Moves[m.GetPartitionId()] = moveFromPb(m)
	}
	dir.NextPID = snap.GetNextPid() + 1
	retired := map[uint32]struct{}{}
	for _, pid := range snap.GetRetired() {
		retired[pid] = struct{}{}
	}
	reg, err := namesFromSnapshot(snap.GetNames())
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.dir, s.watermark, s.applied = dir, snap.GetWatermark(), snap.GetApplied()
	s.nextPID = snap.GetNextPid()
	s.retired = retired
	s.names = reg
	s.mu.Unlock()
	return nil
}

// --- command encoders ---------------------------------------------------

// EncodePutMove records a rebalance move as it starts.
func EncodePutMove(m Move) ([]byte, error) {
	return proto.Marshal(&rpc.PdCommand{Cmd: &rpc.PdCommand_PutMove{PutMove: moveToPb(m)}})
}

// EncodeClearMove forgets a rebalance move, if it is still the one
// recorded for its partition.
func EncodeClearMove(m Move) ([]byte, error) {
	return proto.Marshal(&rpc.PdCommand{Cmd: &rpc.PdCommand_ClearMove{ClearMove: moveToPb(m)}})
}

func moveToPb(m Move) *rpc.Move {
	return &rpc.Move{PartitionId: m.Partition, Source: m.Source, Target: m.Target}
}

func moveFromPb(m *rpc.Move) Move {
	return Move{Partition: m.GetPartitionId(), Source: m.GetSource(), Target: m.GetTarget()}
}

func EncodePutStore(s *Store) ([]byte, error) {
	return proto.Marshal(&rpc.PdCommand{Cmd: &rpc.PdCommand_PutStore{PutStore: storeToPb(s)}})
}

func EncodePutPartition(p PartitionMeta) ([]byte, error) {
	return proto.Marshal(&rpc.PdCommand{Cmd: &rpc.PdCommand_PutPartition{PutPartition: partitionToPb(p)}})
}

func EncodeSetWatermark(w int64) ([]byte, error) {
	return proto.Marshal(&rpc.PdCommand{Cmd: &rpc.PdCommand_SetWatermark{SetWatermark: w}})
}

func EncodeAllocPartitionID(id uint32) ([]byte, error) {
	return proto.Marshal(&rpc.PdCommand{Cmd: &rpc.PdCommand_AllocPartitionId{AllocPartitionId: id}})
}

func EncodeRemoveStore(id uint64) ([]byte, error) {
	return proto.Marshal(&rpc.PdCommand{Cmd: &rpc.PdCommand_RemoveStore{RemoveStore: id}})
}

// EncodeRetireStore retires store id, decided on lastHeartbeat, its last
// heartbeat as PD saw it. See RetireStore in pd.proto.
func EncodeRetireStore(id uint64, lastHeartbeat time.Time) ([]byte, error) {
	return proto.Marshal(&rpc.PdCommand{Cmd: &rpc.PdCommand_RetireStore{RetireStore: &rpc.RetireStore{
		Id: id, LastHeartbeatMs: lastHeartbeat.UnixMilli(),
	}}})
}

func storeToPb(s *Store) *rpc.StorePb {
	return &rpc.StorePb{
		Id: s.ID, Addr: s.Addr, Labels: s.Labels,
		Capacity: s.Capacity, Available: s.Available,
		PartitionCount: int32(s.PartitionCount), LeaderCount: int32(s.LeaderCount),
		ArenaPressure:   s.ArenaPressure,
		LastHeartbeatMs: s.LastHeartbeat.UnixMilli(),
		ExplicitState:   int32(s.Explicit),
		PartitionBytes:  s.PartitionBytes,
		Incarnation:     s.Incarnation,
		Placeholders:    s.Placeholders,
		Filled:          s.Filled,
	}
}

func pbToStore(p *rpc.StorePb) *Store {
	return &Store{
		ID: p.GetId(), Addr: p.GetAddr(), Labels: p.GetLabels(),
		Capacity: p.GetCapacity(), Available: p.GetAvailable(),
		PartitionCount: int(p.GetPartitionCount()), LeaderCount: int(p.GetLeaderCount()),
		ArenaPressure:  p.GetArenaPressure(),
		LastHeartbeat:  time.UnixMilli(p.GetLastHeartbeatMs()),
		Explicit:       StoreState(p.GetExplicitState()),
		PartitionBytes: p.GetPartitionBytes(),
		Incarnation:    p.GetIncarnation(),
		Placeholders:   p.GetPlaceholders(),
		Filled:         p.GetFilled(),
	}
}

func partitionToPb(p PartitionMeta) *rpc.PartitionMetaPb {
	return &rpc.PartitionMetaPb{
		Id: p.ID, Voters: append([]uint64(nil), p.Voters...),
		Learners: append([]uint64(nil), p.Learners...),
		Leader:   p.Leader, ConfVer: p.ConfVer,
		RangeLo: p.Range.Lo, RangeHi: p.Range.Hi,
		StoppedReplicas: append([]uint64(nil), p.StoppedReplicas...),
	}
}
