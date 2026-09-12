package pd

import (
	"fmt"

	"google.golang.org/protobuf/proto"

	"triegraph/internal/kv"
	"triegraph/internal/rpc"
)

func EncodeApplySplit(pid, newPID uint32, at uint64) ([]byte, error) {
	return proto.Marshal(&rpc.PdCommand{Cmd: &rpc.PdCommand_ApplySplit{
		ApplySplit: &rpc.ApplySplit{Pid: pid, NewPid: newPID, SplitAt: at},
	}})
}

func EncodeApplyMerge(into, from uint32) ([]byte, error) {
	return proto.Marshal(&rpc.PdCommand{Cmd: &rpc.PdCommand_ApplyMerge{
		ApplyMerge: &rpc.ApplyMerge{IntoPid: into, FromPid: from},
	}})
}

// applySplitLocked narrows one partition and creates its sibling, in one
// step.
//
// Two commands would leave a window in which the old partition still claims
// the whole range and the new one claims half of it — two homes for every
// vertex above the cut, with Route returning whichever it found first.
func (s *State) applySplitLocked(c *rpc.ApplySplit) error {
	old, ok := s.dir.Partitions[c.GetPid()]
	if !ok {
		return fmt.Errorf("pd: split of unknown partition %d", c.GetPid())
	}
	at := c.GetSplitAt()
	if at <= old.Range.Lo || at >= old.Range.Hi {
		return fmt.Errorf("pd: split of partition %d at %d is outside its range [%d,%d)",
			c.GetPid(), at, old.Range.Lo, old.Range.Hi)
	}
	if c.GetNewPid() == 0 || c.GetNewPid() == c.GetPid() {
		return fmt.Errorf("pd: split into partition id %d", c.GetNewPid())
	}
	if _, exists := s.dir.Partitions[c.GetNewPid()]; exists {
		return fmt.Errorf("pd: split into partition %d, which already exists", c.GetNewPid())
	}

	narrowed := old.clone()
	narrowed.Range = kv.VIDRange{Lo: old.Range.Lo, Hi: at}
	// The epoch does NOT move: it is the group's count of membership
	// changes, and a split is not one. Bumped here it would disagree with
	// the group until its next heartbeat, and an operator issued in
	// between would be refused as stale.

	created := PartitionMeta{
		ID:     c.GetNewPid(),
		Voters: append([]uint64(nil), old.Voters...), // split keeps the voters
		Leader: old.Leader,
		// Unknown until the new group's leader reports it; 0 is what
		// putPartitionLocked treats as "count for yourself", and its
		// first heartbeat overwrites it.
		ConfVer: 0,
		Range:   kv.VIDRange{Lo: at, Hi: old.Range.Hi},
	}
	s.dir.Partitions[narrowed.ID] = narrowed
	s.dir.Partitions[created.ID] = created
	if created.ID > s.nextPID {
		s.nextPID = created.ID
	}
	return nil
}

// applyMergeLocked widens the acceptor and removes the donor.
func (s *State) applyMergeLocked(c *rpc.ApplyMerge) error {
	into, ok := s.dir.Partitions[c.GetIntoPid()]
	if !ok {
		return fmt.Errorf("pd: merge into unknown partition %d", c.GetIntoPid())
	}
	from, ok := s.dir.Partitions[c.GetFromPid()]
	if !ok {
		return fmt.Errorf("pd: merge from unknown partition %d", c.GetFromPid())
	}
	if !into.Range.Adjacent(from.Range) {
		return fmt.Errorf("%w: %d holds [%d,%d), %d holds [%d,%d)",
			ErrNotAdjacent, into.ID, into.Range.Lo, into.Range.Hi,
			from.ID, from.Range.Lo, from.Range.Hi)
	}
	widened := into.clone()
	widened.Range = kv.VIDRange{
		Lo: min(into.Range.Lo, from.Range.Lo),
		Hi: max(into.Range.Hi, from.Range.Hi),
	}
	// Epoch untouched, as for a split: the acceptor's membership did not
	// change.
	s.dir.Partitions[widened.ID] = widened
	// The donor's ID is deleted but nextPID is NOT rewound: a recycled id
	// would turn a stale route into a write to a live unrelated partition.
	delete(s.dir.Partitions, from.ID)
	s.retired[from.ID] = struct{}{}
	return nil
}
