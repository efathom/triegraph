package pie

import (
	"errors"
	"fmt"
)

// ErrNoPlacement means no node is known to serve a partition.
var ErrNoPlacement = errors.New("pie: no node serves this partition")

// Placement answers which node serves a partition's fragment.
//
// This is the learner seam. Spec §9.1 wants analytics on learner replicas, but
// no learner support exists in this codebase, so fragments run on voters and
// learners become their own milestone. When they arrive they land as a second
// implementation here, with nothing else moving.
type Placement interface {
	NodeFor(pid PartitionID) (NodeID, error)
}

// StaticPlacement is a fixed mapping, for tests and single-node runs.
type StaticPlacement map[PartitionID]NodeID

func (p StaticPlacement) NodeFor(pid PartitionID) (NodeID, error) {
	n, ok := p[pid]
	if !ok {
		return 0, fmt.Errorf("%w: partition %d", ErrNoPlacement, pid)
	}
	return n, nil
}
