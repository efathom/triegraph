// Package pd is the Placement Driver: the cluster's control plane (spec
// §3.2, §6.5, §7.2).
//
// It is itself a Raft group — reserved group id 0 — running on the same
// raftx/raftdb/rpc machinery as a data partition. What differs is the state
// machine: metadata rather than graph rows.
package pd

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"triegraph/internal/kv"
)

// StoreState is a store's lifecycle position (spec §6.5).
//
// It is a lifecycle rather than a boolean because the two ends mean very
// different things to the scheduler: a store that missed one heartbeat is
// probably in a GC pause, and replicating away from it would turn a 200ms
// hiccup into gigabytes of data movement.
type StoreState int

const (
	// StoreUp is heartbeating normally.
	StoreUp StoreState = iota
	// StoreDisconnected has missed heartbeats but is not yet presumed lost.
	// The scheduler does NOT act on this state.
	StoreDisconnected
	// StoreDown is presumed lost; its replicas are replenished elsewhere.
	StoreDown
	// StoreOffline is being drained deliberately by an operator.
	StoreOffline
	// StoreTombstone is drained and gone; its id is never reused.
	StoreTombstone
)

func (s StoreState) String() string {
	switch s {
	case StoreUp:
		return "up"
	case StoreDisconnected:
		return "disconnected"
	case StoreDown:
		return "down"
	case StoreOffline:
		return "offline"
	case StoreTombstone:
		return "tombstone"
	}
	return fmt.Sprintf("StoreState(%d)", int(s))
}

// Timeouts are the lifecycle thresholds (spec §6.5 defaults).
type Timeouts struct {
	// Disconnect is how long without a heartbeat before a store is
	// considered disconnected. The scheduler ignores this state.
	Disconnect time.Duration
	// Down is how long before a store's replicas are replenished elsewhere.
	// Deliberately much longer than Disconnect: a replica move is expensive
	// and a rolling restart must not trigger one.
	Down time.Duration
}

func DefaultTimeouts() Timeouts {
	return Timeouts{Disconnect: 20 * time.Second, Down: 30 * time.Minute}
}

// Store is one storage node as PD sees it.
type Store struct {
	ID     uint64
	Addr   string
	Labels map[string]string

	// Telemetry from the last heartbeat.
	Capacity       uint64
	Available      uint64
	PartitionCount int
	LeaderCount    int
	ArenaPressure  float64

	LastHeartbeat time.Time

	// PartitionBytes is the estimated on-disk size of each partition this
	// store holds, from its heartbeat. The scheduler reads only the
	// LEADER's numbers — a follower midway through a snapshot install looks
	// like a partition that shrank.
	PartitionBytes map[uint32]uint64

	// Explicit is set by an operator draining or removing a store. It wins
	// over anything the heartbeats say — an operator draining a machine must
	// not have it un-drained by the machine itself.
	Explicit StoreState

	// Incarnation is the token the store wrote into its data directory
	// when the directory was created; 0 until PD has seen one. PD keeps
	// the first it sees and refuses any other (see admitStore): a store
	// whose directory was wiped must join under a new id.
	Incarnation uint64

	// Placeholders are the partitions this store's last heartbeat reported
	// with placeholder: true -- empty replicas a CREATE_REPLICA made that
	// no copy has filled yet -- and Filled those it reported running with
	// data. A partition the store holds stopped is in neither. The add
	// sequence reads both (see Scheduler.addStepLocked): a replica the
	// store merely lists may be an old one waiting to be dropped, and
	// neither step may take it for the new one.
	Placeholders []uint32
	Filled       []uint32
}

// ErrStoreRefused means PD will not take a store's word under the id it
// gave: the id was retired, or its data directory is not the one PD knows.
var ErrStoreRefused = errors.New("pd: store refused")

// storeRefused is an ErrStoreRefused with the reason, which is the whole
// message: the operator reads it in the store's log.
type storeRefused struct{ msg string }

func (e *storeRefused) Error() string        { return e.msg }
func (e *storeRefused) Is(target error) bool { return target == ErrStoreRefused }

// admitStore says whether a store reporting incarnation may speak as cur,
// PD's record of its id (nil when PD has none).
//
// A retired id never comes back. An incarnation other than the recorded
// one is a data directory created since, which has lost the votes and
// commit state raft recorded under this id. A store sending 0 predates
// incarnations: PD takes the first non-zero one it sees, and once it has
// one, 0 is refused too when zeroIsMissing -- a heartbeat's 0 is a store
// that lost its token, a bootstrap's is a seed that never had one.
func admitStore(cur *Store, id, incarnation uint64, zeroIsMissing bool) error {
	if cur == nil {
		return nil
	}
	if cur.Explicit == StoreTombstone {
		return &storeRefused{fmt.Sprintf("pd: store %d is retired; its id is never reused, give it a new id", id)}
	}
	if cur.Incarnation == 0 || incarnation == cur.Incarnation || (incarnation == 0 && !zeroIsMissing) {
		return nil
	}
	return &storeRefused{fmt.Sprintf("pd: store %d was re-created with an empty data directory; give it a new id", id)}
}

// StateAt derives the store's lifecycle position at a moment in time.
func (s *Store) StateAt(now time.Time, cfg Timeouts) StoreState {
	if s.Explicit == StoreOffline || s.Explicit == StoreTombstone {
		return s.Explicit
	}
	since := now.Sub(s.LastHeartbeat)
	switch {
	case since >= cfg.Down:
		return StoreDown
	case since >= cfg.Disconnect:
		return StoreDisconnected
	default:
		return StoreUp
	}
}

func (s *Store) clone() *Store {
	c := *s
	if s.PartitionBytes != nil {
		c.PartitionBytes = make(map[uint32]uint64, len(s.PartitionBytes))
		for k, v := range s.PartitionBytes {
			c.PartitionBytes[k] = v
		}
	}
	c.Placeholders = slices.Clone(s.Placeholders)
	c.Filled = slices.Clone(s.Filled)
	if s.Labels != nil {
		c.Labels = make(map[string]string, len(s.Labels))
		for k, v := range s.Labels {
			c.Labels[k] = v
		}
	}
	return &c
}

// PartitionMeta is one partition's placement.
type PartitionMeta struct {
	ID     uint32
	Voters []uint64
	// Learners are non-voting replicas (spec 7.5): they receive and apply
	// the log, never vote, never lead, and are NEVER counted toward
	// quorum or replica health. They exist so analytics can read a
	// partition without touching the voters serving OLTP.
	//
	// Every replica-counting decision reads Voters, not this. A learner
	// counted as a replica would let an under-replicated partition look
	// healthy, which is the one way this field can cost data rather than
	// a wrong answer.
	Learners []uint64
	// Leader is the last leader PD was told about, 0 if unknown. It is
	// advisory: PD learns it from heartbeats and is always slightly behind.
	Leader uint64
	// ConfVer increments on every membership change. It is what makes a
	// stale operator detectable — see Directory.CheckEpoch.
	ConfVer uint64
	// Range is the half-open vertex-id range this partition holds. Split
	// narrows it; merge widens it. The union across all partitions must
	// always be the whole keyspace with no overlap — see Directory.Coverage.
	Range kv.VIDRange
	// StoppedReplicas are the voters whose own store reported their replica
	// STOPPED: its Raft group failed and will not recover on its own. Each
	// still holds its vote, so the store being up says nothing about it;
	// the scheduler counts these as lost replicas and removes them first.
	StoppedReplicas []uint64
}

func (p PartitionMeta) HasVoter(id uint64) bool {
	for _, v := range p.Voters {
		if v == id {
			return true
		}
	}
	return false
}

// HasLearner reports whether id is a NON-VOTING replica. Deliberately
// separate from HasVoter, which must go on meaning voter.
func (p PartitionMeta) HasLearner(id uint64) bool {
	for _, v := range p.Learners {
		if v == id {
			return true
		}
	}
	return false
}

func (p PartitionMeta) clone() PartitionMeta {
	c := p
	c.Voters = append([]uint64(nil), p.Voters...)
	c.Learners = append([]uint64(nil), p.Learners...)
	c.StoppedReplicas = append([]uint64(nil), p.StoppedReplicas...)
	return c
}

// Move is a rebalance move under way: Partition's replica on Source is
// being replaced by one on Target (see Scheduler.planReplicaBalanceLocked).
type Move struct {
	Partition      uint32
	Source, Target uint64
}

// Directory is PD's whole world: which stores exist and where each partition
// lives.
type Directory struct {
	Stores     map[uint64]*Store
	Partitions map[uint32]PartitionMeta
	// Moves is every rebalance move under way, by partition. Replicated,
	// so a new PD leader carries each on with its source (see
	// Scheduler.resumeMovesLocked); the add's steps are not, being derived
	// from the directory.
	Moves map[uint32]Move
	// NextPID is the id the allocator would hand out next. The scheduler
	// reads it to name a split's new partition.
	NextPID uint32
}

func NewDirectory() *Directory {
	return &Directory{
		Stores:     map[uint64]*Store{},
		Partitions: map[uint32]PartitionMeta{},
		Moves:      map[uint32]Move{},
	}
}

// Clone is a DEEP copy. The scheduler reads a snapshot while the apply loop
// mutates the live directory; sharing a slice header between them is a data
// race that only manifests when the two interleave.
func (d *Directory) Clone() *Directory {
	c := &Directory{
		Stores:     make(map[uint64]*Store, len(d.Stores)),
		Partitions: make(map[uint32]PartitionMeta, len(d.Partitions)),
		Moves:      maps.Clone(d.Moves),
		NextPID:    d.NextPID,
	}
	if c.Moves == nil {
		c.Moves = map[uint32]Move{}
	}
	for id, s := range d.Stores {
		c.Stores[id] = s.clone()
	}
	for id, p := range d.Partitions {
		c.Partitions[id] = p.clone()
	}
	return c
}

// ErrEpochStale means the caller acted on a directory that has since moved.
var ErrEpochStale = errors.New("pd: directory epoch is stale")

// CheckEpoch validates a caller's view of a partition.
//
// Both directions are errors. Behind means the caller has not seen a
// reconfiguration, and acting on that view could undo it. Ahead means the
// caller saw a directory this PD has not applied — it talked to a different
// PD, or this PD's state was rolled back, and neither is a condition to
// proceed through.
func (d *Directory) CheckEpoch(pid uint32, confVer uint64) error {
	p, ok := d.Partitions[pid]
	if !ok {
		return fmt.Errorf("pd: unknown partition %d", pid)
	}
	switch {
	case confVer < p.ConfVer:
		return fmt.Errorf("%w: partition %d is at conf_ver %d, caller has %d",
			ErrEpochStale, pid, p.ConfVer, confVer)
	case confVer > p.ConfVer:
		return fmt.Errorf(
			"pd: partition %d: caller's conf_ver %d is AHEAD of this PD's %d; "+
				"the caller has seen state this PD has not applied",
			pid, confVer, p.ConfVer)
	}
	return nil
}
