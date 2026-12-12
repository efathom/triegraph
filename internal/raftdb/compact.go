package raftdb

import (
	"errors"
	"fmt"
	"time"

	badger "github.com/dgraph-io/badger/v4"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// Compact discards every entry at or below index, recording that entry's term
// so raft can still match a follower's log against it.
//
// It runs beside the group's own loop, which may be compacting, or
// installing a snapshot (Save), at the same moment: the truncation point is
// moved under the lock, so that it only ever moves forward.
func (s *Storage) Compact(index uint64) error {
	if err := s.truncate(index); err != nil {
		return err
	}
	// Only after the truncation is on disk and FirstIndex hides them: a
	// crash before this leaves entries below FirstIndex, which the next GC
	// pass removes; the reverse order leaves a gap a reader would call a
	// hole.
	return s.deleteEntries(0, index)
}

// truncate moves the truncation point to index.
func (s *Storage) truncate(index uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if index <= s.st.truncIndex {
		return raft.ErrCompacted
	}
	if index > s.st.lastIndex {
		return fmt.Errorf("raftdb: group %d: compact to %d is beyond last index %d",
			s.group, index, s.st.lastIndex)
	}
	term, err := s.termAt(s.st, index)
	if err != nil {
		return err
	}
	b, err := proto.Marshal(&raftpb.SnapshotMetadata{
		Index: proto.Uint64(index),
		Term:  proto.Uint64(term),
	})
	if err != nil {
		return err
	}
	if err := s.put(TruncKey(s.group), b); err != nil {
		return err
	}
	s.st.truncIndex, s.st.truncTerm = index, term
	return nil
}

// LogSize reports how many entries the group currently retains.
func (s *Storage) LogSize() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.st.lastIndex <= s.st.truncIndex {
		return 0
	}
	return s.st.lastIndex - s.st.truncIndex
}

// GCConfig tunes the truncation loop.
type GCConfig struct {
	// KeepEntries is how many applied entries to retain below the applied
	// index. Keeping a margin lets a follower that is slightly behind catch up
	// from the log instead of forcing a snapshot transfer, which is orders of
	// magnitude more expensive.
	KeepEntries uint64
	// Interval between passes. Zero means 30s.
	Interval time.Duration
	// ValueLogGC also runs Badger's value-log reclaim, which is what actually
	// returns disk space after entries are deleted.
	ValueLogGC bool
	// AppliedFloor reports the lowest index a group must still be able to
	// replay from — the applied index of the STATE MACHINE, not of this log.
	//
	// The two disagree after a crash. This store records the applied index
	// with SyncWrites on while the data store runs with it off, so a kill can
	// lose data writes whose index was already fsynced here, leaving this
	// store's index above what the state machine holds. Recovery replays from
	// the state machine's honest index, so truncating on ours alone can
	// discard entries the node is about to need, and KeepEntries is the only
	// thing standing in the way. Once the crash gap exceeds it the node can no
	// longer recover from its own log and needs a snapshot.
	//
	// Nil means no floor is known and only KeepEntries applies.
	AppliedFloor func(group uint64) uint64
	// SyncData makes the data store durable. It runs once per pass, AFTER
	// every group's AppliedFloor has been read and before any log is
	// truncated: the data store runs without fsync, so a floor is only a
	// floor on what a crash keeps once a sync that began after the read has
	// returned. Syncing first would not do, as writes applied after the
	// sync are counted by a later read yet were never synced. An error skips
	// the pass. Nil skips the sync.
	SyncData func() error
}

func (c GCConfig) withDefaults() GCConfig {
	if c.Interval == 0 {
		c.Interval = 30 * time.Second
	}
	if c.KeepEntries == 0 {
		c.KeepEntries = 1024
	}
	return c
}

// RunGC truncates every group's log on a timer -- to KeepEntries below its
// applied index, and never past its pin or, while a group's
// snapshot bound is on, its newest snapshot -- until stop closes. Run one per node.
func (d *DB) RunGC(stop <-chan struct{}, cfg GCConfig) {
	cfg = cfg.withDefaults()
	t := time.NewTicker(cfg.Interval)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
			// A failed pass is not fatal: the log simply stays longer and the
			// next pass retries.
			_ = d.gcOnce(cfg)
			if cfg.ValueLogGC {
				for d.db.RunValueLogGC(0.5) == nil {
				}
			}
		}
	}
}

// gcOnce truncates every open group once. Exported behaviour is RunGC; this
// is separate so a test can drive a single deterministic pass.
func (d *DB) gcOnce(cfg GCConfig) error {
	cfg = cfg.withDefaults()
	d.mu.Lock()
	groups := make([]*Storage, 0, len(d.groups))
	for _, s := range d.groups {
		groups = append(groups, s)
	}
	d.mu.Unlock()

	// Read every group's applied index and floor first, then sync once, then
	// truncate to what was read. The data store runs without fsync and its
	// applied index moves while we work, so a floor read after the sync could
	// count writes the sync never saw. A floor read before it is durable once
	// the sync returns.
	type pending struct {
		s      *Storage
		target uint64
	}
	var work []pending
	for _, s := range groups {
		applied := s.Applied()
		if applied <= cfg.KeepEntries {
			continue // nothing safely discardable yet
		}
		target := applied - cfg.KeepEntries
		// Never past what the state machine can replay from.
		if cfg.AppliedFloor != nil {
			if floor := cfg.AppliedFloor(s.group); floor < target {
				target = floor
			}
		}
		work = append(work, pending{s, target})
	}
	if cfg.SyncData != nil {
		if err := cfg.SyncData(); err != nil {
			return err
		}
	}

	var firstErr error
	for _, w := range work {
		s, target := w.s, w.target
		// Nor past what the leader's slowest active follower still needs,
		// and, while the group's snapshot bound is on, not past the newest
		// snapshot: a follower behind the truncation can be caught up by
		// nothing else. A group that builds copies on demand turns the
		// bound off and is truncated as it applies.
		pin, snap := s.truncationLimits()
		target = min(target, pin, snap)
		first, _ := s.FirstIndex()
		if target < first {
			continue
		}
		// One group's failure must not pin every other group's log: a
		// persistently failing group would otherwise grow every log on the
		// node unboundedly. The first error is kept and returned after the
		// remaining groups have had their pass.
		if err := s.Compact(target); err != nil && !errors.Is(err, raft.ErrCompacted) {
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

// compile-time guard: Badger's write batch is what deleteEntries uses, and a
// change in its availability should fail here rather than at run time.
var _ = (*badger.WriteBatch)(nil)
