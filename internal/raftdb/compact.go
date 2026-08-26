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
func (s *Storage) Compact(index uint64) error {
	s.mu.Lock()
	st := s.st
	s.mu.Unlock()

	if index <= st.truncIndex {
		return raft.ErrCompacted
	}
	if index > st.lastIndex {
		return fmt.Errorf("raftdb: group %d: compact to %d is beyond last index %d",
			s.group, index, st.lastIndex)
	}
	term, err := s.Term(index)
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
	// The truncation record commits BEFORE the entries are deleted. A crash
	// between the two leaves entries below FirstIndex, which the next GC pass
	// removes; the reverse order leaves a gap the reader would call a hole.
	if err := s.put(TruncKey(s.group), b); err != nil {
		return err
	}
	if err := s.deleteEntries(0, index); err != nil {
		return err
	}
	s.mu.Lock()
	s.st.truncIndex, s.st.truncTerm = index, term
	s.mu.Unlock()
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

// RunGC truncates every group's log to its applied index on a timer, until
// stop closes. Run one per node.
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

	for _, s := range groups {
		applied := s.Applied()
		if applied <= cfg.KeepEntries {
			continue // nothing safely discardable yet
		}
		target := applied - cfg.KeepEntries
		first, _ := s.FirstIndex()
		if target < first {
			continue
		}
		if err := s.Compact(target); err != nil && !errors.Is(err, raft.ErrCompacted) {
			return err
		}
	}
	return nil
}

// compile-time guard: Badger's write batch is what deleteEntries uses, and a
// change in its availability should fail here rather than at run time.
var _ = (*badger.WriteBatch)(nil)
