package server

import (
	"sync"
	"time"
)

// SafePoint tracks the read timestamps currently in use, so the store
// knows which versions it may reclaim.
//
// A managed store keeps every version forever unless told a discard
// timestamp: Badger cannot know which past timestamp a future read might
// name, so it must assume all of them. That is unbounded read cost, since
// the cost of reading a versioned key grows with its version count. The
// store has the mechanism (kv.Store.SetDiscardBelow); this is the policy.
//
// The rule is one-directional and unforgiving: the safe point must sit at
// or below the oldest timestamp any reader can still use. Too low merely
// delays reclamation. Too high deletes the snapshot a running query is
// halfway through, which surfaces as ErrSnapshotTooOld if the reader is
// lucky and as a wrong answer if it is not.
type SafePoint struct {
	// ttl bounds how long one registration can pin the safe point.
	//
	// A reader that never releases -- a crashed query, a coordinator that
	// died mid-traversal -- would otherwise pin the store forever, and a
	// safe point held by a dead reader looks exactly like one working
	// correctly until the disk fills. The cost of expiring too early is
	// that a very long reader may find its snapshot gone and have to
	// retry; the cost of never expiring is unbounded growth, so this errs
	// toward the recoverable failure.
	ttl time.Duration

	mu      sync.Mutex
	readers map[uint64]*reader
	seq     uint64
}

type reader struct {
	ts       uint64
	deadline time.Time
}

func NewSafePoint(ttl time.Duration) *SafePoint {
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	return &SafePoint{ttl: ttl, readers: map[uint64]*reader{}}
}

// Register records that a reader is using ts, and returns the release.
//
// The release is idempotent: a deferred release plus an explicit one is
// an easy shape to write by accident, and it must not corrupt the set.
func (s *SafePoint) Register(ts uint64) func() {
	s.mu.Lock()
	s.seq++
	id := s.seq
	s.readers[id] = &reader{ts: ts, deadline: time.Now().Add(s.ttl)}
	s.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			s.mu.Lock()
			delete(s.readers, id)
			s.mu.Unlock()
		})
	}
}

// Min is the oldest timestamp still in use, or 0 when nothing is pinned.
//
// Expired registrations are dropped here rather than by a sweeper: this
// is called whenever the answer is wanted, so a separate goroutine would
// add a lifecycle to own without making the answer any fresher.
func (s *SafePoint) Min() uint64 {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()

	var min uint64
	for id, r := range s.readers {
		if now.After(r.deadline) {
			delete(s.readers, id)
			continue
		}
		if min == 0 || r.ts < min {
			min = r.ts
		}
	}
	return min
}
