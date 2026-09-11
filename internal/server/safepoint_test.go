package server

import (
	"testing"
	"time"

	"triegraph/internal/exec"
)

// The safe point may never pass a reader that is still running. A long
// PIE run holds its read timestamp for minutes, and reclaiming under it
// would delete the snapshot it is halfway through reading -- the read
// then fails, or worse, returns whatever versions happen to have
// survived.
func TestTheSafePointNeverPassesAnInFlightReader(t *testing.T) {
	s := NewSafePoint(time.Minute)
	done := s.Register(100)
	s.Register(200)

	if got := s.Min(); got != 100 {
		t.Fatalf("safe point %d with readers at 100 and 200, want 100", got)
	}
	// The LOWER reader finishing lets it advance; the higher one still
	// pins it.
	done()
	if got := s.Min(); got != 200 {
		t.Errorf("safe point %d after the reader at 100 finished, want 200", got)
	}
}

// When the last reader finishes the safe point stops pinning anything,
// or nothing is ever reclaimed and the store grows without bound.
func TestTheSafePointReleasesWhenReadersFinish(t *testing.T) {
	s := NewSafePoint(time.Minute)
	a, b := s.Register(100), s.Register(200)
	a()
	b()
	if got := s.Min(); got != 0 {
		t.Errorf("safe point %d with no readers, want 0 (nothing pinned)", got)
	}
}

// THE production case. A reader that never unregisters -- a crashed
// query, a leaked run, a coordinator that died mid-traversal -- must not
// pin the safe point forever.
//
// This is the one that matters, because a safe point pinned by a dead
// reader is indistinguishable from one working correctly until the disk
// fills.
func TestALeakedRegistrationDoesNotPinTheSafePointForever(t *testing.T) {
	s := NewSafePoint(50 * time.Millisecond)
	s.Register(100) // never released
	if got := s.Min(); got != 100 {
		t.Fatalf("safe point %d, want the live reader's 100", got)
	}
	time.Sleep(80 * time.Millisecond)
	if got := s.Min(); got != 0 {
		t.Errorf("safe point %d after the registration expired, want 0: a dead reader "+
			"pins the store forever", got)
	}
}

// Releasing twice must not corrupt the set -- a deferred release plus an
// explicit one is an easy shape to write by accident.
func TestReleasingTwiceIsHarmless(t *testing.T) {
	s := NewSafePoint(time.Minute)
	done := s.Register(100)
	other := s.Register(200)
	done()
	done()
	if got := s.Min(); got != 200 {
		t.Errorf("safe point %d after a double release, want 200", got)
	}
	other()
	if got := s.Min(); got != 0 {
		t.Errorf("safe point %d with no readers, want 0", got)
	}
}

// The pin must last for the life of the RESULT, not of the call that
// planned it. A query reads lazily as rows are pulled, so releasing when
// the plan was built would let the versions it is about to read be
// reclaimed underneath it.
//
// This asserts the wiring rather than the SafePoint itself: the type can
// be perfect and still useless if nothing registers with it.
func TestAQueryPinsItsTimestampUntilTheResultIsClosed(t *testing.T) {
	s := NewSafePoint(time.Minute)
	release := s.Register(500)

	r := &opResult{release: release, op: closedOp{}, src: noopCloser{},
		txn: nil, done: false}
	if got := s.Min(); got != 500 {
		t.Fatalf("safe point %d while the result is open, want 500", got)
	}
	r.closeRelease()
	if got := s.Min(); got != 0 {
		t.Errorf("safe point %d after the result closed, want 0", got)
	}
}

type noopCloser struct{}

func (noopCloser) Close() {}

type closedOp struct{}

func (closedOp) Next() bool    { return false }
func (closedOp) Row() exec.Row { return nil }
func (closedOp) Err() error    { return nil }
func (closedOp) Close()        {}
