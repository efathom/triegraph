package pd

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"triegraph/internal/hlc"
)

// Timestamps are hybrid-logical: physical milliseconds in the high bits, a
// logical counter in the low LogicalBits (spec §7.2).
//
// The layout itself lives in internal/hlc, because internal/txn has to read
// the physical component back out of a lock's start timestamp and must not
// import this package to do it. These are aliases so that pd.Encode and
// friends keep working; there is only one definition.
const (
	LogicalBits = hlc.LogicalBits
	// MaxLogical is the largest logical counter, so one millisecond holds
	// MaxLogical+1 = 262144 distinct timestamps.
	MaxLogical = hlc.MaxLogical
)

func Encode(physical int64, logical uint32) uint64 { return hlc.Encode(physical, logical) }

func Physical(ts uint64) int64 { return hlc.Physical(ts) }
func Logical(ts uint64) uint32 { return hlc.Logical(ts) }

// Clock is the wall clock, injectable so a test can move it backwards.
type Clock interface{ NowMilli() int64 }

// SystemClock is the real one.
type SystemClock struct{}

func (SystemClock) NowMilli() int64 { return time.Now().UnixMilli() }

// ErrLeaseTooLarge means a caller asked for more timestamps than one
// millisecond's logical space holds.
var ErrLeaseTooLarge = fmt.Errorf("%w: it exceeds one millisecond of logical space", ErrBadLease)

// ErrBadLease means a caller asked for a number of timestamps there is no
// giving.
var ErrBadLease = errors.New("pd: bad lease")

// TSO issues strictly increasing hybrid timestamps.
//
// The safety argument in one sentence: no timestamp is ever issued whose
// physical component is at or beyond the persisted watermark, so a new
// leader that starts at the watermark cannot collide with anything the old
// one issued — even if its own clock is behind.
//
// The performance argument: the watermark moves in SaveInterval-sized jumps,
// so consensus is paid every few seconds rather than on every timestamp.
type TSO struct {
	clock        Clock
	saveInterval time.Duration
	// persist writes a watermark durably. It MUST NOT return until the
	// value is committed: everything below depends on a persisted watermark
	// actually being persisted.
	persist func(watermark int64) error

	mu        sync.Mutex
	physical  int64
	logical   uint32
	watermark int64
}

func NewTSO(clock Clock, saveInterval time.Duration, persist func(int64) error) *TSO {
	if saveInterval <= 0 {
		saveInterval = 3 * time.Second
	}
	return &TSO{clock: clock, saveInterval: saveInterval, persist: persist}
}

// Recover initialises the oracle from a persisted watermark, after this node
// becomes PD leader.
//
// Starting at max(now, watermark) is what makes a backward clock survivable.
// The previous leader issued nothing at or beyond `watermark`, so beginning
// there cannot collide, and if this machine's clock happens to be ahead we
// simply use it.
func (t *TSO) Recover(watermark int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.clock.NowMilli()
	t.physical = now
	if watermark > t.physical {
		t.physical = watermark
	}
	t.logical = 0
	// Deliberately NOT advanced past the recovered value: the first
	// allocation sees physical >= watermark and extends, which re-persists
	// before anything is served.
	t.watermark = watermark
}

// Watermark reports the currently persisted bound, for tests and metrics.
func (t *TSO) Watermark() int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.watermark
}

// Next issues one timestamp.
func (t *TSO) Next() (uint64, error) { return t.alloc(1) }

// Lease reserves n consecutive timestamps and returns the first.
//
// This is a server-side allocation primitive. Transaction clients request one
// timestamp at a time because independently cached ranges are not ordered by
// use and can put a late commit below another transaction's snapshot.
func (t *TSO) Lease(n uint32) (uint64, error) { return t.alloc(n) }

func (t *TSO) alloc(n uint32) (uint64, error) {
	if n == 0 {
		return 0, fmt.Errorf("%w: zero timestamps", ErrBadLease)
	}
	if uint64(n) > uint64(MaxLogical)+1 {
		return 0, fmt.Errorf("%w: asked for %d, one millisecond holds %d",
			ErrLeaseTooLarge, n, MaxLogical+1)
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	now := t.clock.NowMilli()
	if now > t.physical {
		t.physical, t.logical = now, 0
	}
	// Logical exhaustion advances physical. It must never wrap: wrapping
	// re-issues timestamps that have already been handed out and committed
	// against.
	if uint64(t.logical)+uint64(n) > uint64(MaxLogical)+1 {
		t.physical++
		t.logical = 0
	}

	if t.physical >= t.watermark {
		if err := t.extendLocked(now); err != nil {
			// No timestamp on a failed persist. Issuing one on the promise
			// of a write that did not happen is precisely the corruption
			// the watermark exists to prevent.
			return 0, err
		}
	}
	if t.physical >= t.watermark {
		return 0, fmt.Errorf("pd: watermark %d did not advance past physical %d",
			t.watermark, t.physical)
	}

	first := Encode(t.physical, t.logical)
	t.logical += n
	return first, nil
}

// extendLocked pushes the watermark forward and persists it. Caller holds mu.
func (t *TSO) extendLocked(now int64) error {
	base := t.physical
	if now > base {
		base = now
	}
	target := base + t.saveInterval.Milliseconds()
	if target <= t.watermark {
		// Can happen only if the clock jumped backwards far enough that
		// physical is behind an already-persisted watermark. Nothing to do:
		// the existing watermark is still a valid bound.
		return nil
	}
	if err := t.persist(target); err != nil {
		return fmt.Errorf("pd: persist watermark %d: %w", target, err)
	}
	t.watermark = target
	return nil
}
