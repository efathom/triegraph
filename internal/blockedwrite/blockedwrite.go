// Package blockedwrite waits out Badger's store-wide write block.
//
// Badger's DropPrefix stops every write to the store while it runs, and a
// write that arrives meanwhile fails with badger.ErrBlockedWrites. Both
// Badger stores on a node hold every partition's state -- the data store
// (kv) and the Raft logs (raftdb) -- so dropping one partition fails the
// writes of every other. The failure is transient by construction, since
// the drop finishes, but the callers treat a failed write as fatal: raftx
// stops the partition's group for good. So writes wait the drop out.
package blockedwrite

import (
	"errors"
	"fmt"
	"time"

	badger "github.com/dgraph-io/badger/v4"
)

// MaxWait bounds how long a write waits out a drop. A drop that blocks
// writes for longer than this fails the write, as it always did.
const MaxWait = 30 * time.Second

// Retry runs fn until it stops reporting blocked writes, or MaxWait has
// passed. fn is re-invoked whole, so it must build its write afresh: a
// Badger WriteBatch is consumed by Flush.
func Retry(fn func() error) error { return RetryUntil(time.Now().Add(MaxWait), fn) }

// RetryUntil is Retry with its own deadline, for a caller whose wait has
// more than one part and must be bounded as a whole: fn may itself report
// blocked writes for a wait of its own, and the one deadline covers both.
// On a timeout the error wraps badger.ErrBlockedWrites.
func RetryUntil(deadline time.Time, fn func() error) error {
	const step = 5 * time.Millisecond
	start := time.Now()
	for {
		err := fn()
		if !errors.Is(err, badger.ErrBlockedWrites) {
			return err
		}
		if !time.Now().Before(deadline) {
			return fmt.Errorf("writes stayed blocked for %s: %w", time.Since(start).Round(time.Millisecond), err)
		}
		time.Sleep(min(step, time.Until(deadline)))
	}
}
