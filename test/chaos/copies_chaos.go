//go:build chaos

package chaos

import (
	"fmt"
	"os"
	"regexp"
	"sync/atomic"
	"testing"
)

// The chaos cluster's copy thresholds. Production keeps 1024 entries of
// log, truncates every 30 seconds and holds a silent follower for five
// minutes, so a 90-second nemesis run would never send a partition copy.
// These make a node killed or cut off for a few seconds fall behind the
// log, so it is caught up by a copy while the nemesis is still at work. A
// fault lasts a second and a half (half the nemesis's period), so the hold
// must be shorter than that, and the truncation pass frequent enough to
// fall inside the fault:
//
//   - the log keeps a tail of 256 entries,
//   - it is truncated every half second,
//   - a follower that stops answering is held for one second, and
//   - copies go in 64 KiB chunks, so even the bank's partitions, seeded
//     to about 10 MiB each (seedPadBytes), take over a hundred.
//
// The daemons are built with the chaos tag, which is what makes a node read
// these (internal/cluster/knobs_chaos.go); the bank's workers are chaos
// builds already.
func init() {
	storageKnobs = []string{
		"TRIEGRAPH_CHAOS_LOG_KEEP_ENTRIES=256",
		"TRIEGRAPH_CHAOS_LOG_GC_INTERVAL=500ms",
		"TRIEGRAPH_CHAOS_HOLD_LAGGING_FOR=1s",
		"TRIEGRAPH_CHAOS_SNAPSHOT_CHUNK_BYTES=65536",
	}
	storageTags = []string{"chaos"}
}

// seedPadBytes is the padding seeded with each bank account, outside its
// balance, so that each bank partition holds about 10 MiB: 64 accounts a
// partition at 160 KiB each. A copy of it is then large enough to be cut
// short by a fault.
const seedPadBytes = 160 << 10

// copySent matches the line a sender logs when a copy reached a receiver
// whole (rpc.Transport).
var copySent = regexp.MustCompile(`rpc: copy \S+ sent to node \d+`)

// CopiesSent counts the partition copies the run's nodes delivered, from
// their logs: each restart appends to the same log, so the count covers
// every life of every node.
func (s *Supervisor) CopiesSent(t *testing.T) int {
	t.Helper()
	n := 0
	for _, id := range s.AllIDs() {
		b, err := os.ReadFile(s.logPath(id))
		if err != nil {
			continue
		}
		n += len(copySent.FindAll(b, -1))
	}
	return n
}

// copyRuns and copiesSent total the nemesis runs and the copies they sent,
// across the whole chaos run; TestMain checks them once every test is done.
var copyRuns, copiesSent atomic.Int64

// requireCopies reports how many copies the run sent and adds them to the
// chaos run's total. A run that sent none is a warning, not a failure: the
// requirement that copies are exercised under faults holds for the whole
// chaos run (see TestMain), since one short run can go without a fault
// long enough to need a copy, and failing it then would fail a run whose
// invariants all held.
func requireCopies(t *testing.T, s *Supervisor) {
	t.Helper()
	n := s.CopiesSent(t)
	copyRuns.Add(1)
	copiesSent.Add(int64(n))
	t.Logf("partition copies: %d sent whole during the run", n)
	if n == 0 {
		t.Log("WARNING: no partition copy was sent during this run; the chaos run as a whole must send some")
	}
}

// checkCopiesExercised fails a chaos run in which nemesis tests ran but
// none sent a copy: copies were then NOT exercised under faults. A run of
// only the unit tests ran no nemesis, and is not judged.
func checkCopiesExercised() error {
	if runs := copyRuns.Load(); runs > 0 && copiesSent.Load() == 0 {
		return fmt.Errorf("no partition copy was sent in any of the %d nemesis runs; copies were NOT exercised under faults", runs)
	}
	return nil
}
