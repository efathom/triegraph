//go:build chaos

package chaos

import (
	"bufio"
	"encoding/json"
	"os"
	"strings"
)

// Operation outcomes. Unknown is a real answer, not a failure to record
// one: a worker killed between proposing a transaction and hearing the
// result genuinely does not know whether it committed, and the checker must
// be told that rather than left to guess.
const (
	StatusCommitted = "committed"
	StatusAborted   = "aborted"
	StatusUnknown   = "unknown"
)

// Op is one attempted transfer.
type Op struct {
	Seq    uint64 `json:"seq"`
	Node   uint64 `json:"node"`
	From   uint64 `json:"from"`
	To     uint64 `json:"to"`
	Amount int64  `json:"amount"`
	Status string `json:"status"`
	// CommitTS is when this transfer became visible, and it is what makes
	// the log comparable to the final balances. Those balances are ONE
	// snapshot at one read timestamp; the log is the whole run. Replaying
	// every committed transfer against a snapshot that does not include the
	// last of them leaves a per-account difference for each, and they cancel
	// to nothing in the total while looking exactly like lost value per
	// account. Measured: 122 accounts "differing" in a run whose total was
	// out by 4.
	//
	// Zero for anything that did not commit.
	CommitTS uint64 `json:"commit_ts,omitempty"`

	// StartTS is the transaction's snapshot. The analyzer compares it with
	// the commit timestamp of the first transfer the base chain missed: a
	// snapshot ABOVE that commit means a correct read should have contained
	// it, so the chain dump then decides between a lost/torn commit (the
	// record is absent or rolled back) and a stale read (the record is
	// present but was not seen). A snapshot BELOW it means the read was a
	// valid snapshot and prewrite missed the earlier lock or commit — a
	// lost update. Same total, different bugs.
	StartTS uint64 `json:"start_ts,omitempty"`

	// FromWas and ToWas are the balances this transfer READ before writing,
	// recorded only on commit. They are what let a replay catch a lost
	// update rather than merely measure it: a transfer that committed with a
	// base BELOW what an earlier-committed transfer left behind is the stale
	// read itself, named by timestamp instead of inferred from a total.
	FromWas int64 `json:"from_was,omitempty"`
	ToWas   int64 `json:"to_was,omitempty"`
}

// OpLog is an append-only record of what a worker attempted.
//
// Every record is FSYNCED before Append returns, and Append is called before
// the worker treats an operation as done. Without that a killed worker
// leaves an ambiguity nothing can resolve: a transfer that committed but
// whose record was lost looks exactly like one that never happened, and the
// invariant check would report a violation that did not occur.
type OpLog struct {
	f *os.File
}

// NewOpLog opens a worker's log and reports the highest sequence number
// already in it, so the caller resumes above its previous life.
//
// The resume point is returned rather than left to the caller to remember
// BECAUSE the caller cannot remember: it is a fresh process. A worker
// counted from zero on every start while the log was opened O_APPEND at a
// path keyed only by node id, and the replay de-duplicates on (node, seq) —
// so a restarted worker's operations 1..N overwrote the previous life's
// 1..N in the reconstruction. The nemesis restarts nodes routinely and a
// worker completes hundreds of operations per life, so hundreds of
// COMMITTED transfers vanished from the replay and the checker reported
// per-account drift on a database that had lost nothing. The exit gate
// cannot be believed while a harness artefact is indistinguishable from the
// data loss it exists to detect.
func NewOpLog(path string) (*OpLog, uint64, error) {
	// Read before opening for append: a failure here must not leave a
	// half-initialised log behind.
	prior, err := ReadOpLog(path)
	if err != nil {
		return nil, 0, err
	}
	var high uint64
	for _, op := range prior {
		if op.Seq > high {
			high = op.Seq
		}
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, 0, err
	}
	return &OpLog{f: f}, high, nil
}

// Append writes one record and syncs it.
func (l *OpLog) Append(op Op) error {
	b, err := json.Marshal(op)
	if err != nil {
		return err
	}
	if _, err := l.f.Write(append(b, '\n')); err != nil {
		return err
	}
	return l.f.Sync()
}

func (l *OpLog) Close() error { return l.f.Close() }

// ReadOpLog reads every COMPLETE record.
//
// A partial trailing line is dropped rather than treated as corruption:
// that is what a SIGKILL mid-write leaves behind, and every worker in this
// harness is killed. Refusing such a log would make the whole history
// unusable exactly when it matters.
func ReadOpLog(path string) ([]Op, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var out []Op
	sc := bufio.NewScanner(strings.NewReader(string(b)))
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
	for sc.Scan() {
		line := sc.Text()
		if strings.TrimSpace(line) == "" {
			continue
		}
		var op Op
		if err := json.Unmarshal([]byte(line), &op); err != nil {
			// A half-written trailing record. Anything after it is
			// unreachable anyway, so stop here rather than skipping.
			break
		}
		out = append(out, op)
	}
	return out, nil
}
