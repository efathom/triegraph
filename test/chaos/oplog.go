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

func NewOpLog(path string) (*OpLog, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &OpLog{f: f}, nil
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
