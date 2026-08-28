//go:build chaos

package chaos

import (
	"os"
	"path/filepath"
	"testing"
)

func TestOpLogRoundTrips(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ops.log")
	l, err := NewOpLog(path)
	if err != nil {
		t.Fatal(err)
	}
	want := []Op{
		{Seq: 1, From: 10, To: 20, Amount: 5, Status: StatusCommitted},
		{Seq: 2, From: 20, To: 30, Amount: 7, Status: StatusAborted},
		{Seq: 3, From: 30, To: 10, Amount: 3, Status: StatusUnknown},
	}
	for _, op := range want {
		if err := l.Append(op); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	got, err := ReadOpLog(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(want) {
		t.Fatalf("read %d ops, wrote %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("op %d: %+v, want %+v", i, got[i], want[i])
		}
	}
}

// A log truncated mid-line — what a SIGKILL leaves — must yield the
// complete records and drop only the partial one. Refusing to read it at
// all would make every killed worker's history unusable, which is every
// worker in this harness.
func TestOpLogSurvivesATruncatedTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ops.log")
	l, err := NewOpLog(path)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		if err := l.Append(Op{Seq: uint64(i), From: 1, To: 2, Amount: 1,
			Status: StatusCommitted}); err != nil {
			t.Fatal(err)
		}
	}
	_ = l.Close()

	// Chop the last record in half.
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b[:len(b)-4], 0o644); err != nil {
		t.Fatal(err)
	}

	got, err := ReadOpLog(path)
	if err != nil {
		t.Fatalf("a truncated log was unreadable: %v", err)
	}
	if len(got) != 2 {
		t.Errorf("read %d complete ops from a log with 2 whole records and one partial", len(got))
	}
}

// An UNKNOWN outcome is a first-class result, not an error. A worker killed
// between proposing and hearing back genuinely does not know, and the
// checker has to be told that rather than guess.
func TestOpLogRecordsUnknownOutcomes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ops.log")
	l, _ := NewOpLog(path)
	if err := l.Append(Op{Seq: 1, From: 1, To: 2, Amount: 9, Status: StatusUnknown}); err != nil {
		t.Fatal(err)
	}
	_ = l.Close()
	got, err := ReadOpLog(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Status != StatusUnknown {
		t.Fatalf("unknown outcome did not survive the round trip: %+v", got)
	}
}
