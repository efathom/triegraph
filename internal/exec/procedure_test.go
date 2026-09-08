package exec

import (
	"context"
	"errors"
	"strings"
	"testing"
)

type stubRows struct {
	vals   [][]Value
	pos    int
	err    error
	closes int
}

func (s *stubRows) Next() bool {
	if s.err != nil || s.pos >= len(s.vals) {
		return false
	}
	s.pos++
	return true
}
func (s *stubRows) Row() []Value { return s.vals[s.pos-1] }
func (s *stubRows) Err() error   { return s.err }
func (s *stubRows) Close()       { s.closes++ }

type stubRunner struct {
	rows  *stubRows
	err   error
	calls int
	got   ProcedureRequest
}

func (r *stubRunner) RunProcedure(_ context.Context, req ProcedureRequest) (ProcedureRows, error) {
	r.calls++
	r.got = req
	if r.err != nil {
		return nil, r.err
	}
	return r.rows, nil
}

// Rows come back keyed by the caller's ALIASES, not the procedure's own
// column names: the alias is what the rest of the query refers to.
func TestProcedureEmitsRowsUnderAliases(t *testing.T) {
	r := &stubRunner{rows: &stubRows{vals: [][]Value{{VID(1), Float(0.5)}, {VID(2), Float(0.25)}}}}
	op := NewProcedure(r, ProcedureRequest{
		Name: "triegraph.pagerank.global", Yields: []string{"vid", "score"},
	}, []string{"v", "s"})
	defer op.Close()

	var got []Row
	for op.Next() {
		got = append(got, op.Row())
	}
	if err := op.Err(); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("got %d rows, want 2", len(got))
	}
	if got[0]["v"] != VID(1) || got[0]["s"] != Float(0.5) {
		t.Errorf("row 0 = %v, want {v:1 s:0.5}", got[0])
	}
	// Each row is its own map: a consumer that retains one must not have it
	// rewritten by the next Next.
	if got[0]["v"] == got[1]["v"] {
		t.Error("both rows share a backing map; retaining a row is unsafe")
	}
}

// The procedure runs on the first Next, not at construction.
//
// EXPLAIN compiles a plan and runs nothing. A procedure that ran at Compile
// time would turn every EXPLAIN of a CALL into a full cluster-wide PageRank.
func TestProcedureIsLazy(t *testing.T) {
	r := &stubRunner{rows: &stubRows{}}
	op := NewProcedure(r, ProcedureRequest{Name: "p", Yields: []string{"vid"}}, []string{"vid"})
	if r.calls != 0 {
		t.Fatal("the procedure ran at construction")
	}
	op.Next()
	if r.calls != 1 {
		t.Fatalf("the procedure ran %d times on the first Next, want 1", r.calls)
	}
	op.Close()
}

// A runner failure surfaces through Err and stops Next, rather than reading
// as an empty result.
func TestProcedureForwardsARunnerFailure(t *testing.T) {
	boom := errors.New("run failed: partition 2")
	op := NewProcedure(&stubRunner{err: boom},
		ProcedureRequest{Name: "p", Yields: []string{"vid"}}, []string{"vid"})
	defer op.Close()
	if op.Next() {
		t.Fatal("Next returned a row despite the runner failing")
	}
	if !errors.Is(op.Err(), boom) {
		t.Errorf("Err = %v, want the runner's failure", op.Err())
	}
}

// A failure MID-stream is not exhaustion. Next alone cannot tell them apart,
// which is why the cursor contract requires Err.
func TestProcedureForwardsAMidStreamFailure(t *testing.T) {
	boom := errors.New("collect failed")
	rows := &stubRows{vals: [][]Value{{VID(1)}}}
	op := NewProcedure(&stubRunner{rows: rows},
		ProcedureRequest{Name: "p", Yields: []string{"vid"}}, []string{"vid"})
	defer op.Close()

	if !op.Next() {
		t.Fatal("the first row was not emitted")
	}
	rows.err = boom
	if op.Next() {
		t.Fatal("Next returned a row after the cursor failed")
	}
	if !errors.Is(op.Err(), boom) {
		t.Errorf("Err = %v, want the mid-stream failure — an exhausted and a failed "+
			"cursor are indistinguishable from Next alone", op.Err())
	}
}

// Close is idempotent and closes the rows exactly once.
func TestProcedureCloseIsIdempotent(t *testing.T) {
	rows := &stubRows{}
	op := NewProcedure(&stubRunner{rows: rows},
		ProcedureRequest{Name: "p", Yields: []string{"vid"}}, []string{"vid"})
	op.Next()
	op.Close()
	op.Close()
	if rows.closes != 1 {
		t.Errorf("rows closed %d times, want 1", rows.closes)
	}
}

// A server with no procedure support says so, naming the procedure. The
// caller wrote a query, not a configuration.
func TestProcedureWithoutARunner(t *testing.T) {
	op := NewProcedure(nil, ProcedureRequest{Name: "triegraph.wcc", Yields: []string{"vid"}}, []string{"vid"})
	defer op.Close()
	if op.Next() {
		t.Fatal("Next returned a row with no runner")
	}
	if err := op.Err(); err == nil || !strings.Contains(err.Error(), "triegraph.wcc") {
		t.Errorf("Err = %v, want it to name the procedure", err)
	}
}
