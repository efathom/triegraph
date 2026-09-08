package server

import (
	"context"
	"strings"
	"testing"

	"triegraph/internal/exec"
)

// seedTriangle writes three vertices in one KNOWS cycle: A -> B -> C -> A.
func seedProcTriangle(t *testing.T) *Node {
	t.Helper()
	n, err := Open(Options{InMemory: true, PID: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	if err := n.Seed(func(w Writer) error {
		a, _ := w.Vertex("Person", map[string]any{"n": "a"})
		b, _ := w.Vertex("Person", map[string]any{"n": "b"})
		c, _ := w.Vertex("Person", map[string]any{"n": "c"})
		for _, e := range [][2]uint64{{a, b}, {b, c}, {c, a}} {
			if err := w.Edge(e[0], "KNOWS", e[1]); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return n
}

func collectRows(t *testing.T, rows exec.ProcedureRows) [][]exec.Value {
	t.Helper()
	defer rows.Close()
	var out [][]exec.Value
	for rows.Next() {
		r := rows.Row()
		out = append(out, append([]exec.Value(nil), r...))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// A procedure runs end to end on a single node and yields one row per vertex.
func TestProcedureRunnerSingleNode(t *testing.T) {
	r := NewProcedureRunner(seedProcTriangle(t), nil)
	rows, err := r.RunProcedure(context.Background(), exec.ProcedureRequest{
		Name: "triegraph.wcc", Args: []any{map[string]any{}},
		Yields: []string{"vid", "component"},
	})
	if err != nil {
		t.Fatal(err)
	}
	got := collectRows(t, rows)
	if len(got) != 3 {
		t.Fatalf("got %d rows, want one per vertex (3)", len(got))
	}
	// One cycle is one component, so every vertex must agree.
	for i := 1; i < len(got); i++ {
		if got[i][1] != got[0][1] {
			t.Errorf("components differ (%v vs %v) on a single connected cycle", got[i][1], got[0][1])
		}
	}
	// Ascending by vertex, so the same query does not reorder itself between
	// runs — Go randomises map iteration and this is what a client sees.
	for i := 1; i < len(got); i++ {
		if exec.Compare(got[i-1][0], got[i][0]) >= 0 {
			t.Errorf("rows are not ascending by vid: %v then %v", got[i-1][0], got[i][0])
		}
	}
}

// The value column decodes with the ALGORITHM's codec, not a guess.
//
// A wcc component is a uint64 and a pagerank score is a float64 through its
// IEEE-754 bits. Decoding one as the other does not error — eight bytes are
// eight bytes — it returns a plausible number, which is why this asserts on
// the VALUE rather than on the absence of an error.
func TestProcedureRunnerDecodesWithTheAlgorithmCodec(t *testing.T) {
	r := NewProcedureRunner(seedProcTriangle(t), nil)
	rows, err := r.RunProcedure(context.Background(), exec.ProcedureRequest{
		Name: "triegraph.pagerank.global", Args: []any{map[string]any{}},
		Yields: []string{"vid", "score"},
	})
	if err != nil {
		t.Fatal(err)
	}
	var sum float64
	for _, row := range collectRows(t, rows) {
		f, ok := row[1].AsFloat()
		if !ok {
			t.Fatalf("score is %v, not a float — the wrong codec was used", row[1])
		}
		sum += f
	}
	// PageRank sums to ~1 minus the tolerance-scale mass the cutoff drops. A
	// uint64 misread as a float would be astronomically wrong.
	if sum < 0.9 || sum > 1.1 {
		t.Errorf("scores sum to %v, want ~1", sum)
	}
}

// BFS's source is positional and required, and its distances are integers.
func TestProcedureRunnerBFS(t *testing.T) {
	n := seedProcTriangle(t)
	r := NewProcedureRunner(n, nil)
	// Take a real vertex id rather than assuming one.
	wcc, err := r.RunProcedure(context.Background(), exec.ProcedureRequest{
		Name: "triegraph.wcc", Args: []any{map[string]any{}}, Yields: []string{"vid", "component"},
	})
	if err != nil {
		t.Fatal(err)
	}
	all := collectRows(t, wcc)
	src, _ := all[0][0].AsVID()

	rows, err := r.RunProcedure(context.Background(), exec.ProcedureRequest{
		Name: "triegraph.bfs", Args: []any{int64(src), map[string]any{}},
		Yields: []string{"vid", "distance"},
	})
	if err != nil {
		t.Fatal(err)
	}
	got := collectRows(t, rows)
	if len(got) != 3 {
		t.Fatalf("got %d rows, want 3: every vertex of the cycle is reachable", len(got))
	}
	for _, row := range got {
		vid, _ := row[0].AsVID()
		d, ok := row[1].AsInt()
		if !ok {
			t.Fatalf("distance is %v, not an integer", row[1])
		}
		if vid == src && d != 0 {
			t.Errorf("the source is at distance %d, want 0", d)
		}
	}
}

// An unknown procedure is refused by the runner too, not only by the planner:
// the runner is reachable from a plan cached before a rolling upgrade removed
// the procedure.
func TestProcedureRunnerRefusesAnUnknownProcedure(t *testing.T) {
	r := NewProcedureRunner(seedProcTriangle(t), nil)
	_, err := r.RunProcedure(context.Background(), exec.ProcedureRequest{Name: "triegraph.nosuch"})
	if err == nil {
		t.Fatal("an unknown procedure ran")
	}
	if !strings.Contains(err.Error(), "triegraph.nosuch") {
		t.Errorf("err = %v, want it to name the procedure", err)
	}
}

// A non-integer where an integer is required is refused rather than
// truncated: silently rounding 1.5 to a vertex id runs the query against a
// vertex the caller did not name.
func TestProcedureRunnerRefusesAFractionalSource(t *testing.T) {
	r := NewProcedureRunner(seedProcTriangle(t), nil)
	_, err := r.RunProcedure(context.Background(), exec.ProcedureRequest{
		Name: "triegraph.bfs", Args: []any{1.5, map[string]any{}},
		Yields: []string{"vid", "distance"},
	})
	if err == nil {
		t.Fatal("a fractional source vertex was accepted")
	}
}

// A top-k request returns exactly the K best rows, and the same K every run.
//
// The tie-break by vertex id is what makes "the same K" true: without it, two
// runs over tied values return an arbitrary K of the tied set and the answer
// appears to flap.
func TestProcedureRunnerHonoursTopK(t *testing.T) {
	r := NewProcedureRunner(seedProcTriangle(t), nil)
	req := exec.ProcedureRequest{
		Name: "triegraph.pagerank.global", Args: []any{map[string]any{}},
		Yields: []string{"vid", "score"},
		TopK:   &exec.ProcedureTopK{Column: "score", Desc: true, K: 2},
	}
	rows, err := r.RunProcedure(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	got := collectRows(t, rows)
	if len(got) != 2 {
		t.Fatalf("got %d rows, want 2 — the top-k was not honoured", len(got))
	}

	// The same two, twice.
	rows2, err := r.RunProcedure(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	again := collectRows(t, rows2)
	for i := range got {
		if got[i][0] != again[i][0] {
			t.Errorf("row %d differs between runs: %v then %v", i, got[i][0], again[i][0])
		}
	}

	// And they really are the top two: no unselected vertex outscores them.
	all, err := r.RunProcedure(context.Background(), exec.ProcedureRequest{
		Name: "triegraph.pagerank.global", Args: []any{map[string]any{}},
		Yields: []string{"vid", "score"},
	})
	if err != nil {
		t.Fatal(err)
	}
	kept := map[exec.Value]bool{}
	for _, row := range got {
		kept[row[0]] = true
	}
	var minKept float64 = 2
	for _, row := range got {
		if f, _ := row[1].AsFloat(); f < minKept {
			minKept = f
		}
	}
	for _, row := range collectRows(t, all) {
		if kept[row[0]] {
			continue
		}
		if f, _ := row[1].AsFloat(); f > minKept {
			t.Errorf("vertex %v scores %v, above the kept minimum %v, but was dropped",
				row[0], f, minKept)
		}
	}
}
