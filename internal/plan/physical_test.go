package plan

import (
	"testing"

	"triegraph/internal/exec"
	"triegraph/internal/kv"
)

// End-to-end: a real store, a real plan, real rows out.
func TestCompileRunsAgainstStore(t *testing.T) {
	s, err := kv.Open(kv.Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()

	const pid = uint32(1)
	const person, knows = uint16(1), uint16(2)
	if err := s.Update(func(x *kv.Txn) error {
		for v := uint64(1); v <= 3; v++ {
			if err := x.CreateVertex(pid, v, []uint16{person}); err != nil {
				return err
			}
			if err := x.Set(kv.VertexPropKey(pid, v, 3), exec.EncodeValue(exec.Int(int64(v*10)))); err != nil {
				return err
			}
		}
		return x.SetEdgeLocal(pid, 1, knows, 2, 0, nil)
	}); err != nil {
		t.Fatal(err)
	}

	st := mustParse(t, "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a, b.age")
	cat := testCatalog(t, "Person", "KNOWS", "age")
	n, err := Build(st, cat, StaticStats{
		Labels: map[uint16]float64{1: 3}, ETypes: map[uint16]float64{2: 1},
		OutDeg: map[uint16]float64{2: 1}, InDeg: map[uint16]float64{2: 1}, Vertices: 3,
	})
	if err != nil {
		t.Fatal(err)
	}

	src := exec.NewKVCursorSource(s, 0, pid, []uint16{knows})
	defer src.Close()
	if err := s.ViewAt(0, func(x *kv.Txn) error {
		op, err := Compile(n, Env{
			Cursors: src,
			Props:   exec.NewKVPropertySource(x, pid),
			Labels:  exec.NewKVLabelSource(x, pid),
			Txn:     x, PID: pid, Cat: cat,
		})
		if err != nil {
			return err
		}
		defer op.Close()
		var rows []exec.Row
		for op.Next() {
			rows = append(rows, op.Row())
		}
		if op.Err() != nil {
			return op.Err()
		}
		if len(rows) != 1 {
			t.Fatalf("rows = %d, want 1", len(rows))
		}
		if v, ok := rows[0]["a"].AsVID(); !ok || v != 1 {
			t.Errorf("a = %v, want vid 1", rows[0]["a"])
		}
		if got, ok := rows[0]["b.age"].AsInt(); !ok || got != 20 {
			t.Errorf("b.age = %v, want 20", rows[0]["b.age"])
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// A single-partition scan compiles to the STREAMING operator, and a
// cluster-wide one still materialises.
//
// This asserts the routing decision, which is the entire change: the local
// path must not go through scanVIDs, because that reads the whole label
// index into one slice before the query returns a row. The Scan node is
// compiled on its own so the assertion is about the leaf and not about
// whatever projection a full query would put above it.
func TestCompileScanStreamsOnASinglePartition(t *testing.T) {
	s, err := kv.Open(kv.Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()

	const pid, person = uint32(1), uint16(1)
	if err := s.Update(func(x *kv.Txn) error {
		return x.CreateVertex(pid, 1, []uint16{person})
	}); err != nil {
		t.Fatal(err)
	}

	if err := s.ViewAt(0, func(x *kv.Txn) error {
		scan := &Scan{Var: "a", Label: person}

		// Single partition: env.Scan is nil.
		op, err := Compile(scan, Env{Txn: x, PID: pid})
		if err != nil {
			return err
		}
		defer op.Close()
		if _, ok := op.(*exec.LabelScan); !ok {
			t.Errorf("single-partition scan compiled to %T, want *exec.LabelScan — it is "+
				"still materialising the whole label index", op)
		}
		if !op.Next() {
			t.Error("the streaming scan bound no vertex")
		}

		// Cluster-wide: env.Scan set, and the materialising path stays.
		rop, err := Compile(scan, Env{Txn: x, PID: pid, Scan: stubScanner{vids: []uint64{1}}})
		if err != nil {
			return err
		}
		defer rop.Close()
		if _, ok := rop.(*exec.VertexScan); !ok {
			t.Errorf("cluster-wide scan compiled to %T, want *exec.VertexScan", rop)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// stubScanner stands in for the routed cluster-wide scanner.
type stubScanner struct{ vids []uint64 }

func (s stubScanner) ScanLabel(uint16) ([]uint64, error) { return s.vids, nil }
