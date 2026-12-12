package exec

import "testing"

// deleteRecorder is a TxWriter that records the vertices deleted.
type deleteRecorder struct {
	TxWriter
	deleted []uint64
}

func (d *deleteRecorder) DeleteVertex(vid uint64, _ bool) error {
	d.deleted = append(d.deleted, vid)
	return nil
}

// A DELETE whose rows nobody reads deletes everything and keeps no row.
func TestADeleteThatPassesNoRowsKeepsNone(t *testing.T) {
	w := &deleteRecorder{}
	d := NewDelete(NewVertexScan("n", []uint64{1, 2, 3}), w,
		[]ValueFunc{func(r Row) (Value, error) { return r["n"], nil }}, false, false)
	if d.Next() {
		t.Fatal("a delete that passes no rows yielded one")
	}
	if err := d.Err(); err != nil {
		t.Fatal(err)
	}
	if len(w.deleted) != 3 || len(d.rows) != 0 {
		t.Fatalf("deleted %v, kept %d rows; want 3 deleted, none kept", w.deleted, len(d.rows))
	}

	w = &deleteRecorder{}
	d = NewDelete(NewVertexScan("n", []uint64{1, 2}), w,
		[]ValueFunc{func(r Row) (Value, error) { return r["n"], nil }}, false, true)
	rows := 0
	for d.Next() {
		rows++
	}
	if rows != 2 || len(w.deleted) != 2 {
		t.Fatalf("rows = %d, deleted %v; want 2 and 2", rows, w.deleted)
	}
}
