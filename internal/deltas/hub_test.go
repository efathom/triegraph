package deltas

import (
	"bytes"
	"context"
	"sync"
	"testing"
	"time"

	"triegraph/internal/exec"
	"triegraph/internal/kv"
)

func TestHubDecodesAdjacencyOps(t *testing.T) {
	h := NewHub(entries(16))
	h.Apply(Batch{PID: 1, TS: 42, NewestTS: 42, Ops: []kv.Op{
		{Key: kv.AdjOutKey(1, 5, 3, 9, 0)},
		{Key: kv.AdjOutKey(1, 5, 3, 10, 0), Delete: true},
		{Key: kv.VertexStubKey(1, 5)},     // not an edge
		{Key: kv.AdjInKey(1, 9, 3, 5, 0)}, // the mirror row: not a second edge
	}})
	out, _, _ := h.Ring(1).Since(0, entries(10))
	if len(out) != 2 {
		t.Fatalf("got %d entries, want 2: %+v", len(out), out)
	}
	if e := out[0]; e.Kind != KindEdge || e.TS != 42 || e.Src != 5 || e.Dst != 9 || e.EType != 3 || e.Del {
		t.Errorf("first entry = %+v", e)
	}
	if !out[1].Del || out[1].Dst != 10 {
		t.Errorf("second entry = %+v", out[1])
	}
	if ps := h.Partitions(); len(ps) != 1 || ps[0] != 1 {
		t.Errorf("partitions = %v", ps)
	}
	// Wait across rings wakes on an append to any of them.
	done := make(chan error, 1)
	go func() { done <- h.Wait(context.Background(), map[uint32]uint64{1: 42, 2: 0}) }()
	time.Sleep(10 * time.Millisecond)
	h.Apply(Batch{PID: 2, TS: 7, Ops: []kv.Op{{Key: kv.AdjOutKey(2, 1, 1, 2, 0)}}})
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Hub.Wait did not wake on an append to another ring")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := h.Wait(ctx, map[uint32]uint64{1: 42, 2: 7}); err == nil {
		t.Error("Hub.Wait returned with nothing new")
	}
}

func vec4() (data []byte, enc []byte) {
	v := exec.Vector32([]float32{1, 2, 3, 4})
	_, _, data, _ = v.AsVector()
	return data, exec.EncodeValue(v)
}

func TestAVectorPropertyWriteIsAFeatureEntry(t *testing.T) {
	h := NewHub(entries(16))
	data, enc := vec4()
	h.Apply(Batch{PID: 1, TS: 10, NewestTS: 10, Ops: []kv.Op{{Key: kv.VertexPropKey(1, 77, 5), Val: enc}}})
	out, _, _ := h.Ring(1).Since(0, entries(10))
	if len(out) != 1 {
		t.Fatalf("got %d entries, want one feature entry: %+v", len(out), out)
	}
	e := out[0]
	if e.Kind != KindFeature || e.TS != 10 || e.VID != 77 || e.Prop != 5 || e.Del ||
		e.DType != uint8(exec.VecFP32) || e.Dims != 4 || !bytes.Equal(e.Row, data) || len(e.Row) != 16 {
		t.Fatalf("feature entry = %+v", e)
	}
	// The row is the hub's own: the op's value belongs to the state
	// machine and may be reused after the listener returns.
	for i := range enc {
		enc[i] = 0
	}
	if !bytes.Equal(out[0].Row, data) {
		t.Error("the entry's row aliases the op's value")
	}
}

// Overwriting a vector with a scalar removes the feature row as surely as
// deleting it: a trainer must not keep the old vector.
func TestANonVectorWriteIsAFeatureDelete(t *testing.T) {
	h := NewHub(entries(16))
	h.Apply(Batch{PID: 1, TS: 10, NewestTS: 10, Ops: []kv.Op{
		{Key: kv.VertexPropKey(1, 77, 5), Val: exec.EncodeValue(exec.Str("name"))},
		{Key: kv.VertexPropKey(1, 77, 6), Val: exec.EncodeValue(exec.Int(3))},
		{Key: kv.VertexPropKey(1, 77, 7), Val: []byte{exec.VectorTag, 9}}, // malformed vector
	}})
	out, _, _ := h.Ring(1).Since(0, entries(10))
	if len(out) != 3 {
		t.Fatalf("got %d entries, want three feature deletes: %+v", len(out), out)
	}
	for i, prop := range []uint16{5, 6, 7} {
		if e := out[i]; e.Kind != KindFeature || !e.Del || e.VID != 77 || e.Prop != prop || e.Row != nil {
			t.Errorf("entry %d = %+v", i, e)
		}
	}
}

// A delete carries no value, so whether the property was a vector is
// unknown here. Every property delete is reported; one for a property that
// is no feature group is filtered out by name at subscription time (§5.1).
func TestDeletingAPropertyIsAFeatureDelete(t *testing.T) {
	h := NewHub(entries(16))
	_, enc := vec4()
	h.Apply(Batch{PID: 1, TS: 10, Ops: []kv.Op{{Key: kv.VertexPropKey(1, 77, 5), Val: enc}}})
	h.Apply(Batch{PID: 1, TS: 11, Ops: []kv.Op{
		{Key: kv.VertexPropKey(1, 78, 5), Delete: true},
		{Key: kv.VertexPropKey(1, 78, 6), Delete: true}, // never a vector: reported, filtered later
	}})
	out, _, _ := h.Ring(1).Since(10, entries(10))
	if len(out) != 2 {
		t.Fatalf("got %d entries, want two feature deletes: %+v", len(out), out)
	}
	for i, prop := range []uint16{5, 6} {
		if e := out[i]; e.Kind != KindFeature || !e.Del || e.VID != 78 || e.Prop != prop || e.TS != 11 || e.Row != nil || e.Dims != 0 {
			t.Errorf("feature delete %d = %+v", i, e)
		}
	}
}

// After a restart or a snapshot install the hub has seen no writes, yet a
// delete of a vector written before then must still reach the trainer, or
// it keeps a ghost row.
func TestAFreshHubReportsADeleteOfAPropertyItNeverSawWritten(t *testing.T) {
	h := NewHub(entries(16))
	h.Apply(Batch{PID: 1, TS: 21, Ops: []kv.Op{{Key: kv.VertexPropKey(1, 2000, 5), Delete: true}}})
	out, _, _ := h.Ring(1).Since(20, entries(10))
	if len(out) != 1 || out[0].Kind != KindFeature || !out[0].Del || out[0].VID != 2000 || out[0].Prop != 5 {
		t.Fatalf("delete on a fresh hub: %+v", out)
	}
}

func TestATopologyBatchIsOneEntry(t *testing.T) {
	h := NewHub(entries(16))
	h.Apply(Batch{PID: 1, TS: 300, NewestTS: 300, Topology: &Topology{Kind: TopologySplit, Other: 2, At: 1000}})
	out, _, next := h.Ring(1).Since(0, entries(10))
	if len(out) != 1 || next != 300 {
		t.Fatalf("got %+v next %d, want one topology entry at 300", out, next)
	}
	if e := out[0]; e.Kind != KindTopology || e.TS != 300 || e.Topo != TopologySplit || e.Other != 2 || e.At != 1000 {
		t.Fatalf("topology entry = %+v", e)
	}
}

// A merged-away donor applies nothing of its own at the merge, so its
// event's NewestTS is still its L from before, below the merge. Nothing
// can land on it after: the merge is its last entry, and L must cover it,
// or a reader never sees the donor finish and its watermark stops.
func TestAMergedAwayDonorsLastEntryIsReleased(t *testing.T) {
	h := NewHub(entries(16))
	h.Apply(Batch{PID: 3, TS: 40, NewestTS: 40, Ops: []kv.Op{{Key: kv.AdjOutKey(3, 1, 1, 2, 0)}}})
	h.Apply(Batch{PID: 3, TS: 50, NewestTS: 40, Topology: &Topology{Kind: TopologyMergedInto, Other: 2}})
	out, _, next := h.Ring(3).Since(40, entries(10))
	if len(out) != 1 || out[0].Topo != TopologyMergedInto || next != 50 {
		t.Fatalf("since 40: %+v next %d, want the merged-into entry at 50, next 50", out, next)
	}
}

// A partition a split creates has no history under its id: its ring
// starts at the split, and anyone asking for earlier changes resyncs.
func TestABornPartitionStartsAtTheSplitTimestamp(t *testing.T) {
	h := NewHub(entries(16))
	h.Apply(Batch{PID: 2, TS: 300, NewestTS: 300, Topology: &Topology{Kind: TopologyBorn, Other: 1, At: 1000}})
	r := h.Ring(2)
	if out, resync, _ := r.Since(300, entries(10)); resync || len(out) != 0 {
		t.Errorf("since 300 on a ring born at 300: %v resync=%v; want nothing, no resync", out, resync)
	}
	if _, resync, _ := r.Since(299, entries(10)); !resync {
		t.Error("since 299 on a ring born at 300 did not resync")
	}
}

// A close is the only news on an idle partition: Wait must wake on it, or
// a subscriber never learns that time has passed.
func TestWaitWakesOnAClose(t *testing.T) {
	h := NewHub(entries(16))
	h.Apply(Batch{PID: 1, TS: 10, NewestTS: 10})
	done := make(chan error, 1)
	go func() { done <- h.Wait(context.Background(), map[uint32]uint64{1: 10}) }()
	time.Sleep(10 * time.Millisecond)
	h.Apply(Batch{PID: 1, TS: 20, NewestTS: 20})
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Hub.Wait did not wake on a close")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := h.Ring(1).Wait(ctx, 20); err == nil {
		t.Error("Ring.Wait returned with L at its cursor")
	}
}

// Batches on several partitions land concurrently with subscribers reading
// and waiting; run with -race. Every subscriber ends having read every
// partition's entries in order.
func TestTheHubIsSafeUnderConcurrentApplyAndRead(t *testing.T) {
	h := NewHub(entries(1 << 12))
	const parts, batches = 4, 500
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for p := uint32(1); p <= parts; p++ {
		wg.Add(1)
		go func(pid uint32) {
			defer wg.Done()
			_, enc := vec4()
			for ts := uint64(1); ts <= batches; ts++ {
				op := kv.Op{Key: kv.AdjOutKey(pid, ts, 1, ts+1, 0)}
				if ts%3 == 0 {
					op = kv.Op{Key: kv.VertexPropKey(pid, ts, 5), Val: enc}
				}
				if ts%5 == 0 {
					h.Apply(Batch{PID: pid, TS: ts, NewestTS: ts}) // a close
					continue
				}
				h.Apply(Batch{PID: pid, TS: ts, NewestTS: ts, Ops: []kv.Op{op}})
			}
		}(p)
	}
	errs := make(chan error, 2)
	for s := 0; s < 2; s++ {
		go func() {
			cursors := map[uint32]uint64{}
			for p := uint32(1); p <= parts; p++ {
				cursors[p] = 0
			}
			for {
				done := true
				for pid, c := range cursors {
					es, _, next := h.Ring(pid).Since(c, entries(64))
					for _, e := range es {
						if e.TS <= c {
							errs <- context.Canceled
							return
						}
						c = e.TS
					}
					cursors[pid] = next
					if next < batches {
						done = false
					}
				}
				if done {
					errs <- nil
					return
				}
				if err := h.Wait(ctx, cursors); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	for s := 0; s < 2; s++ {
		if err := <-errs; err != nil {
			t.Fatalf("subscriber: %v", err)
		}
	}
}

func TestDropForgetsAPartitionsRing(t *testing.T) {
	h := NewHub(entries(16))
	h.Ring(1)
	h.Ring(2)
	h.Drop(1)
	if got := h.Partitions(); len(got) != 1 || got[0] != 2 {
		t.Errorf("rings after Drop(1) = %v, want [2]", got)
	}
	h.Drop(9) // not there: nothing happens
}
