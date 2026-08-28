package ingest

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"triegraph/internal/kv"
)

// snapshot reads every row in the store, so two loads can be compared
// byte-for-byte rather than by whatever the test remembered to check.
func snapshot(t *testing.T, s *kv.Store) map[string]string {
	t.Helper()
	out := map[string]string{}
	if err := s.ViewAt(0, func(x *kv.Txn) error {
		return x.ScanPrefix(nil, func(k, v []byte) error {
			out[string(k)] = string(v)
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

// lookupExtID reads the vid recorded for an external id, without the
// allocate-on-miss behaviour of kv.Txn.ResolveExtID.
func lookupExtID(x *kv.Txn, pid uint32, label uint16, id uint64) (uint64, bool, error) {
	v, err := x.Get(kv.ExtIDKey(pid, label, id))
	if errors.Is(err, kv.ErrNotFound) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	if len(v) != 8 {
		return 0, false, fmt.Errorf("ext-id entry is %d bytes, want 8", len(v))
	}
	return binary.BigEndian.Uint64(v), true, nil
}

// replayEdges writes every edge a second time, exactly as a retried batch
// would. It uses the ids the FIRST load assigned, which is what makes it a
// replay rather than a second load.
func replayEdges(t *testing.T, dst *memTarget, src *memSource) error {
	t.Helper()
	vid := map[ExtID]uint64{}
	pid := map[ExtID]uint32{}
	for p, r := range dst.ranges {
		if err := dst.store.ViewAt(0, func(x *kv.Txn) error {
			for _, v := range src.verts {
				got, ok, err := lookupExtID(x, p, v.Key.Label, v.Key.ID)
				if err != nil {
					return err
				}
				if ok && r.Contains(got) {
					vid[v.Key], pid[v.Key] = got, p
				}
			}
			return nil
		}); err != nil {
			return err
		}
	}
	for _, v := range src.verts {
		if _, ok := vid[v.Key]; !ok {
			return fmt.Errorf("vertex %+v has no external-id row after the load", v.Key)
		}
	}
	for _, e := range src.edges {
		sp, dp := pid[e.From], pid[e.To]
		if err := dst.Write(context.Background(), sp, func(x *kv.Txn) error {
			return x.SetEdgeOut(sp, vid[e.From], e.Type, vid[e.To], 0, nil)
		}); err != nil {
			return err
		}
		if err := dst.Write(context.Background(), dp, func(x *kv.Txn) error {
			return x.SetEdgeIn(dp, vid[e.To], e.Type, vid[e.From], 0)
		}); err != nil {
			return err
		}
	}
	return nil
}

// A REPLAYED batch must leave the store byte-identical.
//
// cluster.Node.Write replicates effects and a timed-out client retries, so
// this is not a hypothetical. Writing every edge a second time with the ids
// the first load assigned is exactly what a retry does to a batch.
func TestASecondLoadChangesNothing(t *testing.T) {
	dst := newMemTarget(t, 3)
	src := twoCliques(20)

	first, err := Run(context.Background(), src, dst, Options{BatchSize: 16})
	if err != nil {
		t.Fatal(err)
	}
	if first.Edges == 0 {
		t.Fatal("the fixture loaded no edges; the replay proves nothing")
	}
	before := snapshot(t, dst.store)

	if err := replayEdges(t, dst, src); err != nil {
		t.Fatal(err)
	}
	after := snapshot(t, dst.store)

	if len(before) != len(after) {
		t.Fatalf("replaying the edge writes changed the row count: %d then %d",
			len(before), len(after))
	}
	for k, v := range before {
		got, ok := after[k]
		if !ok {
			t.Fatalf("replay lost key %x", k)
		}
		if !bytes.Equal([]byte(v), []byte(got)) {
			// The edge-type counter is the row that used to change here.
			t.Fatalf("replay changed key %x: %x then %x", k, v, got)
		}
	}
}
