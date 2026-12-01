package server

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"triegraph/internal/catalog"
	"triegraph/internal/exec"
	"triegraph/internal/kv"
	"triegraph/internal/plan"
)

// downRegistry is a cluster-wide name registry nobody can reach.
type downRegistry struct{}

var errRegistryDown = errors.New("registry unreachable")

func (downRegistry) ID(context.Context, uint8, string) (uint16, error) { return 0, errRegistryDown }
func (downRegistry) Lookup(context.Context, uint8, string) (uint16, bool, error) {
	return 0, false, errRegistryDown
}
func (downRegistry) Name(context.Context, uint8, uint16) (string, bool, error) {
	return "", false, errRegistryDown
}

// With the registry unreachable, a feature read over rows whose property
// the store cannot name fails: building the groups without it would serve
// an empty group as if it were the answer.
func TestServingFailsWhenTheRegistryIsUnreachable(t *testing.T) {
	cn := singleClusterNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const raw = uint16(999) // written by another node; its name is PD's alone
	if err := cn.Write(ctx, 1, func(x *kv.Txn) error {
		if err := x.CreateVertex(1, 1, []uint16{7}); err != nil {
			return err
		}
		return x.Set(kv.VertexPropKey(1, 1, raw), exec.EncodeValue(exec.Vector32([]float32{1, 2})))
	}); err != nil {
		t.Fatal(err)
	}
	catalog.UseAllocator(cn.Store(), downRegistry{})
	s := NewServing(cn, nil, ServingOptions{MinRebuildInterval: time.Nanosecond, FeaturesDir: t.TempDir()})
	defer s.Close()
	if _, _, err := s.Refs(ctx, 1, "emb", []uint64{1}); err == nil {
		t.Error("Refs succeeded although the registry was unreachable")
	}
	if _, _, err := s.PropID(1, "emb"); err == nil {
		t.Error("PropID answered although the registry was unreachable")
	}
	if _, err := s.PropName(1, raw); err == nil {
		t.Error("PropName answered although the registry was unreachable")
	}
}

// A query whose names cannot be resolved fails, rather than planning the
// property as absent and returning nulls or nothing.
func TestAQueryThatCannotReachTheRegistryFails(t *testing.T) {
	s, err := kv.Open(kv.Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	// Person is named in the store, so the only name the registry is
	// needed for is the property.
	if err := s.Update(func(x *kv.Txn) error {
		for _, op := range catalog.EntryOps(1, []catalog.Entry{{NS: 1, ID: 1, Name: "Person"}}) {
			if err := x.Set(op.Key, op.Val); err != nil {
				return err
			}
		}
		return x.CreateVertex(1, 1, []uint16{1})
	}); err != nil {
		t.Fatal(err)
	}
	catalog.UseAllocator(s, downRegistry{})
	n, err := Attach(s, 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, q := range []string{"MATCH (n:Person) RETURN n.nope", "MATCH (n:Nope) RETURN n"} {
		res, err := n.Run(ctx, q, nil)
		if err == nil {
			for res.Next() {
			}
			err = res.Err()
			res.Close()
		}
		if !errors.Is(err, errRegistryDown) {
			t.Errorf("%s: err = %v, want the registry's error", q, err)
		}
	}
}

// flakyRegistry answers "absent" until down is set, then fails.
type flakyRegistry struct{ down atomic.Bool }

func (f *flakyRegistry) err() error {
	if f.down.Load() {
		return errRegistryDown
	}
	return nil
}
func (f *flakyRegistry) ID(context.Context, uint8, string) (uint16, error) { return 0, errRegistryDown }
func (f *flakyRegistry) Lookup(context.Context, uint8, string) (uint16, bool, error) {
	return 0, false, f.err()
}
func (f *flakyRegistry) Name(context.Context, uint8, uint16) (string, bool, error) {
	return "", false, f.err()
}

// A property resolved per row while the query runs: when the registry
// fails then, the query fails, rather than reading the property as null
// on every row from there on.
func TestARegistryFailureWhileRowsArePulledFailsTheQuery(t *testing.T) {
	s, err := kv.Open(kv.Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Update(func(x *kv.Txn) error {
		for _, op := range catalog.EntryOps(1, []catalog.Entry{{NS: 1, ID: 1, Name: "Person"}}) {
			if err := x.Set(op.Key, op.Val); err != nil {
				return err
			}
		}
		for v := uint64(1); v <= 3; v++ {
			if err := x.CreateVertex(1, v, []uint16{1}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	reg := &flakyRegistry{}
	catalog.UseAllocator(s, reg)
	n, err := Attach(s, 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	res, err := n.Run(ctx, "MATCH (n:Person) RETURN n.nope", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Close()
	reg.down.Store(true)
	for res.Next() {
	}
	if !errors.Is(res.Err(), errRegistryDown) {
		t.Errorf("draining after the registry went down: err = %v, want the registry's error", res.Err())
	}
}

// A plan built while a name did not exist is not served once it does: the
// external-id seek is chosen only when the "id" property exists, and a
// plan cached without it would scan forever.
func TestACachedPlanIsReplannedOnceAMissingNameExists(t *testing.T) {
	s, err := kv.Open(kv.Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	n, err := Attach(s, 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := n.Catalog().EnsureLabel("Person"); err != nil {
		t.Fatal(err)
	}
	const q = "MATCH (n:Person) WHERE n.id = 5 RETURN n"
	lp, _, err := n.plan(q)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(plan.Explain(lp), "SeekByExtID") {
		t.Fatalf("seek planned before the id property exists:\n%s", plan.Explain(lp))
	}
	if _, err := n.Catalog().EnsureProp(catalog.ExternalIDProp); err != nil {
		t.Fatal(err)
	}
	lp, _, err = n.plan(q)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan.Explain(lp), "SeekByExtID") {
		t.Errorf("the cached plan from before the id property existed was served:\n%s", plan.Explain(lp))
	}
}

// Two planners of one query shape race; the loser must not serve the
// winner's plan if that plan was built on a name that has since appeared.
// The statistics callback runs between the cache check and the insert, so
// planning the same query inside it makes the outer call lose the race to
// a plan built before the id property existed.
func TestALostPlanningRaceDoesNotServeAStalePlan(t *testing.T) {
	s, err := kv.Open(kv.Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	n, err := Attach(s, 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := n.Catalog().EnsureLabel("Person"); err != nil {
		t.Fatal(err)
	}
	const q = "MATCH (n:Person) WHERE n.id = 5 RETURN n"
	raced := false
	lp, _, err := n.planWith(q, func() (plan.Stats, error) {
		if !raced {
			raced = true
			inner, _, err := n.plan(q)
			if err != nil {
				return nil, err
			}
			if strings.Contains(plan.Explain(inner), "SeekByExtID") {
				t.Fatalf("seek planned before the id property exists:\n%s", plan.Explain(inner))
			}
			if _, err := n.Catalog().EnsureProp(catalog.ExternalIDProp); err != nil {
				return nil, err
			}
		}
		return n.localStats()
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan.Explain(lp), "SeekByExtID") {
		t.Errorf("the losing planner served the winner's stale plan:\n%s", plan.Explain(lp))
	}
}
