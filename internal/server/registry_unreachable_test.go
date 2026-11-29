package server

import (
	"context"
	"errors"
	"testing"
	"time"

	"triegraph/internal/catalog"
	"triegraph/internal/exec"
	"triegraph/internal/kv"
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
