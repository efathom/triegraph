package clustertest

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"triegraph/internal/catalog"
	"triegraph/internal/cluster"
	"triegraph/internal/exec"
	"triegraph/internal/kv"
	"triegraph/internal/server"
	"triegraph/internal/txn"
)

// M5-1 read gate: a query settles every partition it reads at its read
// timestamp, so a direct transaction whose commit is in flight below that
// timestamp is waited for, never half-seen.
//
// Partition 1 is on every node and partition 2 on node 2 alone, so the
// same query exercises both paths: from node 2 it reads partition 2
// locally, from node 1 through the expansion RPCs, settled on node 2.

// readGateCluster starts the placement above with a matching directory.
func readGateCluster(t *testing.T) (*Cluster, *PDCluster) {
	t.Helper()
	const parts = 2
	p := StartPD(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	req := bootstrapFor(parts)
	for _, pm := range req.Partitions {
		if pm.Id == 2 {
			pm.Voters = []uint64{2}
		}
	}
	if _, err := p.Client().Bootstrap(ctx, req); err != nil {
		t.Fatal(err)
	}
	c := Start(t, 3, parts, WithManagedStore(), WithPD(p),
		WithPlacement(map[uint32][]uint64{1: {1, 2, 3}, 2: {2}}))
	if c.Node(1).Hosts(2) || !c.Node(2).Hosts(2) {
		t.Fatalf("placement: node 1 hosts partition 2 = %v, node 2 = %v; want only node 2",
			c.Node(1).Hosts(2), c.Node(2).Hosts(2))
	}
	return c, p
}

func TestAQueryWaitsForACommitInFlightBelowItsReadTS(t *testing.T) {
	c, p := readGateCluster(t)
	ctx := testCtx(t)
	ts := func() uint64 {
		t.Helper()
		v, err := p.Client().Timestamp(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}

	var person, name uint16
	for _, n := range c.Nodes() {
		cat, err := catalog.Open(n.Store(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if person, err = cat.EnsureLabel("Person"); err != nil {
			t.Fatal(err)
		}
		if name, err = cat.EnsureProp("name"); err != nil {
			t.Fatal(err)
		}
	}
	// One committed Person in partition 1, so a query that came back
	// early would still return a row and fail on the missing one.
	anchor := ShardBounds(0, 2).Lo + 1
	if err := c.Leader(1).Write(ctx, 1, func(x *kv.Txn) error {
		if err := x.CreateVertex(1, anchor, []uint16{person}); err != nil {
			return err
		}
		return x.Set(kv.VertexPropKey(1, anchor, name), exec.EncodeValue(exec.Str("anchor")))
	}); err != nil {
		t.Fatal(err)
	}

	r := &cluster.TxnRouter{Node: c.Node(2), PD: p.Client()}
	for i, from := range []struct {
		name string
		node uint64
	}{{"local", 2}, {"remote", 1}} {
		t.Run(from.name, func(t *testing.T) {
			vid := ShardBounds(1, 2).Lo + 10 + uint64(i)
			want := fmt.Sprintf("in-flight-%d", i)
			stub := kv.VertexStubKey(2, vid)
			keys := [][]byte{stub, kv.LabelIndexKey(2, person, vid), kv.VertexPropKey(2, vid, name)}
			vals := [][]byte{{}, {}, exec.EncodeValue(exec.Str(want))}
			muts := make([]txn.Mutation, len(keys))
			for j := range keys {
				muts[j] = txn.Mutation{Key: keys[j], Value: vals[j], Kind: txn.KindPut}
			}

			// A coordinator that has prewritten and minted its commitTS,
			// and whose primary commit has not applied yet. A long TTL, so
			// the reader waits for it rather than rolling it back.
			start := ts()
			if err := r.DirectPrewrite(ctx, 2, muts, nil, nil, stub, start, 60_000); err != nil {
				t.Fatalf("prewrite: %v", err)
			}
			commitTS := ts()

			d, err := server.NewDistributed(c.Node(from.node), p.Client(),
				server.DistributedOptions{Batched: true})
			if err != nil {
				t.Fatal(err)
			}
			type answer struct {
				rows [][]any
				err  error
			}
			done := make(chan answer, 1)
			go func() {
				res, err := d.Run(ctx, "MATCH (n:Person) RETURN n, n.name", nil)
				if err != nil {
					done <- answer{err: err}
					return
				}
				defer res.Close()
				var rows [][]any
				for res.Next() {
					rows = append(rows, slices.Clone(res.Row()))
				}
				done <- answer{rows: rows, err: res.Err()}
			}()

			select {
			case a := <-done:
				t.Fatalf("the query returned %v (err %v) while a commit below its read timestamp was in flight", a.rows, a.err)
			case <-time.After(500 * time.Millisecond):
			}
			if err := r.DirectCommit(ctx, 2, keys, true, start, commitTS); err != nil {
				t.Fatalf("commit: %v", err)
			}

			var a answer
			select {
			case a = <-done:
			case <-time.After(30 * time.Second):
				t.Fatal("the query did not return after the commit")
			}
			if a.err != nil {
				t.Fatalf("query: %v", a.err)
			}
			got := map[uint64]string{}
			for _, row := range a.rows {
				s, _ := row[1].(string)
				got[toVID(t, row[0])] = s
			}
			if got[vid] != want || got[anchor] != "anchor" {
				t.Errorf("rows %v: want vertex %d named %q and the anchor %d", a.rows, vid, want, anchor)
			}
		})
	}
}
