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

	var (
		person, name uint16
		knows        uint16
	)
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
		if knows, err = cat.EnsureEdgeType("KNOWS"); err != nil {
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
			// And an edge from it to the anchor: the out-half on partition
			// 2, which a one-hop query from the new vertex expands, and the
			// in-half on partition 1 as a secondary.
			keys = append(keys, kv.AdjOutKey(2, vid, knows, anchor, 0))
			vals = append(vals, []byte{})
			in := kv.AdjInKey(1, anchor, knows, vid, 0)
			put := func(keys, vals [][]byte) []txn.Mutation {
				muts := make([]txn.Mutation, len(keys))
				for j := range keys {
					muts[j] = txn.Mutation{Key: keys[j], Value: vals[j], Kind: txn.KindPut}
				}
				return muts
			}

			// A coordinator that has prewritten and minted its commitTS,
			// and whose primary commit has not applied yet. A long TTL, so
			// the reader waits for it rather than rolling it back.
			start := ts()
			if err := r.DirectPrewrite(ctx, 2, put(keys, vals), nil, nil, nil, nil, stub, start, 60_000); err != nil {
				t.Fatalf("prewrite: %v", err)
			}
			if err := r.DirectPrewrite(ctx, 1, put([][]byte{in}, [][]byte{{}}), nil, nil, nil, nil, stub, start, 60_000); err != nil {
				t.Fatalf("prewrite secondary: %v", err)
			}
			commitTS := ts()

			// Each query reads partition 2 by a different path: an anchor
			// scan with metadata, a batched expansion (ExpandBatch when
			// remote) and a per-vertex one (routed cursor opens).
			type answer struct {
				rows [][]any
				err  error
			}
			queries := []struct {
				name    string
				q       string
				batched bool
			}{
				{"scan", "MATCH (n:Person) RETURN n, n.name", true},
				{"batched hop", "MATCH (a:Person)-[:KNOWS]->(b) RETURN a, b", true},
				{"routed hop", "MATCH (a:Person)-[:KNOWS]->(b) RETURN a, b", false},
			}
			done := make([]chan answer, len(queries))
			for qi, q := range queries {
				d, err := server.NewDistributed(c.Node(from.node), p.Client(),
					server.DistributedOptions{Batched: q.batched})
				if err != nil {
					t.Fatal(err)
				}
				done[qi] = make(chan answer, 1)
				go func() {
					res, err := d.Run(ctx, q.q, nil)
					if err != nil {
						done[qi] <- answer{err: err}
						return
					}
					defer res.Close()
					var rows [][]any
					for res.Next() {
						rows = append(rows, slices.Clone(res.Row()))
					}
					done[qi] <- answer{rows: rows, err: res.Err()}
				}()
			}

			time.Sleep(500 * time.Millisecond)
			for qi, q := range queries {
				select {
				case a := <-done[qi]:
					t.Fatalf("%s returned %v (err %v) while a commit below its read timestamp was in flight",
						q.name, a.rows, a.err)
				default:
				}
			}
			if err := r.DirectCommit(ctx, 2, keys, true, start, commitTS); err != nil {
				t.Fatalf("commit: %v", err)
			}
			if err := r.DirectCommit(ctx, 1, [][]byte{in}, false, start, commitTS); err != nil {
				t.Fatalf("commit secondary: %v", err)
			}

			for qi, q := range queries {
				var a answer
				select {
				case a = <-done[qi]:
				case <-time.After(30 * time.Second):
					t.Fatalf("%s did not return after the commit", q.name)
				}
				if a.err != nil {
					t.Fatalf("%s: %v", q.name, a.err)
				}
				if qi == 0 {
					got := map[uint64]string{}
					for _, row := range a.rows {
						s, _ := row[1].(string)
						got[toVID(t, row[0])] = s
					}
					if got[vid] != want || got[anchor] != "anchor" {
						t.Errorf("%s: rows %v: want vertex %d named %q and the anchor %d", q.name, a.rows, vid, want, anchor)
					}
					continue
				}
				found := false
				for _, row := range a.rows {
					if toVID(t, row[0]) == vid && toVID(t, row[1]) == anchor {
						found = true
					}
				}
				if !found {
					t.Errorf("%s: rows %v: want the edge %d -> %d", q.name, a.rows, vid, anchor)
				}
			}
		})
	}
}

// Vertex metadata is read at the timestamp asked for, so a query reading
// at readTS sees no property, label or vertex committed above it.
func TestVertexMetadataIsReadAtTheTimestampAskedFor(t *testing.T) {
	d := startDirectCluster(t)
	ctx := testCtx(t)
	n := d.c.Leader(1)
	vid := d.v1
	const label, prop = 3, 4
	write := func(val string) uint64 {
		t.Helper()
		if err := n.Write(ctx, 1, func(x *kv.Txn) error {
			if err := x.CreateVertex(1, vid, []uint16{label}); err != nil {
				return err
			}
			return x.Set(kv.VertexPropKey(1, vid, prop), []byte(val))
		}); err != nil {
			t.Fatal(err)
		}
		at := d.ts(t)
		if err := n.Settle(ctx, 1, at); err != nil {
			t.Fatal(err)
		}
		return at
	}
	before := d.ts(t)
	if err := n.Settle(ctx, 1, before); err != nil {
		t.Fatal(err)
	}
	first := write("one")
	write("two")

	if ok, err := n.VertexExists(before, 1, vid); err != nil || ok {
		t.Errorf("VertexExists before the create = %v (%v), want false", ok, err)
	}
	if ok, err := n.VertexHasLabel(before, 1, vid, label); err != nil || ok {
		t.Errorf("VertexHasLabel before the create = %v (%v), want false", ok, err)
	}
	if v, ok, err := n.VertexProp(first, 1, vid, prop); err != nil || !ok || string(v) != "one" {
		t.Errorf("VertexProp at the first write = %q %v (%v), want \"one\"", v, ok, err)
	}
	if v, ok, err := n.VertexProp(0, 1, vid, prop); err != nil || !ok || string(v) != "two" {
		t.Errorf("VertexProp at latest = %q %v (%v), want \"two\"", v, ok, err)
	}
}

// A query moves its node's discard timestamp forward. A split on the same
// node afterwards writes the moved rows at the versions they had, below
// it, and must leave the node running with the rows readable (Badger's
// conflict bookkeeping used to assert on that and end the process).
func TestASplitAfterAQueryKeepsTheNodeUp(t *testing.T) {
	d := startDirectCluster(t)
	ctx := testCtx(t)
	at := ShardBounds(0, 2).Lo + 1000
	if err := d.c.Leader(1).Write(ctx, 1, func(x *kv.Txn) error {
		return x.CreateVertex(1, at+5, []uint16{9})
	}); err != nil {
		t.Fatal(err)
	}
	cat, err := catalog.Open(d.c.Node(1).Store(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cat.EnsureLabel("Person"); err != nil {
		t.Fatal(err)
	}
	for _, n := range d.c.Nodes() {
		d.c.Query(t, d.p, n.ID(), true, "MATCH (n:Person) RETURN n")
		if n.Store().DiscardBelow() == 0 {
			t.Fatalf("node %d: the query set no discard timestamp; the test would prove nothing", n.ID())
		}
	}
	d.c.SplitPartition(t, 1, 3, at)
	// The child's group may start a moment after its range is recorded.
	Eventually(t, fmt.Sprintf("vertex %d readable in the split child", at+5), func() bool {
		ok, err := d.c.Node(1).VertexExists(0, 3, at+5)
		return err == nil && ok
	})
}
