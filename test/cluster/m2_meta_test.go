package clustertest

import (
	"testing"
)

// GATE: adding a label constraint the data satisfies must not remove rows.
//
// This is the regression. Before this plan, `plan.Env.Labels` was bound to
// one partition, so `(b:Person)` was a point lookup in THAT partition's
// label index — and a vertex living elsewhere reported false. A false label
// check does not blank a column; it drops the row.
//
// Measured on this fixture before the fix: 72 rows without the label, 24
// with it. Every one of those 72 `b` vertices carries :Person.
func TestALabelConstraintOnARemoteVertexKeepsItsRows(t *testing.T) {
	c, p := expandCluster(t, 2)
	g := buildCrossGraph(24)
	g.seed(t, c)
	waitApplied(t, c)

	for _, batched := range []bool{false, true} {
		name := "routed"
		if batched {
			name = "batched"
		}
		t.Run(name, func(t *testing.T) {
			unlabelled := c.Query(t, p, 1, batched,
				"MATCH (a:Person)-[:KNOWS]->(b) RETURN a, b")
			labelled := c.Query(t, p, 1, batched,
				"MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a, b")

			if len(labelled) != len(unlabelled) {
				t.Fatalf("adding :Person to b changed the answer: %d rows without it, "+
					"%d with it. Every b in this fixture carries :Person, so a label "+
					"check is dropping rows for vertices outside the base partition",
					len(unlabelled), len(labelled))
			}
			diffMultisets(t, g.oneHop(), tally(t, labelled))
		})
	}
}

// GATE: a property of a vertex in another partition comes back, and comes
// back right.
func TestAPropertyOfARemoteVertexIsReadable(t *testing.T) {
	c, p := expandCluster(t, 2)
	g := buildCrossGraph(24)
	g.seed(t, c)
	waitApplied(t, c)

	for _, batched := range []bool{false, true} {
		name := "routed"
		if batched {
			name = "batched"
		}
		t.Run(name, func(t *testing.T) {
			rows := c.Query(t, p, 1, batched,
				"MATCH (a:Person)-[:KNOWS]->(b) RETURN b, b.name")
			if len(rows) == 0 {
				t.Fatal("no rows")
			}
			var remote, nulls int
			for _, r := range rows {
				vid := toVID(t, r[0])
				if vid >= expCut {
					remote++
				}
				got, ok := r[1].(string)
				if !ok {
					nulls++
					continue
				}
				if want := g.nameOf(vid); got != want {
					t.Errorf("b.name for vertex %d = %q, want %q", vid, got, want)
				}
			}
			if nulls > 0 {
				t.Errorf("%d of %d rows returned a null name; a property of a vertex "+
					"in another partition read as unset", nulls, len(rows))
			}
			// Sanity: if nothing crossed the boundary the gate proves
			// nothing about remote reads.
			if remote == 0 {
				t.Fatal("no row bound b to a vertex in the far partition")
			}
		})
	}
}

// GATE: a property predicate on a remote vertex filters, rather than
// dropping every row because the property read null.
func TestAPredicateOnARemotePropertyFilters(t *testing.T) {
	c, p := expandCluster(t, 2)
	g := buildCrossGraph(24)
	g.seed(t, c)
	waitApplied(t, c)

	all := c.Query(t, p, 1, true, "MATCH (a:Person)-[:KNOWS]->(b) RETURN a, b")
	// Every vertex has a name, so a predicate every name satisfies must
	// keep every row. `starts with 'v-'` is true for all of them.
	kept := c.Query(t, p, 1, true,
		"MATCH (a:Person)-[:KNOWS]->(b) WHERE b.name STARTS WITH 'v-' RETURN a, b")
	if len(kept) != len(all) {
		t.Fatalf("a predicate every vertex satisfies kept %d of %d rows; "+
			"a remote property is reading null", len(kept), len(all))
	}

	// And one nothing satisfies must keep none — otherwise the predicate is
	// not running at all, and the test above passes for the wrong reason.
	none := c.Query(t, p, 1, true,
		"MATCH (a:Person)-[:KNOWS]->(b) WHERE b.name STARTS WITH 'zzz' RETURN a, b")
	if len(none) != 0 {
		t.Errorf("a predicate nothing satisfies kept %d rows", len(none))
	}
}

// GATE: the batched and unbatched paths agree exactly.
//
// "Faster" is worth nothing if it is also different, and a prefetch operator
// that silently changed the row stream would be invisible to every gate
// above — they all check the batched path alone or the routed path alone.
func TestPrefetchDoesNotChangeTheAnswer(t *testing.T) {
	c, p := expandCluster(t, 2)
	g := buildCrossGraph(24)
	g.seed(t, c)
	waitApplied(t, c)

	const q = "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a, b"
	routed := normalise(t, c.Query(t, p, 1, false, q))
	batched := normalise(t, c.Query(t, p, 1, true, q))

	if len(routed) != len(batched) {
		t.Fatalf("routed produced %d rows, batched %d", len(routed), len(batched))
	}
	for i := range routed {
		if routed[i] != batched[i] {
			t.Fatalf("row %d: routed %v, batched %v", i, routed[i], batched[i])
		}
	}
	diffMultisets(t, g.oneHop(), tally(t, c.Query(t, p, 1, true, q)))
}

// GATE: the whole thing works through Bolt, which is the only interface a
// driver has.
func TestABoltClientReadsARemoteProperty(t *testing.T) {
	c, p := expandCluster(t, 2)
	g := buildCrossGraph(24)
	g.seed(t, c)
	waitApplied(t, c)

	conn := dialBolt(t, serveBolt(t, c, p, 1))
	defer conn.close()

	rows := conn.run(t, "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN b, b.name")
	if len(rows) == 0 {
		t.Fatal("no rows over Bolt")
	}
	for _, r := range rows {
		vid := toVID(t, r[0])
		got, ok := r[1].(string)
		if !ok {
			t.Fatalf("b.name for vertex %d came back %#v over Bolt, want a string", vid, r[1])
		}
		if want := g.nameOf(vid); got != want {
			t.Errorf("b.name for vertex %d = %q, want %q", vid, got, want)
		}
	}
	diffMultisets(t, g.oneHopTargets(), tallyOne(t, rows))
}
