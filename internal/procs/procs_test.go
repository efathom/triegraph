package procs

import (
	"slices"
	"testing"
)

// The three procedures the milestone ships, with the argument shape spec
// §9.4 fixes: a positional source where the algorithm has one, then a
// REQUIRED options map even when empty.
func TestSignatures(t *testing.T) {
	for _, c := range []struct {
		name       string
		positional int
		yields     []string
		algorithm  string
	}{
		{"triegraph.pagerank.global", 0, []string{"vid", "score"}, "triegraph.pagerank"},
		{"triegraph.wcc", 0, []string{"vid", "component"}, "triegraph.wcc"},
		{"triegraph.bfs", 1, []string{"vid", "distance"}, "triegraph.bfs"},
	} {
		sig, ok := Lookup(c.name)
		if !ok {
			t.Fatalf("%s is not registered", c.name)
		}
		if len(sig.Positional) != c.positional {
			t.Errorf("%s takes %d positional args, want %d", c.name, len(sig.Positional), c.positional)
		}
		if sig.Algorithm != c.algorithm || sig.Version != 1 {
			t.Errorf("%s maps to %s v%d, want %s v1", c.name, sig.Algorithm, sig.Version, c.algorithm)
		}
		var got []string
		for _, y := range sig.Yields {
			got = append(got, y.Name)
		}
		if !slices.Equal(got, c.yields) {
			t.Errorf("%s yields %v, want %v", c.name, got, c.yields)
		}
		// The value column is what a top-k pushdown ranks by, so it must be
		// the one that is NOT vid.
		if sig.ValueColumn().Name == "vid" {
			t.Errorf("%s: ValueColumn is vid; nothing can be ranked by identity", c.name)
		}
	}
}

// Every procedure takes maxSupersteps; pagerank also takes the two knobs its
// algorithm documents. An option the signature does not list is refused at
// plan time, so this table IS the accepted surface.
func TestOptions(t *testing.T) {
	for _, c := range []struct {
		name string
		opts []string
	}{
		{"triegraph.pagerank.global", []string{"damping", "tolerance", "maxSupersteps"}},
		{"triegraph.wcc", []string{"maxSupersteps"}},
		{"triegraph.bfs", []string{"maxSupersteps"}},
	} {
		sig, _ := Lookup(c.name)
		var got []string
		for _, o := range sig.Options {
			got = append(got, o.Name)
		}
		if !slices.Equal(got, c.opts) {
			t.Errorf("%s options = %v, want %v", c.name, got, c.opts)
		}
	}
}

// ppr.ssppr is deliberately absent. Single-node FORA reads a walk that leaves
// the partition as dangling and teleports it to the source, so on a
// partitioned graph it returns a confidently wrong answer — see Decision 1 of
// the design. This test exists so a future contributor who adds it has to
// delete an assertion that says why.
func TestSSPPRIsNotRegistered(t *testing.T) {
	if _, ok := Lookup("triegraph.ppr.ssppr"); ok {
		t.Fatal("triegraph.ppr.ssppr is registered; single-node FORA is wrong on a " +
			"partitioned graph (walks that cross the cut teleport to the source), " +
			"so exposing it returns clean-looking wrong scores")
	}
}

// An unknown name must be a miss, and All must enumerate what this build has:
// the likely cause of a miss is a typo, and "not found" is not diagnosable.
func TestLookupMissIsUsable(t *testing.T) {
	if _, ok := Lookup("triegraph.nosuch"); ok {
		t.Fatal("an unknown procedure resolved")
	}
	if got := len(All()); got != 3 {
		t.Fatalf("All() returned %d signatures, want 3", got)
	}
	// Ascending, so an error listing them reads the same way every time.
	all := All()
	for i := 1; i < len(all); i++ {
		if all[i-1].Name >= all[i].Name {
			t.Errorf("All() is not sorted: %q before %q", all[i-1].Name, all[i].Name)
		}
	}
}
