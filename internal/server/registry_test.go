package server

import (
	"context"
	"strings"
	"testing"

	"triegraph/internal/pie"
)

// A node that does not recognise an (algorithm, version) pair must REFUSE the
// run. Falling back to a version it does know is the whole failure the
// version exists to prevent: two nodes mid-rolling-upgrade running different
// implementations of one name produce a plausible, wrong answer with nothing
// to flag it.
func TestLookupRefusesAnUnknownVersion(t *testing.T) {
	if _, err := Lookup("triegraph.pagerank", 99); err == nil {
		t.Fatal("an unknown version resolved")
	} else if !strings.Contains(err.Error(), "version") {
		t.Errorf("err = %v, want it to say the VERSION is what is unknown — a node "+
			"that has the algorithm and not the version is a different problem "+
			"from one that has never heard of it", err)
	}
}

// An unknown NAME is a different failure and must say so, listing what this
// node does know: the likeliest cause is a typo or a coordinator built
// against a newer catalogue, and neither is diagnosable from "not found".
func TestLookupRefusesAnUnknownAlgorithmAndSaysWhatItKnows(t *testing.T) {
	_, err := Lookup("triegraph.nosuch", 1)
	if err == nil {
		t.Fatal("an unknown algorithm resolved")
	}
	if !strings.Contains(err.Error(), "triegraph.pagerank") {
		t.Errorf("err = %v, want it to list the algorithms this node knows", err)
	}
}

// The four built-ins resolve at their registered version.
func TestBuiltInAlgorithmsAreRegistered(t *testing.T) {
	for _, name := range []string{
		"triegraph.pagerank", "triegraph.wcc", "triegraph.bfs", "triegraph.maxid",
	} {
		if _, err := Lookup(name, 1); err != nil {
			t.Errorf("%s v1: %v", name, err)
		}
	}
}

// Params are decoded by the entry that will run them, and a malformed set is
// refused at build time rather than becoming a default. A run that silently
// used d=0.85 when the caller asked for 0.95 returns a different fixpoint and
// reports success.
func TestBuildRefusesMalformedParams(t *testing.T) {
	b, err := Lookup("triegraph.pagerank", 1)
	if err != nil {
		t.Fatal(err)
	}
	_, err = b(RunConfig{RunID: "r", Params: []byte("{not json"), Self: 1})
	if err == nil {
		t.Fatal("malformed params were accepted")
	}
}

// A BFS run needs its source vertex, and the params channel is how it
// crosses. Round-tripping it here is what proves the channel carries
// something rather than being decoration.
func TestBFSParamsRoundTrip(t *testing.T) {
	raw, err := EncodeParams(BFSParams{Source: 42})
	if err != nil {
		t.Fatal(err)
	}
	var got BFSParams
	if err := DecodeParams(raw, &got); err != nil {
		t.Fatal(err)
	}
	if got.Source != 42 {
		t.Errorf("Source = %d, want 42", got.Source)
	}
}

// Duplicate registration is a build-time mistake, and a silent last-wins
// would pick an implementation by import order.
func TestRegisterPanicsOnADuplicate(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("a duplicate registration was accepted")
		}
	}()
	Register("triegraph.maxid", 1, func(RunConfig) (Runner, error) { return nil, nil })
}

var _ = context.Background
var _ = pie.PartitionID(0)
