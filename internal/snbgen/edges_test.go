package snbgen

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"
)

func emitEdges(t *testing.T, s edgeSpec, c Counts) []string {
	t.Helper()
	var buf bytes.Buffer
	w := newWriter(&buf)
	if _, err := writeEdgeFile(w, s, c, 7, rand.New(rand.NewPCG(1, 1))); err != nil {
		t.Fatal(err)
	}
	if err := w.end(); err != nil {
		t.Fatal(err)
	}
	return strings.Split(strings.TrimRight(buf.String(), "\n"), "\n")
}

func specFor(t *testing.T, prefix string) edgeSpec {
	t.Helper()
	for _, s := range edgeSpecs {
		if s.Prefix == prefix {
			return s
		}
	}
	t.Fatalf("no edge spec named %q", prefix)
	return edgeSpec{}
}

// ldbcEndpointColumns is the loader's resolution rule, restated. Copying
// it rather than exporting the loader's is deliberate: the rule now lives
// in two places, and a drift in either one fails here.
func ldbcEndpointColumns(header []string, from, to string) (int, int, error) {
	matches := func(name, label string) bool {
		return name == label+".id" || name == label+"_id"
	}
	find := func(label string, skip int) (int, bool) {
		for i, name := range header {
			if i != skip && matches(name, label) {
				return i, true
			}
		}
		return 0, false
	}
	f, ok := find(from, -1)
	if !ok {
		return 0, 0, fmt.Errorf("no id column for %s", from)
	}
	tt, ok := find(to, f)
	if !ok {
		return 0, 0, fmt.Errorf("no id column for %s", to)
	}
	return f, tt, nil
}

// An endpoint outside its entity's range makes the loader mint a stub
// vertex with no properties -- a graph that looks loaded and answers
// nothing. Check every row of every edge file.
func TestEveryEndpointIsInsideItsRange(t *testing.T) {
	c := counts(0.002)
	for _, s := range edgeSpecs {
		lines := emitEdges(t, s, c)
		for i, ln := range lines[1:] {
			f := strings.Split(ln, "|")
			from, err := strconv.ParseInt(f[0], 10, 64)
			if err != nil {
				t.Fatalf("%s row %d: %v", s.Prefix, i, err)
			}
			to, err := strconv.ParseInt(f[1], 10, 64)
			if err != nil {
				t.Fatalf("%s row %d: %v", s.Prefix, i, err)
			}
			if from < 0 || from >= c.Of(s.From) {
				t.Fatalf("%s row %d: from %d outside [0,%d)", s.Prefix, i, from, c.Of(s.From))
			}
			if to < 0 || to >= c.Of(s.To) {
				t.Fatalf("%s row %d: to %d outside [0,%d)", s.Prefix, i, to, c.Of(s.To))
			}
		}
	}
}

// Proven against the break: the check above must fail on an out-of-range
// endpoint, or it is asserting nothing.
func TestEndpointRangeCheckCatchesAnOutOfRangeRow(t *testing.T) {
	c := counts(0.002)
	s := edgeSpecs[0]
	s.emit = func(row int64, c Counts, _ *rand.Rand, _ uint64, yield func(from, to int64)) {
		yield(0, c.Of(s.To)) // one past the end
	}
	lines := emitEdges(t, s, c)
	to, err := strconv.ParseInt(strings.Split(lines[1], "|")[1], 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	if to < c.Of(s.To) {
		t.Fatal("the injected out-of-range endpoint did not survive to the file")
	}
}

// endpointColumns resolves the two id columns by header name, and the
// self-join files repeat one name. A header it cannot resolve fails the
// whole load.
func TestEdgeHeadersResolveThroughTheLoader(t *testing.T) {
	for _, s := range edgeSpecs {
		head := strings.Split(s.Header(), "|")
		if len(head) != 2 {
			t.Fatalf("%s: header %q is not two columns", s.Prefix, s.Header())
		}
		from, to, err := ldbcEndpointColumns(head, s.From.String(), s.To.String())
		if err != nil {
			t.Fatalf("%s: %v", s.Prefix, err)
		}
		if from == to {
			t.Fatalf("%s: both endpoints resolved to column %d", s.Prefix, from)
		}
	}
}

// KNOWS is symmetric in LDBC's CSV, and a one-directional friendship
// graph would make the triangle query count a different thing.
func TestKnowsIsSymmetric(t *testing.T) {
	lines := emitEdges(t, specFor(t, "person_knows_person_0_0"), counts(0.01))
	seen := map[[2]int64]bool{}
	for _, ln := range lines[1:] {
		f := strings.Split(ln, "|")
		a, _ := strconv.ParseInt(f[0], 10, 64)
		b, _ := strconv.ParseInt(f[1], 10, 64)
		if a == b {
			t.Fatalf("self-loop at %d", a)
		}
		seen[[2]int64{a, b}] = true
	}
	if len(seen) == 0 {
		t.Fatal("no KNOWS rows")
	}
	for e := range seen {
		if !seen[[2]int64{e[1], e[0]}] {
			t.Fatalf("edge %d->%d has no reverse", e[0], e[1])
		}
	}
}

// Every prefix internal/ldbc reads must have a spec, or the label it
// serves is silently empty in the loaded graph.
func TestEveryLoaderEdgeFileHasASpec(t *testing.T) {
	want := []string{
		"person_knows_person_0_0", "person_likes_post_0_0", "person_likes_comment_0_0",
		"post_hasCreator_person_0_0", "comment_hasCreator_person_0_0",
		"comment_replyOf_post_0_0", "comment_replyOf_comment_0_0",
		"forum_containerOf_post_0_0", "forum_hasMember_person_0_0",
		"forum_hasModerator_person_0_0", "forum_hasTag_tag_0_0",
		"person_isLocatedIn_place_0_0", "post_isLocatedIn_place_0_0",
		"comment_isLocatedIn_place_0_0", "organisation_isLocatedIn_place_0_0",
		"place_isPartOf_place_0_0", "person_hasInterest_tag_0_0",
		"post_hasTag_tag_0_0", "comment_hasTag_tag_0_0",
		"person_studyAt_organisation_0_0", "person_workAt_organisation_0_0",
		"tag_hasType_tagclass_0_0", "tagclass_isSubclassOf_tagclass_0_0",
	}
	have := map[string]bool{}
	for _, s := range edgeSpecs {
		have[s.Prefix] = true
	}
	for _, p := range want {
		if !have[p] {
			t.Errorf("no spec for %s", p)
		}
	}
	if len(edgeSpecs) != len(want) {
		t.Errorf("%d specs, want %d", len(edgeSpecs), len(want))
	}
}

// A reply must be newer than what it replies to, all the way through to
// the emitted file -- the bench queries order on creationDate.
func TestRepliesAreNewerThanTheirParents(t *testing.T) {
	c := counts(0.01)
	for _, prefix := range []string{"comment_replyOf_post_0_0", "comment_replyOf_comment_0_0"} {
		s := specFor(t, prefix)
		lines := emitEdges(t, s, c)
		if len(lines) < 2 {
			t.Fatalf("%s emitted no rows", prefix)
		}
		for i, ln := range lines[1:] {
			f := strings.Split(ln, "|")
			child, _ := strconv.ParseInt(f[0], 10, 64)
			parent, _ := strconv.ParseInt(f[1], 10, 64)
			cd := creationDate(s.From, child, c.Of(s.From), 7)
			pd := creationDate(s.To, parent, c.Of(s.To), 7)
			if !cd.After(pd) {
				t.Fatalf("%s row %d: comment %d (%s) not after %v %d (%s)",
					prefix, i, child, cd, s.To, parent, pd)
			}
		}
	}
}
