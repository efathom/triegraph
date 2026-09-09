package server

import (
	"context"
	"strings"
	"testing"

	"triegraph/internal/catalog"
	"triegraph/internal/kv"
)

// The planner turns `WHERE v.id = k` into a dictionary lookup, which is
// only sound if every writer that stores the external-id property also
// records it. The LDBC loader and internal/ingest both do; this writer --
// the one behind Seed and CREATE -- did not, so a vertex created through
// it was invisible to a seeded query while a scan-and-filter still found
// it.
func TestSeedRecordsTheExternalIDInTheDictionary(t *testing.T) {
	n, err := Open(Options{InMemory: true, PID: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()

	if err := n.Seed(func(w Writer) error {
		_, err := w.Vertex("Person", map[string]any{
			catalog.ExternalIDProp: int64(7),
			"firstName":            "Ada",
		})
		return err
	}); err != nil {
		t.Fatal(err)
	}

	lid, err := n.Catalog().EnsureLabel("Person")
	if err != nil {
		t.Fatal(err)
	}
	var found bool
	if err := n.Store().ViewAt(0, func(x *kv.Txn) error {
		_, ok, err := x.LookupExtID(n.PID(), lid, 7)
		found = ok
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if !found {
		t.Error("a vertex created with an id property has no ext-id dictionary entry")
	}

	// The seeded query is what the entry is for.
	res, err := n.Run(context.Background(),
		"MATCH (p:Person) WHERE p.id = $id RETURN p.firstName", map[string]any{"id": int64(7)})
	if err != nil {
		t.Fatal(err)
	}
	defer res.Close()
	rows := 0
	for res.Next() {
		rows++
	}
	if err := res.Err(); err != nil {
		t.Fatal(err)
	}
	if rows != 1 {
		t.Errorf("seeking the created vertex returned %d rows, want 1", rows)
	}
}

// An external id that is not unique is not an id, and the dictionary can
// only hold one vid per (label, id). Silently overwriting it would make
// the seek return one of two matching vertices while a scan returns both
// -- the same query giving different answers depending on the plan. Refuse
// the write instead.
func TestSeedRefusesADuplicateExternalID(t *testing.T) {
	n, err := Open(Options{InMemory: true, PID: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()

	seed := func() error {
		return n.Seed(func(w Writer) error {
			_, err := w.Vertex("Person", map[string]any{catalog.ExternalIDProp: int64(7)})
			return err
		})
	}
	if err := seed(); err != nil {
		t.Fatal(err)
	}
	err = seed()
	if err == nil {
		t.Fatal("a second vertex with the same label and external id was accepted")
	}
	if !strings.Contains(err.Error(), "external id") {
		t.Errorf("error %q does not say what was wrong", err)
	}
}

// The same external id under a DIFFERENT label is a different entity:
// LDBC numbers Persons and Posts independently, and the dictionary is
// keyed on (label, id) precisely so they do not collide.
func TestTheSameExternalIDUnderAnotherLabelIsFine(t *testing.T) {
	n, err := Open(Options{InMemory: true, PID: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()

	if err := n.Seed(func(w Writer) error {
		if _, err := w.Vertex("Person", map[string]any{catalog.ExternalIDProp: int64(7)}); err != nil {
			return err
		}
		_, err := w.Vertex("Post", map[string]any{catalog.ExternalIDProp: int64(7)})
		return err
	}); err != nil {
		t.Fatalf("id 7 under two labels was refused: %v", err)
	}
}

// A vertex with no id property is ordinary and must not be forced to have
// one: most writes do not carry an external id at all.
func TestSeedWithoutAnExternalIDIsUnaffected(t *testing.T) {
	n, err := Open(Options{InMemory: true, PID: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n.Close() }()
	for i := 0; i < 2; i++ {
		if err := n.Seed(func(w Writer) error {
			_, err := w.Vertex("Person", map[string]any{"firstName": "Ada"})
			return err
		}); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
}
