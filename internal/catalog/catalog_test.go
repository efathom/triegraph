package catalog

import (
	"testing"

	"triegraph/internal/kv"
)

func open(t *testing.T) *KV {
	t.Helper()
	s, err := kv.Open(kv.Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	c, err := Open(s, 1)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestEnsureIsStableAndMonotonic(t *testing.T) {
	c := open(t)
	person, err := c.EnsureLabel("Person")
	if err != nil {
		t.Fatal(err)
	}
	again, err := c.EnsureLabel("Person")
	if err != nil {
		t.Fatal(err)
	}
	if person != again {
		t.Errorf("EnsureLabel not stable: %d then %d", person, again)
	}
	post, err := c.EnsureLabel("Post")
	if err != nil {
		t.Fatal(err)
	}
	if post == person {
		t.Error("distinct labels share an id")
	}
	if got, ok := c.LabelID("Person"); !ok || got != person {
		t.Errorf("LabelID = %d, %v", got, ok)
	}
	if c.LabelName(person) != "Person" {
		t.Errorf("LabelName = %q", c.LabelName(person))
	}
}

func TestUnknownNameIsNotAnError(t *testing.T) {
	c := open(t)
	if _, ok := c.LabelID("NoSuchLabel"); ok {
		t.Error("unknown label resolved")
	}
}

// The three namespaces are independent: a label and an edge type may share
// a name without sharing an id space.
func TestNamespacesAreIndependent(t *testing.T) {
	c := open(t)
	l, err := c.EnsureLabel("KNOWS")
	if err != nil {
		t.Fatal(err)
	}
	e, err := c.EnsureEdgeType("KNOWS")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := c.EdgeTypeID("KNOWS"); !ok {
		t.Fatal("edge type not registered")
	}
	if c.LabelName(l) != "KNOWS" || c.EdgeTypeName(e) != "KNOWS" {
		t.Error("names did not round-trip in their own namespace")
	}
}

// A reopened catalog sees what a previous one registered.
func TestCatalogSurvivesReopen(t *testing.T) {
	s, err := kv.Open(kv.Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	c1, err := Open(s, 1)
	if err != nil {
		t.Fatal(err)
	}
	id, err := c1.EnsureLabel("Person")
	if err != nil {
		t.Fatal(err)
	}
	c2, err := Open(s, 1)
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := c2.LabelID("Person"); !ok || got != id {
		t.Errorf("after reopen LabelID = %d, %v; want %d", got, ok, id)
	}
}

// Another handle on the same store (a split or merge writing carried names)
// changes the catalog behind an open one. Reload is how the open one learns.
func TestReloadSeesNamesWrittenBehindItsBack(t *testing.T) {
	s, err := kv.Open(kv.Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	open1, _ := Open(s, 1)
	other, _ := Open(s, 1)
	if _, err := other.EnsureProp("a"); err != nil {
		t.Fatal(err)
	}
	b, _ := other.EnsureProp("b")
	if open1.PropName(b) != "" {
		t.Fatal("test premise: the open catalog should not know b yet")
	}
	if err := open1.Reload(); err != nil {
		t.Fatal(err)
	}
	if open1.PropName(b) != "b" {
		t.Errorf("after Reload id %d is %q, want b", b, open1.PropName(b))
	}
}

// Even a catalog nobody reloaded must not hand out an id the store already
// uses: SetAuto would overwrite the other name and every row keyed by that
// id would silently change meaning.
func TestEnsureNeverReusesAnIDTheStoreHolds(t *testing.T) {
	s, err := kv.Open(kv.Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	stale, _ := Open(s, 1)
	other, _ := Open(s, 1)
	var carried []uint16
	for _, n := range []string{"a", "b", "c"} {
		id, err := other.EnsureProp(n)
		if err != nil {
			t.Fatal(err)
		}
		carried = append(carried, id)
	}
	got, err := stale.EnsureProp("fresh")
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range carried {
		if got == id {
			t.Fatalf("EnsureProp reused id %d held by the store", id)
		}
	}
	// A name the store already has resolves to its stored id.
	if id, _ := stale.EnsureProp("b"); id != carried[1] {
		t.Errorf("EnsureProp(b) = %d, want the stored %d", id, carried[1])
	}
	check, _ := Open(s, 1)
	for i, n := range []string{"a", "b", "c"} {
		if check.PropName(carried[i]) != n {
			t.Errorf("id %d now names %q, want %q", carried[i], check.PropName(carried[i]), n)
		}
	}
}
