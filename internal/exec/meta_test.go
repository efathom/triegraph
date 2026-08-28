package exec

import "testing"

func TestMetaCacheRoundTrips(t *testing.T) {
	c := NewMetaCache(4)
	c.Put(7, VertexMeta{
		Exists: true,
		Props:  map[uint16]Value{1: Str("alice")},
		Labels: map[uint16]bool{3: true},
	})
	m, ok := c.Get(7)
	if !ok {
		t.Fatal("a vertex just put was not found")
	}
	if s, _ := m.Props[1].AsString(); s != "alice" {
		t.Errorf("property 1 = %v, want alice", m.Props[1])
	}
	if !m.Labels[3] {
		t.Error("label 3 was not remembered")
	}
}

// A NEGATIVE answer is a real answer. A vertex that exists and has no
// `name` will be asked for `name` again by the very next operator, and
// caching only hits turns the commonest case — a sparse property — into a
// fetch per row.
func TestMetaCacheRemembersAbsence(t *testing.T) {
	c := NewMetaCache(4)
	c.Put(7, VertexMeta{Exists: true, Props: map[uint16]Value{}, Labels: map[uint16]bool{9: false}})
	m, ok := c.Get(7)
	if !ok {
		t.Fatal("a vertex with no attributes was not cached")
	}
	if _, present := m.Props[1]; present {
		t.Error("a property that was never fetched appeared")
	}
	if m.Labels[9] {
		t.Error("a label known absent came back present")
	}
}

// Eviction is bounded and NEVER changes an answer: a miss is
// indistinguishable from a cold start, so the caller refetches.
func TestMetaCacheEvictsOldestFirst(t *testing.T) {
	c := NewMetaCache(2)
	c.Put(1, VertexMeta{Exists: true})
	c.Put(2, VertexMeta{Exists: true})
	c.Put(3, VertexMeta{Exists: true}) // evicts 1

	if _, ok := c.Get(1); ok {
		t.Error("cache grew past its capacity")
	}
	if _, ok := c.Get(3); !ok {
		t.Error("the newest entry was evicted")
	}
	if c.Len() > 2 {
		t.Errorf("cache holds %d entries, capacity 2", c.Len())
	}
}

// Reading an entry keeps it: a query that touches one hub vertex on every
// row must not evict it in favour of the leaves.
func TestMetaCacheGetRefreshes(t *testing.T) {
	c := NewMetaCache(2)
	c.Put(1, VertexMeta{Exists: true})
	c.Put(2, VertexMeta{Exists: true})
	if _, ok := c.Get(1); !ok {
		t.Fatal("1 should still be present")
	}
	c.Put(3, VertexMeta{Exists: true}) // 2 is now the oldest, not 1
	if _, ok := c.Get(1); !ok {
		t.Error("a recently read entry was evicted before an untouched one")
	}
}

// Merging fills in attributes a later fetch learned without discarding what
// an earlier one found. A filter fetches `age`; the projection above then
// asks for `name` — the second fetch must not blank the first.
func TestMetaCacheMergesASecondFetch(t *testing.T) {
	c := NewMetaCache(4)
	c.Put(7, VertexMeta{Exists: true,
		Props:  map[uint16]Value{1: Int(30)},
		Labels: map[uint16]bool{3: true}})
	c.Merge(7, VertexMeta{Exists: true,
		Props:  map[uint16]Value{2: Str("alice")},
		Labels: map[uint16]bool{4: false}})

	m, _ := c.Get(7)
	if _, ok := m.Props[1]; !ok {
		t.Error("the first fetch's property was lost")
	}
	if _, ok := m.Props[2]; !ok {
		t.Error("the second fetch's property was not added")
	}
	if !m.Labels[3] {
		t.Error("the first fetch's label was lost")
	}
}

// A capacity of zero or less is a bug, not a request for an unbounded
// cache: unbounded is exactly what the capacity exists to prevent.
func TestMetaCacheRejectsANonPositiveCapacity(t *testing.T) {
	c := NewMetaCache(0)
	if c.Cap() != DefaultMetaCacheSize {
		t.Errorf("capacity 0 gave %d, want the default %d", c.Cap(), DefaultMetaCacheSize)
	}
}
