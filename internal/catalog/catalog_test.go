package catalog

import (
	"context"
	"fmt"
	"sync"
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
	open1, _ := openFresh(s, 1)
	other, _ := openFresh(s, 1)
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
	stale, _ := openFresh(s, 1)
	other, _ := openFresh(s, 1)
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
	check, _ := openFresh(s, 1)
	for i, n := range []string{"a", "b", "c"} {
		if check.PropName(carried[i]) != n {
			t.Errorf("id %d now names %q, want %q", carried[i], check.PropName(carried[i]), n)
		}
	}
}

// Every caller that opens a partition's catalog on a node gets the same
// handle, so concurrent allocations are serialised by one lock. Two handles
// would each hand out the next id and one name would overwrite the other.
func TestConcurrentOpensNeverShareAnIDBetweenTwoNames(t *testing.T) {
	s, err := kv.Open(kv.Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	const workers, per = 8, 25
	var (
		wg  sync.WaitGroup
		mu  sync.Mutex
		ids = map[uint16]string{}
	)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < per; i++ {
				c, err := Open(s, 1) // a fresh Open per call, as separate subsystems do
				if err != nil {
					t.Error(err)
					return
				}
				name := fmt.Sprintf("p-%d-%d", w, i)
				id, err := c.EnsureProp(name)
				if err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				if prev, dup := ids[id]; dup {
					t.Errorf("id %d handed to both %q and %q", id, prev, name)
				}
				ids[id] = name
				mu.Unlock()
			}
		}(w)
	}
	wg.Wait()
	check, _ := openFresh(s, 1)
	for id, name := range ids {
		if got := check.PropName(id); got != name {
			t.Errorf("id %d is stored as %q, want %q", id, got, name)
		}
	}
}

// The cache must mirror the store. When the store holds id N under a new
// name, the old name must stop resolving to N: otherwise EnsureProp(old)
// keeps writing rows under N, which now read as the new name.
func TestRefreshDropsANameWhoseIDWasRewritten(t *testing.T) {
	s, err := kv.Open(kv.Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	c, _ := openFresh(s, 1)
	n, err := c.EnsureProp("Y")
	if err != nil {
		t.Fatal(err)
	}
	// The store is rewritten behind the cache: id n now means X.
	if err := s.SetAuto(nameKey(1, nsProp, n), []byte("X")); err != nil {
		t.Fatal(err)
	}
	if err := c.Reload(); err != nil {
		t.Fatal(err)
	}
	if got := c.PropName(n); got != "X" {
		t.Fatalf("id %d resolves to %q, want X", n, got)
	}
	again, err := c.EnsureProp("Y")
	if err != nil {
		t.Fatal(err)
	}
	if again == n {
		t.Errorf("EnsureProp(Y) reused id %d, which the store now gives to X", n)
	}
	if got := c.PropName(n); got != "X" {
		t.Errorf("id %d now resolves to %q after the re-ensure, want X", n, got)
	}
}

// Reserve advances the allocator in memory so a node about to absorb
// another partition's ids cannot allocate one of them first.
func TestReservePushesTheAllocatorPastTheGivenIDs(t *testing.T) {
	c := open(t)
	c.Reserve([]Entry{{NS: uint8(nsProp), ID: 9, Name: "far"}, {NS: uint8(nsLabel), ID: 3, Name: "l"}})
	p, _ := c.EnsureProp("new")
	l, _ := c.EnsureLabel("newl")
	if p <= 9 || l <= 3 {
		t.Errorf("allocated prop %d, label %d: want above the reserved 9 and 3", p, l)
	}
	if c.PropName(9) != "" {
		t.Error("Reserve must not invent a name for the reserved id")
	}
}

// A store with no allocator -- a single-node server, no PD -- allocates
// dense ids itself and persists each name the moment it is ensured, as it
// always has. Nothing is queued for a replicated write to carry.
func TestSingleNodeStillAllocatesLocally(t *testing.T) {
	s, err := kv.Open(kv.Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	c, err := Open(s, 1)
	if err != nil {
		t.Fatal(err)
	}
	id, err := c.EnsureLabel("Person")
	if err != nil || id != 1 {
		t.Fatalf("first label = %d, %v; want 1", id, err)
	}
	es, err := Entries(s, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(es) != 1 || es[0] != (Entry{NS: uint8(nsLabel), ID: 1, Name: "Person"}) {
		t.Errorf("stored entries = %v, want Person at 1", es)
	}
	if ops, _ := Unlogged(s, 1); len(ops) != 0 {
		t.Errorf("a local store queued %d name rows for the log", len(ops))
	}
}

// fakeAlloc is a cluster-wide registry in miniature.
type fakeAlloc struct {
	mu   sync.Mutex
	ids  map[[2]string]uint16
	next uint16
}

func (f *fakeAlloc) key(n uint8, name string) [2]string { return [2]string{fmt.Sprint(n), name} }

func (f *fakeAlloc) ID(_ context.Context, n uint8, name string) (uint16, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.ids == nil {
		f.ids, f.next = map[[2]string]uint16{}, 100
	}
	if id, ok := f.ids[f.key(n, name)]; ok {
		return id, nil
	}
	f.next++
	f.ids[f.key(n, name)] = f.next
	return f.next, nil
}

func (f *fakeAlloc) Lookup(_ context.Context, n uint8, name string) (uint16, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	id, ok := f.ids[f.key(n, name)]
	return id, ok, nil
}

func (f *fakeAlloc) Name(_ context.Context, n uint8, id uint16) (string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for k, v := range f.ids {
		if v == id && k[0] == fmt.Sprint(n) {
			return k[1], true, nil
		}
	}
	return "", false, nil
}

// With an allocator, ensure takes the registry's id and writes nothing
// itself: the name row is handed to the next replicated write of EVERY
// partition (the rows that use it may go to any of them), until that
// partition's write commits.
func TestAnAllocatedNameReachesEachPartitionOnlyThroughItsWrites(t *testing.T) {
	s, err := kv.Open(kv.Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	UseAllocator(s, &fakeAlloc{})
	c1, err := Open(s, 1)
	if err != nil {
		t.Fatal(err)
	}
	id, err := c1.EnsureProp("emb")
	if err != nil || id != 101 {
		t.Fatalf("EnsureProp = %d, %v; want the registry's 101", id, err)
	}
	if es, _ := Entries(s, 1); len(es) != 0 {
		t.Errorf("ensure wrote %v to the store itself", es)
	}
	for _, pid := range []uint32{1, 2} {
		ops, logged := Unlogged(s, pid)
		if len(ops) != 1 || string(ops[0].Key) != string(nameKey(pid, nsProp, 101)) || string(ops[0].Val) != "emb" {
			t.Fatalf("partition %d: unlogged ops = %v, want emb's row", pid, ops)
		}
		logged()
		if ops, _ := Unlogged(s, pid); len(ops) != 0 {
			t.Errorf("partition %d: %d ops still unlogged after its write committed", pid, len(ops))
		}
	}
}

// A catalog resolves, through the allocator, a name or an id its own
// partition's store does not hold: rows on other partitions use it, and a
// reader planning with this catalog must still be able to name them.
func TestKVResolvesAnIDItDoesNotHoldThroughTheAllocator(t *testing.T) {
	s, err := kv.Open(kv.Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	a := &fakeAlloc{}
	UseAllocator(s, a)
	id, _ := a.ID(context.Background(), uint8(nsLabel), "Widget")
	c, err := Open(s, 1)
	if err != nil {
		t.Fatal(err)
	}
	if got := c.LabelName(id); got != "Widget" {
		t.Errorf("LabelName(%d) = %q, want Widget", id, got)
	}
	pid, _ := a.ID(context.Background(), uint8(nsProp), "colour")
	if got, ok := c.PropID("colour"); !ok || got != pid {
		t.Errorf("PropID(colour) = %d, %v; want %d", got, ok, pid)
	}
	if _, ok := c.PropID("nobody_registered_this"); ok {
		t.Error("an unregistered name resolved")
	}
}
