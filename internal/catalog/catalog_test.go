package catalog

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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
// changes the catalog behind an open one. A lookup that misses the cache
// reads the store, so the open one learns on its own; Reload still works.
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
	if got := open1.PropName(b); got != "b" {
		t.Fatalf("a miss on id %d read %q, want b from the store", b, got)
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

// countingAlloc never knows a name and counts how often it is asked.
type countingAlloc struct {
	fakeAlloc
	lookups, names atomic.Int64
}

func (c *countingAlloc) Lookup(context.Context, uint8, string) (uint16, bool, error) {
	c.lookups.Add(1)
	return 0, false, nil
}

func (c *countingAlloc) Name(context.Context, uint8, uint16) (string, bool, error) {
	c.names.Add(1)
	return "", false, nil
}

// A name that reached the store behind the handle -- down the log, with
// the rows using it -- is found there before the registry is asked: the
// registry may be answering from a moment-old "absent", and the store is
// what the rows came with.
func TestAMissIsLookedForInTheStoreBeforeTheAllocator(t *testing.T) {
	s, err := kv.Open(kv.Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	a := &countingAlloc{}
	UseAllocator(s, a)
	c, err := Open(s, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Update(func(x *kv.Txn) error {
		for _, op := range EntryOps(1, []Entry{{NS: uint8(nsProp), ID: 42, Name: "late"}, {NS: uint8(nsLabel), ID: 43, Name: "Late"}}) {
			if err := x.Set(op.Key, op.Val); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	Touch(s, 1) // what the write path does after landing name rows
	if id, ok := c.PropID("late"); !ok || id != 42 {
		t.Errorf("PropID(late) = %d, %v; want 42 from the store", id, ok)
	}
	if got := c.LabelName(43); got != "Late" {
		t.Errorf("LabelName(43) = %q, want Late from the store", got)
	}
	if a.lookups.Load() != 0 || a.names.Load() != 0 {
		t.Errorf("the allocator was asked (%d lookups, %d names) for names the store holds", a.lookups.Load(), a.names.Load())
	}
}

// failingAlloc cannot reach its registry. Blocking ones wait for the
// caller's deadline first.
type failingAlloc struct{ block bool }

var errUnreachable = errors.New("registry unreachable")

func (f failingAlloc) wait(ctx context.Context) error {
	if f.block {
		<-ctx.Done()
		return ctx.Err()
	}
	return errUnreachable
}
func (f failingAlloc) ID(ctx context.Context, _ uint8, _ string) (uint16, error) {
	return 0, f.wait(ctx)
}
func (f failingAlloc) Lookup(ctx context.Context, _ uint8, _ string) (uint16, bool, error) {
	return 0, false, f.wait(ctx)
}
func (f failingAlloc) Name(ctx context.Context, _ uint8, _ uint16) (string, bool, error) {
	return "", false, f.wait(ctx)
}

// A read that cannot reach the registry says so: "unknown" would be a
// confident wrong answer (an empty feature group, a query matching nothing).
// And it says so quickly, not after the allocation timeout.
func TestAReadThatCannotReachTheRegistryFailsFast(t *testing.T) {
	s, err := kv.Open(kv.Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	UseAllocator(s, failingAlloc{})
	c, err := Open(s, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.PropIDErr("x"); !errors.Is(err, errUnreachable) {
		t.Errorf("PropIDErr = %v, want the registry's error", err)
	}
	if _, err := c.PropNameErr(77); !errors.Is(err, errUnreachable) {
		t.Errorf("PropNameErr = %v, want the registry's error", err)
	}
	r := c.Reader()
	if _, ok := r.LabelID("Nope"); ok {
		t.Error("Reader resolved an unreachable label")
	}
	if !errors.Is(r.Err(), errUnreachable) {
		t.Errorf("Reader.Err = %v, want the registry's error", r.Err())
	}

	UseAllocator(s, failingAlloc{block: true})
	start := time.Now()
	if _, _, err := c.LabelIDErr("Slow"); err == nil {
		t.Error("a registry that never answers resolved")
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Errorf("a read waited %v on the registry, want a short read timeout", d)
	}
}

// A repeated miss must not rescan the partition's names each time: the
// scan is under the handle's exclusive lock, and misses come per row in a
// query and per batch per delta subscriber. Only a write that landed name
// rows (NoteWrites, Touch) makes the next miss look again -- and then it
// finds the name at once.
func TestRepeatedMissesScanTheStoreOnlyAfterNamesLand(t *testing.T) {
	s, err := kv.Open(kv.Options{InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	c, err := Open(s, 1)
	if err != nil {
		t.Fatal(err)
	}
	before := c.scans.Load()
	for range 100 {
		if _, ok := c.PropID("late"); ok {
			t.Fatal("late resolved before it existed")
		}
		if c.PropName(42) != "" {
			t.Fatal("42 named before it existed")
		}
	}
	if got := c.scans.Load() - before; got > 1 {
		t.Errorf("200 misses scanned the store %d times, want at most 1", got)
	}
	ops := EntryOps(1, []Entry{{NS: uint8(nsProp), ID: 42, Name: "late"}})
	if err := s.ApplyOps(ops); err != nil {
		t.Fatal(err)
	}
	NoteWrites(s, ops)
	if id, ok := c.PropID("late"); !ok || id != 42 {
		t.Errorf("PropID(late) = %d, %v after its row landed; want 42", id, ok)
	}
	// Another partition's names landing does not make partition 1 rescan.
	before = c.scans.Load()
	other := EntryOps(2, []Entry{{NS: uint8(nsProp), ID: 43, Name: "elsewhere"}})
	if err := s.ApplyOps(other); err != nil {
		t.Fatal(err)
	}
	NoteWrites(s, other)
	c.PropID("nope")
	if got := c.scans.Load() - before; got != 0 {
		t.Errorf("partition 2's names made partition 1 rescan %d times", got)
	}
}

// A miss whose generation is current needs no exclusive lock: misses come
// per row in a query, and taking the write lock for each one serialises
// every reader of the partition behind a compare. Holding the read lock
// here stands in for those readers; a miss that wanted the write lock
// would wait for it.
func TestACurrentMissTakesNoExclusiveLock(t *testing.T) {
	c := open(t)
	if _, ok := c.PropID("nope"); ok {
		t.Fatal("nope resolved")
	}
	c.mu.RLock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.PropID("nope")
		c.PropName(42)
		c.LabelID("still-nope")
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Error("a miss at the current generation waited for the exclusive lock")
	}
	c.mu.RUnlock()
	<-done
}

// The Reader's misses are a set: per-row lookups repeat the same names,
// and Misses lists each once.
func TestReaderRecordsEachMissOnce(t *testing.T) {
	c := open(t)
	r := c.Reader()
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				r.PropID("a")
				r.LabelID("a")
				r.PropID("b")
			}
		}()
	}
	wg.Wait()
	if got := r.Misses(); len(got) != 3 {
		t.Errorf("Misses = %v, want 3 distinct misses", got)
	}
}
