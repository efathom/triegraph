package cluster

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"triegraph/internal/catalog"
	"triegraph/internal/pd"
)

// fakeRegistry is PD's name registry with a client-side cache, as pd.Client
// presents it: Names refreshes the cache, the Cached* calls read it.
type fakeRegistry struct {
	mu      sync.Mutex
	reg     []pd.Name
	cache   map[[2]string]uint16
	fetches atomic.Int64
	active  atomic.Int64
	gate    chan struct{} // when set, Names blocks until it is closed
}

func (f *fakeRegistry) add(ns uint8, name string, id uint16) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reg = append(f.reg, pd.Name{NS: ns, Name: name, ID: id})
}

func (f *fakeRegistry) RegisterName(_ context.Context, ns uint8, name string, _ uint16) (uint16, error) {
	panic("not used")
}

func (f *fakeRegistry) Names(ctx context.Context) ([]pd.Name, error) {
	f.fetches.Add(1)
	f.active.Add(1)
	defer f.active.Add(-1)
	if f.gate != nil {
		select {
		case <-f.gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.cache == nil {
		f.cache = map[[2]string]uint16{}
	}
	for _, n := range f.reg {
		f.cache[[2]string{string(rune(n.NS)), n.Name}] = n.ID
	}
	return append([]pd.Name(nil), f.reg...), nil
}

func (f *fakeRegistry) CachedID(ns uint8, name string) (uint16, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	id, ok := f.cache[[2]string{string(rune(ns)), name}]
	return id, ok
}

func (f *fakeRegistry) CachedName(ns uint8, id uint16) (string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for k, v := range f.cache {
		if v == id && k[0] == string(rune(ns)) {
			return k[1], true
		}
	}
	return "", false
}

// A miss on one name must not be answered by a fetch made for another: only
// PD saying THAT name is absent, a moment ago, can stand in for asking.
func TestALookupMissAsksPDUnlessPDJustSaidThatNameIsAbsent(t *testing.T) {
	ctx := context.Background()
	f := &fakeRegistry{}
	p := &pdNames{c: f}
	if _, ok, err := p.Lookup(ctx, 3, "a"); ok || err != nil {
		t.Fatalf("a = %v, %v before anyone registered it", ok, err)
	}
	if got := f.fetches.Load(); got != 1 {
		t.Fatalf("%d fetches after the first miss, want 1", got)
	}
	// Registered elsewhere just after; a different name's miss must ask.
	f.add(3, "b", 7)
	id, ok, err := p.Lookup(ctx, 3, "b")
	if err != nil || !ok || id != 7 {
		t.Fatalf("b = %d, %v, %v within the window of a's miss; want 7 from PD", id, ok, err)
	}
	// The same name again, inside the window, with the registry no newer
	// than when PD said it was absent: answered from the negative entry.
	before := f.fetches.Load()
	if _, ok, _ := p.Lookup(ctx, 3, "zzz"); ok {
		t.Fatal("zzz resolved")
	}
	if _, ok, _ := p.Lookup(ctx, 3, "zzz"); ok {
		t.Fatal("zzz resolved")
	}
	if got := f.fetches.Load() - before; got != 1 {
		t.Errorf("two misses on zzz made %d fetches, want 1", got)
	}
	// A fetch that returns a newer registry drops the negative entry.
	f.add(3, "zzz", 9)
	if _, ok, _ := p.Lookup(ctx, 3, "other"); ok {
		t.Fatal("other resolved")
	}
	if id, ok, _ := p.Lookup(ctx, 3, "zzz"); !ok || id != 9 {
		t.Errorf("zzz = %d, %v after a newer registry was fetched; want 9", id, ok)
	}
}

// Concurrent misses share fetches instead of each going to PD.
func TestConcurrentLookupMissesShareFetches(t *testing.T) {
	f := &fakeRegistry{gate: make(chan struct{})}
	p := &pdNames{c: f}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	look := func(name string) {
		defer wg.Done()
		if _, _, err := p.Lookup(ctx, 3, name); err != nil {
			t.Error(err)
		}
	}
	wg.Add(1)
	go look("first")
	for f.active.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go look(string(rune('a' + i)))
	}
	time.Sleep(50 * time.Millisecond)
	close(f.gate)
	wg.Wait()
	if got := f.fetches.Load(); got > 2 {
		t.Errorf("21 concurrent misses made %d fetches, want at most 2", got)
	}
}

// A member of a cluster that has (or will have) PD must never allocate an
// id itself, not even before it links: a local id would mean something
// else on every other partition. Until StartPDLink, a new name is refused.
func TestAClusterMemberRefusesNewNamesBeforeLinkingToPD(t *testing.T) {
	for _, c := range []struct {
		what  string
		tweak func(*Config)
	}{
		{"PD configured", func(c *Config) { c.PD = map[uint64]string{1: "127.0.0.1:1"} }},
		{"managed, two partitions", func(c *Config) {
			c.ManagedStore = true
			c.Partitions[2] = Partition{Voters: []uint64{1}}
		}},
	} {
		n := newNode(t, c.tweak)
		cat, err := catalog.Open(n.Store(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := cat.EnsureProp("emb"); err == nil {
			t.Errorf("%s: a new name was allocated locally before the PD link", c.what)
		}
		if es, _ := catalog.Entries(n.Store(), 1); len(es) != 0 {
			t.Errorf("%s: names written locally: %v", c.what, es)
		}
	}
	// A lone node, no PD, unmanaged or managed single-partition, keeps
	// allocating locally: there is no other partition to disagree with.
	n := newNode(t, nil)
	cat, err := catalog.Open(n.Store(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if id, err := cat.EnsureProp("emb"); err != nil || id != 1 {
		t.Errorf("a lone node: EnsureProp = %d, %v; want 1", id, err)
	}
}
