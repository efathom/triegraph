package cluster

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"triegraph/internal/catalog"
	"triegraph/internal/kv"
	"triegraph/internal/pd"
	"triegraph/internal/testkit"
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
	// Every miss is waiting on the first fetch before it is let go. One
	// that reached fetch only after the first returned starts another, and
	// after the second, a third: a fixed sleep here let a slow runner do
	// that.
	testkit.WaitFor(t, 10*time.Second, func() bool { return parkedIn("(*pdNames).fetch") == 20 },
		"20 misses waiting on the first fetch")
	close(f.gate)
	wg.Wait()
	if got := f.fetches.Load(); got > 2 {
		t.Errorf("21 concurrent misses made %d fetches, want at most 2", got)
	}
}

// parkedIn counts the goroutines blocked in a select or a channel receive
// directly in the function whose name ends with fn.
func parkedIn(fn string) int {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	k := 0
	for _, g := range strings.Split(string(buf), "\n\n") {
		lines := strings.SplitN(g, "\n", 3)
		if len(lines) < 2 {
			continue
		}
		head, top := lines[0], lines[1]
		if (strings.Contains(head, "[select") || strings.Contains(head, "[chan receive")) &&
			strings.Contains(top, fn+"(") {
			k++
		}
	}
	return k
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
			c.ManagedStore = StoreMode(true)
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

// Before the PD link, a read that cannot find a name locally cannot know
// it is absent -- PD may hold it -- so it fails, retryably, rather than
// answering "unknown".
func TestAnUnlinkedNodeFailsReadsItCannotAnswerLocally(t *testing.T) {
	n := newNode(t, func(c *Config) { c.PD = map[uint64]string{1: "127.0.0.1:1"} })
	cat, err := catalog.Open(n.Store(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := cat.PropIDErr("x"); !errors.Is(err, ErrNotLinked) {
		t.Errorf("PropIDErr before the link = %v, want ErrNotLinked", err)
	}
	if _, err := cat.PropNameErr(5); !errors.Is(err, ErrNotLinked) {
		t.Errorf("PropNameErr before the link = %v, want ErrNotLinked", err)
	}
}

// An id a row carries but nobody named must not cost a registry fetch
// every time it is asked about: PD's "no such id" is believed briefly,
// for that id, until the registry grows.
func TestANameMissForAnIDIsBelievedBriefly(t *testing.T) {
	ctx := context.Background()
	f := &fakeRegistry{}
	p := &pdNames{c: f}
	for range 5 {
		if _, ok, err := p.Name(ctx, 3, 99); ok || err != nil {
			t.Fatalf("Name(99) = %v, %v before anyone registered it", ok, err)
		}
	}
	if got := f.fetches.Load(); got != 1 {
		t.Errorf("5 misses on id 99 made %d fetches, want 1", got)
	}
	// Another id's miss still asks.
	f.add(3, "seven", 7)
	if name, ok, _ := p.Name(ctx, 3, 7); !ok || name != "seven" {
		t.Fatalf("Name(7) = %q, %v; want seven from PD", name, ok)
	}
	// The registry grew since 99's miss, so 99 is asked about again.
	f.add(3, "late", 99)
	if _, _, err := p.Lookup(ctx, 3, "fetch-something"); err != nil {
		t.Fatal(err)
	}
	if name, ok, _ := p.Name(ctx, 3, 99); !ok || name != "late" {
		t.Errorf("Name(99) = %q, %v after a newer registry; want late", name, ok)
	}
}

// Local allocation is for a store that is genuinely one node: one voter,
// no peers, one partition, no PD. Anything else -- several voters, a
// learner, several partitions, PD configured -- would let two nodes or
// two partitions hand one id to two names.
func TestOnlyAGenuinelySingleNodeStoreAllocatesLocally(t *testing.T) {
	lone := func() Config {
		return Config{NodeID: 1, Peers: map[uint64]string{1: "a"},
			Partitions: map[uint32]Partition{1: {Voters: []uint64{1}}}}
	}
	if needsPDNames(lone()) {
		t.Error("a lone node may allocate locally")
	}
	managed := lone()
	managed.ManagedStore = StoreMode(true)
	if needsPDNames(managed) {
		t.Error("a lone managed node may allocate locally")
	}
	for what, tweak := range map[string]func(*Config){
		"three voters": func(c *Config) {
			c.Peers = map[uint64]string{1: "a", 2: "b", 3: "c"}
			c.Partitions[1] = Partition{Voters: []uint64{1, 2, 3}}
		},
		"a learner": func(c *Config) {
			c.Peers = map[uint64]string{1: "a", 2: "b"}
			c.Partitions[1] = Partition{Voters: []uint64{1}, Learners: []uint64{2}}
		},
		"two partitions": func(c *Config) { c.Partitions[2] = Partition{Voters: []uint64{1}} },
		"a peer":         func(c *Config) { c.Peers = map[uint64]string{1: "a", 2: "b"} },
		"PD configured":  func(c *Config) { c.PD = map[uint64]string{1: "p"} },
	} {
		c := lone()
		tweak(&c)
		if !needsPDNames(c) {
			t.Errorf("%s: allowed to allocate locally", what)
		}
	}
}

// A name that came down the log after a miss is found on the next lookup:
// the apply that landed it tells the catalog its names changed.
func TestANameAppliedThroughTheLogIsFoundAfterAMiss(t *testing.T) {
	n := singleNode(t)
	cat, err := catalog.Open(n.Store(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := cat.PropID("late"); ok {
		t.Fatal("late resolved before it existed")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := n.Write(ctx, 1, func(x *kv.Txn) error {
		for _, op := range catalog.EntryOps(1, []catalog.Entry{{NS: 3, ID: 42, Name: "late"}}) {
			if err := x.Set(op.Key, op.Val); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if id, ok := cat.PropID("late"); !ok || id != 42 {
		t.Errorf("PropID(late) = %d, %v after its row was applied; want 42", id, ok)
	}
}

// okRegistry registers anything at the id asked for.
type okRegistry struct{}

func (r *okRegistry) RegisterName(_ context.Context, _ uint8, _ string, want uint16) (uint16, error) {
	return want, nil
}
func (r *okRegistry) Names(context.Context) ([]pd.Name, error) { return nil, nil }
func (r *okRegistry) CachedName(uint8, uint16) (string, bool)  { return "", false }
func (r *okRegistry) CachedID(uint8, string) (uint16, bool)    { return 0, false }

// Names that keep landing under the registration are not a reason to
// end the link (that would take the node out of Raft over a transient):
// after a bounded number of passes registration says so loudly, backs
// off, and tries again -- and links once the store settles.
func TestRegistrationRetriesWhenNamesKeepLanding(t *testing.T) {
	calls := 0
	scan := func() (map[uint32][]catalog.Entry, error) {
		calls++
		n := min(calls, maxLinkPasses+3) // grows past the cap, then settles
		return map[uint32][]catalog.Entry{1: {{NS: 1, ID: uint16(n), Name: fmt.Sprint("n", n)}}}, nil
	}
	var logged []string
	logf := func(format string, args ...any) { logged = append(logged, fmt.Sprintf(format, args...)) }
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := registerUntilStable(ctx, &okRegistry{}, scan, nil, logf); err != nil {
		t.Fatalf("err = %v, want the link to succeed once names settle", err)
	}
	found := false
	for _, l := range logged {
		if strings.Contains(l, ErrNamesKeepLanding.Error()) {
			found = true
		}
	}
	if !found {
		t.Errorf("no log line said names kept landing; logged %q", logged)
	}
}

// A stable store registers in two scans: one to register, one to see
// nothing landed meanwhile.
func TestRegistrationEndsOnAStableScan(t *testing.T) {
	calls := 0
	scan := func() (map[uint32][]catalog.Entry, error) {
		calls++
		return map[uint32][]catalog.Entry{1: {{NS: 1, ID: 1, Name: "Person"}}}, nil
	}
	if err := registerUntilStable(context.Background(), &okRegistry{}, scan, nil, func(string, ...any) {}); err != nil {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Errorf("scanned %d times, want 2", calls)
	}
}
