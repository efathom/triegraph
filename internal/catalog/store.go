package catalog

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"triegraph/internal/kv"
)

// KV is a Catalog persisted under the partition's TagStats keyspace and
// cached in memory. Entries are append-only: an id is never reused, so a
// key written under an old id keeps its meaning.
//
// Where ids come from depends on the store. With no Allocator installed (a
// single-node server, no PD) the handle allocates dense ids itself and
// persists each name with a local write, as it always has. With one (a
// cluster node linked to PD; see UseAllocator) ids are the cluster-wide
// registry's, the handle writes nothing itself, and a name reaches a
// partition only through that partition's replicated writes (Unlogged).
type KV struct {
	store *kv.Store
	pid   uint32
	sh    *shared

	// scans counts store scans, for tests of the miss path's cost.
	scans atomic.Int64

	mu sync.RWMutex
	// merged is the partition's name generation (see shared.gens) as of
	// the last store scan: a miss rescans only when names have landed
	// since. Guarded by mu.
	merged uint64
	toID   map[ns]map[string]uint16
	toName map[ns]map[uint16]string
	next   map[ns]uint16
}

// handleKey keys the shared catalog handle of one partition in a store.
type handleKey struct{ pid uint32 }

// Open returns the catalog for a partition: ONE handle per (store, pid),
// shared by every caller on the node. Names are allocated under the
// handle's lock, so two handles on one partition would each hand out the
// next id and overwrite each other's name -- every row keyed by that id
// would change meaning. Sharing the handle is what serialises allocation.
func Open(s *kv.Store, pid uint32) (*KV, error) {
	// Resolved before the handle's memo: Memo holds its lock while it
	// builds, and is not re-entrant.
	sh := sharedOf(s)
	v, err := s.Memo(handleKey{pid}, func() (any, error) { return openWith(s, sh, pid) })
	if err != nil {
		return nil, err
	}
	return v.(*KV), nil
}

// openFresh loads the catalog for a partition into a new handle. Only Open
// (once per store and partition) and tests that need an independent handle
// call it.
func openFresh(s *kv.Store, pid uint32) (*KV, error) { return openWith(s, sharedOf(s), pid) }

func openWith(s *kv.Store, sh *shared, pid uint32) (*KV, error) {
	c := &KV{
		store:  s,
		pid:    pid,
		sh:     sh,
		toID:   map[ns]map[string]uint16{},
		toName: map[ns]map[uint16]string{},
		next:   map[ns]uint16{},
	}
	for _, n := range []ns{nsLabel, nsEType, nsProp} {
		c.toID[n] = map[string]uint16{}
		c.toName[n] = map[uint16]string{}
		c.next[n] = 1 // id 0 is reserved as "unset"
	}
	if err := c.load(); err != nil {
		return nil, err
	}
	return c, nil
}

// nameKey is TagStats sub-key 3 | ns | id -> name.
func nameKey(pid uint32, n ns, id uint16) []byte {
	k := make([]byte, kv.HdrLen+2+1+2)
	kv.PutStatsHdr(k, pid, 3)
	k[kv.HdrLen+2] = byte(n)
	binary.BigEndian.PutUint16(k[kv.HdrLen+3:], id)
	return k
}

func namePrefix(pid uint32) []byte {
	k := make([]byte, kv.HdrLen+2)
	kv.PutStatsHdr(k, pid, 3)
	return k
}

func (c *KV) load() error { return c.mergeStore() }

// mergeStore folds every name entry the store holds into the cache and
// moves next past every stored id. Entries only the cache has (an id
// reserved by an ensure whose write is still in flight) are kept. The
// caller holds c.mu, or has the catalog to itself (Open).
func (c *KV) mergeStore() error {
	// The generation is read BEFORE the scan: a name landing during it
	// bumps past g, so the next miss scans again rather than trusting a
	// scan that may have missed it.
	g := c.sh.gen(c.pid)
	c.scans.Add(1)
	err := c.store.ViewAt(0, func(x *kv.Txn) error {
		return x.ScanPrefix(namePrefix(c.pid), func(k, v []byte) error {
			if len(k) != kv.HdrLen+5 {
				return fmt.Errorf("catalog: malformed name key (%d bytes)", len(k))
			}
			c.put(ns(k[kv.HdrLen+2]), binary.BigEndian.Uint16(k[kv.HdrLen+3:]), string(v))
			return nil
		})
	})
	if err == nil {
		c.merged = g
	}
	return err
}

// mergeIfStale is mergeStore for a miss: only when names have landed on
// the partition since the last scan. A repeated miss -- a group nobody
// creates, asked about every batch; a property a query reads per row --
// is then a generation compare, not a scan under the exclusive lock. The
// caller holds c.mu.
func (c *KV) mergeIfStale() error {
	if !c.stale() {
		return nil
	}
	return c.mergeStore()
}

// stale reports whether names have landed on the partition since the last
// scan. Misses check it under the READ lock and take the exclusive one only
// when it is true: a miss per row would otherwise serialise every reader of
// the partition behind a compare. The caller holds c.mu, either way.
func (c *KV) stale() bool { return c.merged != c.sh.gen(c.pid) }

// put caches id as name's id, and moves next past it. The caller holds
// c.mu, or has the catalog to itself.
func (c *KV) put(n ns, id uint16, name string) {
	// Mirror the source: an id now given a different name stops answering
	// to the old one, or EnsureProp(old) would keep writing rows under an
	// id that now reads as the new name.
	if old, ok := c.toName[n][id]; ok && old != name && c.toID[n][old] == id {
		delete(c.toID[n], old)
	}
	if prev, ok := c.toID[n][name]; ok && prev != id && c.toName[n][prev] == name {
		delete(c.toName[n], prev)
	}
	c.toID[n][name] = id
	c.toName[n][id] = name
	if id >= c.next[n] && id != 0xFFFF {
		c.next[n] = id + 1
	}
}

// Reload re-reads the names and next ids from the store. Names reach a
// partition's catalog without passing through this handle -- a split or a
// merge writes the ones the moved rows use -- so a handle opened before
// that must be told. The ensure path re-checks the store as well, but a
// lookup (PropName for a carried id) never reaches it.
func (c *KV) Reload() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.mergeStore()
}

var errIDSpaceExhausted = errors.New("catalog: 16-bit id space exhausted")

// ensure returns the id for a name, allocating and persisting one on first
// sight.
//
// The Badger write happens OUTSIDE the cache lock. Ingest calls this once
// per distinct name but from every worker, and holding the write lock
// across a disk write serializes the whole loader behind it. Reserving the
// id under the lock first keeps allocation single-threaded (which is what
// makes ids dense and stable) without making the write single-threaded too.
func (c *KV) ensure(n ns, name string) (uint16, error) {
	if a := c.sh.allocator(); a != nil {
		return c.ensureShared(a, n, name)
	}
	c.mu.RLock()
	id, ok := c.toID[n][name]
	c.mu.RUnlock()
	if ok {
		return id, nil
	}

	c.mu.Lock()
	if id, ok := c.toID[n][name]; ok { // lost the race
		c.mu.Unlock()
		return id, nil
	}
	// Re-check the store before allocating: a name or an id may have been
	// written behind this handle (carried by a split or merge), and
	// allocating from a stale next would overwrite it with SetAuto.
	if err := c.mergeStore(); err != nil {
		c.mu.Unlock()
		return 0, err
	}
	if id, ok := c.toID[n][name]; ok {
		c.mu.Unlock()
		return id, nil
	}
	id = c.next[n]
	if id == 0 {
		c.mu.Unlock()
		return 0, errIDSpaceExhausted
	}
	// Publish the mapping before releasing the lock so a concurrent caller
	// asking for the same name gets this id rather than allocating a second.
	c.next[n] = id + 1
	c.toID[n][name] = id
	c.toName[n][id] = name
	c.mu.Unlock()

	// SetAuto, not UpdateAuto: this runs from inside write closures (a
	// CREATE with a new label), and UpdateAuto's lock is not re-entrant.
	// Nothing here reads the store -- the id was decided under c.mu --
	// so a blind write is the right one anyway.
	if err := c.store.SetAuto(nameKey(c.pid, n, id), []byte(name)); err != nil {
		// Roll the in-memory mapping back; the id itself is burned, which
		// is fine — the space is append-only and ids are never reused.
		c.mu.Lock()
		delete(c.toID[n], name)
		delete(c.toName[n], id)
		c.mu.Unlock()
		return 0, err
	}
	Touch(c.store, c.pid) // another handle on the store must look again
	return id, nil
}

// allocTimeout bounds one registry round trip made on behalf of a caller
// that has no context to give (the Catalog and Mutable interfaces have
// none). Generous: PD may be electing a leader.
const allocTimeout = 30 * time.Second

// ensureShared is ensure with a cluster-wide allocator. The registry
// decides the id, so there is nothing to re-check against the store and
// nothing to write to it here: every id this returns is queued (learn) for
// the next replicated write of each partition, and that write -- the one
// carrying, or preceding, the rows that use the id -- is what puts the
// name on every replica. A local write would put it on this node only.
func (c *KV) ensureShared(a Allocator, n ns, name string) (uint16, error) {
	c.mu.RLock()
	id, ok := c.toID[n][name]
	stale := !ok && c.stale()
	c.mu.RUnlock()
	if stale {
		// The store first, as for a read: a name that came down the log
		// (or was registered through it before the node linked to PD) is
		// this partition's already, and needs no round trip.
		c.mu.Lock()
		err := c.mergeIfStale()
		id, ok = c.toID[n][name]
		c.mu.Unlock()
		if err != nil {
			return 0, err
		}
	}
	if !ok {
		ctx, cancel := context.WithTimeout(context.Background(), allocTimeout)
		got, err := a.ID(ctx, uint8(n), name)
		cancel()
		if err != nil {
			return 0, fmt.Errorf("catalog: allocate %q (ns %d): %w", name, n, err)
		}
		if got == 0 {
			return 0, fmt.Errorf("catalog: allocator gave %q (ns %d) id 0", name, n)
		}
		id = got
		c.mu.Lock()
		c.put(n, id, name)
		c.mu.Unlock()
	}
	// Also on a hit: the hit may have been loaded from THIS partition's
	// store, and the caller may be about to write rows using it to another.
	//
	// A hit is trusted, and put above overwrites whatever the cache held:
	// an entry a store allocated locally before it joined a cluster can
	// disagree with the registry. Reconciling those (register at the
	// existing id, refuse loudly on a clash) is startup's job (plan Task
	// C3), not this one's.
	c.sh.learn(Entry{NS: uint8(n), ID: id, Name: name})
	return id, nil
}

// readTimeout bounds a registry round trip on a read path. Far below
// allocTimeout: a read is a query or a feature request with a caller
// waiting, and a registry that cannot answer in this long is reported as
// an error the caller can retry, not waited on.
const readTimeout = 2 * time.Second

// getErr resolves a name: the handle's cache, then this partition's store,
// then the allocator.
//
// The store comes before the allocator because a name can reach the store
// behind this handle -- down the partition's log with the rows that use it,
// or carried by a split or merge -- and the store is what those rows came
// with; the registry may be answering from a moment-old "absent". The
// allocator is asked last because, with ids cluster-wide, rows on other
// partitions use names this store has never held, and a reader planning
// with this catalog (server.Distributed) must still resolve them.
//
// An error is the registry failing to answer, never a missing name: a
// caller that read it as "unknown" would answer a query with nothing, or
// build a feature group without its rows, as if that were the answer.
func (c *KV) getErr(n ns, name string) (uint16, bool, error) {
	c.mu.RLock()
	id, ok := c.toID[n][name]
	stale := !ok && c.stale()
	c.mu.RUnlock()
	if ok {
		return id, true, nil
	}
	if stale {
		c.mu.Lock()
		err := c.mergeIfStale()
		id, ok = c.toID[n][name]
		c.mu.Unlock()
		if err != nil {
			return 0, false, err
		}
		if ok {
			return id, true, nil
		}
	}
	a := c.sh.allocator()
	if a == nil {
		return 0, false, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), readTimeout)
	id, ok, err := a.Lookup(ctx, uint8(n), name)
	cancel()
	if err != nil {
		return 0, false, fmt.Errorf("catalog: partition %d: look up %q (ns %d): %w", c.pid, name, n, err)
	}
	if !ok || id == 0 {
		return 0, false, nil
	}
	c.mu.Lock()
	c.put(n, id, name)
	c.mu.Unlock()
	return id, true, nil
}

// nameErr is getErr for an id: cache, store, allocator, in that order and
// for the same reasons. An id a row carries was registered before the row
// was written, so under an allocator a miss everywhere means the id is
// garbage, not that it is new.
func (c *KV) nameErr(n ns, id uint16) (string, bool, error) {
	c.mu.RLock()
	name, ok := c.toName[n][id]
	stale := !ok && c.stale()
	c.mu.RUnlock()
	if ok {
		return name, true, nil
	}
	if id == 0 {
		return "", false, nil
	}
	if stale {
		c.mu.Lock()
		err := c.mergeIfStale()
		name, ok = c.toName[n][id]
		c.mu.Unlock()
		if err != nil {
			return "", false, err
		}
		if ok {
			return name, true, nil
		}
	}
	a := c.sh.allocator()
	if a == nil {
		return "", false, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), readTimeout)
	name, ok, err := a.Name(ctx, uint8(n), id)
	cancel()
	if err != nil {
		return "", false, fmt.Errorf("catalog: partition %d: name id %d (ns %d): %w", c.pid, id, n, err)
	}
	if !ok {
		return "", false, nil
	}
	c.mu.Lock()
	c.put(n, id, name)
	c.mu.Unlock()
	return name, true, nil
}

// get and name are the Catalog interface's error-free reads. A registry
// failure is logged and reads as a miss; read paths whose answer would be
// wrong rather than merely empty use the *Err methods or a Reader.
func (c *KV) get(n ns, name string) (uint16, bool) {
	id, ok, err := c.getErr(n, name)
	if err != nil {
		log.Print(err)
	}
	return id, ok
}

func (c *KV) name(n ns, id uint16) string {
	name, _, err := c.nameErr(n, id)
	if err != nil {
		log.Print(err)
	}
	return name
}

func (c *KV) LabelID(s string) (uint16, bool)    { return c.get(nsLabel, s) }
func (c *KV) EdgeTypeID(s string) (uint16, bool) { return c.get(nsEType, s) }
func (c *KV) PropID(s string) (uint16, bool)     { return c.get(nsProp, s) }
func (c *KV) LabelName(id uint16) string         { return c.name(nsLabel, id) }
func (c *KV) EdgeTypeName(id uint16) string      { return c.name(nsEType, id) }
func (c *KV) PropName(id uint16) string          { return c.name(nsProp, id) }

// The *Err reads report a registry that could not be reached; ok=false
// with a nil error is a name (or id) that does not exist.
func (c *KV) LabelIDErr(s string) (uint16, bool, error)    { return c.getErr(nsLabel, s) }
func (c *KV) EdgeTypeIDErr(s string) (uint16, bool, error) { return c.getErr(nsEType, s) }
func (c *KV) PropIDErr(s string) (uint16, bool, error)     { return c.getErr(nsProp, s) }
func (c *KV) LabelNameErr(id uint16) (string, error) {
	n, _, err := c.nameErr(nsLabel, id)
	return n, err
}
func (c *KV) EdgeTypeNameErr(id uint16) (string, error) {
	n, _, err := c.nameErr(nsEType, id)
	return n, err
}
func (c *KV) PropNameErr(id uint16) (string, error) {
	n, _, err := c.nameErr(nsProp, id)
	return n, err
}

// Reader is a Catalog over a KV for one piece of work -- planning a query
// -- that remembers the first registry failure, so the work can fail with
// it instead of proceeding on "unknown". The planner takes a Catalog,
// which has no error to return; the caller checks Err when it is done.
type Reader struct {
	c   *KV
	mu  sync.Mutex
	err error
	// misses is the set (Miss -> struct{}) of names looked up through r
	// that did not exist. A plan built on one of them is only right while
	// it stays missing; see Misses and KV.AnyResolves. A sync.Map because
	// execution repeats the same few misses once per row from many
	// goroutines: a repeat is a lock-free load, not a mutex and a scan.
	misses sync.Map
}

// Miss is a name a Reader looked up that did not exist.
type Miss struct {
	NS   uint8
	Name string
}

// Reader returns a fresh Reader over c.
func (c *KV) Reader() *Reader { return &Reader{c: c} }

func (r *Reader) note(err error) {
	if err == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err == nil {
		r.err = err
	}
}

func (r *Reader) noteID(n ns, name string, ok bool, err error) {
	r.note(err)
	if ok || err != nil {
		return
	}
	m := Miss{NS: uint8(n), Name: name}
	if _, seen := r.misses.Load(m); !seen {
		r.misses.Store(m, struct{}{})
	}
}

// Misses lists, in no particular order, the names looked up through r
// that did not exist.
func (r *Reader) Misses() []Miss {
	var out []Miss
	r.misses.Range(func(k, _ any) bool {
		out = append(out, k.(Miss))
		return true
	})
	return out
}

// AnyResolves reports whether any of misses now names something (or can
// no longer be checked, which a caller must treat the same way: whatever
// was built on the miss has to be rebuilt to find out). Each check is a
// cache and generation compare, or the registry's own negative cache.
func (c *KV) AnyResolves(misses []Miss) bool {
	for _, m := range misses {
		if _, ok, err := c.getErr(ns(m.NS), m.Name); ok || err != nil {
			return true
		}
	}
	return false
}

// Err is the first registry failure any read through r hit, or nil.
func (r *Reader) Err() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.err
}

func (r *Reader) LabelID(s string) (uint16, bool) {
	id, ok, err := r.c.LabelIDErr(s)
	r.noteID(nsLabel, s, ok, err)
	return id, ok
}

func (r *Reader) EdgeTypeID(s string) (uint16, bool) {
	id, ok, err := r.c.EdgeTypeIDErr(s)
	r.noteID(nsEType, s, ok, err)
	return id, ok
}

func (r *Reader) PropID(s string) (uint16, bool) {
	id, ok, err := r.c.PropIDErr(s)
	r.noteID(nsProp, s, ok, err)
	return id, ok
}

func (r *Reader) LabelName(id uint16) string {
	n, err := r.c.LabelNameErr(id)
	r.note(err)
	return n
}

func (r *Reader) EdgeTypeName(id uint16) string {
	n, err := r.c.EdgeTypeNameErr(id)
	r.note(err)
	return n
}

func (r *Reader) PropName(id uint16) string {
	n, err := r.c.PropNameErr(id)
	r.note(err)
	return n
}

var _ Catalog = (*Reader)(nil)

func (c *KV) EnsureLabel(s string) (uint16, error)    { return c.ensure(nsLabel, s) }
func (c *KV) EnsureEdgeType(s string) (uint16, error) { return c.ensure(nsEType, s) }
func (c *KV) EnsureProp(s string) (uint16, error)     { return c.ensure(nsProp, s) }

var (
	_ Catalog = (*KV)(nil)
	_ Mutable = (*KV)(nil)
)

// Refresh makes the shared handle for (s, pid) see names written to the
// store behind it, as a split or merge does.
func Refresh(s *kv.Store, pid uint32) error {
	Touch(s, pid)
	c, err := Open(s, pid)
	if err != nil {
		return err
	}
	return c.Reload()
}

// Entry is one catalog name: namespace, id and the name the id means.
type Entry struct {
	NS   uint8
	ID   uint16
	Name string
}

// Entries lists every name partition pid's catalog holds in the store. The
// proposer of a split or merge collects the names the moved rows need and
// puts them in the replicated command: an apply must decide from the log
// alone, and a store without an allocator writes its names node-locally,
// so replicas of one partition can differ there.
func Entries(s *kv.Store, pid uint32) ([]Entry, error) {
	var out []Entry
	err := s.ViewAt(0, func(x *kv.Txn) error {
		return x.ScanPrefix(namePrefix(pid), func(k, v []byte) error {
			if len(k) != kv.HdrLen+5 {
				return fmt.Errorf("catalog: malformed name key (%d bytes)", len(k))
			}
			out = append(out, Entry{NS: k[kv.HdrLen+2], ID: binary.BigEndian.Uint16(k[kv.HdrLen+3:]), Name: string(v)})
			return nil
		})
	})
	return out, err
}

// Conflicts lists, as text, each id that both partitions' catalogs hold
// under different names. Rows hold ids, not names, so absorbing rows
// across such an id would change what they mean; callers refuse instead.
func Conflicts(s *kv.Store, from, to uint32) ([]string, error) {
	src, err := Entries(s, from)
	if err != nil {
		return nil, err
	}
	dst, err := Entries(s, to)
	if err != nil {
		return nil, err
	}
	have := map[[2]uint16]string{}
	for _, e := range dst {
		have[[2]uint16{uint16(e.NS), e.ID}] = e.Name
	}
	var out []string
	for _, e := range src {
		if name, ok := have[[2]uint16{uint16(e.NS), e.ID}]; ok && name != e.Name {
			out = append(out, fmt.Sprintf("ns %d id %d: %q in partition %d, %q in partition %d",
				e.NS, e.ID, e.Name, from, name, to))
		}
	}
	return out, nil
}

// EntryOps are the writes that put entries in partition pid's catalog,
// unconditionally: what to write was decided by the proposer and is the
// same on every replica.
func EntryOps(pid uint32, entries []Entry) []kv.Op {
	ops := make([]kv.Op, 0, len(entries))
	for _, e := range entries {
		ops = append(ops, kv.Op{Key: nameKey(pid, ns(e.NS), e.ID), Val: []byte(e.Name)})
	}
	return ops
}

// Reserve moves the allocator past the given ids, in memory only: a node
// about to absorb another partition's rows must not hand out one of that
// partition's ids to a new name while the merge is in flight. Nothing is
// named by it; the names arrive with the merge.
func (c *KV) Reserve(entries []Entry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, e := range entries {
		n := ns(e.NS)
		if _, ok := c.next[n]; ok && e.ID >= c.next[n] && e.ID != 0xFFFF {
			c.next[n] = e.ID + 1
		}
	}
}

// Overwrites lists, as text, each of entries whose id partition pid's
// stored catalog names differently. For logging: a carried name replacing
// a different local one means the proposer's clash check missed it.
func Overwrites(s *kv.Store, pid uint32, entries []Entry) ([]string, error) {
	have, err := Entries(s, pid)
	if err != nil {
		return nil, err
	}
	cur := map[[2]uint16]string{}
	for _, e := range have {
		cur[[2]uint16{uint16(e.NS), e.ID}] = e.Name
	}
	var out []string
	for _, e := range entries {
		if old, ok := cur[[2]uint16{uint16(e.NS), e.ID}]; ok && old != e.Name {
			out = append(out, fmt.Sprintf("catalog id overwritten: pid %d ns %d id %d: %q -> %q",
				pid, e.NS, e.ID, old, e.Name))
		}
	}
	return out, nil
}

// Allocator decides catalog ids cluster-wide. Namespaces are numbered as
// catalog's own (label 1, edge type 2, property 3). An id it hands out for
// a name is that name's id on every partition, forever; that is what lets
// every partition's rows, and every reader's catalog, agree without
// copying maps around.
type Allocator interface {
	// ID returns name's id, registering it on first sight. Idempotent.
	ID(ctx context.Context, ns uint8, name string) (uint16, error)
	// Lookup returns name's id if it is registered, registering nothing:
	// a read must not allocate for a name nobody writes.
	Lookup(ctx context.Context, ns uint8, name string) (uint16, bool, error)
	// Name returns what id means, if anything.
	Name(ctx context.Context, ns uint8, id uint16) (string, bool, error)
}

// shared is the per-store state every partition's handle on that store
// sees: the allocator, and the names learned under it that some partition's
// log may not carry yet.
type shared struct {
	mu    sync.RWMutex
	alloc Allocator
	// learned is append-only: every entry an allocator-backed handle on
	// this store has handed out. Any partition may be written rows using
	// any of them, because the loader and the writer pick the id from one
	// partition's handle and the partition from the vertex.
	learned []Entry
	have    map[Entry]struct{}
	// logged[pid] is how much of learned partition pid's log is known to
	// carry: a prefix, because Unlogged hands out a suffix and the write
	// path serialises writes per partition.
	logged map[uint32]int
	// gens[pid] counts the times name rows have landed on partition pid
	// (NoteWrites, Touch). A handle that scanned at the current
	// generation has every name the store holds for pid.
	gens map[uint32]uint64
}

type sharedKey struct{}

func sharedOf(s *kv.Store) *shared {
	v, _ := s.Memo(sharedKey{}, func() (any, error) {
		return &shared{have: map[Entry]struct{}{}, logged: map[uint32]int{}, gens: map[uint32]uint64{}}, nil
	})
	return v.(*shared)
}

func (sh *shared) allocator() Allocator {
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	return sh.alloc
}

func (sh *shared) learn(e Entry) {
	sh.mu.RLock()
	_, ok := sh.have[e]
	sh.mu.RUnlock()
	if ok {
		return
	}
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if _, ok := sh.have[e]; !ok {
		sh.have[e] = struct{}{}
		sh.learned = append(sh.learned, e)
	}
}

// UseAllocator makes every catalog handle on s, open or opened later, take
// ids from a and stop writing names itself. A cluster node calls it when
// it links to PD.
func UseAllocator(s *kv.Store, a Allocator) {
	sh := sharedOf(s)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	sh.alloc = a
}

// Unlogged returns the name rows partition pid's next replicated write
// must carry, and a function to call once that write has committed. A
// write that fails, conflicts or is refused must not call it: its rows
// never landed, and the names go with the next one.
//
// It is every name learned on this store since pid's last committed write,
// not only the names the write's own rows use: the write path sees encoded
// keys, not names, and a name row is a few bytes written once per
// partition per process. The rows are blind Sets of a value every replica
// agrees on (ids are cluster-wide), so carrying one twice -- a follower
// that has not applied the last write, a restart -- is harmless.
//
// Nil, nil with no allocator (a local store's names are already
// persisted) or nothing new: the common case, every write after a
// partition's first, costs no allocation.
func Unlogged(s *kv.Store, pid uint32) ([]kv.Op, func()) {
	sh := sharedOf(s)
	sh.mu.RLock()
	from, to := sh.logged[pid], len(sh.learned)
	if sh.alloc == nil || from >= to {
		sh.mu.RUnlock()
		return nil, nil
	}
	ops := EntryOps(pid, sh.learned[from:to])
	sh.mu.RUnlock()
	return ops, func() {
		sh.mu.Lock()
		defer sh.mu.Unlock()
		if sh.logged[pid] < to {
			sh.logged[pid] = to
		}
	}
}

func (sh *shared) gen(pid uint32) uint64 {
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	return sh.gens[pid]
}

// Touch records that name rows may have landed on partition pid behind its
// handle, so the next miss there scans the store. Call it AFTER the rows
// are durable: a scan that starts before them and records the new
// generation would miss them for good.
func Touch(s *kv.Store, pid uint32) {
	sh := sharedOf(s)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	sh.gens[pid]++
}

// NoteWrites is Touch for each partition whose name rows ops wrote. The
// cluster's apply calls it after every batch lands -- carried names, split
// and merge names -- so a name that came down the log is found by the
// next lookup, while a lookup that keeps missing costs no scan.
func NoteWrites(s *kv.Store, ops []kv.Op) {
	var touched []uint32
	for _, op := range ops {
		if pid, ok := nameKeyPID(op.Key); ok && !slices.Contains(touched, pid) {
			touched = append(touched, pid)
		}
	}
	for _, pid := range touched {
		Touch(s, pid)
	}
}

// nameKeyPID reports the partition of a catalog name key.
func nameKeyPID(k []byte) (uint32, bool) {
	if len(k) != kv.HdrLen+5 || k[kv.PIDLen] != byte(kv.TagStats) ||
		binary.BigEndian.Uint16(k[kv.HdrLen:]) != 3 {
		return 0, false
	}
	return binary.BigEndian.Uint32(k[:kv.PIDLen]), true
}
