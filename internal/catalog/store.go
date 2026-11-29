package catalog

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"sync"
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

	mu     sync.RWMutex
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
	return c.store.ViewAt(0, func(x *kv.Txn) error {
		return x.ScanPrefix(namePrefix(c.pid), func(k, v []byte) error {
			if len(k) != kv.HdrLen+5 {
				return fmt.Errorf("catalog: malformed name key (%d bytes)", len(k))
			}
			c.put(ns(k[kv.HdrLen+2]), binary.BigEndian.Uint16(k[kv.HdrLen+3:]), string(v))
			return nil
		})
	})
}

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
	c.mu.RUnlock()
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
	c.sh.learn(Entry{NS: uint8(n), ID: id, Name: name})
	return id, nil
}

func (c *KV) get(n ns, name string) (uint16, bool) {
	c.mu.RLock()
	id, ok := c.toID[n][name]
	c.mu.RUnlock()
	if ok {
		return id, true
	}
	// Ids are cluster-wide under an allocator, and rows on other
	// partitions use names this partition's store has never held: a
	// reader planning with this catalog (server.Distributed) must still
	// resolve them, or a query silently matches nothing.
	a := c.sh.allocator()
	if a == nil {
		return 0, false
	}
	ctx, cancel := context.WithTimeout(context.Background(), allocTimeout)
	id, ok, err := a.Lookup(ctx, uint8(n), name)
	cancel()
	if err != nil {
		log.Printf("catalog: partition %d: look up %q (ns %d): %v", c.pid, name, n, err)
		return 0, false
	}
	if !ok || id == 0 {
		return 0, false
	}
	c.mu.Lock()
	c.put(n, id, name)
	c.mu.Unlock()
	return id, true
}

func (c *KV) name(n ns, id uint16) string {
	c.mu.RLock()
	name, ok := c.toName[n][id]
	c.mu.RUnlock()
	if ok || id == 0 {
		return name
	}
	// As in get: a row from another partition may carry an id this store
	// never named, and every such id is registered.
	a := c.sh.allocator()
	if a == nil {
		return ""
	}
	ctx, cancel := context.WithTimeout(context.Background(), allocTimeout)
	name, ok, err := a.Name(ctx, uint8(n), id)
	cancel()
	if err != nil {
		log.Printf("catalog: partition %d: name id %d (ns %d): %v", c.pid, id, n, err)
		return ""
	}
	if !ok {
		return ""
	}
	c.mu.Lock()
	c.put(n, id, name)
	c.mu.Unlock()
	return name
}

func (c *KV) LabelID(s string) (uint16, bool)    { return c.get(nsLabel, s) }
func (c *KV) EdgeTypeID(s string) (uint16, bool) { return c.get(nsEType, s) }
func (c *KV) PropID(s string) (uint16, bool)     { return c.get(nsProp, s) }
func (c *KV) LabelName(id uint16) string         { return c.name(nsLabel, id) }
func (c *KV) EdgeTypeName(id uint16) string      { return c.name(nsEType, id) }
func (c *KV) PropName(id uint16) string          { return c.name(nsProp, id) }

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
}

type sharedKey struct{}

func sharedOf(s *kv.Store) *shared {
	v, _ := s.Memo(sharedKey{}, func() (any, error) {
		return &shared{have: map[Entry]struct{}{}, logged: map[uint32]int{}}, nil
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
