package catalog

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sync"

	"triegraph/internal/kv"
)

// KV is a Catalog persisted under the partition's TagStats keyspace and
// cached in memory. Entries are append-only: an id is never reused, so a
// key written under an old id keeps its meaning.
type KV struct {
	store *kv.Store
	pid   uint32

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
	v, err := s.Memo(handleKey{pid}, func() (any, error) { return openFresh(s, pid) })
	if err != nil {
		return nil, err
	}
	return v.(*KV), nil
}

// openFresh loads the catalog for a partition into a new handle. Only Open
// (once per store and partition) and tests that need an independent handle
// call it.
func openFresh(s *kv.Store, pid uint32) (*KV, error) {
	c := &KV{
		store:  s,
		pid:    pid,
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
			n := ns(k[kv.HdrLen+2])
			id := binary.BigEndian.Uint16(k[kv.HdrLen+3:])
			name := string(v)
			// Mirror the store: an id the store gives a different name
			// stops answering to the old one, or EnsureProp(old) would keep
			// writing rows under an id that now reads as the new name.
			if old, ok := c.toName[n][id]; ok && old != name && c.toID[n][old] == id {
				delete(c.toID[n], old)
			}
			if prev, ok := c.toID[n][name]; ok && prev != id && c.toName[n][prev] == name {
				delete(c.toName[n], prev)
			}
			c.toID[n][name] = id
			c.toName[n][id] = name
			if id >= c.next[n] {
				c.next[n] = id + 1
			}
			return nil
		})
	})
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

func (c *KV) get(n ns, name string) (uint16, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	id, ok := c.toID[n][name]
	return id, ok
}

func (c *KV) name(n ns, id uint16) string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.toName[n][id]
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
// puts them in the replicated command: catalogs are written node-locally,
// so replicas of one partition can differ, and an apply that read its own
// would diverge from its peers.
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
