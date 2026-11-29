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

// Open loads the catalog for a partition into memory.
func Open(s *kv.Store, pid uint32) (*KV, error) {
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

// CarryOps returns the writes that give partition `to` every name entry
// partition `from` has and `to` lacks, keyed under `to`.
//
// A catalog is per partition, but the ids it hands out are baked into the
// rows: a property key holds the property's id, not its name. A partition
// created from another's rows (a split) or widened with another's rows (a
// merge) must therefore carry the names those ids mean, or it holds rows it
// cannot read -- a vector property would build no feature group and its
// rows would vanish without an error. Entries `to` already has are left
// alone, so replaying the batch is harmless.
//
// An id that `to` already uses for a DIFFERENT name cannot be carried (the
// rows would have to be rewritten); it is returned in conflicts rather than
// dropped, so the caller decides.
func CarryOps(s *kv.Store, from, to uint32) (ops []kv.Op, conflicts []string, err error) {
	have := map[[3]byte]string{}
	scan := func(pid uint32, f func(k, v []byte)) error {
		return s.ViewAt(0, func(x *kv.Txn) error {
			return x.ScanPrefix(namePrefix(pid), func(k, v []byte) error {
				f(append([]byte(nil), k...), append([]byte(nil), v...))
				return nil
			})
		})
	}
	key := func(k []byte) [3]byte { return [3]byte{k[kv.HdrLen+2], k[kv.HdrLen+3], k[kv.HdrLen+4]} }
	if err := scan(to, func(k, v []byte) { have[key(k)] = string(v) }); err != nil {
		return nil, nil, err
	}
	err = scan(from, func(k, v []byte) {
		if len(k) != kv.HdrLen+5 {
			return
		}
		if name, ok := have[key(k)]; ok {
			if name != string(v) {
				conflicts = append(conflicts, fmt.Sprintf("ns %d id %d: %q here, %q there",
					k[kv.HdrLen+2], binary.BigEndian.Uint16(k[kv.HdrLen+3:]), name, v))
			}
			return
		}
		ops = append(ops, kv.Op{Key: kv.RewritePID(k, to), Val: v})
	})
	return ops, conflicts, err
}
