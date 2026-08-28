package exec

import "container/list"

// DefaultMetaCacheSize bounds the per-query vertex-metadata cache.
//
// 65536 vertices is a few megabytes at LDBC's property widths and covers
// the working set of any pattern that revisits vertices — which is the case
// the cache exists for. A scan that touches millions of distinct vertices
// evicts continuously and still returns the right answer, just with a fetch
// per block.
const DefaultMetaCacheSize = 1 << 16

// VertexMeta is what one fetch learned about a vertex.
//
// Props holds only what was ASKED for. An absent entry means "not fetched",
// not "unset" — the difference matters, because the routed source has to
// know whether to go and look. An unset property comes back as an explicit
// Null entry.
type VertexMeta struct {
	// Exists reports that the owning partition holds this vertex's stub.
	// False means the vertex is not there, which is a routing answer, not
	// an attribute answer.
	Exists bool
	Props  map[uint16]Value
	Labels map[uint16]bool
}

// MetaCache is a bounded LRU of vertex metadata, scoped to one query.
//
// Eviction NEVER changes an answer: a miss is indistinguishable from a cold
// start and falls through to a fetch. That property is what makes the bound
// safe, and nothing may ever live only in here.
//
// Not goroutine-safe. One query's operator pipeline is single-consumer —
// Badger read transactions are not goroutine-safe either, which is what
// makes that true rather than merely convenient — and the fetcher that
// fills it does so from the pipeline's own goroutine.
type MetaCache struct {
	cap   int
	lru   *list.List
	index map[uint64]*list.Element
}

type metaEntry struct {
	vid  uint64
	meta VertexMeta
}

func NewMetaCache(capacity int) *MetaCache {
	if capacity <= 0 {
		// Not "unbounded": unbounded is exactly what this bound prevents.
		capacity = DefaultMetaCacheSize
	}
	return &MetaCache{cap: capacity, lru: list.New(), index: map[uint64]*list.Element{}}
}

func (c *MetaCache) Cap() int { return c.cap }
func (c *MetaCache) Len() int { return c.lru.Len() }

// Get returns a vertex's cached metadata and marks it recently used.
func (c *MetaCache) Get(vid uint64) (VertexMeta, bool) {
	el, ok := c.index[vid]
	if !ok {
		return VertexMeta{}, false
	}
	c.lru.MoveToFront(el)
	return el.Value.(*metaEntry).meta, true
}

// Put stores a vertex's metadata, replacing anything already there.
func (c *MetaCache) Put(vid uint64, m VertexMeta) {
	if el, ok := c.index[vid]; ok {
		el.Value.(*metaEntry).meta = m
		c.lru.MoveToFront(el)
		return
	}
	c.index[vid] = c.lru.PushFront(&metaEntry{vid: vid, meta: m})
	for c.lru.Len() > c.cap {
		back := c.lru.Back()
		c.lru.Remove(back)
		delete(c.index, back.Value.(*metaEntry).vid)
	}
}

// Merge folds a second fetch's attributes in without discarding the first's.
//
// A filter fetches `age`; the projection above it then asks for `name`. If
// the second fetch replaced the first, the filter's work would be thrown
// away and re-done on the next row that reached it.
func (c *MetaCache) Merge(vid uint64, m VertexMeta) {
	old, ok := c.Get(vid)
	if !ok {
		c.Put(vid, m)
		return
	}
	merged := VertexMeta{
		Exists: old.Exists || m.Exists,
		Props:  make(map[uint16]Value, len(old.Props)+len(m.Props)),
		Labels: make(map[uint16]bool, len(old.Labels)+len(m.Labels)),
	}
	for k, v := range old.Props {
		merged.Props[k] = v
	}
	for k, v := range m.Props {
		merged.Props[k] = v
	}
	for k, v := range old.Labels {
		merged.Labels[k] = v
	}
	for k, v := range m.Labels {
		merged.Labels[k] = v
	}
	c.Put(vid, merged)
}
