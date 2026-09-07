package index

import (
	"fmt"
	"math/rand/v2"
	"sort"
	"sync/atomic"

	"triegraph/internal/arena"
)

// WalkTableConfig is what a build needs beyond the snapshot itself.
type WalkTableConfig struct {
	// Etype is the edge type the walks follow. A walk table covers ONE edge
	// type, matching the Ring run it samples from; a query over several types
	// finds no table and walks live, which is the miss path and is correct.
	Etype uint16
	// Alpha is the per-step termination probability. It must match the alpha
	// the reader uses: a table sampled at a different alpha answers a
	// different question and nothing downstream can tell.
	Alpha float64
	// WalksPerVertex is how many endpoints are pre-sampled per start vertex.
	WalksPerVertex int
	// Epoch is the compaction this table was sampled at. Nothing in this
	// milestone compares it; it is recorded per entry so a later drift
	// accountant has something to compare against without a format change.
	Epoch uint64
}

// WalkTable is a pre-sampled random-walk index: for each start vertex, the
// endpoints of WalksPerVertex alpha-terminated walks taken over one snapshot.
// It exists so a query-time walk step usually resolves locally instead of
// crossing the network.
//
// Arena-resident and never persisted, exactly like the Ring it is built from.
// That is what the miss path buys: an absent table and a stale one are
// indistinguishable to a caller, and both resolve to a live walk, so there is
// nothing a durable format would protect. kv.TagWalkTable is reserved for a
// later milestone that does need one.
//
// It owns its arena and follows the Ring's pin discipline: every view it hands
// out takes its own pin and releases it on Release, so a table swapped out
// from under a running walk stays mapped until that walk's last view is done.
type WalkTable struct {
	a       *arena.Arena
	entries map[uint64]walkEntry
	base    uint32
	etype   uint16
	alpha   float64
	epoch   uint64
	closed  atomic.Bool
}

type walkEntry struct {
	off, len uint32
	// epoch is per entry, not per table, so a future incremental refresh can
	// re-sample one vertex without inventing a place to record when it did.
	epoch uint64
}

// BuildWalkTable samples cfg.WalksPerVertex walks from every vertex that has
// an out-run for cfg.Etype in r, and writes the endpoints into a fresh arena
// the returned table owns.
//
// A vertex with no out-run gets no entry. That is deliberate: it is a miss,
// and a miss sends the caller to a live walk, whereas an entry full of
// teleports would be an answer — a confident, wrong one.
//
// rng must be seeded by the caller (the project rule: randomness is always
// seeded), so a build is reproducible from its seed.
func BuildWalkTable(r *Ring, cfg WalkTableConfig, rng *rand.Rand) (*WalkTable, error) {
	if cfg.WalksPerVertex <= 0 {
		return nil, fmt.Errorf("index: walk table: WalksPerVertex is %d; a table with no walks can only answer that a walk ends where it started", cfg.WalksPerVertex)
	}
	if cfg.Alpha <= 0 || cfg.Alpha > 1 {
		return nil, fmt.Errorf("index: walk table: Alpha is %v, want (0,1]; a walk with no termination probability never ends", cfg.Alpha)
	}
	if r == nil {
		return nil, fmt.Errorf("index: walk table: no snapshot to sample from")
	}

	var starts []uint64
	r.OutVertices(cfg.Etype, func(vid uint64) bool {
		starts = append(starts, vid)
		return true
	})
	// OutVertices yields in run-key order, which for a fixed edge type is
	// already ascending vid; sorting makes that a guarantee rather than a
	// consequence, because the walk order below consumes rng and a build must
	// be reproducible from its seed.
	sort.Slice(starts, func(i, j int) bool { return starts[i] < starts[j] })

	if len(starts) == 0 {
		// No mapping for an empty table: arena.New substitutes a 64 MiB
		// default for a zero size, so an empty table would otherwise hold
		// 64 MiB behind no entries (the same trap RingBuilder.Build guards).
		return &WalkTable{entries: map[uint64]walkEntry{}, etype: cfg.Etype, alpha: cfg.Alpha, epoch: cfg.Epoch}, nil
	}

	total := len(starts) * cfg.WalksPerVertex
	a, err := arena.New("walktable", total*8)
	if err != nil {
		return nil, err
	}
	off, err := a.Alloc(total * 8)
	if err != nil {
		_ = a.Close()
		return nil, err
	}
	view := a.Uint64s(off, total)

	// runs memoizes one pinned view per vertex for the whole build, then
	// releases every one. Re-opening a view per step would take and drop a
	// pin on every hop of every walk, which on a hub is the dominant cost.
	runs := map[uint64]*RunView{}
	defer func() {
		for _, v := range runs {
			if v != nil { // a memoized miss holds no pin
				v.Release()
			}
		}
	}()
	runOf := func(v uint64) (*RunView, bool) {
		if rv, ok := runs[v]; ok {
			return rv, rv != nil
		}
		rv, ok := r.OutRun(v, cfg.Etype)
		if !ok {
			runs[v] = nil // memoize the miss too; a hub's sinks are hit often
			return nil, false
		}
		runs[v] = rv
		return rv, true
	}

	entries := make(map[uint64]walkEntry, len(starts))
	at := 0
	for _, s := range starts {
		entries[s] = walkEntry{off: uint32(at), len: uint32(cfg.WalksPerVertex), epoch: cfg.Epoch}
		for i := 0; i < cfg.WalksPerVertex; i++ {
			view[at] = walkFrom(s, cfg.Alpha, runOf, rng)
			at++
		}
	}
	a.Seal()
	return &WalkTable{
		a: a, entries: entries, base: off,
		etype: cfg.Etype, alpha: cfg.Alpha, epoch: cfg.Epoch,
	}, nil
}

// walkFrom takes one alpha-terminated walk and returns where it stopped.
//
// A dangling vertex teleports to the walk's ORIGIN, not to a uniform vertex
// and not to itself: that is the personalized-PageRank convention FORA's walk
// phase uses (internal/analytics/fora.go), and a table sampled under a
// different convention would disagree with the live walk it is meant to
// replace — silently, since both produce plausible endpoints.
func walkFrom(start uint64, alpha float64, runOf func(uint64) (*RunView, bool), rng *rand.Rand) uint64 {
	cur := start
	for rng.Float64() >= alpha {
		rv, ok := runOf(cur)
		if !ok {
			cur = start
			continue
		}
		cur = rv.At(rng.IntN(rv.Len()))
	}
	return cur
}

// Starts reports how many vertices this table holds walks for.
func (t *WalkTable) Starts() int { return len(t.entries) }

// Etype, Alpha and Epoch report what this table was sampled under. A reader
// must check Alpha against its own: a table sampled at a different
// termination probability estimates a different quantity.
func (t *WalkTable) Etype() uint16  { return t.etype }
func (t *WalkTable) Alpha() float64 { return t.alpha }
func (t *WalkTable) Epoch() uint64  { return t.epoch }

// Walks returns a pinned, zero-copy view of the endpoints pre-sampled from v.
//
// ok is false on a MISS — v has no entry, or the pin cannot be taken because
// the table outlived its last reference. The two are not distinguished,
// because every caller's response to either is the same: walk live. It is
// never an empty view: an empty view is an answer ("this walk always ends
// where it started") and would bias an estimate toward the source with
// nothing to show for it.
func (t *WalkTable) Walks(v uint64) (*WalkView, bool) {
	e, ok := t.entries[v]
	if !ok || e.len == 0 {
		return nil, false
	}
	if t.a == nil || !t.a.Pin() {
		return nil, false
	}
	return &WalkView{
		a:     t.a,
		ends:  t.a.Uint64s(t.base+e.off*8, int(e.len)),
		epoch: e.epoch,
	}, true
}

// Close drops the table's own reference to its arena. The mapping survives
// until every view still holding a pin has released, so it is safe to close a
// table a running walk is reading. Idempotent and safe from any goroutine.
func (t *WalkTable) Close() {
	if t == nil || t.a == nil {
		return
	}
	if t.closed.CompareAndSwap(false, true) {
		_ = t.a.Close()
	}
}

// WalkView is a pinned, zero-copy view of one start vertex's pre-sampled walk
// endpoints. It holds exactly one arena pin for its whole life; Release drops
// it, and a view must not be used afterwards.
type WalkView struct {
	a        *arena.Arena
	ends     []uint64
	epoch    uint64
	released bool
}

func (v *WalkView) Len() int { return len(v.ends) }

// At returns the i'th endpoint. It panics on an out-of-range index, matching
// RunView: returning a zero vertex id instead would credit PPR mass to vertex
// 0 and quietly bias the estimate.
func (v *WalkView) At(i int) uint64 { return v.ends[i] }

// Epoch is the compaction this entry was sampled at.
func (v *WalkView) Epoch() uint64 { return v.epoch }

// Release drops the pin. Idempotent.
func (v *WalkView) Release() {
	if v.released {
		return
	}
	v.released = true
	if v.a != nil {
		v.a.Unpin()
	}
}

// Released reports whether this view has dropped its pin, so a consumer that
// memoizes views can assert its own release discipline: an under-release is
// invisible from the outside, because the mapping simply stays alive.
func (v *WalkView) Released() bool { return v.released }
