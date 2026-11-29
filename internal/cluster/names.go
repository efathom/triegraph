package cluster

import (
	"context"
	"errors"
	"sync"
	"time"

	"triegraph/internal/catalog"
	"triegraph/internal/pd"
)

// pdNames is the catalog.Allocator of a node linked to PD: ids come from
// PD's replicated name registry, so a name means one id on every
// partition, and the client's cache makes every name after the first a
// local lookup.
type pdNames struct {
	c nameRegistry

	mu sync.Mutex
	// absent is PD saying, at a moment and for a registry of a size, that
	// one (ns, name) does not exist. Only that answer, for that exact
	// name, may stand in for asking again: a fetch made for some other
	// name says nothing about a name registered since.
	absent map[nameRef]absence
	// size is the largest registry any fetch has returned. The registry
	// only grows, so a fetch that returns a bigger one has seen
	// registrations every older absence predates, and those absences are
	// dropped (they no longer match size).
	size int
	// flight is the fetch in progress, shared by every miss that arrives
	// while it is; started counts the fetches begun.
	flight  *fetch
	started uint64
	// last is the most recently finished fetch: one that began after a
	// caller arrived answers that caller even if it is already over.
	last *fetch
}

type nameRef struct {
	ns   uint8
	name string
}

type absence struct {
	at   time.Time
	size int
}

type fetch struct {
	seq  uint64
	done chan struct{}
	err  error
}

// absentFor is how long PD's "absent" for one name is believed. A query
// naming a label that does not exist would otherwise cost a PD round trip
// every time it ran; a name registered within it reads as unknown here
// until it lapses or a newer registry is fetched. Writes never see that,
// since ID registers; the delta stream does not either, because a row's
// name reaches the store with the row and the store is read first.
const absentFor = 250 * time.Millisecond

var _ catalog.Allocator = (*pdNames)(nil)

// nameRegistry is the part of *pd.Client pdNames uses.
type nameRegistry interface {
	RegisterName(ctx context.Context, ns uint8, name string, wantID uint16) (uint16, error)
	Names(ctx context.Context) ([]pd.Name, error)
	CachedName(ns uint8, id uint16) (string, bool)
	CachedID(ns uint8, name string) (uint16, bool)
}

func (p *pdNames) ID(ctx context.Context, ns uint8, name string) (uint16, error) {
	return p.c.RegisterName(ctx, ns, name, 0)
}

func (p *pdNames) Lookup(ctx context.Context, ns uint8, name string) (uint16, bool, error) {
	if id, ok := p.c.CachedID(ns, name); ok {
		return id, true, nil
	}
	ref := nameRef{ns, name}
	p.mu.Lock()
	a, ok := p.absent[ref]
	believed := ok && time.Since(a.at) < absentFor && a.size == p.size
	p.mu.Unlock()
	if believed {
		return 0, false, nil
	}
	size, err := p.fetch(ctx)
	if err != nil {
		return 0, false, err
	}
	if id, ok := p.c.CachedID(ns, name); ok {
		return id, true, nil
	}
	p.mu.Lock()
	if p.absent == nil || len(p.absent) >= maxAbsent {
		// Names are caller-supplied; a reset costs a few early fetches.
		p.absent = map[nameRef]absence{}
	}
	p.absent[ref] = absence{at: time.Now(), size: size}
	p.mu.Unlock()
	return 0, false, nil
}

// maxAbsent bounds the negative cache.
const maxAbsent = 4096

// Name refetches on every miss, unlike Lookup: it is asked about ids that
// rows carry, and an id in a row was registered before the row was
// written, so a miss is a stale cache, not a typo, and the fetch is what
// fixes it.
func (p *pdNames) Name(ctx context.Context, ns uint8, id uint16) (string, bool, error) {
	if name, ok := p.c.CachedName(ns, id); ok {
		return name, true, nil
	}
	if _, err := p.fetch(ctx); err != nil {
		return "", false, err
	}
	name, ok := p.c.CachedName(ns, id)
	return name, ok, nil
}

// fetch refreshes the client's cache from PD and returns the registry's
// size. Concurrent callers share one fetch -- but only one that began
// after they arrived: a fetch already in flight may have been answered
// before the name the caller is asking about was registered, so the caller
// waits it out and joins (or starts) the next.
func (p *pdNames) fetch(ctx context.Context) (int, error) {
	p.mu.Lock()
	arrived := p.started
	for {
		if l := p.last; l != nil && l.seq > arrived {
			size := p.size
			p.mu.Unlock()
			return size, l.err
		}
		f := p.flight
		if f == nil {
			break
		}
		p.mu.Unlock()
		select {
		case <-f.done:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
		p.mu.Lock()
	}
	p.started++
	f := &fetch{seq: p.started, done: make(chan struct{})}
	p.flight = f
	p.mu.Unlock()

	// The fetch is shared, so one caller's deadline must not fail it for
	// the rest: it runs to the registry's own bound, and each caller
	// stops waiting at its own.
	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), fetchTimeout)
	names, err := p.c.Names(fctx)
	cancel()

	p.mu.Lock()
	if err == nil && len(names) > p.size {
		p.size = len(names)
	}
	size := p.size
	f.err = err
	p.flight, p.last = nil, f
	p.mu.Unlock()
	close(f.done)
	return size, err
}

// fetchTimeout bounds a shared registry fetch.
const fetchTimeout = 5 * time.Second

// ErrNotLinked means a cluster member was asked for a new catalog id
// before it linked to PD.
var ErrNotLinked = errors.New("cluster: catalog ids come from PD, and this node has not linked to PD yet")

// unlinkedNames stands in for PD until StartPDLink replaces it, on a node
// whose cluster has (or needs) PD. Allocating locally in that window would
// hand out an id PD may give another name, and the rows using it would
// read as that other name everywhere else. Reads answer from the store
// alone: nothing it cannot name exists as far as this node can tell yet.
type unlinkedNames struct{}

func (unlinkedNames) ID(context.Context, uint8, string) (uint16, error) { return 0, ErrNotLinked }
func (unlinkedNames) Lookup(context.Context, uint8, string) (uint16, bool, error) {
	return 0, false, nil
}
func (unlinkedNames) Name(context.Context, uint8, uint16) (string, bool, error) {
	return "", false, nil
}

// needsPDNames reports whether a node with cfg must take its catalog ids
// from PD: PD is configured, or the store is managed with more than one
// partition (which cannot write without PD's timestamps anyway). A lone
// unmanaged or single-partition node allocates locally, as a single-node
// store does, because there is no other partition to disagree with.
func needsPDNames(cfg Config) bool {
	return len(cfg.PD) > 0 || (cfg.ManagedStore && len(cfg.Partitions) > 1)
}
