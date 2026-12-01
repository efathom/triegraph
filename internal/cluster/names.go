package cluster

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"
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
	// unnamed is absent for ids: PD saying no name has (ns, id). A row
	// carrying an id nobody registered would otherwise cost a fetch per
	// row per batch per subscriber.
	unnamed map[idRef]absence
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

type idRef struct {
	ns uint8
	id uint16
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

// Name is Lookup for an id, with the same negative cache keyed by
// (ns, id): an id in a row was normally registered before the row was
// written, so a miss is usually a stale cache that one fetch fixes, but an
// id nobody named must not cost a fetch every time it is seen.
func (p *pdNames) Name(ctx context.Context, ns uint8, id uint16) (string, bool, error) {
	if name, ok := p.c.CachedName(ns, id); ok {
		return name, true, nil
	}
	ref := idRef{ns, id}
	p.mu.Lock()
	a, ok := p.unnamed[ref]
	believed := ok && time.Since(a.at) < absentFor && a.size == p.size
	p.mu.Unlock()
	if believed {
		return "", false, nil
	}
	size, err := p.fetch(ctx)
	if err != nil {
		return "", false, err
	}
	if name, ok := p.c.CachedName(ns, id); ok {
		return name, true, nil
	}
	p.mu.Lock()
	if p.unnamed == nil || len(p.unnamed) >= maxAbsent {
		p.unnamed = map[idRef]absence{}
	}
	p.unnamed[ref] = absence{at: time.Now(), size: size}
	p.mu.Unlock()
	return "", false, nil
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
// that is not a genuinely single store. Allocating locally in that window
// would hand out an id PD may give another name, and the rows using it
// would read as that other name everywhere else. Reads the store cannot
// answer fail too, retryably: PD may hold the name, so "absent" would be a
// guess.
type unlinkedNames struct{}

func (unlinkedNames) ID(context.Context, uint8, string) (uint16, error) { return 0, ErrNotLinked }
func (unlinkedNames) Lookup(context.Context, uint8, string) (uint16, bool, error) {
	return 0, false, ErrNotLinked
}
func (unlinkedNames) Name(context.Context, uint8, uint16) (string, bool, error) {
	return "", false, ErrNotLinked
}

// needsPDNames reports whether a node with cfg must take its catalog ids
// from PD. Only a genuinely single store may allocate locally: no PD, no
// peer, one partition with this node as its only voter and no learner.
// Then there is nothing to disagree with. Anything else -- another voter
// or learner allocating from its own counter, a second partition handing
// out the same dense ids for other names -- is the divergence PD's
// registry exists to prevent, so those nodes refuse new names until they
// link.
func needsPDNames(cfg Config) bool {
	if len(cfg.PD) > 0 || len(cfg.Peers) > 1 || len(cfg.Partitions) != 1 {
		return true
	}
	for _, p := range cfg.Partitions {
		if len(p.Learners) > 0 || len(p.Voters) != 1 || p.Voters[0] != cfg.NodeID {
			return true
		}
	}
	return false
}

// ErrCatalogDiverged means names a store already holds cannot be given the
// ids its rows carry: PD has the name at another id, or the id under
// another name, or two of the node's own partitions disagree. Rows hold
// ids, not names, so serving under either reading would silently change
// what the other one's rows mean. Nothing reconciles this automatically;
// an operator has to.
var ErrCatalogDiverged = errors.New("cluster: catalog ids diverge")

// heldName is one name a store holds, with the first partition seen
// holding it (for the error message).
type heldName struct {
	catalog.Entry
	pid uint32
}

// registerExisting registers every name held (partition -> its catalog's
// stored entries) with r at the id its rows already carry.
//
// Ids were allocated per partition and locally before PD allocated them,
// so PD may never have heard of them -- and would then hand them to other
// names, which every row using one would read as on every other partition.
// Same id back is agreement. Anything else is ErrCatalogDiverged, and is
// decided BEFORE registering anything: a registration whose wanted id is
// taken still registers the name, at a fresh id, and a refused store must
// not leave names in PD it never used. Any other error is PD failing to
// answer, which the caller may retry.
func registerExisting(ctx context.Context, r nameRegistry, held map[uint32][]catalog.Entry) error {
	pids := make([]uint32, 0, len(held))
	for pid := range held {
		pids = append(pids, pid)
	}
	slices.Sort(pids)
	byName := map[nameRef]heldName{}
	byID := map[idRef]heldName{}
	var unique []heldName
	var clash []string
	for _, pid := range pids {
		for _, e := range held[pid] {
			h := heldName{Entry: e, pid: pid}
			nr, ir := nameRef{e.NS, e.Name}, idRef{e.NS, e.ID}
			prev, seenName := byName[nr]
			if seenName && prev.ID != e.ID {
				clash = append(clash, fmt.Sprintf("partition %d has ns %d %q at id %d, partition %d at id %d",
					prev.pid, e.NS, e.Name, prev.ID, pid, e.ID))
			}
			if other, ok := byID[ir]; ok && other.Name != e.Name {
				clash = append(clash, fmt.Sprintf("ns %d id %d is %q in partition %d, %q in partition %d",
					e.NS, e.ID, other.Name, other.pid, e.Name, pid))
			}
			if e.ID == 0 || e.ID > maxWantID {
				clash = append(clash, fmt.Sprintf("partition %d ns %d %q: local id %d is not one PD can register",
					pid, e.NS, e.Name, e.ID))
			}
			if !seenName {
				byName[nr] = h
				unique = append(unique, h)
			}
			if _, ok := byID[ir]; !ok {
				byID[ir] = h
			}
		}
	}
	if len(clash) > 0 {
		return diverged(clash)
	}

	reg, err := r.Names(ctx)
	if err != nil {
		return fmt.Errorf("cluster: fetch PD's catalog names: %w", err)
	}
	pdID := map[nameRef]uint16{}
	pdName := map[idRef]string{}
	for _, n := range reg {
		pdID[nameRef{n.NS, n.Name}] = n.ID
		pdName[idRef{n.NS, n.ID}] = n.Name
	}
	var todo []heldName
	for _, h := range unique {
		if id, ok := pdID[nameRef{h.NS, h.Name}]; ok {
			if id != h.ID {
				clash = append(clash, fmt.Sprintf("partition %d ns %d %q: local id %d, PD id %d",
					h.pid, h.NS, h.Name, h.ID, id))
			}
			continue
		}
		if other, ok := pdName[idRef{h.NS, h.ID}]; ok {
			clash = append(clash, fmt.Sprintf("partition %d ns %d %q: local id %d, PD id %d is %q",
				h.pid, h.NS, h.Name, h.ID, h.ID, other))
			continue
		}
		todo = append(todo, h)
	}
	if len(clash) > 0 {
		return diverged(clash)
	}
	for _, h := range todo {
		// Another store may register the name, or take the id, between the
		// fetch above and this; the id PD returns is the arbiter.
		id, err := r.RegisterName(ctx, h.NS, h.Name, h.ID)
		if err != nil {
			return fmt.Errorf("cluster: register ns %d %q at id %d: %w", h.NS, h.Name, h.ID, err)
		}
		if id != h.ID {
			clash = append(clash, fmt.Sprintf("partition %d ns %d %q: local id %d, PD id %d",
				h.pid, h.NS, h.Name, h.ID, id))
		}
	}
	if len(clash) > 0 {
		return diverged(clash)
	}
	return nil
}

// maxWantID is the largest id PD lets a registration ask for (pd's own
// constant of the same name: the top id is the high-water allocator's).
const maxWantID = 0xFFFE

// maxClashes bounds the error: a store whose every name clashes would
// otherwise produce a message nobody reads to the end.
const maxClashes = 20

func diverged(clash []string) error {
	more := ""
	if len(clash) > maxClashes {
		more = fmt.Sprintf("; and %d more", len(clash)-maxClashes)
		clash = clash[:maxClashes]
	}
	return fmt.Errorf("%w: %s%s", ErrCatalogDiverged, strings.Join(clash, "; "), more)
}

// heldNames reads every name each partition this node hosts holds in its
// store.
func (n *Node) heldNames() (map[uint32][]catalog.Entry, error) {
	out := map[uint32][]catalog.Entry{}
	for _, pid := range n.Partitions() {
		es, err := catalog.Entries(n.data, pid)
		if err != nil {
			return nil, fmt.Errorf("cluster: read partition %d's catalog: %w", pid, err)
		}
		out[pid] = es
	}
	return out, nil
}

// ErrNamesKeepLanding means every registration pass in a round found
// names the last one had not, so linking cannot yet say it has registered
// everything the store holds. It is logged and retried with backoff, never
// returned: names land at startup only from a write in flight when local
// allocation stopped or down a partition's log, both of which settle, and
// ending the link would take the node's replicas out of Raft.
var ErrNamesKeepLanding = errors.New("cluster: catalog names kept landing while they were being registered")

// ErrNodeClosed means the node closed while it was waiting to link.
var ErrNodeClosed = errors.New("cluster: node closed")

// Retry shape for PD failing to answer a registration: capped, and never
// a reason to give up. Exiting would take this node's replica of every
// partition it hosts out of Raft, so PD's liveness alone could cost those
// partitions quorum across a restart; waiting unlinked costs only new
// names (refused) and PD timestamps (managed writes wait for them anyway).
const (
	linkBackoffMin = 500 * time.Millisecond
	linkBackoffMax = 10 * time.Second
	// linkPassTimeout bounds one registration pass, so a PD that accepts
	// a connection and never answers is retried like one that is down.
	linkPassTimeout = 30 * time.Second
	// maxLinkPasses bounds the rescans; see ErrNamesKeepLanding.
	maxLinkPasses = 5
)

// registerHeldNames links this node's catalogs: registerUntilStable over
// the partitions it hosts, stopping if the node closes.
func (n *Node) registerHeldNames(ctx context.Context, r nameRegistry) error {
	return registerUntilStable(ctx, r, n.heldNames, n.gcOff, func(format string, args ...any) {
		log.Printf("cluster: node %d: "+format, append([]any{n.cfg.NodeID}, args...)...)
	})
}

// registerUntilStable runs registerExisting over what scan returns until
// it succeeds, finds divergence, scan fails, ctx ends or closed closes.
// PD failing to answer, and names that keep landing, are retried with
// capped backoff, indefinitely.
//
// It scans again after a pass that registered: a name that landed during
// the pass (a local write in flight when local allocation stopped, a name
// down a partition's log) must be checked too, and a pass that finds
// nothing new is what says none did.
func registerUntilStable(ctx context.Context, r nameRegistry, scan func() (map[uint32][]catalog.Entry, error),
	closed <-chan struct{}, logf func(string, ...any)) error {
	var last map[uint32][]catalog.Entry
	passes := 0
	backoff := linkBackoffMin
	for {
		held, err := scan()
		if err != nil {
			return err
		}
		if last != nil && sameHeld(last, held) {
			return nil
		}
		if passes == maxLinkPasses {
			// Not an end: what landed is registered on the next round
			// like anything else, and the node keeps its Raft replicas
			// meanwhile. Loud, because a stream of names at startup is
			// something to look at.
			err = fmt.Errorf("%w: %d passes, each found names the one before had not", ErrNamesKeepLanding, passes)
			passes = 0
		} else {
			pctx, cancel := context.WithTimeout(ctx, linkPassTimeout)
			err = registerExisting(pctx, r, held)
			cancel()
		}
		switch {
		case err == nil:
			last, backoff = held, linkBackoffMin
			passes++
			continue
		case errors.Is(err, ErrCatalogDiverged):
			return err
		case ctx.Err() != nil:
			return ctx.Err()
		}
		logf("NOT LINKED: registering existing catalog names with PD: %v (retrying in %v)", err, backoff)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-closed:
			return ErrNodeClosed
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, linkBackoffMax)
	}
}

func sameHeld(a, b map[uint32][]catalog.Entry) bool {
	if len(a) != len(b) {
		return false
	}
	for pid, es := range a {
		if !slices.Equal(es, b[pid]) {
			return false
		}
	}
	return true
}
