package cluster

import (
	"context"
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
	c *pd.Client

	mu sync.Mutex
	// lastFetch rate-limits registry fetches for names nobody registered.
	// A query naming a label that does not exist would otherwise cost a
	// PD round trip every time it ran.
	lastFetch time.Time
}

// lookupRefetch is how often a miss on a name may refetch the registry. A
// name registered on another node within it reads as unknown here until
// the next fetch; a write never sees that, since ID registers.
const lookupRefetch = 250 * time.Millisecond

var _ catalog.Allocator = (*pdNames)(nil)

func (p *pdNames) ID(ctx context.Context, ns uint8, name string) (uint16, error) {
	return p.c.RegisterName(ctx, ns, name, 0)
}

func (p *pdNames) Lookup(ctx context.Context, ns uint8, name string) (uint16, bool, error) {
	if id, ok := p.c.CachedID(ns, name); ok {
		return id, true, nil
	}
	p.mu.Lock()
	due := time.Since(p.lastFetch) >= lookupRefetch
	if due {
		p.lastFetch = time.Now()
	}
	p.mu.Unlock()
	if !due {
		return 0, false, nil
	}
	if _, err := p.c.Names(ctx); err != nil {
		return 0, false, err
	}
	id, ok := p.c.CachedID(ns, name)
	return id, ok, nil
}

// Name refetches on every miss, unlike Lookup: it is asked about ids that
// rows carry, and an id in a row was registered before the row was
// written, so a miss is a stale cache, not a typo, and the fetch is what
// fixes it.
func (p *pdNames) Name(ctx context.Context, ns uint8, id uint16) (string, bool, error) {
	if name, ok := p.c.CachedName(ns, id); ok {
		return name, true, nil
	}
	if _, err := p.c.Names(ctx); err != nil {
		return "", false, err
	}
	name, ok := p.c.CachedName(ns, id)
	return name, ok, nil
}
