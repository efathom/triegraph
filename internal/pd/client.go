package pd

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"triegraph/internal/kv"
	"triegraph/internal/rpc"
)

// DefaultDirectoryTTL is DirectoryTTL when none is given: the store
// heartbeat interval, the rate at which PD's own picture can change. A
// reader that must not act on a directory older than its own start (the
// merged delta stream) waits this long for a read it can trust.
const DefaultDirectoryTTL = 5 * time.Second

// ClientOptions tunes the client.
type ClientOptions struct {
	// Timeout bounds each individual RPC. Every call needs one — spec §11.4
	// is enforced by an interceptor and a missing deadline is refused.
	Timeout time.Duration
	// DirectoryTTL is how long a cached directory may be served before it is
	// re-read from PD. 0 takes five seconds, which is the store heartbeat
	// interval — the rate at which PD's own picture can change.
	//
	// There used to be no TTL at all: the directory was fetched once and
	// cached for the life of the client, and nothing in production ever
	// called RefreshDirectory. A split therefore went unnoticed forever. The
	// query path silently returned short answers, because the partition the
	// rows moved to was not in the snapshot and so was never asked; the
	// transactional path routed writes to the partition that no longer owned
	// them, which the range check rejected as retryable — and the retry read
	// the same stale map and failed the same way.
	DirectoryTTL time.Duration
	// DirectoryRetryInterval is how long to wait after a FAILED refresh
	// before trying the network again. 0 takes one second.
	//
	// Without it a degraded PD is catastrophically expensive on the read
	// path, and the arithmetic is not close. A failed refresh leaves the
	// cache's timestamp untouched — correctly, because the copy really is
	// that old — so the next call is due a refresh too, and TxnRouter.RouteKey
	// calls Directory once PER KEY. One sweep costs Timeout multiplied by the
	// number of PDs before it gives up and falls back, so a 128-key read at
	// three PDs and a 3s timeout spends about nineteen minutes inside a
	// sixty-second budget. Measured as six workers all failing to produce a
	// balance snapshot at the end of a nemesis run, which aborted the gate
	// before it checked a single invariant.
	DirectoryRetryInterval time.Duration
	// MaxDirectoryAge is how stale a directory may get before the client
	// refuses to answer from it at all. 0 takes one minute.
	//
	// The two bounds serve different failures. Past the TTL the cache is
	// merely due a refresh, and if PD is briefly unreachable, serving the
	// existing copy is much better than failing every query. Past this one
	// PD has been unreachable long enough that a split could have happened
	// and completed unseen, and an answer computed from this map cannot be
	// vouched for. Refusing is the only honest response left.
	MaxDirectoryAge time.Duration
}

func (o ClientOptions) withDefaults() ClientOptions {
	if o.Timeout == 0 {
		o.Timeout = 3 * time.Second
	}
	if o.DirectoryTTL == 0 {
		o.DirectoryTTL = DefaultDirectoryTTL
	}
	if o.DirectoryRetryInterval == 0 {
		o.DirectoryRetryInterval = time.Second
	}
	if o.MaxDirectoryAge == 0 {
		o.MaxDirectoryAge = time.Minute
	}
	return o
}

// Client talks to the PD cluster: leader tracking, timestamp allocation, and
// a directory cache.
type Client struct {
	opts  ClientOptions
	addrs map[uint64]string
	ids   []uint64

	// dirRefresh serialises directory RPCs. One caller goes to the network;
	// everyone else is served from the existing copy rather than queueing
	// behind it, which is what the backoff check before this lock is for.
	dirRefresh sync.Mutex

	mu     sync.Mutex
	conns  map[uint64]*grpc.ClientConn
	leader uint64
	dir    *Directory
	dirAt  time.Time // when the cached copy was successfully fetched
	// dirTry is when a refresh was last ATTEMPTED, successful or not. It is
	// what stops a failing PD from being retried on every single call.
	dirTry   time.Time
	dirStale bool // an explicit invalidation: refresh on the next read
	closed   bool

	// nameIDs and idNames cache the catalog name registry. Never
	// invalidated: see RegisterName.
	nameIDs map[nameKey]uint16
	idNames map[idKey]string

	dirCalls atomic.Uint64
	// addTimeout is PD's add timeout as its last heartbeat response gave
	// it, in nanoseconds; 0 until one does. See AddTimeout.
	addTimeout atomic.Int64
}

func NewClient(addrs map[uint64]string, opts ClientOptions) (*Client, error) {
	if len(addrs) == 0 {
		return nil, errors.New("pd: a client needs at least one PD address")
	}
	ids := make([]uint64, 0, len(addrs))
	cp := make(map[uint64]string, len(addrs))
	for id, a := range addrs {
		if a == "" {
			return nil, fmt.Errorf("pd: node %d has an empty address", id)
		}
		ids = append(ids, id)
		cp[id] = a
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return &Client{
		opts: opts.withDefaults(), addrs: cp, ids: ids,
		conns: map[uint64]*grpc.ClientConn{},
	}, nil
}

// Timestamp returns one globally ordered timestamp.
//
// It deliberately allocates one timestamp per RPC instead of retaining a
// client-side range. Ranges are unique but not ordered by use: client A can
// retain an old range while client B begins and commits from a newer one, then
// A can commit below B. Percolator's conflict check would treat B as older
// than A's snapshot and allow A to overwrite it. Allocating the commit
// timestamp at the point of use keeps it above every timestamp PD has already
// handed out; batching belongs at PD's request queue, not in independent
// client caches.
func (c *Client) Timestamp(ctx context.Context) (uint64, error) {
	first, n, _, err := c.allocateTimestamp(ctx)
	if err != nil {
		return 0, err
	}
	if n != 1 {
		return 0, fmt.Errorf("pd: PD returned %d timestamps for a single allocation", n)
	}
	return first, nil
}

// allocateTimestamp asks PD for one timestamp and reports which node served
// it. The identity lets callLeader remember where to send the next request.
func (c *Client) allocateTimestamp(ctx context.Context) (first uint64, n uint32, servedBy uint64, err error) {
	servedBy, err = c.callLeader(ctx, func(ctx context.Context, cl rpc.PdClient) error {
		resp, rerr := cl.Tso(ctx, &rpc.TsoRequest{Count: 1})
		if rerr != nil {
			return rerr
		}
		first, n = resp.GetFirst(), resp.GetCount()
		return nil
	})
	if err != nil {
		return 0, 0, 0, err
	}
	if n == 0 {
		return 0, 0, 0, errors.New("pd: PD returned no timestamp")
	}
	return first, n, servedBy, nil
}

// Directory returns a directory no older than DirectoryTTL.
//
// Routing IS the directory, so how fresh this is decides whether a query
// answers about the whole graph or only the part of it this client still
// remembers. A cache with no expiry made "the caller will call
// RefreshDirectory" the contract, and no caller ever did.
//
// When PD cannot be reached, an existing copy is served up to
// MaxDirectoryAge and the fetch error is swallowed: a momentary PD outage
// must not fail queries that route perfectly well. Past that age the error
// is returned instead, because by then the map could have changed in ways
// this client would present as a complete answer.
func (c *Client) Directory(ctx context.Context) (*Directory, error) {
	if d, ok := c.freshDirectory(); ok {
		return d, nil
	}
	// Past the TTL, but we still hold a copy good enough to answer from.
	// Refresh in the BACKGROUND and answer from what we have.
	//
	// Blocking here instead is what broke a nemesis run's final balance
	// read. Directory is called once per key by TxnRouter.RouteKey, and a
	// sweep of an unreachable PD cluster costs Timeout per node before it
	// gives up — so a 128-key read at three PDs and a 3s timeout could spend
	// nineteen minutes inside a sixty-second budget. Routing must not pay
	// for the control plane being slow when it already knows the answer.
	if d, ok := c.usableDirectory(); ok {
		c.refreshAsync()
		return d, nil
	}
	// Nothing usable: no copy at all, past MaxDirectoryAge, or explicitly
	// invalidated because something proved the map wrong. Now it is worth
	// blocking, because there is no answer to give otherwise.
	return c.RefreshDirectory(ctx)
}

// freshDirectory returns the cached copy when it is inside the TTL and has
// not been explicitly invalidated.
func (c *Client) freshDirectory() (*Directory, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.dir == nil || c.dirStale || time.Since(c.dirAt) >= c.opts.DirectoryTTL {
		return nil, false
	}
	return c.dir.Clone(), true
}

// usableDirectory returns a copy that is past its TTL but still inside
// MaxDirectoryAge, and has not been invalidated.
//
// An INVALIDATED directory is deliberately not usable. The caller that
// invalidated it has proof the map is wrong — a write refused for being out
// of range — so answering from it again would just fail again.
func (c *Client) usableDirectory() (*Directory, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.dir == nil || c.dirStale || time.Since(c.dirAt) >= c.opts.MaxDirectoryAge {
		return nil, false
	}
	return c.dir.Clone(), true
}

// refreshAsync starts one background refresh, if one is not already running
// and the last attempt is far enough behind.
//
// Errors are dropped: the caller has already been given a usable answer, and
// the next call past the TTL tries again. The rate limit is what stops an
// unreachable PD from being swept once per key.
func (c *Client) refreshAsync() {
	if !c.dirRefresh.TryLock() {
		return // one is already in flight
	}
	c.mu.Lock()
	skip := c.closed || time.Since(c.dirTry) < c.opts.DirectoryRetryInterval
	if !skip {
		c.dirTry = time.Now()
	}
	c.mu.Unlock()
	if skip {
		c.dirRefresh.Unlock()
		return
	}
	go func() {
		defer c.dirRefresh.Unlock()
		// Re-check under lock: Close may have run between the check above
		// and this goroutine's start, and a refresh launched after Close
		// would dial from closed state and waste a full sweep timeout.
		c.mu.Lock()
		closed := c.closed
		c.mu.Unlock()
		if closed {
			return
		}
		// Bounded on its own account: callLeader puts opts.Timeout on each
		// PD it tries, and this caps the whole sweep.
		ctx, cancel := context.WithTimeout(context.Background(),
			c.opts.Timeout*time.Duration(len(c.ids)+1))
		defer cancel()
		if _, err := c.RefreshDirectory(ctx); err != nil {
			// Re-stamp so the retry interval is measured from the END of a
			// failed sweep, not its start. Otherwise a sweep that takes
			// longer than the interval is retried the instant it fails.
			c.mu.Lock()
			c.dirTry = time.Now()
			c.mu.Unlock()
		}
	}()
}

// InvalidateDirectory marks the cached directory for refresh on the next
// read, without going to the network here.
//
// Called when something proves the map is wrong — a write refused because
// the vertex is outside the partition's range. Deferring the fetch keeps the
// error path cheap and off the caller's latency: the retry that follows will
// read through and pay for it once.
func (c *Client) InvalidateDirectory() {
	c.mu.Lock()
	c.dirStale = true
	c.mu.Unlock()
}

// RefreshDirectory re-reads from PD. Call it when an epoch check fails.
func (c *Client) RefreshDirectory(ctx context.Context) (*Directory, error) {
	var resp *rpc.GetDirectoryResponse
	_, err := c.callLeader(ctx, func(ctx context.Context, cl rpc.PdClient) error {
		c.dirCalls.Add(1)
		r, err := cl.GetDirectory(ctx, &rpc.GetDirectoryRequest{})
		resp = r
		return err
	})
	if err != nil {
		return nil, err
	}
	d := NewDirectory()
	for _, s := range resp.GetStores() {
		d.Stores[s.GetId()] = pbToStore(s)
	}
	for _, p := range resp.GetPartitions() {
		d.Partitions[p.GetId()] = PartitionMeta{
			ID: p.GetId(), Voters: append([]uint64(nil), p.GetVoters()...),
			Learners: append([]uint64(nil), p.GetLearners()...),
			Leader:   p.GetLeader(), ConfVer: p.GetConfVer(),
			// Without the range, Route finds no home for any vertex and
			// every transactional write fails to route.
			Range: kv.VIDRange{Lo: p.GetRangeLo(), Hi: p.GetRangeHi()},
		}
	}
	c.mu.Lock()
	// dirTry is zeroed, not stamped: it marks an outstanding FAILED attempt,
	// and a success means there is none. Stamping it here would make every
	// successful refresh suppress the next legitimate one for a whole retry
	// interval, which the TTL test catches immediately.
	c.dir, c.dirAt, c.dirTry, c.dirStale = d, time.Now(), time.Time{}, false
	c.mu.Unlock()
	return d.Clone(), nil
}

func (c *Client) Heartbeat(ctx context.Context, req *rpc.StoreHeartbeatRequest) ([]*rpc.Operator, error) {
	var ops []*rpc.Operator
	_, err := c.callLeader(ctx, func(ctx context.Context, cl rpc.PdClient) error {
		resp, err := cl.StoreHeartbeat(ctx, req)
		if err != nil {
			return err
		}
		ops = resp.GetOperators()
		if ms := resp.GetAddTimeoutMs(); ms > 0 {
			c.addTimeout.Store(int64(time.Duration(ms) * time.Millisecond))
		}
		return nil
	})
	return ops, err
}

func (c *Client) Bootstrap(ctx context.Context, req *rpc.BootstrapRequest) (*rpc.BootstrapResponse, error) {
	var out *rpc.BootstrapResponse
	_, err := c.callLeader(ctx, func(ctx context.Context, cl rpc.PdClient) error {
		r, err := cl.Bootstrap(ctx, req)
		out = r
		return err
	})
	return out, err
}

// RequestOperator asks PD to issue a SPLIT or MERGE for a partition,
// whatever its size. See Server.RequestOperator.
func (c *Client) RequestOperator(ctx context.Context, kind rpc.Operator_Kind, pid uint32) error {
	_, err := c.callLeader(ctx, func(ctx context.Context, cl rpc.PdClient) error {
		_, err := cl.RequestOperator(ctx, &rpc.RequestOperatorRequest{Kind: kind, PartitionId: pid})
		return err
	})
	return err
}

// AddTimeout is PD's add timeout, as the last heartbeat response carried
// it: how long an add may go without progress before PD abandons it.
// DefaultAddTimeout until a response has carried one.
func (c *Client) AddTimeout() time.Duration {
	if d := time.Duration(c.addTimeout.Load()); d > 0 {
		return d
	}
	return DefaultAddTimeout
}

// ForceRetireStore retires store id at once, whatever it holds, and
// returns the partitions it was still a replica of. DANGEROUS: see
// Server.ForceRetireStore.
//
// live confirms the retirement of a store PD sees as Up or Disconnected;
// without it, such a store is refused.
func (c *Client) ForceRetireStore(ctx context.Context, id uint64, live bool) ([]uint32, error) {
	var held []uint32
	_, err := c.callLeader(ctx, func(ctx context.Context, cl rpc.PdClient) error {
		resp, err := cl.ForceRetireStore(ctx, &rpc.ForceRetireStoreRequest{StoreId: id, Live: live})
		if err != nil {
			return err
		}
		held = resp.GetHeldPartitions()
		return nil
	})
	return held, err
}

// callLeader runs fn against the PD that can answer.
//
// It tries the remembered leader, follows a redirect hint if one comes back,
// and otherwise sweeps every PD once. One sweep per call: retrying forever
// turns a dead cluster into a hung caller.
func (c *Client) callLeader(ctx context.Context, fn func(context.Context, rpc.PdClient) error) (uint64, error) {
	var lastErr error
	for _, id := range c.tryOrder() {
		cl, err := c.clientFor(id)
		if err != nil {
			lastErr = err
			continue
		}
		callCtx, cancel := context.WithTimeout(ctx, c.opts.Timeout)
		err = fn(callCtx, cl)
		cancel()
		if err == nil {
			c.setLeader(id)
			return id, nil
		}
		if r := asRefusal(err); r != nil {
			return 0, r
		}
		lastErr = err
		// A redirect names the node that can answer; jump straight there
		// rather than continuing the sweep.
		if addr, ok := LeaderHint(err); ok {
			if hinted, ok := c.idForAddr(addr); ok && hinted != id {
				if cl, err := c.clientFor(hinted); err == nil {
					callCtx, cancel := context.WithTimeout(ctx, c.opts.Timeout)
					err = fn(callCtx, cl)
					cancel()
					if err == nil {
						c.setLeader(hinted)
						return hinted, nil
					}
					if r := asRefusal(err); r != nil {
						return 0, r
					}
					lastErr = err
				}
			}
		}
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
	}
	return 0, fmt.Errorf("pd: no PD could serve the request: %w", lastErr)
}

// asRefusal is a PD's refusal of a store (codes.PermissionDenied, see
// toStatus) as an ErrStoreRefused carrying PD's message, or nil for any
// other error. Every PD answers a refused store the same way, so the
// caller gets it at once: sweeping on would only bury it under the other
// PDs' redirects.
func asRefusal(err error) error {
	if st, ok := status.FromError(err); ok && st.Code() == codes.PermissionDenied {
		return &storeRefused{st.Message()}
	}
	return nil
}

// tryOrder puts the remembered leader first.
func (c *Client) tryOrder() []uint64 {
	c.mu.Lock()
	lead := c.leader
	c.mu.Unlock()
	if lead == 0 {
		return append([]uint64(nil), c.ids...)
	}
	out := make([]uint64, 0, len(c.ids))
	out = append(out, lead)
	for _, id := range c.ids {
		if id != lead {
			out = append(out, id)
		}
	}
	return out
}

// setLeader records who answered so the next call tries that node first.
func (c *Client) setLeader(id uint64) {
	c.mu.Lock()
	c.leader = id
	c.mu.Unlock()
}

func (c *Client) idForAddr(addr string) (uint64, bool) {
	for id, a := range c.addrs {
		if a == addr {
			return id, true
		}
	}
	return 0, false
}

func (c *Client) clientFor(id uint64) (rpc.PdClient, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, errors.New("pd: client is closed")
	}
	if conn, ok := c.conns[id]; ok {
		return rpc.NewPdClient(conn), nil
	}
	opts := append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}, rpc.DialOptions()...)
	conn, err := grpc.NewClient(c.addrs[id], opts...)
	if err != nil {
		return nil, err
	}
	c.conns[id] = conn
	return rpc.NewPdClient(conn), nil
}

func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	var first error
	for _, conn := range c.conns {
		if err := conn.Close(); err != nil && first == nil {
			first = err
		}
	}
	c.conns = map[uint64]*grpc.ClientConn{}
	return first
}

// --- test seams ---------------------------------------------------------

func (c *Client) directoryRPCs() uint64 { return c.dirCalls.Load() }
func (c *Client) knownLeader() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.leader
}

// RouteWithRetry runs fn against the partition holding vid, refreshing the
// directory and re-routing when fn reports the route was stale.
//
// ErrOutOfRange is retryable BY CONSTRUCTION: it means a split moved the
// vertex, the data is intact, and the only thing wrong is the caller's map.
// A client that treated it as fatal would surface every split to the
// application as an error.
func (c *Client) RouteWithRetry(ctx context.Context, vid uint64, fn func(PartitionMeta) error) error {
	const attempts = 3
	var lastErr error
	for i := 0; i < attempts; i++ {
		d, err := c.Directory(ctx)
		if err != nil {
			return err
		}
		p, rerr := d.Route(vid)
		if rerr != nil {
			lastErr = rerr
		} else if err := fn(p); err == nil {
			return nil
		} else {
			lastErr = err
			if !IsStaleRoute(err) {
				return err
			}
		}
		if _, err := c.RefreshDirectory(ctx); err != nil {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	return fmt.Errorf("pd: routing vertex %d still stale after %d attempts: %w",
		vid, attempts, lastErr)
}

// IsStaleRoute reports whether an error means "your directory is old".
//
// It matches on the message as well as the sentinel, because the error may
// have crossed a process boundary and errors.Is does not survive that.
func IsStaleRoute(err error) bool {
	return err != nil && (errors.Is(err, ErrNoRoute) ||
		strings.Contains(err.Error(), "outside this partition's range"))
}

// nameKey is a (namespace, name) cache key.
type nameKey struct {
	ns   uint8
	name string
}

// idKey is a (namespace, id) cache key.
type idKey struct {
	ns uint8
	id uint16
}

// RegisterName returns the cluster-wide id of (ns, name), registering it
// with wantID (0 for "any") if PD has never seen it. The returned id is
// the one to use whether or not wantID was honoured.
//
// Cached for the life of the client with no TTL: PD never changes or
// reuses a registered id, so a cached answer cannot go stale, and a node
// pays one round trip per name rather than one per write.
func (c *Client) RegisterName(ctx context.Context, ns uint8, name string, wantID uint16) (uint16, error) {
	c.mu.Lock()
	id, ok := c.nameIDs[nameKey{ns, name}]
	c.mu.Unlock()
	if ok {
		return id, nil
	}
	var got uint32
	_, err := c.callLeader(ctx, func(ctx context.Context, cl rpc.PdClient) error {
		r, err := cl.RegisterName(ctx, &rpc.RegisterNameRequest{
			Ns: uint32(ns), Name: name, WantId: uint32(wantID),
		})
		if err != nil {
			return err
		}
		got = r.GetId()
		return nil
	})
	if err != nil {
		return 0, err
	}
	if got == 0 || got > maxNameID {
		return 0, fmt.Errorf("pd: PD returned catalog id %d for %q in ns %d", got, name, ns)
	}
	c.cacheName(Name{NS: ns, Name: name, ID: uint16(got)})
	return uint16(got), nil
}

// Names fetches the whole registry from PD, ordered by (ns, id), and
// caches it.
func (c *Client) Names(ctx context.Context) ([]Name, error) {
	var resp *rpc.GetNamesResponse
	_, err := c.callLeader(ctx, func(ctx context.Context, cl rpc.PdClient) error {
		r, err := cl.GetNames(ctx, &rpc.GetNamesRequest{})
		resp = r
		return err
	})
	if err != nil {
		return nil, err
	}
	out := make([]Name, 0, len(resp.GetNames()))
	for _, n := range resp.GetNames() {
		if err := validEntry(n); err != nil {
			return nil, fmt.Errorf("pd: PD returned an invalid catalog name %v: %v", n, err)
		}
		nm := Name{NS: uint8(n.GetNs()), Name: n.GetName(), ID: uint16(n.GetId())}
		c.cacheName(nm)
		out = append(out, nm)
	}
	return out, nil
}

// CachedName returns the name this client has seen at (ns, id), without
// going to PD. A miss means only that this client has not seen it: call
// Names to fetch the registry.
func (c *Client) CachedName(ns uint8, id uint16) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	name, ok := c.idNames[idKey{ns, id}]
	return name, ok
}

// CachedID returns the id this client has seen for (ns, name), without
// going to PD and without registering anything. A miss means only that
// this client has not seen it: call Names to fetch the registry.
func (c *Client) CachedID(ns uint8, name string) (uint16, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	id, ok := c.nameIDs[nameKey{ns, name}]
	return id, ok
}

func (c *Client) cacheName(n Name) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.nameIDs == nil {
		c.nameIDs, c.idNames = map[nameKey]uint16{}, map[idKey]string{}
	}
	c.nameIDs[nameKey{n.NS, n.Name}] = n.ID
	c.idNames[idKey{n.NS, n.ID}] = n.Name
}

// CachedDirectory is a copy of the directory this client last fetched,
// however old: no call to PD. nil when it holds none.
func (c *Client) CachedDirectory() *Directory {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.dir == nil {
		return nil
	}
	return c.dir.Clone()
}

// CachedConfVer is pid's conf_ver in the directory this client last
// fetched, however old: no call to PD. false when it holds none, or the
// partition is not in it. A conf_ver only rises, so an old one is a floor.
func (c *Client) CachedConfVer(pid uint32) (uint64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.dir == nil {
		return 0, false
	}
	p, ok := c.dir.Partitions[pid]
	return p.ConfVer, ok
}
