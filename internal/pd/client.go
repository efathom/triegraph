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
	"google.golang.org/grpc/credentials/insecure"

	"triegraph/internal/kv"
	"triegraph/internal/rpc"
)

// ClientOptions tunes the client.
type ClientOptions struct {
	// LeaseSize is how many timestamps to take per TSO RPC. Spec §7.2
	// suggests 10k: large enough that PD is nowhere near the transaction
	// hot path, small enough that a client crash wastes a millisecond of
	// timestamp space rather than a second.
	LeaseSize uint32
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
	if o.LeaseSize == 0 {
		o.LeaseSize = 10_000
	}
	if o.Timeout == 0 {
		o.Timeout = 3 * time.Second
	}
	if o.DirectoryTTL == 0 {
		o.DirectoryTTL = 5 * time.Second
	}
	if o.DirectoryRetryInterval == 0 {
		o.DirectoryRetryInterval = time.Second
	}
	if o.MaxDirectoryAge == 0 {
		o.MaxDirectoryAge = time.Minute
	}
	return o
}

// Client talks to the PD cluster: leader tracking, a timestamp lease cache,
// and a directory cache.
type Client struct {
	opts  ClientOptions
	addrs map[uint64]string
	ids   []uint64

	// refill serialises lease RPCs. It is ALWAYS taken before mu and never
	// while mu is held: callLeader reaches back into mu through tryOrder and
	// setLeader, so holding mu across the RPC would deadlock, and that is why
	// the window cannot simply be refilled under mu.
	refill sync.Mutex
	// dirRefresh serialises directory RPCs, under the same discipline as
	// refill. One caller goes to the network; everyone else is served from
	// the existing copy rather than queueing behind it, which is what the
	// backoff check before this lock is for.
	dirRefresh sync.Mutex

	mu     sync.Mutex
	conns  map[uint64]*grpc.ClientConn
	leader uint64
	next   uint64 // next timestamp in the leased window
	remain uint32 // how many are left in it
	dir    *Directory
	dirAt  time.Time // when the cached copy was successfully fetched
	// dirTry is when a refresh was last ATTEMPTED, successful or not. It is
	// what stops a failing PD from being retried on every single call.
	dirTry   time.Time
	dirStale bool // an explicit invalidation: refresh on the next read
	closed   bool

	leaseCalls atomic.Uint64
	dirCalls   atomic.Uint64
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

// Timestamp returns one timestamp, from the local lease when possible.
//
// Exactly one caller refills. This used to release mu and let every caller
// that found the window empty fetch a window of its own, then install it over
// whatever another caller had already installed. The oracle serialises
// correctly so nothing was ever issued twice — what broke was ORDER. A caller
// serving from a window installed at 400 could be rewound to a window
// starting at 100 by a slower caller that had leased earlier, and then handed
// out timestamps below ones already given away.
//
// Below an already-issued start_ts is the damaging case, and it is not
// theoretical: a transaction was measured committing at a timestamp 30 LOWER
// than its own start timestamp. Prewrite's conflict check asks whether a key
// was committed AFTER our start_ts, so a commit landing beneath a live
// transaction's snapshot is invisible both to its read and to that check, and
// the transaction overwrites it while reporting success. That is a lost
// update, and in the bank workload it is the drift of one or two that
// survived every other fix.
func (c *Client) Timestamp(ctx context.Context) (uint64, error) {
	if ts, ok := c.fromWindow(); ok {
		return ts, nil
	}

	c.refill.Lock()
	defer c.refill.Unlock()
	// Someone else may have refilled while we waited for the lock, in which
	// case there is nothing to fetch.
	if ts, ok := c.fromWindow(); ok {
		return ts, nil
	}

	first, n, servedBy, err := c.lease(ctx)
	if err != nil {
		return 0, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	// Install only if the leader has not moved underneath us.
	//
	// setLeader discards the window on a leader CHANGE, and it fires from
	// every successful call — so a Directory or Heartbeat that observes a
	// failover between the lease RPC returning and this line would zero the
	// window, and installing here regardless would write the now
	// pre-failover window straight back over that invalidation. That is the
	// case setLeader exists to prevent, arriving through the back door.
	//
	// Discarding the whole window is right, not just its first timestamp.
	// The successor leader recovers at its persisted watermark, above
	// everything the old leader ever issued, so every timestamp in this
	// window is below ones the new leader is already handing out. Serving
	// one means going backwards, and a commit below a live snapshot is a
	// lost update that no conflict check can see.
	if c.leader != servedBy {
		return 0, fmt.Errorf(
			"pd: timestamp lease from node %d was superseded by node %d before it could "+
				"be used; retry against the new leader", servedBy, c.leader)
	}
	c.next, c.remain = first+1, n-1
	return first, nil
}

// fromWindow hands out the next leased timestamp, if the window still holds
// one.
func (c *Client) fromWindow() (uint64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.remain == 0 {
		return 0, false
	}
	ts := c.next
	c.next++
	c.remain--
	return ts, true
}

// lease fetches a window and reports which PD served it. The server's
// identity is part of the answer: a window is only usable while that node is
// still the leader this client believes in.
func (c *Client) lease(ctx context.Context) (first uint64, n uint32, servedBy uint64, err error) {
	servedBy, err = c.callLeader(ctx, func(ctx context.Context, cl rpc.PdClient) error {
		c.leaseCalls.Add(1)
		resp, rerr := cl.Tso(ctx, &rpc.TsoRequest{Count: c.opts.LeaseSize})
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
		return 0, 0, 0, errors.New("pd: PD returned an empty timestamp lease")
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
			Leader: p.GetLeader(), ConfVer: p.GetConfVer(),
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

// setLeader records who answered. A CHANGE discards the timestamp lease:
// the window is probably still valid, but a client that cannot tell whether
// its window predates a failover cannot reason about it, and 10k timestamps
// is a cheap thing to throw away for that certainty.
func (c *Client) setLeader(id uint64) {
	c.mu.Lock()
	if c.leader != id {
		c.leader = id
		c.next, c.remain = 0, 0
	}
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

func (c *Client) leaseRPCs() uint64     { return c.leaseCalls.Load() }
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
