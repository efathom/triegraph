package rpc

import (
	"context"
	"errors"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"

	"triegraph/internal/raftx"
	"triegraph/internal/testkit"
)

func testRegistry(t *testing.T) *Registry {
	t.Helper()
	// These addresses are never connected to: grpc.NewClient is lazy, so a
	// registry can be exercised without anything listening.
	r, err := NewRegistry(1, map[uint64]string{
		1: "127.0.0.1:7001",
		2: "127.0.0.1:7002",
		3: "127.0.0.1:7003",
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	return r
}

// One ClientConn per peer, reused. A second dial would mean a second TCP
// connection per batch and no multiplexing at all.
func TestPeerIsMemoized(t *testing.T) {
	r := testRegistry(t)
	a, err := r.Peer(2)
	if err != nil {
		t.Fatal(err)
	}
	b, err := r.Peer(2)
	if err != nil {
		t.Fatal(err)
	}
	if a != b {
		t.Error("Peer(2) returned two different connections")
	}
	if a.Client() == nil {
		t.Error("Peer has no client")
	}
}

// Sending to yourself is a bug in the caller, not a network operation. raft
// never asks for it — messages to self are handled in-process — so if it
// happens, something has mis-routed.
func TestPeerRefusesSelf(t *testing.T) {
	r := testRegistry(t)
	if _, err := r.Peer(1); !errors.Is(err, ErrSelf) {
		t.Errorf("Peer(self) = %v, want ErrSelf", err)
	}
}

func TestPeerRejectsUnknownID(t *testing.T) {
	r := testRegistry(t)
	if _, err := r.Peer(99); !errors.Is(err, ErrUnknownPeer) {
		t.Errorf("Peer(99) = %v, want ErrUnknownPeer", err)
	}
}

// IDs is what the transport iterates to start its per-peer senders, so it
// must exclude self or the node opens a stream to itself.
func TestIDsExcludesSelf(t *testing.T) {
	r := testRegistry(t)
	ids := r.IDs()
	if len(ids) != 2 {
		t.Fatalf("IDs = %v, want two peers", ids)
	}
	for _, id := range ids {
		if id == 1 {
			t.Error("IDs included self")
		}
	}
}

// A registry that does not know where it is cannot route anything.
func TestNewRegistryValidates(t *testing.T) {
	if _, err := NewRegistry(0, map[uint64]string{1: "a"}); err == nil {
		t.Error("a zero node id was accepted")
	}
	if _, err := NewRegistry(1, map[uint64]string{1: ""}); err == nil {
		t.Error("an empty address was accepted")
	}
	if _, err := NewRegistry(1, nil); err == nil {
		t.Error("a registry with no address for self was accepted")
	}
}

// Close must be safe to call twice — a node's shutdown path is not always a
// single line.
func TestRegistryCloseIsIdempotent(t *testing.T) {
	r := testRegistry(t)
	if _, err := r.Peer(2); err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Errorf("second Close = %v, want nil", err)
	}
	if _, err := r.Peer(2); err == nil {
		t.Error("Peer succeeded after Close")
	}
}

// fakePD is a resolver over a directory a test edits: each id's address, and
// whether the store is retired. It counts the lookups it answers.
type fakePD struct {
	mu      sync.Mutex
	addrs   map[uint64]string
	retired map[uint64]bool
	calls   map[uint64]int
}

func newFakePD() *fakePD {
	return &fakePD{addrs: map[uint64]string{}, retired: map[uint64]bool{}, calls: map[uint64]int{}}
}

func (f *fakePD) set(id uint64, addr string, retired bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.addrs[id], f.retired[id] = addr, retired
}

func (f *fakePD) resolve(_ context.Context, id uint64) (string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls[id]++
	a, ok := f.addrs[id]
	if !ok || f.retired[id] {
		return "", false
	}
	return a, true
}

func (f *fakePD) lookups(id uint64) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[id]
}

// countingListener accepts connections, counts them and closes them: a
// node that must never be dialled, and the proof that it was not.
func countingListener(t *testing.T) (string, *atomic.Int64) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lis.Close() })
	var n atomic.Int64
	go func() {
		for {
			c, err := lis.Accept()
			if err != nil {
				return
			}
			n.Add(1)
			_ = c.Close()
		}
	}()
	return lis.Addr().String(), &n
}

// A node no configuration names is found through the resolver (PD's
// directory), dialled at the address it reports, and reached by the raft
// transport. Forgotten, it is looked up again.
func TestRegistryResolvesAnIDNotInTheSeed(t *testing.T) {
	router := &recordingRouter{}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gsrv := grpc.NewServer(ServerOptions()...)
	RegisterRaftTransportServer(gsrv, NewServer(router))
	go func() { _ = gsrv.Serve(lis) }()
	t.Cleanup(gsrv.Stop)

	reg, err := NewRegistry(1, map[uint64]string{1: "127.0.0.1:0"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reg.Close() })
	if _, err := reg.Peer(7); !errors.Is(err, ErrUnknownPeer) {
		t.Fatalf("Peer(7) with no resolver = %v, want ErrUnknownPeer", err)
	}
	// The transport starts knowing no peer at all, as a node whose config
	// names only itself does.
	tr := NewTransport(reg, TransportOptions{QueueDepth: 64, BatchMax: 8})
	t.Cleanup(tr.Close)

	pdir := newFakePD()
	pdir.set(7, lis.Addr().String(), false)
	reg.SetResolver(pdir.resolve)

	// raft resends every tick, so a message dropped while 7 is looked up
	// is not lost: the next one goes.
	g := tr.ForGroup(1)
	testkit.WaitFor(t, 10*time.Second, func() bool {
		g.Send([]*raftpb.Message{msg(7)})
		return router.count() > 0
	}, "a message to node 7, known only to PD, to arrive")

	p, err := reg.Peer(7)
	if err != nil {
		t.Fatalf("Peer(7) = %v", err)
	}
	if p.Addr != lis.Addr().String() {
		t.Errorf("Peer(7).Addr = %q, want PD's %q", p.Addr, lis.Addr().String())
	}
	if ids := reg.IDs(); len(ids) != 1 || ids[0] != 7 {
		t.Errorf("IDs = %v, want [7]", ids)
	}

	before := pdir.lookups(7)
	reg.Forget(7)
	if ids := reg.IDs(); len(ids) != 0 {
		t.Errorf("IDs after Forget(7) = %v, want none", ids)
	}
	if _, err := reg.Peer(7); err != nil {
		t.Fatalf("Peer(7) after Forget = %v", err)
	}
	if pdir.lookups(7) == before {
		t.Error("Peer(7) after Forget did not ask the resolver again")
	}
}

// A configured address is never overridden by PD's: the chaos harness
// points peers at a link proxy, and PD knows only the real address. Nor
// is self ever looked up or dialled.
func TestTheSeedWinsOverTheResolver(t *testing.T) {
	r := testRegistry(t)
	pdir := newFakePD()
	pdir.set(1, "127.0.0.1:9101", false)
	pdir.set(2, "127.0.0.1:9102", false)
	r.SetResolver(pdir.resolve)

	p, err := r.Peer(2)
	if err != nil {
		t.Fatal(err)
	}
	if p.Addr != "127.0.0.1:7002" {
		t.Errorf("Peer(2).Addr = %q, want the configured 127.0.0.1:7002", p.Addr)
	}
	r.Forget(2)
	if p, err := r.Peer(2); err != nil || p.Addr != "127.0.0.1:7002" {
		t.Errorf("Peer(2) after Forget = %v, %v; want the configured address", p, err)
	}
	if _, err := r.Peer(1); !errors.Is(err, ErrSelf) {
		t.Errorf("Peer(self) = %v, want ErrSelf", err)
	}
	if n := pdir.lookups(1) + pdir.lookups(2); n != 0 {
		t.Errorf("the resolver was asked %d times about a configured id", n)
	}
	if ids := r.IDs(); len(ids) != 2 || ids[0] != 2 || ids[1] != 3 {
		t.Errorf("IDs = %v, want [2 3]", ids)
	}
}

// A retired store is never dialled: not when the resolver already says it
// is retired, and not after it retires while this node holds its address --
// the first failed connection drops the address, and the lookup that
// follows is refused.
func TestATombstonedStoreIsNeverDialled(t *testing.T) {
	reg, err := NewRegistry(1, map[uint64]string{1: "127.0.0.1:0"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reg.Close() })
	tr := NewTransport(reg, TransportOptions{QueueDepth: 64, BatchMax: 8})
	t.Cleanup(tr.Close)

	retired, accepts := countingListener(t)
	pdir := newFakePD()
	pdir.set(5, retired, true)
	reg.SetResolver(pdir.resolve)

	if _, err := reg.Peer(5); !errors.Is(err, ErrUnknownPeer) {
		t.Errorf("Peer(5), retired = %v, want ErrUnknownPeer", err)
	}
	g := tr.ForGroup(1)
	before := tr.dropped()
	g.Send([]*raftpb.Message{msg(5)})
	testkit.WaitFor(t, 5*time.Second, func() bool { return pdir.lookups(5) >= 2 },
		"the transport to look node 5 up")
	g.Send([]*raftpb.Message{msg(5)})
	if tr.dropped()-before != 2 {
		t.Errorf("dropped %d messages to retired node 5, want 2", tr.dropped()-before)
	}
	if ids := reg.IDs(); len(ids) != 0 {
		t.Errorf("IDs = %v, want none", ids)
	}

	// Node 6 is live when first looked up, at an address where nothing
	// listens any more, and retires while this node holds that address.
	gone, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	dead := gone.Addr().String()
	_ = gone.Close()
	pdir.set(6, dead, false)
	if _, err := reg.Peer(6); err != nil {
		t.Fatalf("Peer(6) = %v", err)
	}
	pdir.set(6, retired, true)
	looked := pdir.lookups(6)
	// Refused by PD, not merely backed off: Peer refuses during a backoff
	// too, without asking.
	testkit.WaitFor(t, 10*time.Second, func() bool {
		g.Send([]*raftpb.Message{msg(6)})
		_, err := reg.Peer(6)
		return errors.Is(err, ErrUnknownPeer) && pdir.lookups(6) > looked
	}, "node 6's address to be dropped once it retired")

	if n := accepts.Load(); n != 0 {
		t.Errorf("the retired store's address was dialled %d times", n)
	}
}

// A PD-found peer that refuses connections is not redialled on every send:
// each failed dial backs that id off, 100ms doubling to 5s, while raft's
// messages to it are dropped.
func TestARefusingPeerIsDialledWithBackoff(t *testing.T) {
	reg, err := NewRegistry(1, map[uint64]string{1: "127.0.0.1:0"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reg.Close() })
	tr := NewTransport(reg, TransportOptions{QueueDepth: 64, BatchMax: 8})
	t.Cleanup(tr.Close)

	refusing, accepts := countingListener(t)
	pdir := newFakePD()
	pdir.set(8, refusing, false)
	reg.SetResolver(pdir.resolve)

	g := tr.ForGroup(1)
	sends := 0
	// Never true: it sends for the whole window.
	testkit.Within(3*time.Second, func() bool {
		g.Send([]*raftpb.Message{msg(8)})
		sends++
		return false
	})
	n := accepts.Load()
	if n == 0 {
		t.Fatal("the peer was never dialled")
	}
	// 100+200+400+800+1600ms: about six dials in 3s, whatever the send rate.
	if limit := int64(10 * testkit.Slow()); n > limit {
		t.Errorf("dialled %d times over %d sends in 3s, want at most %d", n, sends, limit)
	}
}

// A dial that works resets the backoff: the next failure waits 100ms again,
// not the doubled delay the earlier failures had reached.
func TestADialThatWorksResetsTheBackoff(t *testing.T) {
	reg, err := NewRegistry(1, map[uint64]string{1: "127.0.0.1:0", 2: "127.0.0.1:7002"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reg.Close() })
	for range 4 {
		reg.DialFailed(9)
	}
	if d := reg.backoffDelay(9); d != 800*time.Millisecond {
		t.Errorf("delay after four failures = %v, want 800ms", d)
	}
	for range 10 {
		reg.DialFailed(9)
	}
	if d := reg.backoffDelay(9); d != 5*time.Second {
		t.Errorf("delay after many failures = %v, want the 5s cap", d)
	}
	reg.DialSucceeded(9)
	reg.DialFailed(9)
	if d := reg.backoffDelay(9); d != 100*time.Millisecond {
		t.Errorf("delay after a success then a failure = %v, want 100ms", d)
	}
	// A configured peer is never backed off.
	reg.DialFailed(2)
	if d := reg.backoffDelay(2); d != 0 {
		t.Errorf("configured peer 2 backed off by %v", d)
	}
}

// A peer PD retires is retired in the transport too: its sender stops and
// its queue goes, so the node's goroutines return to what they were before
// the peer was found, and whatever was still queued for it is failed as
// unreachable rather than left for raft to wait on.
func TestARetiredPeersSenderStops(t *testing.T) {
	reg, err := NewRegistry(1, map[uint64]string{1: "127.0.0.1:0"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reg.Close() })
	// Parked, so what is queued for 4 is still queued when it retires.
	tr := newPausedTransport(reg, TransportOptions{QueueDepth: 64, BatchMax: 8})
	t.Cleanup(tr.Close)
	pdir := newFakePD()
	pdir.set(4, "127.0.0.1:1", false)
	reg.SetResolver(pdir.resolve)
	g, rep := tr.ForGroup(1), &recordingReporter{}
	g.(interface{ SetReporter(raftx.Reporter) }).SetReporter(rep)

	baseline := runtime.NumGoroutine()
	testkit.WaitFor(t, 5*time.Second, func() bool {
		g.Send([]*raftpb.Message{msg(4)})
		return tr.queueFor(4) != nil
	}, "a sender for node 4 once it is resolved")
	g.Send([]*raftpb.Message{msg(4), snapMsg(4)})
	if n := len(tr.queueFor(4)); n < 2 {
		t.Fatalf("%d messages queued for 4, want at least 2", n)
	}

	reg.Retire(4)
	if tr.queueFor(4) != nil {
		t.Error("node 4 still has a queue after it retired")
	}
	testkit.WaitFor(t, 5*time.Second, func() bool { return rep.snapshotsFailed(4) == 1 },
		"the snapshot queued for retired node 4 to be reported failed")
	testkit.WaitFor(t, 5*time.Second, func() bool { return runtime.NumGoroutine() <= baseline },
		"goroutines to return to %d (now %d)", baseline, runtime.NumGoroutine())
}

// A lookup that lands after a failed dial backed the id off does not dial:
// the address it brings may be the one that just failed.
func TestALookupDuringABackoffDoesNotDial(t *testing.T) {
	reg, err := NewRegistry(1, map[uint64]string{1: "127.0.0.1:0"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reg.Close() })
	reg.SetResolver(func(context.Context, uint64) (string, bool) {
		reg.DialFailed(4) // another caller's dial failed meanwhile
		return "127.0.0.1:1", true
	})
	if _, err := reg.Peer(4); !errors.Is(err, ErrUnknownPeer) {
		t.Errorf("Peer(4) = %v, want ErrUnknownPeer while backing off", err)
	}
	if reg.Known(4) {
		t.Error("the address looked up during the backoff was kept")
	}
}

// A sender whose peer PD has stopped knowing asks PD on the backoff's
// schedule, not once for every batch.
func TestAnUnknownPeerIsLookedUpWithBackoff(t *testing.T) {
	reg, err := NewRegistry(1, map[uint64]string{1: "127.0.0.1:0"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reg.Close() })
	tr := NewTransport(reg, TransportOptions{QueueDepth: 64, BatchMax: 8})
	t.Cleanup(tr.Close)
	refusing, _ := countingListener(t)
	pdir := newFakePD()
	pdir.set(9, refusing, false)
	reg.SetResolver(pdir.resolve)
	g := tr.ForGroup(1)
	testkit.WaitFor(t, 5*time.Second, func() bool {
		g.Send([]*raftpb.Message{msg(9)})
		return tr.queueFor(9) != nil
	}, "a sender for node 9")
	pdir.set(9, refusing, true) // PD no longer answers for 9
	before := pdir.lookups(9)
	testkit.Within(3*time.Second, func() bool {
		g.Send([]*raftpb.Message{msg(9)})
		return false
	})
	if n, limit := pdir.lookups(9)-before, int(10*testkit.Slow()); n > limit {
		t.Errorf("looked node 9 up %d times in 3s, want at most %d", n, limit)
	}
}
