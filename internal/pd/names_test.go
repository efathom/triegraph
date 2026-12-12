package pd

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"triegraph/internal/raftx"
	"triegraph/internal/rpc"
)

// applyRegister folds one register_name command into s at the next index.
func applyRegister(t *testing.T, s *State, ns uint8, name string, want uint16) error {
	t.Helper()
	b, err := EncodeRegisterName(ns, name, want)
	if err != nil {
		t.Fatal(err)
	}
	return s.Apply(s.AppliedIndex()+1, b)
}

func mustID(t *testing.T, s *State, ns uint8, name string) uint16 {
	t.Helper()
	id, ok := s.NameID(ns, name)
	if !ok {
		t.Fatalf("ns %d %q is not registered", ns, name)
	}
	return id
}

// A name registered twice keeps its first id, through the server and
// through concurrent first registrations: the second apply finds the
// first's entry. Two ids for one name is exactly the divergence the
// registry exists to end.
func TestRegisterNameIsIdempotent(t *testing.T) {
	n := singlePD(t)
	srv := NewServer(n)
	ctx, cancel := pdTestCtx(t)
	defer cancel()

	first, err := srv.RegisterName(ctx, &rpc.RegisterNameRequest{Ns: 1, Name: "Person"})
	if err != nil {
		t.Fatal(err)
	}
	if first.GetId() != 1 {
		t.Errorf("the first label got id %d, want 1", first.GetId())
	}
	again, err := srv.RegisterName(ctx, &rpc.RegisterNameRequest{Ns: 1, Name: "Person", WantId: 9})
	if err != nil {
		t.Fatal(err)
	}
	if again.GetId() != first.GetId() {
		t.Errorf("re-registering moved Person from %d to %d", first.GetId(), again.GetId())
	}

	// The same new name from many callers at once: one id for all.
	const callers = 16
	ids := make([]uint32, callers)
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			r, err := srv.RegisterName(ctx, &rpc.RegisterNameRequest{Ns: 3, Name: "firstName"})
			if err != nil {
				t.Error(err)
				return
			}
			ids[i] = r.GetId()
		}(i)
	}
	wg.Wait()
	for i, id := range ids {
		if id != ids[0] {
			t.Fatalf("caller %d got id %d for firstName, caller 0 got %d", i, id, ids[0])
		}
	}

	// Namespaces are independent: a prop's id says nothing about labels.
	if got := mustID(t, n.State(), 3, "firstName"); got != 1 {
		t.Errorf("the first prop got id %d, want 1", got)
	}

	// Through the client too, and its cache serves the repeat.
	c := clientFor(t, n)
	id, err := c.RegisterName(ctx, 1, "Person", 0)
	if err != nil {
		t.Fatal(err)
	}
	if uint32(id) != first.GetId() {
		t.Errorf("client got id %d for Person, server said %d", id, first.GetId())
	}
	if name, ok := c.CachedName(1, id); !ok || name != "Person" {
		t.Errorf("client cache id %d = %q, %v; want Person", id, name, ok)
	}
	names, err := c.Names(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(names) != 2 {
		t.Errorf("Names = %+v, want Person and firstName", names)
	}
}

func TestRegisterNameRejectsBadInput(t *testing.T) {
	n := singlePD(t)
	srv := NewServer(n)
	ctx, cancel := pdTestCtx(t)
	defer cancel()
	for _, req := range []*rpc.RegisterNameRequest{
		{Ns: 0, Name: "x"},
		{Ns: 256, Name: "x"},
		{Ns: 1, Name: ""},
		{Ns: 1, Name: "x", WantId: 1 << 16},
		// The top id is the high-water allocator's: one migrating name
		// wanting it would push every later new name into the gaps.
		{Ns: 1, Name: "x", WantId: 0xFFFF},
	} {
		if _, err := srv.RegisterName(ctx, req); status.Code(err) != codes.InvalidArgument {
			t.Errorf("%+v: err = %v, want InvalidArgument", req, err)
		}
	}
}

func TestRegisterNameHonoursAFreeWantID(t *testing.T) {
	s := NewState()
	if err := applyRegister(t, s, 2, "KNOWS", 7); err != nil {
		t.Fatal(err)
	}
	if got := mustID(t, s, 2, "KNOWS"); got != 7 {
		t.Errorf("KNOWS = %d, want the requested 7", got)
	}
	// A gap below a wanted id stays free for another migrating name.
	if err := applyRegister(t, s, 2, "LIKES", 3); err != nil {
		t.Fatal(err)
	}
	if got := mustID(t, s, 2, "LIKES"); got != 3 {
		t.Errorf("LIKES = %d, want the requested 3", got)
	}
	// A name with no wish goes above everything handed out, so the gaps
	// stay free for a store being migrated in that wants them.
	if err := applyRegister(t, s, 2, "HAS", 0); err != nil {
		t.Fatal(err)
	}
	if got := mustID(t, s, 2, "HAS"); got != 8 {
		t.Errorf("HAS = %d, want 8 (above the high-water mark)", got)
	}
}

func TestRegisterNameARejectedWantIDGetsTheNextFree(t *testing.T) {
	s := NewState()
	if err := applyRegister(t, s, 1, "Person", 0); err != nil {
		t.Fatal(err)
	}
	if err := applyRegister(t, s, 1, "Post", 0); err != nil {
		t.Fatal(err)
	}
	// 1 is Person's: the wish cannot be honoured, so Forum takes the next.
	if err := applyRegister(t, s, 1, "Forum", 1); err != nil {
		t.Fatal(err)
	}
	if got := mustID(t, s, 1, "Forum"); got != 3 {
		t.Errorf("Forum = %d, want 3", got)
	}
	if got, _ := s.IDName(1, 1); got != "Person" {
		t.Errorf("id 1 now means %q; a taken id must never change meaning", got)
	}
}

// The 16-bit space is finite. Exhaustion is a deterministic rejection --
// every replica agrees -- not a fault that stops the PD group; and before
// failing, gaps a migration left below the high-water mark are used.
func TestRegisterNameExhaustionIsARejection(t *testing.T) {
	s := NewState()
	// The highest wish allowed, then the high-water allocator takes the top.
	if err := applyRegister(t, s, 1, "near top", 0xFFFE); err != nil {
		t.Fatal(err)
	}
	if err := applyRegister(t, s, 1, "top", 0); err != nil {
		t.Fatal(err)
	}
	if got := mustID(t, s, 1, "top"); got != 0xFFFF {
		t.Fatalf("top = %d, want 0xFFFF", got)
	}
	if err := applyRegister(t, s, 1, "gap", 0); err != nil {
		t.Fatal(err)
	}
	if got := mustID(t, s, 1, "gap"); got != 1 {
		t.Errorf("gap = %d, want the lowest free id 1 once the top is taken", got)
	}
	for i := 2; i < 0xFFFE; i++ {
		if err := applyRegister(t, s, 1, "n"+itoa(i), uint16(i)); err != nil {
			t.Fatal(err)
		}
	}
	err := applyRegister(t, s, 1, "one too many", 0)
	if err == nil {
		t.Fatal("a full namespace handed out an id")
	}
	if !raftx.IsRejection(err) {
		t.Fatalf("exhaustion is not marked a rejection: %v", err)
	}
}

func itoa(i int) string {
	var b [8]byte
	p := len(b)
	for i > 0 {
		p--
		b[p] = byte('0' + i%10)
		i /= 10
	}
	return string(b[p:])
}

// A restored PD must hand out neither a different id for a known name
// nor a known id for a new name.
func TestNamesSurviveASnapshot(t *testing.T) {
	s := NewState()
	for _, r := range []struct {
		ns   uint8
		name string
		want uint16
	}{{1, "Person", 0}, {1, "Post", 5}, {3, "age", 0}} {
		if err := applyRegister(t, s, r.ns, r.name, r.want); err != nil {
			t.Fatal(err)
		}
	}
	b, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	r := NewState()
	if err := r.Restore(b); err != nil {
		t.Fatal(err)
	}
	for _, w := range []struct {
		ns   uint8
		name string
		id   uint16
	}{{1, "Person", 1}, {1, "Post", 5}, {3, "age", 1}} {
		if got := mustID(t, r, w.ns, w.name); got != w.id {
			t.Errorf("restored ns %d %q = %d, want %d", w.ns, w.name, got, w.id)
		}
		if got, _ := r.IDName(w.ns, w.id); got != w.name {
			t.Errorf("restored ns %d id %d = %q, want %q", w.ns, w.id, got, w.name)
		}
	}
	if err := applyRegister(t, r, 1, "Forum", 0); err != nil {
		t.Fatal(err)
	}
	if got := mustID(t, r, 1, "Forum"); got != 6 {
		t.Errorf("a new name after restore = %d, want 6 (above the restored high-water mark)", got)
	}
}

// threePD is a three-voter PD over loopback, for failover. Listeners are
// bound before any node starts: peers need each other's addresses first.
func threePD(t testing.TB) map[uint64]*Node { return threePDWith(t, nil) }

// threePDWith is threePD with a tweak to each config before Open.
func threePDWith(t testing.TB, tweak func(*Config)) map[uint64]*Node {
	t.Helper()
	addrs := map[uint64]string{}
	lis := map[uint64]net.Listener{}
	for id := uint64(1); id <= 3; id++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addrs[id], lis[id] = l.Addr().String(), l
	}
	nodes := map[uint64]*Node{}
	for id := uint64(1); id <= 3; id++ {
		cfg := Config{
			NodeID: id, Addr: addrs[id], Listener: lis[id], Peers: addrs,
			RaftDir: t.TempDir(), TickMS: 100,
		}
		if tweak != nil {
			tweak(&cfg)
		}
		n, err := Open(cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = n.Close() })
		nodes[id] = n
	}
	return nodes
}

func leaderOf(nodes map[uint64]*Node) uint64 {
	for id, n := range nodes {
		if n.IsLeader() {
			return id
		}
	}
	return 0
}

// Review focus 2: a registration retried against a new leader returns the
// SAME id, never a second one; a new name there takes the next.
func TestRegisterNameSurvivesALeaderChange(t *testing.T) {
	nodes := threePD(t)
	waitFor(t, "PD leader", func() bool { return leaderOf(nodes) != 0 })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Captured now: the node killed below may be node 1.
	peers := nodes[1].cfg.Peers
	newClient := func() *Client {
		c, err := NewClient(peers, ClientOptions{Timeout: 3 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
	a := newClient()
	if _, err := a.RegisterName(ctx, 1, "Person", 0); err != nil {
		t.Fatal(err)
	}
	id, err := a.RegisterName(ctx, 1, "Post", 0)
	if err != nil {
		t.Fatal(err)
	}

	old := leaderOf(nodes)
	_ = nodes[old].Close()
	delete(nodes, old)
	waitFor(t, "a new PD leader", func() bool { return leaderOf(nodes) != 0 })

	// A fresh client: no cache, so the answer is the new leader's.
	b := newClient()
	var again uint16
	waitFor(t, "the new leader to serve", func() bool {
		again, err = b.RegisterName(ctx, 1, "Post", 0)
		return err == nil
	})
	if again != id {
		t.Fatalf("Post was %d on the old leader and %d on the new one", id, again)
	}
	next, err := b.RegisterName(ctx, 1, "Forum", 0)
	if err != nil {
		t.Fatal(err)
	}
	if next != id+1 {
		t.Errorf("a new name on the new leader = %d, want %d", next, id+1)
	}
}

// The top id is refused at apply too, so a command that bypassed the
// server's check cannot disable the high-water policy either.
func TestApplyRejectsWantingTheTopID(t *testing.T) {
	s := NewState()
	err := applyRegister(t, s, 1, "x", 0xFFFF)
	if err == nil || !raftx.IsRejection(err) {
		t.Fatalf("want_id 0xFFFF applied: err = %v, want a rejection", err)
	}
	if _, ok := s.NameID(1, "x"); ok {
		t.Error("a rejected registration left the name registered")
	}
}

// A snapshot whose names repeat a (ns, name) or a (ns, id) would build two
// maps that disagree -- a name resolving to an id that resolves to some
// other name. Restore must refuse it rather than install it.
func TestRestoreRejectsDuplicateNames(t *testing.T) {
	for _, tc := range []struct {
		what  string
		names []*rpc.Name
	}{
		{"a name at two ids", []*rpc.Name{{Ns: 1, Name: "Person", Id: 1}, {Ns: 1, Name: "Person", Id: 2}}},
		{"an id with two names", []*rpc.Name{{Ns: 1, Name: "Person", Id: 1}, {Ns: 1, Name: "Post", Id: 1}}},
	} {
		t.Run(tc.what, func(t *testing.T) {
			b := mustMarshal(t, &rpc.PdSnapshot{Names: tc.names})
			if err := NewState().Restore(b); err == nil {
				t.Fatal("a snapshot with duplicate names was restored")
			}
		})
	}
	// The same name or id in DIFFERENT namespaces is not a duplicate.
	b := mustMarshal(t, &rpc.PdSnapshot{Names: []*rpc.Name{
		{Ns: 1, Name: "x", Id: 1}, {Ns: 3, Name: "x", Id: 1},
	}})
	if err := NewState().Restore(b); err != nil {
		t.Fatalf("names in different namespaces were refused: %v", err)
	}
}
