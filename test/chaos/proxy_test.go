//go:build chaos

package chaos

import (
	"io"
	"net"
	"testing"
	"time"
)

// echoServer stands in for a node's gRPC listener.
func echoServer(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() { _, _ = io.Copy(c, c); _ = c.Close() }()
		}
	}()
	return l.Addr().String()
}

func dialAndEcho(t *testing.T, addr, msg string) (string, error) {
	t.Helper()
	c, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		return "", err
	}
	defer func() { _ = c.Close() }()
	_ = c.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := c.Write([]byte(msg)); err != nil {
		return "", err
	}
	buf := make([]byte, len(msg))
	if _, err := io.ReadFull(c, buf); err != nil {
		return "", err
	}
	return string(buf), nil
}

func TestProxyForwardsWhenHealthy(t *testing.T) {
	back := echoServer(t)
	p := NewLinkProxy(t, map[uint64]string{2: back}, []uint64{1, 2})
	defer p.Close()

	got, err := dialAndEcho(t, p.Addr(1, 2), "hello")
	if err != nil {
		t.Fatal(err)
	}
	if got != "hello" {
		t.Errorf("proxy returned %q, want hello", got)
	}
}

// A cut must refuse new connections.
func TestCutRefusesNewConnections(t *testing.T) {
	back := echoServer(t)
	p := NewLinkProxy(t, map[uint64]string{2: back}, []uint64{1, 2})
	defer p.Close()

	p.Cut(1, 2)
	if _, err := dialAndEcho(t, p.Addr(1, 2), "hello"); err == nil {
		t.Fatal("a cut link still carried traffic")
	}
	p.Heal(1, 2)
	if _, err := dialAndEcho(t, p.Addr(1, 2), "hello"); err != nil {
		t.Fatalf("a healed link stayed broken: %v", err)
	}
}

// And it must drop the ones already open. gRPC keeps one long-lived HTTP/2
// session per peer — the raft stream is explicitly exempt from the deadline
// rule because it lives as long as the connection — so a cut that only
// refused new dials would partition nothing at all.
func TestCutDropsLiveConnections(t *testing.T) {
	back := echoServer(t)
	p := NewLinkProxy(t, map[uint64]string{2: back}, []uint64{1, 2})
	defer p.Close()

	c, err := net.DialTimeout("tcp", p.Addr(1, 2), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	if _, err := c.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 1)
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := io.ReadFull(c, buf); err != nil {
		t.Fatalf("the link was not working before the cut: %v", err)
	}

	p.Cut(1, 2)
	_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := c.Read(buf); err == nil {
		t.Error("an established connection survived the cut")
	}
}

// Cuts are DIRECTIONAL, because a one-way partition is a real failure mode
// and a harness that cannot express it cannot produce it.
func TestCutIsDirectional(t *testing.T) {
	back := echoServer(t)
	p := NewLinkProxy(t, map[uint64]string{1: back, 2: back}, []uint64{1, 2})
	defer p.Close()

	p.Cut(1, 2)
	if _, err := dialAndEcho(t, p.Addr(1, 2), "a"); err == nil {
		t.Error("1->2 was cut but still carried traffic")
	}
	if _, err := dialAndEcho(t, p.Addr(2, 1), "b"); err != nil {
		t.Errorf("2->1 was not cut but failed: %v", err)
	}
}

// Isolate splits the cluster in two, both directions.
func TestIsolateSplitsBothWays(t *testing.T) {
	back := echoServer(t)
	ids := []uint64{1, 2, 3}
	p := NewLinkProxy(t, map[uint64]string{1: back, 2: back, 3: back}, ids)
	defer p.Close()

	p.Isolate([]uint64{3}, []uint64{1, 2})
	for _, pair := range [][2]uint64{{1, 3}, {3, 1}, {2, 3}, {3, 2}} {
		if _, err := dialAndEcho(t, p.Addr(pair[0], pair[1]), "x"); err == nil {
			t.Errorf("%d->%d survived isolation", pair[0], pair[1])
		}
	}
	// The majority side must keep talking, or the test is just an outage.
	if _, err := dialAndEcho(t, p.Addr(1, 2), "x"); err != nil {
		t.Errorf("1->2 should be unaffected: %v", err)
	}
}

// After a node joins, the proxy has a link each way between it and every
// node, so isolating an original node cuts its round trips to the joined
// node, both ways, and leaves the joined node's links to the others.
func TestIsolationCoversAJoinedNodesPairs(t *testing.T) {
	back := echoServer(t)
	p := NewLinkProxy(t, map[uint64]string{1: back, 2: back}, []uint64{1, 2})
	defer p.Close()
	for _, m := range []uint64{1, 2} {
		p.AddPair(t, m, 3, back)
		p.AddPair(t, 3, m, back)
	}
	for _, pair := range [][2]uint64{{1, 3}, {3, 1}, {2, 3}, {3, 2}} {
		if _, err := dialAndEcho(t, p.Addr(pair[0], pair[1]), "x"); err != nil {
			t.Fatalf("%d->%d does not forward: %v", pair[0], pair[1], err)
		}
	}

	p.Isolate([]uint64{1}, []uint64{2, 3})
	for _, pair := range [][2]uint64{{1, 3}, {3, 1}} {
		if _, err := dialAndEcho(t, p.Addr(pair[0], pair[1]), "x"); err == nil {
			t.Errorf("%d->%d survived isolating node 1", pair[0], pair[1])
		}
	}
	for _, pair := range [][2]uint64{{2, 3}, {3, 2}} {
		if _, err := dialAndEcho(t, p.Addr(pair[0], pair[1]), "x"); err != nil {
			t.Errorf("%d->%d should be unaffected: %v", pair[0], pair[1], err)
		}
	}
	p.HealAll()

	p.Isolate([]uint64{3}, []uint64{1, 2})
	for _, pair := range [][2]uint64{{1, 3}, {3, 1}, {2, 3}, {3, 2}} {
		if _, err := dialAndEcho(t, p.Addr(pair[0], pair[1]), "x"); err == nil {
			t.Errorf("%d->%d survived isolating node 3", pair[0], pair[1])
		}
	}
	p.HealAll()
	if _, err := dialAndEcho(t, p.Addr(3, 1), "x"); err != nil {
		t.Errorf("3->1 stayed broken after healing: %v", err)
	}
}

// Used counts what a link forwarded, so a run can tell that a pair's
// traffic went through the proxy and not around it.
func TestUsedCountsForwardedConnections(t *testing.T) {
	back := echoServer(t)
	p := NewLinkProxy(t, map[uint64]string{2: back}, []uint64{1, 2})
	defer p.Close()
	if n := p.Used(1, 2); n != 0 {
		t.Fatalf("Used before any dial = %d", n)
	}
	if _, err := dialAndEcho(t, p.Addr(1, 2), "x"); err != nil {
		t.Fatal(err)
	}
	if n := p.Used(1, 2); n != 1 {
		t.Errorf("Used after one dial = %d, want 1", n)
	}
}
