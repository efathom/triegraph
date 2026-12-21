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

// A node that joined later is reached through one exposed link, which
// isolating the node cuts and healing restores.
func TestAnExposedLinkIsCutByIsolation(t *testing.T) {
	back := echoServer(t)
	p := NewLinkProxy(t, map[uint64]string{1: back, 2: back}, []uint64{1, 2})
	defer p.Close()
	addr := p.Expose(t, 3, back)

	if _, err := dialAndEcho(t, addr, "x"); err != nil {
		t.Fatalf("the exposed link does not forward: %v", err)
	}
	p.Isolate([]uint64{3}, []uint64{1, 2})
	if _, err := dialAndEcho(t, addr, "x"); err == nil {
		t.Error("the exposed link survived isolating its node")
	}
	if _, err := dialAndEcho(t, p.Addr(1, 2), "x"); err != nil {
		t.Errorf("1->2 should be unaffected: %v", err)
	}
	p.HealAll()
	if _, err := dialAndEcho(t, addr, "x"); err != nil {
		t.Errorf("a healed exposed link stayed broken: %v", err)
	}
}

// A node that joined later dials its peers at the addresses they advertise
// through PD: their exposed links. Isolating it cuts those too, so its own
// sends fail as well as everyone's sends to it.
func TestIsolatingAJoinedNodeCutsItsOwnSends(t *testing.T) {
	back := echoServer(t)
	p := NewLinkProxy(t, map[uint64]string{1: back, 2: back}, []uint64{1, 2})
	defer p.Close()
	to1 := p.Expose(t, 1, back)
	to2 := p.Expose(t, 2, back)
	to3 := p.Expose(t, 3, back)
	p.MarkJoined(3)

	p.Isolate([]uint64{3}, []uint64{1, 2})
	for name, addr := range map[string]string{"3->1": to1, "3->2": to2, "->3": to3} {
		if _, err := dialAndEcho(t, addr, "x"); err == nil {
			t.Errorf("%s survived isolating node 3", name)
		}
	}
	if _, err := dialAndEcho(t, p.Addr(1, 2), "x"); err != nil {
		t.Errorf("1->2 should be unaffected: %v", err)
	}
	p.HealAll()
	if _, err := dialAndEcho(t, to1, "x"); err != nil {
		t.Errorf("3->1 stayed broken after healing: %v", err)
	}

	// Isolating an original node cuts the joined node's sends to it, and
	// leaves its sends to the others.
	p.Isolate([]uint64{1}, []uint64{2, 3})
	if _, err := dialAndEcho(t, to1, "x"); err == nil {
		t.Error("3->1 survived isolating node 1")
	}
	if _, err := dialAndEcho(t, to2, "x"); err != nil {
		t.Errorf("3->2 should be unaffected: %v", err)
	}
}
