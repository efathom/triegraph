//go:build chaos || boltgate

package chaos

import (
	"io"
	"net"
	"sync"
	"testing"
)

// LinkProxy sits between every ordered pair of nodes so a test can sever
// one direction of one link.
//
// Per LINK rather than per node: a single proxy in front of each node can
// only isolate that node from everyone, which cannot express "1 and 2 can
// talk, 3 cannot reach either". Split-brain lives in exactly that shape, and
// a harness that cannot produce it cannot test for it.
type LinkProxy struct {
	mu    sync.Mutex
	links map[[2]uint64]*link
}

type link struct {
	ln      net.Listener
	backend string

	mu   sync.Mutex
	cut  bool
	live map[net.Conn]struct{}
	// used counts the connections it has forwarded.
	used int
}

// NewLinkProxy listens on one address per ordered pair drawn from ids,
// forwarding to backends[to].
func NewLinkProxy(t *testing.T, backends map[uint64]string, ids []uint64) *LinkProxy {
	t.Helper()
	p := &LinkProxy{links: map[[2]uint64]*link{}}
	for _, from := range ids {
		for _, to := range ids {
			if from == to {
				continue
			}
			back, ok := backends[to]
			if !ok {
				continue
			}
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			l := &link{ln: ln, backend: back, live: map[net.Conn]struct{}{}}
			p.links[[2]uint64{from, to}] = l
			go l.serve()
		}
	}
	t.Cleanup(p.Close)
	return p
}

// AddPair listens on one more address, for from to dial to reach to,
// forwarding to backend: the link for an ordered pair whose node joined
// after the proxy was built (Supervisor.AddNode). A pair it already has is
// kept.
func (p *LinkProxy) AddPair(t *testing.T, from, to uint64, backend string) {
	t.Helper()
	p.mu.Lock()
	_, ok := p.links[[2]uint64{from, to}]
	p.mu.Unlock()
	if ok {
		return
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	l := &link{ln: ln, backend: backend, live: map[net.Conn]struct{}{}}
	p.mu.Lock()
	p.links[[2]uint64{from, to}] = l
	p.mu.Unlock()
	go l.serve()
}

// Addr is the address `from` should dial to reach `to`.
func (p *LinkProxy) Addr(from, to uint64) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	l, ok := p.links[[2]uint64{from, to}]
	if !ok {
		return ""
	}
	return l.ln.Addr().String()
}

// Used reports how many connections the link from `from` to `to` has
// forwarded: whether that pair's traffic goes through the proxy at all.
func (p *LinkProxy) Used(from, to uint64) int {
	l := p.link(from, to)
	if l == nil {
		return 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.used
}

// Cut breaks one direction of one link: new connections are refused and
// every established one is dropped.
func (p *LinkProxy) Cut(from, to uint64) {
	if l := p.link(from, to); l != nil {
		l.setCut(true)
	}
}

// Heal restores a cut link. Connections are not re-established — gRPC
// reconnects on its own, which is what a healed partition looks like.
func (p *LinkProxy) Heal(from, to uint64) {
	if l := p.link(from, to); l != nil {
		l.setCut(false)
	}
}

// CutBoth severs a link in both directions.
func (p *LinkProxy) CutBoth(a, b uint64) {
	p.Cut(a, b)
	p.Cut(b, a)
}

// Isolate cuts every link between two sets, both ways.
func (p *LinkProxy) Isolate(side, other []uint64) {
	for _, a := range side {
		for _, b := range other {
			p.CutBoth(a, b)
		}
	}
}

// HealAll restores every link.
func (p *LinkProxy) HealAll() {
	p.mu.Lock()
	links := make([]*link, 0, len(p.links))
	for _, l := range p.links {
		links = append(links, l)
	}
	p.mu.Unlock()
	for _, l := range links {
		l.setCut(false)
	}
}

func (p *LinkProxy) link(from, to uint64) *link {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.links[[2]uint64{from, to}]
}

func (p *LinkProxy) Close() {
	p.mu.Lock()
	links := p.links
	p.links = map[[2]uint64]*link{}
	p.mu.Unlock()
	for _, l := range links {
		_ = l.ln.Close()
		l.dropLive()
	}
}

func (l *link) serve() {
	for {
		c, err := l.ln.Accept()
		if err != nil {
			return
		}
		l.mu.Lock()
		cut := l.cut
		l.mu.Unlock()
		if cut {
			_ = c.Close()
			continue
		}
		go l.forward(c)
	}
}

func (l *link) forward(in net.Conn) {
	out, err := net.Dial("tcp", l.backend)
	if err != nil {
		_ = in.Close()
		return
	}
	l.mu.Lock()
	l.used++
	l.mu.Unlock()
	l.track(in)
	l.track(out)
	done := make(chan struct{}, 2)
	go func() { _, _ = io.Copy(out, in); done <- struct{}{} }()
	go func() { _, _ = io.Copy(in, out); done <- struct{}{} }()
	<-done
	l.untrack(in)
	l.untrack(out)
	_ = in.Close()
	_ = out.Close()
}

func (l *link) track(c net.Conn) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.live[c] = struct{}{}
}

func (l *link) untrack(c net.Conn) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.live, c)
}

// setCut flips the link and, on a cut, drops what is already open.
func (l *link) setCut(cut bool) {
	l.mu.Lock()
	l.cut = cut
	l.mu.Unlock()
	if cut {
		l.dropLive()
	}
}

func (l *link) dropLive() {
	l.mu.Lock()
	conns := make([]net.Conn, 0, len(l.live))
	for c := range l.live {
		conns = append(conns, c)
	}
	l.live = map[net.Conn]struct{}{}
	l.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
}
