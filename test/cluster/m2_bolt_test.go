package clustertest

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"triegraph/internal/bolt"
	"triegraph/internal/server"
)

// GATE: a Bolt client — the only interface a driver has — runs a query that
// spans partitions and gets the whole answer.
//
// Every other gate in this package calls the engine from Go. That proves the
// engine works and says nothing about whether anyone can reach it: until
// this test, `server.Distributed` was constructed nowhere outside tests, and
// triegraphd refused to open the query port in cluster mode. A distributed
// engine that no driver can reach is not a feature.
func TestABoltClientCanRunACrossPartitionQuery(t *testing.T) {
	c, p := expandCluster(t, 2)
	g := buildCrossGraph(24)
	g.seed(t, c)
	waitApplied(t, c)

	addr := serveBolt(t, c, p, 1)
	conn := dialBolt(t, addr)
	defer conn.close()

	rows := conn.run(t, "MATCH (a:Person)-[:KNOWS]->(b) RETURN a, b")

	// The same brute-force answer the in-process gate checks, reached
	// through the wire. If these differ, the Bolt path is dropping rows.
	got := map[[2]uint64]int{}
	for _, r := range rows {
		got[[2]uint64{toVID(t, r[0]), toVID(t, r[1])}]++
	}
	diffMultisets(t, g.oneHop(), got)

	var crossings int
	for k := range got {
		if (k[0] < expCut) != (k[1] < expCut) {
			crossings++
		}
	}
	if crossings == 0 {
		t.Fatal("no row over Bolt crosses the partition boundary; the gate proves nothing")
	}
}

// serveBolt starts a Bolt listener over one node's distributed engine and
// returns its address.
func serveBolt(t *testing.T, c *Cluster, p *PDCluster, nodeID uint64) string {
	t.Helper()
	d, err := server.NewDistributed(c.Node(nodeID), p.Client(),
		server.DistributedOptions{Batched: true})
	if err != nil {
		t.Fatalf("open distributed engine: %v", err)
	}
	srv := bolt.NewServer("127.0.0.1:0", d)
	if err := srv.Listen(); err != nil {
		t.Fatalf("bolt listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return srv.Addr().String()
}

// boltConn is a minimal Bolt 4.4 client: enough to handshake, say HELLO,
// RUN one query and PULL every record.
//
// Hand-rolled rather than pulling in the official driver, because the point
// is to exercise OUR wire path with no library between the test and the
// bytes — a driver that silently retried or reconnected could mask exactly
// the failure this gate is watching for.
type boltConn struct {
	c net.Conn
	r *bufio.Reader
	w *bufio.Writer
}

func dialBolt(t *testing.T, addr string) *boltConn {
	t.Helper()
	c, err := net.DialTimeout("tcp", addr, 10*time.Second)
	if err != nil {
		t.Fatalf("dial bolt: %v", err)
	}
	_ = c.SetDeadline(time.Now().Add(60 * time.Second))
	bc := &boltConn{c: c, r: bufio.NewReader(c), w: bufio.NewWriter(c)}

	// 4 magic bytes, then four 4-byte version proposals; the server replies
	// with the single version it picked.
	hs := []byte{0x60, 0x60, 0xB0, 0x17}
	hs = append(hs, 0, 0, 4, 4)
	hs = append(hs, make([]byte, 12)...)
	if _, err := c.Write(hs); err != nil {
		t.Fatalf("handshake write: %v", err)
	}
	var resp [4]byte
	if _, err := io.ReadFull(bc.r, resp[:]); err != nil {
		t.Fatalf("handshake read: %v", err)
	}
	if binary.BigEndian.Uint32(resp[:]) == 0 {
		t.Fatal("server rejected Bolt 4.4")
	}

	bc.send(t, 0x01, map[string]any{"user_agent": "triegraph-gate/1.0"}) // HELLO
	if sig, fields := bc.recv(t); sig != 0x70 {
		t.Fatalf("HELLO -> %#x %v, want SUCCESS", sig, fields)
	}
	return bc
}

func (b *boltConn) close() { _ = b.c.Close() }

// run issues RUN + PULL and collects every RECORD.
func (b *boltConn) run(t *testing.T, query string) [][]any {
	t.Helper()
	b.send(t, 0x10, query, map[string]any{}, map[string]any{}) // RUN
	sig, fields := b.recv(t)
	if sig != 0x70 {
		t.Fatalf("RUN %q -> %#x %v, want SUCCESS", query, sig, fields)
	}
	b.send(t, 0x3F, map[string]any{"n": int64(-1)}) // PULL all

	var rows [][]any
	for {
		sig, fields := b.recv(t)
		switch sig {
		case 0x71: // RECORD
			list, ok := fields[0].([]any)
			if !ok {
				t.Fatalf("RECORD field is %T, want a list", fields[0])
			}
			rows = append(rows, list)
		case 0x70: // SUCCESS — end of stream
			return rows
		case 0x7F: // FAILURE
			// The whole reason this gate exists: a failed remote expansion
			// must arrive as a FAILURE, not as an early SUCCESS with fewer
			// rows than the graph holds.
			t.Fatalf("query failed: %v", fields)
		default:
			t.Fatalf("unexpected message %#x", sig)
		}
	}
}

// send writes one chunked, PackStream-encoded message.
func (b *boltConn) send(t *testing.T, sig byte, fields ...any) {
	t.Helper()
	var p bolt.Packer
	if err := p.WriteStruct(sig, fields...); err != nil {
		t.Fatalf("pack %#x: %v", sig, err)
	}
	payload := p.Bytes()
	var hdr [2]byte
	binary.BigEndian.PutUint16(hdr[:], uint16(len(payload)))
	if _, err := b.w.Write(hdr[:]); err != nil {
		t.Fatalf("write chunk header: %v", err)
	}
	if _, err := b.w.Write(payload); err != nil {
		t.Fatalf("write chunk: %v", err)
	}
	// A zero-length chunk terminates the message.
	if _, err := b.w.Write([]byte{0, 0}); err != nil {
		t.Fatalf("write terminator: %v", err)
	}
	if err := b.w.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
}

// recv reads one message, reassembling it from however many chunks the
// server split it into.
func (b *boltConn) recv(t *testing.T) (byte, []any) {
	t.Helper()
	var msg []byte
	for {
		var hdr [2]byte
		if _, err := io.ReadFull(b.r, hdr[:]); err != nil {
			t.Fatalf("read chunk header: %v", err)
		}
		n := binary.BigEndian.Uint16(hdr[:])
		if n == 0 {
			break
		}
		chunk := make([]byte, n)
		if _, err := io.ReadFull(b.r, chunk); err != nil {
			t.Fatalf("read chunk body: %v", err)
		}
		msg = append(msg, chunk...)
	}
	sig, fields, err := bolt.NewUnpacker(bytes.NewReader(msg)).ReadStruct()
	if err != nil {
		t.Fatalf("unpack: %v", err)
	}
	return sig, fields
}
