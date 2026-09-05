package bolt

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

// fakeExec returns one fixed row.
type fakeExec struct{ err error }

func (f fakeExec) Run(context.Context, string, map[string]any) (Result, error) {
	if f.err != nil {
		return nil, f.err
	}
	return &sliceResult{cols: []string{"n"}, rows: [][]any{{int64(1)}, {int64(2)}}}, nil
}

type sliceResult struct {
	cols []string
	rows [][]any
	pos  int
}

func (r *sliceResult) Columns() []string { return r.cols }
func (r *sliceResult) Next() bool        { r.pos++; return r.pos <= len(r.rows) }
func (r *sliceResult) Row() []any        { return r.rows[r.pos-1] }
func (r *sliceResult) Err() error        { return nil }
func (r *sliceResult) Close()            {}

// testConn wraps a connection with a persistent buffered reader so that
// bytes read ahead by one message are not lost by the next.
type testConn struct {
	net.Conn
	r *bufio.Reader
}

func dial(t *testing.T, ex Executor) (*testConn, func()) {
	t.Helper()
	s := NewServer("127.0.0.1:0", ex)
	ctx, cancel := context.WithCancel(context.Background())
	if err := s.Listen(); err != nil {
		t.Fatal(err)
	}
	go func() { _ = s.Serve(ctx) }()
	c, err := net.Dial("tcp", s.Addr().String())
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	tc := &testConn{Conn: c, r: bufio.NewReader(c)}
	return tc, func() { _ = c.Close(); cancel() }
}

// The handshake is 4 magic bytes then four 4-byte version proposals; the
// server replies with the single version it picked.
func TestHandshakeSelectsAVersion(t *testing.T) {
	c, done := dial(t, fakeExec{})
	defer done()
	req := []byte{0x60, 0x60, 0xB0, 0x17}
	req = append(req, 0, 0, 4, 4) // propose 4.4
	req = append(req, make([]byte, 12)...)
	if _, err := c.Write(req); err != nil {
		t.Fatal(err)
	}
	var resp [4]byte
	if _, err := io.ReadFull(c.r, resp[:]); err != nil {
		t.Fatal(err)
	}
	if binary.BigEndian.Uint32(resp[:]) == 0 {
		t.Fatal("server rejected 4.4")
	}
}

func TestRunPullStreamsRecordsThenSuccess(t *testing.T) {
	c, done := dial(t, fakeExec{})
	defer done()
	handshake(t, c)
	writeMsg(t, c, 0x01, map[string]any{"user_agent": "test/1.0"})       // HELLO
	expectSig(t, c, 0x70)                                                // SUCCESS
	writeMsg(t, c, 0x10, "RETURN 1", map[string]any{}, map[string]any{}) // RUN
	sig, fields := readMsgStruct(t, c)
	if sig != 0x70 {
		t.Fatalf("RUN -> %#x, want SUCCESS", sig)
	}
	meta := fields[0].(map[string]any)
	cols, _ := meta["fields"].([]any)
	if len(cols) != 1 || cols[0] != "n" {
		t.Errorf("RUN metadata fields = %v, want [n]", cols)
	}
	writeMsg(t, c, 0x3F, map[string]any{"n": int64(-1)}) // PULL all
	for i := 0; i < 2; i++ {
		if sig, _ := readMsgStruct(t, c); sig != 0x71 {
			t.Fatalf("expected RECORD, got %#x", sig)
		}
	}
	if sig, _ := readMsgStruct(t, c); sig != 0x70 {
		t.Fatalf("expected SUCCESS after the last record, got %#x", sig)
	}
}

// A failing query returns FAILURE and the session must accept RESET
// afterwards rather than dropping the connection.
func TestFailureThenResetRecovers(t *testing.T) {
	c, done := dial(t, fakeExec{err: errors.New("boom")})
	defer done()
	handshake(t, c)
	writeMsg(t, c, 0x01, map[string]any{})
	expectSig(t, c, 0x70)
	writeMsg(t, c, 0x10, "BAD", map[string]any{}, map[string]any{})
	if sig, _ := readMsgStruct(t, c); sig != 0x7F {
		t.Fatalf("expected FAILURE, got %#x", sig)
	}
	writeMsg(t, c, 0x0F) // RESET
	expectSig(t, c, 0x70)
}

// --- wire helpers ---------------------------------------------------------

func handshake(t *testing.T, c *testConn) {
	t.Helper()
	req := []byte{0x60, 0x60, 0xB0, 0x17}
	req = append(req, 0, 0, 4, 4)
	req = append(req, make([]byte, 12)...)
	if _, err := c.Write(req); err != nil {
		t.Fatal(err)
	}
	var resp [4]byte
	if _, err := io.ReadFull(c.r, resp[:]); err != nil {
		t.Fatal(err)
	}
}

func writeMsg(t *testing.T, c *testConn, sig byte, fields ...any) {
	t.Helper()
	var p Packer
	if err := p.WriteStruct(sig, fields...); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	bw := bufio.NewWriter(&buf)
	if err := writeMessage(bw, p.Bytes()); err != nil {
		t.Fatal(err)
	}
	if err := bw.Flush(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Write(buf.Bytes()); err != nil {
		t.Fatal(err)
	}
}

func readMsgStruct(t *testing.T, c *testConn) (byte, []any) {
	t.Helper()
	payload, err := readMessage(c.r)
	if err != nil {
		t.Fatal(err)
	}
	sig, fields, err := NewUnpacker(bytes.NewReader(payload)).ReadStruct()
	if err != nil {
		t.Fatal(err)
	}
	return sig, fields
}

func expectSig(t *testing.T, c *testConn, want byte) {
	t.Helper()
	sig, _ := readMsgStruct(t, c)
	if sig != want {
		t.Fatalf("expected signature %#x, got %#x", want, sig)
	}
}

// Bolt 4.3+ drivers propose a RANGE of versions, not a single one: the
// second byte says how many minor versions back the proposal reaches. An
// exact-equality match rejects every official driver.
func TestHandshakeAcceptsAVersionRange(t *testing.T) {
	cases := []struct {
		name string
		word []byte
		want uint32
	}{
		{"4.4 exactly", []byte{0, 0, 4, 4}, 0x0000_0404},
		{"4.4 back to 4.2", []byte{0, 2, 4, 4}, 0x0000_0404},
		{"4.3 back to 4.0", []byte{0, 3, 3, 4}, 0x0000_0304},
		{"5.4 back to 5.0", []byte{0, 4, 4, 5}, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, done := dial(t, fakeExec{})
			defer done()
			req := []byte{0x60, 0x60, 0xB0, 0x17}
			req = append(req, tc.word...)
			req = append(req, make([]byte, 12)...)
			if _, err := c.Write(req); err != nil {
				t.Fatal(err)
			}
			var resp [4]byte
			if _, err := io.ReadFull(c.r, resp[:]); err != nil {
				t.Fatal(err)
			}
			if got := binary.BigEndian.Uint32(resp[:]); got != tc.want {
				t.Errorf("negotiated %#08x, want %#08x", got, tc.want)
			}
		})
	}
}

// A NOOP (a bare 00 00) is a keep-alive, not a message. Decoding it as an
// empty payload takes the session into FAILURE on an idle connection.
func TestNoopChunkIsIgnored(t *testing.T) {
	c, done := dial(t, fakeExec{})
	defer done()
	handshake(t, c)
	if _, err := c.Write([]byte{0, 0}); err != nil { // NOOP
		t.Fatal(err)
	}
	writeMsg(t, c, 0x01, map[string]any{"user_agent": "test/1.0"}) // HELLO
	if sig, _ := readMsgStruct(t, c); sig != 0x70 {
		t.Fatalf("HELLO after a NOOP -> %#x, want SUCCESS", sig)
	}
}

// The managed-transaction driver APIs (executeRead / readTransaction) send
// BEGIN before RUN. Rejecting it leaves only bare auto-commit reachable.
func TestExplicitTransactionRunPullCommit(t *testing.T) {
	c, done := dial(t, fakeExec{})
	defer done()
	handshake(t, c)
	writeMsg(t, c, 0x01, map[string]any{})
	expectSig(t, c, 0x70)

	writeMsg(t, c, 0x11, map[string]any{}) // BEGIN
	expectSig(t, c, 0x70)
	writeMsg(t, c, 0x10, "RETURN 1", map[string]any{}, map[string]any{}) // RUN
	expectSig(t, c, 0x70)
	writeMsg(t, c, 0x3F, map[string]any{"n": int64(-1)}) // PULL
	for i := 0; i < 2; i++ {
		expectSig(t, c, 0x71)
	}
	expectSig(t, c, 0x70)
	writeMsg(t, c, 0x12, map[string]any{}) // COMMIT
	expectSig(t, c, 0x70)
}

// A PULL(n) ending exactly at the last row must report has_more=false: the
// old quota check (sent == n) said true and cost the client a wasted
// round-trip for an empty SUCCESS.
func TestPullEndingExactlyAtNReportsNoMore(t *testing.T) {
	c, done := dial(t, fakeExec{})
	defer done()
	handshake(t, c)
	writeMsg(t, c, 0x01, map[string]any{})
	expectSig(t, c, 0x70)
	writeMsg(t, c, 0x10, "RETURN 1", map[string]any{}, map[string]any{})
	expectSig(t, c, 0x70)
	writeMsg(t, c, 0x3F, map[string]any{"n": int64(2)}) // PULL exactly 2 of 2
	expectSig(t, c, 0x71)
	expectSig(t, c, 0x71)
	sig, fields := readMsgStruct(t, c)
	if sig != 0x70 {
		t.Fatalf("PULL -> %#x, want SUCCESS", sig)
	}
	if meta := fields[0].(map[string]any); meta["has_more"] != false {
		t.Errorf("has_more = %v after the exact last row, want false", meta["has_more"])
	}
}

// Paging through one row at a time must yield every row exactly once: the
// lookahead that proves has_more buffers the peeked row for the next PULL,
// and dropping it would skip a row while replaying it twice would duplicate.
func TestPullPagesWithoutLossOrDuplication(t *testing.T) {
	c, done := dial(t, fakeExec{})
	defer done()
	handshake(t, c)
	writeMsg(t, c, 0x01, map[string]any{})
	expectSig(t, c, 0x70)
	writeMsg(t, c, 0x10, "RETURN 1", map[string]any{}, map[string]any{})
	expectSig(t, c, 0x70)

	var got []int64
	for {
		writeMsg(t, c, 0x3F, map[string]any{"n": int64(1)})
		sig, fields := readMsgStruct(t, c)
		if sig == 0x71 { // RECORD
			got = append(got, fields[0].([]any)[0].(int64))
			sig, fields = readMsgStruct(t, c)
		}
		if sig != 0x70 {
			t.Fatalf("expected SUCCESS, got %#x", sig)
		}
		if more := fields[0].(map[string]any)["has_more"]; more == false {
			break
		}
	}
	if len(got) != 2 || got[0] != 1 || got[1] != 2 {
		t.Errorf("paged rows = %v, want [1 2] — the lookahead lost or duplicated a row", got)
	}
}

// DISCARD consumes the rows without emitting them, then reports success.
func TestDiscardConsumesWithoutRecords(t *testing.T) {
	c, done := dial(t, fakeExec{})
	defer done()
	handshake(t, c)
	writeMsg(t, c, 0x01, map[string]any{})
	expectSig(t, c, 0x70)
	writeMsg(t, c, 0x10, "RETURN 1", map[string]any{}, map[string]any{})
	expectSig(t, c, 0x70)
	writeMsg(t, c, 0x2F, map[string]any{"n": int64(-1)}) // DISCARD
	if sig, _ := readMsgStruct(t, c); sig != 0x70 {
		t.Fatalf("DISCARD -> %#x, want SUCCESS with no records", sig)
	}
}
