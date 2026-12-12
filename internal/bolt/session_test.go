package bolt

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"triegraph/internal/cypher"
	"triegraph/internal/exec"
	"triegraph/internal/qerr"
	"triegraph/internal/rpc"
)

// fakeExec returns one fixed row per statement. Its transactions are
// recorded in log (when set) so a test can check what the session did.
type fakeExec struct {
	err       error // every statement fails with it
	commitErr error // every commit fails with it
	log       *txLog
	// commitStarted, when set, is closed as a commit begins, which then
	// waits for commitGate.
	commitStarted chan struct{}
	commitGate    chan struct{}
}

func (f fakeExec) Run(context.Context, string, map[string]any) (Result, error) {
	if f.err != nil {
		return nil, f.err
	}
	return newRows(), nil
}

func (f fakeExec) Begin(_ context.Context, readOnly bool) (Tx, error) {
	tx := &fakeTx{ex: f, readOnly: readOnly}
	if f.log != nil {
		f.log.mu.Lock()
		f.log.txs = append(f.log.txs, tx)
		tx.id = len(f.log.txs)
		f.log.mu.Unlock()
	}
	return tx, nil
}

func newRows() *sliceResult {
	return &sliceResult{cols: []string{"n"}, rows: [][]any{{int64(1)}, {int64(2)}}}
}

// txLog records every transaction a fakeExec began, in order. Its mutex
// is the test's view of the server goroutine's writes.
type txLog struct {
	mu  sync.Mutex
	txs []*fakeTx
}

// snapshot copies each transaction's state under the log's lock.
func (l *txLog) snapshot() []fakeTx {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]fakeTx, len(l.txs))
	for i, tx := range l.txs {
		out[i] = fakeTx{id: tx.id, readOnly: tx.readOnly, runs: append([]string(nil), tx.runs...),
			committed: tx.committed, rolledBack: tx.rolledBack}
	}
	return out
}

type fakeTx struct {
	ex         fakeExec
	id         int
	readOnly   bool
	runs       []string
	committed  bool
	rolledBack bool
}

func (t *fakeTx) lock() func() {
	if t.ex.log == nil {
		return func() {}
	}
	t.ex.log.mu.Lock()
	return t.ex.log.mu.Unlock
}

func (t *fakeTx) Run(_ context.Context, q string, _ map[string]any) (Result, error) {
	defer t.lock()()
	t.runs = append(t.runs, q)
	if t.ex.err != nil {
		return nil, t.ex.err
	}
	if q == "BAD" {
		return nil, fmt.Errorf("syntax error at 1:1: bad query: %w", qerr.ErrSyntax)
	}
	return newRows(), nil
}

func (t *fakeTx) Commit(context.Context) (string, error) {
	if t.ex.commitStarted != nil {
		close(t.ex.commitStarted)
		<-t.ex.commitGate
	}
	defer t.lock()()
	if t.ex.commitErr != nil {
		t.rolledBack = true
		return "", t.ex.commitErr
	}
	t.committed = true
	return fmt.Sprintf("bm-%d", t.id), nil
}

func (t *fakeTx) Rollback(context.Context) error {
	defer t.lock()()
	t.rolledBack = true
	return nil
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

// --- transactions ---------------------------------------------------------

// hello opens a session ready for requests.
func hello(t *testing.T, ex Executor) (*testConn, func()) {
	t.Helper()
	c, done := dial(t, ex)
	handshake(t, c)
	writeMsg(t, c, sigHELLO, map[string]any{})
	expectSig(t, c, sigSUCCESS)
	return c, done
}

// meta reads one message, insists on its signature, and returns its
// metadata map.
func meta(t *testing.T, c *testConn, want byte) map[string]any {
	t.Helper()
	sig, fields := readMsgStruct(t, c)
	if sig != want {
		t.Fatalf("got %#x %v, want %#x", sig, fields, want)
	}
	if len(fields) == 0 {
		return nil
	}
	m, _ := fields[0].(map[string]any)
	return m
}

// pullAll sends PULL n=-1 and reads the two fixed records and the
// closing SUCCESS, returning its metadata.
func pullAll(t *testing.T, c *testConn) map[string]any {
	t.Helper()
	writeMsg(t, c, sigPULL, map[string]any{"n": int64(-1)})
	expectSig(t, c, sigRECORD)
	expectSig(t, c, sigRECORD)
	return meta(t, c, sigSUCCESS)
}

// Every statement between BEGIN and COMMIT runs in the one transaction
// BEGIN opened, and COMMIT commits it and answers its bookmark.
func TestBeginRunCommitUsesOneTx(t *testing.T) {
	log := &txLog{}
	c, done := hello(t, fakeExec{log: log})
	defer done()

	writeMsg(t, c, sigBEGIN, map[string]any{})
	expectSig(t, c, sigSUCCESS)
	for _, q := range []string{"CREATE (:A)", "MATCH (a:A) RETURN a"} {
		writeMsg(t, c, sigRUN, q, map[string]any{}, map[string]any{})
		expectSig(t, c, sigSUCCESS)
		pullAll(t, c)
	}
	// A statement nobody pulls is still the transaction's: the commit
	// drains it.
	writeMsg(t, c, sigRUN, "CREATE (:B)", map[string]any{}, map[string]any{})
	expectSig(t, c, sigSUCCESS)
	writeMsg(t, c, sigCOMMIT)
	m := meta(t, c, sigSUCCESS)

	txs := log.snapshot()
	if len(txs) != 1 {
		t.Fatalf("began %d transactions, want 1", len(txs))
	}
	tx := txs[0]
	if len(tx.runs) != 3 || !tx.committed || tx.rolledBack || tx.readOnly {
		t.Errorf("tx = %+v, want three statements, committed, read-write", tx)
	}
	if m["bookmark"] != "bm-1" {
		t.Errorf("COMMIT metadata = %v, want bookmark bm-1", m)
	}
}

// BEGIN with mode "r" opens a read-only transaction.
func TestBeginModeReadIsReadOnly(t *testing.T) {
	log := &txLog{}
	c, done := hello(t, fakeExec{log: log})
	defer done()
	writeMsg(t, c, sigBEGIN, map[string]any{"mode": "r"})
	expectSig(t, c, sigSUCCESS)
	writeMsg(t, c, sigROLLBACK)
	expectSig(t, c, sigSUCCESS)
	if txs := log.snapshot(); len(txs) != 1 || !txs[0].readOnly || !txs[0].rolledBack {
		t.Errorf("txs = %+v, want one read-only transaction, rolled back", txs)
	}
}

// After a statement fails inside a transaction, everything but RESET and
// ROLLBACK is IGNORED, as in Neo4j, and nothing commits.
func TestAFailureMakesTheTransactionFailedUntilReset(t *testing.T) {
	for _, end := range []byte{sigROLLBACK, sigRESET} {
		t.Run(fmt.Sprintf("%#x", end), func(t *testing.T) {
			log := &txLog{}
			c, done := hello(t, fakeExec{log: log})
			defer done()
			writeMsg(t, c, sigBEGIN, map[string]any{})
			expectSig(t, c, sigSUCCESS)
			writeMsg(t, c, sigRUN, "BAD", map[string]any{}, map[string]any{})
			if m := meta(t, c, sigFAILURE); m["code"] != "Neo.ClientError.Statement.SyntaxError" {
				t.Errorf("FAILURE code = %v", m["code"])
			}
			writeMsg(t, c, sigRUN, "RETURN 1", map[string]any{}, map[string]any{})
			expectSig(t, c, sigIGNORED)
			writeMsg(t, c, sigCOMMIT)
			expectSig(t, c, sigIGNORED)
			writeMsg(t, c, end)
			expectSig(t, c, sigSUCCESS)

			txs := log.snapshot()
			if len(txs) != 1 || txs[0].committed || !txs[0].rolledBack || len(txs[0].runs) != 1 {
				t.Fatalf("txs = %+v, want one transaction, one statement, rolled back", txs)
			}
			// The session is usable again, outside any transaction.
			writeMsg(t, c, sigRUN, "RETURN 1", map[string]any{}, map[string]any{})
			expectSig(t, c, sigSUCCESS)
			pullAll(t, c)
		})
	}
}

// A bare RUN is its own transaction, committed once its result is fully
// consumed -- by PULL or by DISCARD -- and before the final SUCCESS, which
// carries the bookmark.
func TestAutoCommitCommitsWhenThePullDrains(t *testing.T) {
	t.Run("pull", func(t *testing.T) {
		log := &txLog{}
		c, done := hello(t, fakeExec{log: log})
		defer done()
		writeMsg(t, c, sigRUN, "CREATE (:A)", map[string]any{}, map[string]any{})
		expectSig(t, c, sigSUCCESS)
		writeMsg(t, c, sigPULL, map[string]any{"n": int64(1)})
		expectSig(t, c, sigRECORD)
		if m := meta(t, c, sigSUCCESS); m["has_more"] != true || m["bookmark"] != nil {
			t.Fatalf("first page = %v, want has_more and no bookmark", m)
		}
		if txs := log.snapshot(); len(txs) != 1 || txs[0].committed {
			t.Fatalf("txs = %+v: committed before the result drained", txs)
		}
		writeMsg(t, c, sigPULL, map[string]any{"n": int64(1)})
		expectSig(t, c, sigRECORD)
		m := meta(t, c, sigSUCCESS)
		if m["has_more"] != false || m["bookmark"] != "bm-1" {
			t.Errorf("last page = %v, want has_more false and bookmark bm-1", m)
		}
		if txs := log.snapshot(); !txs[0].committed {
			t.Errorf("txs = %+v: the drained auto-commit did not commit", txs)
		}
	})
	t.Run("discard", func(t *testing.T) {
		log := &txLog{}
		c, done := hello(t, fakeExec{log: log})
		defer done()
		writeMsg(t, c, sigRUN, "CREATE (:A)", map[string]any{}, map[string]any{})
		expectSig(t, c, sigSUCCESS)
		writeMsg(t, c, sigDISCARD, map[string]any{"n": int64(-1)})
		if m := meta(t, c, sigSUCCESS); m["bookmark"] != "bm-1" {
			t.Errorf("DISCARD metadata = %v, want bookmark bm-1", m)
		}
		if txs := log.snapshot(); len(txs) != 1 || !txs[0].committed {
			t.Errorf("txs = %+v, want one committed transaction", txs)
		}
	})
	t.Run("a failed commit fails the PULL", func(t *testing.T) {
		c, done := hello(t, fakeExec{commitErr: fmt.Errorf("x: %w", exec.ErrConflict)})
		defer done()
		writeMsg(t, c, sigRUN, "CREATE (:A)", map[string]any{}, map[string]any{})
		expectSig(t, c, sigSUCCESS)
		writeMsg(t, c, sigPULL, map[string]any{"n": int64(-1)})
		expectSig(t, c, sigRECORD)
		expectSig(t, c, sigRECORD)
		if m := meta(t, c, sigFAILURE); m["code"] != "Neo.TransientError.Transaction.DeadlockDetected" {
			t.Errorf("FAILURE = %v", m)
		}
	})
}

// A connection that goes away mid-transaction -- explicit, or an
// auto-commit whose result was never drained -- rolls it back.
func TestADroppedConnectionRollsBack(t *testing.T) {
	for _, explicit := range []bool{true, false} {
		t.Run(fmt.Sprintf("explicit=%v", explicit), func(t *testing.T) {
			log := &txLog{}
			c, done := hello(t, fakeExec{log: log})
			defer done()
			if explicit {
				writeMsg(t, c, sigBEGIN, map[string]any{})
				expectSig(t, c, sigSUCCESS)
			}
			writeMsg(t, c, sigRUN, "CREATE (:A)", map[string]any{}, map[string]any{})
			expectSig(t, c, sigSUCCESS)
			_ = c.Close()

			deadline := time.Now().Add(5 * time.Second)
			for {
				txs := log.snapshot()
				if len(txs) == 1 && txs[0].rolledBack {
					if txs[0].committed {
						t.Fatal("a dropped transaction committed")
					}
					return
				}
				if time.Now().After(deadline) {
					t.Fatalf("txs = %+v: not rolled back after the connection dropped", txs)
				}
				time.Sleep(10 * time.Millisecond)
			}
		})
	}
}

// A write conflict at COMMIT is a TransientError the drivers retry.
func TestConflictMapsToATransientError(t *testing.T) {
	c, done := hello(t, fakeExec{commitErr: fmt.Errorf("server: %w: kv", exec.ErrConflict)})
	defer done()
	writeMsg(t, c, sigBEGIN, map[string]any{})
	expectSig(t, c, sigSUCCESS)
	writeMsg(t, c, sigRUN, "CREATE (:A)", map[string]any{}, map[string]any{})
	expectSig(t, c, sigSUCCESS)
	writeMsg(t, c, sigCOMMIT)
	if m := meta(t, c, sigFAILURE); m["code"] != "Neo.TransientError.Transaction.DeadlockDetected" {
		t.Errorf("COMMIT FAILURE = %v", m)
	}
	writeMsg(t, c, sigRESET)
	expectSig(t, c, sigSUCCESS)
}

// DELETE of a node that still has relationships fails the statement as
// Neo4j fails it: a ClientError (the client's mistake, never retried), not
// the DatabaseError the M5-1 driver gate found it reported as.
func TestDeletingAConnectedNodeIsAConstraintViolation(t *testing.T) {
	c, done := hello(t, fakeExec{err: fmt.Errorf("server: statement: %w", exec.ErrVertexHasEdges)})
	defer done()
	writeMsg(t, c, sigBEGIN, map[string]any{})
	expectSig(t, c, sigSUCCESS)
	writeMsg(t, c, sigRUN, "MATCH (n) DELETE n", map[string]any{}, map[string]any{})
	if m := meta(t, c, sigFAILURE); m["code"] != "Neo.ClientError.Schema.ConstraintValidationFailed" {
		t.Errorf("RUN FAILURE = %v", m)
	}
	writeMsg(t, c, sigRESET)
	expectSig(t, c, sigSUCCESS)
}

// classify maps each transaction error to the code that tells a driver
// whether to retry.
func TestClassifyMapsTransactionErrors(t *testing.T) {
	wrap := func(err error) error { return fmt.Errorf("server: something: %w", err) }
	_, parseErr := cypher.Parse("MATCH (a RETURN a")
	if !errors.Is(parseErr, qerr.ErrSyntax) {
		t.Fatalf("a parse failure = %v, want qerr.ErrSyntax", parseErr)
	}
	cases := []struct {
		err  error
		want string
	}{
		{wrap(parseErr), "Neo.ClientError.Statement.SyntaxError"},
		{wrap(exec.ErrConflict), "Neo.TransientError.Transaction.DeadlockDetected"},
		{wrap(exec.ErrTransient), "Neo.TransientError.Transaction.Outdated"},
		{wrap(rpc.ErrReadGateTimeout), "Neo.TransientError.Transaction.LockAcquisitionTimeout"},
		// A remote read gate's timeout, as it arrives: a gRPC status whose
		// detail marks it, decoded on this side of the wire.
		{fmt.Errorf("server: read partition 2 on node 2: %w", rpc.FromWire(readGateWire(t))),
			"Neo.TransientError.Transaction.LockAcquisitionTimeout"},
		// The same text without the detail is not one.
		{fmt.Errorf("server: %w", status.Error(codes.DeadlineExceeded, rpc.ErrReadGateTimeout.Error())),
			"Neo.DatabaseError.Statement.ExecutionFailed"},
		{wrap(exec.ErrCommitUnknown), "Neo.DatabaseError.Transaction.TransactionCommitFailed"},
		{wrap(exec.ErrTxnTooLarge), "Neo.ClientError.General.TransactionOutOfMemoryError"},
		{wrap(exec.ErrWritesUnsupported), "Neo.ClientError.Statement.NotSupported"},
		{wrap(exec.ErrReadOnly), "Neo.ClientError.Statement.AccessMode"},
		{wrap(exec.ErrVertexHasEdges), "Neo.ClientError.Schema.ConstraintValidationFailed"},
		// The parser's errors (cypher.Error) unwrap to qerr.ErrSyntax, and
		// are matched by it, not by their text: the statement's fault, never
		// a database error.
		{fmt.Errorf("server: %w", qerr.ErrSyntax), "Neo.ClientError.Statement.SyntaxError"},
		// A runtime error that merely QUOTES parser text is not one.
		{errors.New("kv: key \"syntax error at 1:7\" not found"), "Neo.DatabaseError.Statement.ExecutionFailed"},
		{errors.New("procs: unsupported feature at 3:1 in stored text"), "Neo.DatabaseError.Statement.ExecutionFailed"},
		{errors.New("plan: unknown variable"), "Neo.ClientError.Statement.SemanticError"},
		{errors.New("disk on fire"), "Neo.DatabaseError.Statement.ExecutionFailed"},
	}
	for _, tc := range cases {
		if got := classify(tc.err); got != tc.want {
			t.Errorf("classify(%v) = %s, want %s", tc.err, got, tc.want)
		}
	}
}

// readGateWire is a read-gate timeout as a serving node sends it.
func readGateWire(t *testing.T) error {
	t.Helper()
	st, err := status.New(codes.DeadlineExceeded, "rpc: partition 2 at 9: read gate timed out").
		WithDetails(&errdetails.ErrorInfo{Reason: rpc.ReadGateReason, Domain: "triegraph"})
	if err != nil {
		t.Fatal(err)
	}
	return st.Err()
}

// BEGIN and COMMIT no longer carry the old not-atomic warning: the
// transaction is real.
func TestNoExplicitTxWarningIsSent(t *testing.T) {
	c, done := hello(t, fakeExec{})
	defer done()
	writeMsg(t, c, sigBEGIN, map[string]any{})
	if m := meta(t, c, sigSUCCESS); len(m) != 0 {
		t.Errorf("BEGIN metadata = %v, want none", m)
	}
	writeMsg(t, c, sigCOMMIT)
	if m := meta(t, c, sigSUCCESS); m["triegraph_explicit_tx"] != nil {
		t.Errorf("COMMIT metadata = %v, still warns", m)
	}
}

// waitFor polls the log until cond holds of its single transaction.
func waitFor(t *testing.T, log *txLog, what string, cond func(fakeTx) bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		txs := log.snapshot()
		if len(txs) == 1 && cond(txs[0]) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("txs = %+v: %s", txs, what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A connection dropped while COMMIT is deciding does not interrupt it:
// the commit runs to its decision, and nothing rolls it back afterwards.
// Writes are buffered until COMMIT, so this -- not a drop between
// statements -- is the window in which a transaction holds locks.
func TestADropDuringCommitLetsItDecide(t *testing.T) {
	log := &txLog{}
	started, gate := make(chan struct{}), make(chan struct{})
	c, done := hello(t, fakeExec{log: log, commitStarted: started, commitGate: gate})
	defer done()
	writeMsg(t, c, sigBEGIN, map[string]any{})
	expectSig(t, c, sigSUCCESS)
	writeMsg(t, c, sigRUN, "CREATE (:A)", map[string]any{}, map[string]any{})
	expectSig(t, c, sigSUCCESS)
	writeMsg(t, c, sigCOMMIT)
	<-started
	_ = c.Close()
	close(gate)

	waitFor(t, log, "the commit did not complete", func(tx fakeTx) bool { return tx.committed })
	// Give the session time to notice the closed connection and end.
	time.Sleep(100 * time.Millisecond)
	if tx := log.snapshot()[0]; tx.rolledBack {
		t.Errorf("tx = %+v: rolled back after its commit", tx)
	}
}

// An auto-commit whose result was not drained never reached its commit
// point: a new RUN, or RESET, rolls it back.
func TestAnAbandonedAutoCommitRollsBack(t *testing.T) {
	for _, next := range []byte{sigRUN, sigRESET} {
		t.Run(fmt.Sprintf("%#x", next), func(t *testing.T) {
			log := &txLog{}
			c, done := hello(t, fakeExec{log: log})
			defer done()
			writeMsg(t, c, sigRUN, "CREATE (:A)", map[string]any{}, map[string]any{})
			expectSig(t, c, sigSUCCESS)
			writeMsg(t, c, sigPULL, map[string]any{"n": int64(1)})
			expectSig(t, c, sigRECORD)
			if m := meta(t, c, sigSUCCESS); m["has_more"] != true {
				t.Fatalf("PULL 1 = %v, want has_more", m)
			}
			if next == sigRUN {
				writeMsg(t, c, sigRUN, "RETURN 1", map[string]any{}, map[string]any{})
			} else {
				writeMsg(t, c, sigRESET)
			}
			expectSig(t, c, sigSUCCESS)
			txs := log.snapshot()
			if len(txs) == 0 || txs[0].committed || !txs[0].rolledBack {
				t.Errorf("txs = %+v: the abandoned auto-commit was not rolled back", txs)
			}
		})
	}
}

// GOODBYE mid-transaction rolls it back.
func TestGoodbyeRollsBack(t *testing.T) {
	log := &txLog{}
	c, done := hello(t, fakeExec{log: log})
	defer done()
	writeMsg(t, c, sigBEGIN, map[string]any{})
	expectSig(t, c, sigSUCCESS)
	writeMsg(t, c, sigRUN, "CREATE (:A)", map[string]any{}, map[string]any{})
	expectSig(t, c, sigSUCCESS)
	writeMsg(t, c, sigGOODBYE)
	waitFor(t, log, "GOODBYE did not roll back", func(tx fakeTx) bool { return tx.rolledBack && !tx.committed })
}

// In FAILED with no transaction open, ROLLBACK is IGNORED like anything
// else but RESET.
func TestRollbackOutsideATransactionIsIgnoredWhenFailed(t *testing.T) {
	c, done := hello(t, fakeExec{})
	defer done()
	writeMsg(t, c, sigRUN, "BAD", map[string]any{}, map[string]any{})
	expectSig(t, c, sigFAILURE)
	writeMsg(t, c, sigROLLBACK)
	expectSig(t, c, sigIGNORED)
	writeMsg(t, c, sigRESET)
	expectSig(t, c, sigSUCCESS)
}

// A commit whose outcome is unknown is a DatabaseError, which no driver
// retries: a retry could apply it twice.
func TestAnUnknownCommitOutcomeIsNotRetryable(t *testing.T) {
	c, done := hello(t, fakeExec{commitErr: fmt.Errorf("server: %w", exec.ErrCommitUnknown)})
	defer done()
	writeMsg(t, c, sigBEGIN, map[string]any{})
	expectSig(t, c, sigSUCCESS)
	writeMsg(t, c, sigRUN, "CREATE (:A)", map[string]any{}, map[string]any{})
	expectSig(t, c, sigSUCCESS)
	writeMsg(t, c, sigCOMMIT)
	if m := meta(t, c, sigFAILURE); m["code"] != "Neo.DatabaseError.Transaction.TransactionCommitFailed" {
		t.Errorf("COMMIT FAILURE = %v", m)
	}
}

// In an explicit transaction a second RUN leaves the first's result open,
// and PULL's qid says whose rows it wants (Bolt 4.x). The JavaScript driver
// pages several results at once this way.
func TestAPullNamesItsStatement(t *testing.T) {
	c, done := hello(t, fakeExec{})
	defer done()
	run := func(want int64) {
		t.Helper()
		writeMsg(t, c, sigRUN, "MATCH (n) RETURN n", map[string]any{}, map[string]any{})
		if m := meta(t, c, sigSUCCESS); m["qid"] != want {
			t.Fatalf("RUN metadata = %v, want qid %d", m, want)
		}
	}
	pull := func(n, qid int64, more bool, want ...int64) {
		t.Helper()
		writeMsg(t, c, sigPULL, map[string]any{"n": n, "qid": qid})
		for _, w := range want {
			sig, f := readMsgStruct(t, c)
			if sig != sigRECORD || f[0].([]any)[0] != w {
				t.Fatalf("PULL qid %d: %#x %v, want row %d", qid, sig, f, w)
			}
		}
		if m := meta(t, c, sigSUCCESS); m["has_more"] != more {
			t.Fatalf("PULL qid %d: %v, want has_more %v", qid, m, more)
		}
	}
	writeMsg(t, c, sigBEGIN, map[string]any{})
	expectSig(t, c, sigSUCCESS)
	run(0)
	pull(1, -1, true, 1)
	run(1)
	pull(1, -1, true, 1)
	pull(-1, 0, false, 2)
	pull(-1, 1, false, 2)
	writeMsg(t, c, sigPULL, map[string]any{"n": int64(-1), "qid": int64(0)})
	expectSig(t, c, sigFAILURE)
}
