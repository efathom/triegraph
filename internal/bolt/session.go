package bolt

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"

	"triegraph/internal/exec"
	"triegraph/internal/qerr"
	"triegraph/internal/rpc"
)

// conn is one Bolt session: HELLO, then a RUN/PULL loop, optionally inside
// an explicit transaction.
type conn struct {
	rw      *bufio.ReadWriter
	ex      Executor
	ctx     context.Context
	nc      net.Conn
	version Version

	// streams are the results still being pulled, by query id. Outside an
	// explicit transaction there is at most one: the last RUN's. Inside,
	// every RUN's, until it is drained. lastQID is the last RUN's id.
	streams map[int64]*stream
	lastQID int64
	// failed is the FAILED state: everything but RESET (and, in an
	// explicit transaction, ROLLBACK) is IGNORED.
	failed bool
	hello  bool // HELLO has been accepted
	// tx is the explicit transaction, between BEGIN and COMMIT/ROLLBACK.
	tx Tx
	// auto is the last bare RUN's own transaction, until its result is
	// drained (and it commits) or abandoned (and it rolls back).
	auto Tx
}

// stream is one statement's result.
type stream struct {
	res Result
	// pending is the one-row lookahead buffered by the previous PULL (see
	// pull): the peek that proved has_more without consuming the row.
	pending     []any
	havePending bool
}

func (c *conn) serve() error {
	// However the session ends -- GOODBYE, a dropped connection, a
	// protocol error, shutdown -- an open transaction rolls back.
	defer func() {
		c.rollbackTx()
		c.rollbackAuto()
	}()
	for {
		if c.nc != nil {
			_ = c.nc.SetReadDeadline(time.Now().Add(IdleTimeout))
		}
		payload, err := readMessage(c.rw.Reader)
		if err != nil {
			return err
		}
		if c.nc != nil {
			_ = c.nc.SetReadDeadline(time.Time{})
		}
		sig, fields, err := NewUnpacker(bytes.NewReader(payload)).ReadStruct()
		if err != nil {
			return c.fail("Neo.ClientError.Request.Invalid", err.Error())
		}
		if c.failed && !c.acceptedWhenFailed(sig) {
			// Bolt requires everything after a failure to be ignored until
			// the client resets (or, in a transaction, rolls back), as
			// Neo4j does; answering normally would desynchronize it.
			if err := c.send(sigIGNORED); err != nil {
				return err
			}
			continue
		}
		if !c.hello && sig != sigHELLO && sig != sigGOODBYE {
			return c.fail("Neo.ClientError.Request.Invalid",
				"expected HELLO as the first message")
		}
		switch sig {
		case sigHELLO:
			c.hello = true
			err = c.send(sigSUCCESS, map[string]any{
				"server":        fmt.Sprintf("Triegraph/1.0 (Bolt %d.%d)", c.version.Major, c.version.Minor),
				"connection_id": "bolt-1",
			})
		case sigRUN:
			err = c.run(fields)
		case sigPULL:
			err = c.pull(fields, true)
		case sigDISCARD:
			err = c.pull(fields, false)
		case sigBEGIN:
			err = c.begin(fields)
		case sigCOMMIT:
			err = c.commit()
		case sigROLLBACK:
			err = c.rollback()
		case sigRESET:
			c.releaseResult()
			c.rollbackTx()
			c.rollbackAuto()
			c.failed = false
			err = c.send(sigSUCCESS, map[string]any{})
		case sigGOODBYE:
			return nil
		default:
			err = c.fail("Neo.ClientError.Request.Invalid",
				fmt.Sprintf("unsupported message %#x", sig))
		}
		if err != nil {
			return err
		}
	}
}

// acceptedWhenFailed reports whether the FAILED state answers sig rather
// than ignoring it: RESET, GOODBYE, and ROLLBACK of a transaction.
func (c *conn) acceptedWhenFailed(sig byte) bool {
	switch sig {
	case sigRESET, sigGOODBYE:
		return true
	case sigROLLBACK:
		return c.tx != nil
	}
	return false
}

// begin opens an explicit transaction: every RUN until COMMIT or ROLLBACK
// runs in it. BEGIN's metadata mode "r" makes it read-only.
func (c *conn) begin(fields []any) error {
	if c.tx != nil {
		return c.fail("Neo.ClientError.Request.Invalid", "already in a transaction")
	}
	c.releaseResult()
	c.rollbackAuto()
	tx, err := c.ex.Begin(c.ctx, readOnly(fields, 0))
	if err != nil {
		return c.fail(classify(err), err.Error())
	}
	c.tx = tx
	return c.send(sigSUCCESS, map[string]any{})
}

// commit lands the explicit transaction. Its SUCCESS is sent only once
// the commit is decided, and carries the commit's bookmark. A failed
// commit committed nothing (or, ErrCommitUnknown, cannot say), and the
// transaction is over either way.
func (c *conn) commit() error {
	if c.tx == nil {
		return c.fail("Neo.ClientError.Request.Invalid", "COMMIT outside a transaction")
	}
	c.releaseResult()
	tx := c.tx
	// Out of the session before it commits: whatever happens next, the
	// session's teardown must not roll back a commit that may be landing.
	c.tx = nil
	// Deliberately run to its decision. c.ctx is the server's context,
	// which a dropped connection does not cancel: once COMMIT has begun
	// to lock rows, abandoning it midway would leave them locked until
	// their TTL, so a client that goes away now gets an outcome it never
	// hears, as with any commit whose reply is lost.
	bookmark, err := tx.Commit(c.ctx)
	if err != nil {
		return c.fail(classify(err), err.Error())
	}
	return c.send(sigSUCCESS, map[string]any{"bookmark": bookmark})
}

// rollback abandons the explicit transaction. It is the one message, with
// RESET, that a failed transaction accepts, and it clears the failure.
func (c *conn) rollback() error {
	if c.tx == nil {
		return c.fail("Neo.ClientError.Request.Invalid", "ROLLBACK outside a transaction")
	}
	c.releaseResult()
	c.rollbackTx()
	c.failed = false
	return c.send(sigSUCCESS, map[string]any{})
}

// readOnly reports whether the metadata map at fields[i] asks for mode
// "r", as BEGIN's and an auto-commit RUN's do.
func readOnly(fields []any, i int) bool {
	if len(fields) <= i {
		return false
	}
	m, _ := fields[i].(map[string]any)
	return m["mode"] == "r"
}

// run executes a statement: in the explicit transaction if there is one,
// otherwise in an auto-commit transaction of its own, committed when its
// result is fully consumed (see pull).
func (c *conn) run(fields []any) error {
	if len(fields) < 1 {
		return c.fail("Neo.ClientError.Request.Invalid", "RUN needs a query")
	}
	q, ok := fields[0].(string)
	if !ok {
		return c.fail("Neo.ClientError.Request.Invalid", "RUN query must be a string")
	}
	params := map[string]any{}
	if len(fields) > 1 {
		if m, ok := fields[1].(map[string]any); ok {
			params = m
		}
	}
	tx := c.tx
	if tx == nil {
		c.releaseResult()
		// The previous auto-commit's result was abandoned undrained, so it
		// never reached its commit point.
		c.rollbackAuto()
		auto, err := c.ex.Begin(c.ctx, readOnly(fields, 2))
		if err != nil {
			return c.fail(classify(err), err.Error())
		}
		c.auto = auto
		tx = auto
	}
	res, err := tx.Run(c.ctx, q, params)
	if err != nil {
		return c.fail(classify(err), err.Error())
	}
	if len(c.streams) == 0 {
		c.lastQID = 0
	} else {
		c.lastQID++
	}
	if c.streams == nil {
		c.streams = map[int64]*stream{}
	}
	c.streams[c.lastQID] = &stream{res: res}
	cols := make([]any, len(res.Columns()))
	for i, s := range res.Columns() {
		cols[i] = s
	}
	return c.send(sigSUCCESS, map[string]any{"fields": cols, "qid": c.lastQID})
}

// pull streams up to n rows. emit==false is DISCARD: the rows are consumed
// and thrown away, which is not the same as closing the result — the client
// may still be paging through it. The metadata's qid names the statement,
// by the id its RUN was answered with; absent or -1, the last one.
func (c *conn) pull(fields []any, emit bool) error {
	n := int64(-1) // -1 means "all"
	qid := int64(-1)
	if len(fields) > 0 {
		if m, ok := fields[0].(map[string]any); ok {
			if v, ok := m["n"].(int64); ok {
				n = v
			}
			if v, ok := m["qid"].(int64); ok {
				qid = v
			}
		}
	}
	if qid < 0 {
		qid = c.lastQID
	}
	st := c.streams[qid]
	if st == nil {
		return c.fail("Neo.ClientError.Request.Invalid", "PULL without RUN")
	}
	sent := int64(0)
	// nextRow yields the next unconsumed row, replaying the lookahead
	// buffered by the previous PULL first.
	nextRow := func() ([]any, bool) {
		if st.havePending {
			st.havePending = false
			return st.pending, true
		}
		if !st.res.Next() {
			return nil, false
		}
		return st.res.Row(), true
	}
	for n < 0 || sent < n {
		row, ok := nextRow()
		if !ok {
			break
		}
		sent++
		if !emit {
			continue
		}
		vals := make([]any, len(row))
		copy(vals, row)
		if err := c.send(sigRECORD, vals); err != nil {
			return err
		}
	}
	if err := st.res.Err(); err != nil {
		// A mid-stream failure must not look like a clean end of results.
		return c.fail(classify(err), err.Error())
	}
	// A PULL(n) that fills its quota cannot tell "exactly n rows" from "n
	// of many" without looking one row further — and reporting has_more on
	// an exhausted result costs the client a wasted round-trip for an empty
	// SUCCESS. Peek that row and buffer it: the next PULL replays it first
	// (counted against its own n), so the peek consumes nothing.
	hasMore := false
	if n >= 0 && sent == n {
		if row, ok := nextRow(); ok {
			st.pending = append([]any(nil), row...)
			st.havePending = true
			hasMore = true
		}
		if err := st.res.Err(); err != nil {
			return c.fail(classify(err), err.Error())
		}
	}
	meta := map[string]any{"has_more": hasMore}
	if !hasMore {
		delete(c.streams, qid)
		// An auto-commit's result is drained: its commit point, before
		// the SUCCESS that tells the client the statement is done.
		if auto := c.auto; auto != nil {
			c.auto = nil
			bookmark, err := auto.Commit(c.ctx)
			if err != nil {
				return c.fail(classify(err), err.Error())
			}
			meta["bookmark"] = bookmark
		}
	}
	return c.send(sigSUCCESS, meta)
}

// classify maps an executor error onto the Bolt status code a driver keys
// its retry logic on. Reporting a storage failure as a syntax error tells
// the driver not to retry something it should, and reporting a syntax error
// as a database error makes it retry something that will never succeed.
//
// The drivers retry every TransientError (the Go driver bar Terminated and
// LockClientStopped) and no DatabaseError or ClientError beyond a few
// cluster-routing codes.
func classify(err error) string {
	msg := err.Error()
	switch {
	case errors.Is(err, exec.ErrCommitUnknown):
		// First: whatever else it wraps, a commit that may have landed
		// must not be retried blindly, or it could apply twice. A
		// DatabaseError is retried by no driver.
		return "Neo.DatabaseError.Transaction.TransactionCommitFailed"
	case errors.Is(err, exec.ErrConflict):
		return "Neo.TransientError.Transaction.DeadlockDetected"
	case errors.Is(err, rpc.ErrReadGateTimeout):
		// A remote read gate's timeout matches too: rpc.FromWire restores
		// the sentinel from its status detail on this side of the wire.
		return "Neo.TransientError.Transaction.LockAcquisitionTimeout"
	case errors.Is(err, exec.ErrTransient):
		return "Neo.TransientError.Transaction.Outdated"
	case errors.Is(err, exec.ErrTxnTooLarge):
		return "Neo.ClientError.General.TransactionOutOfMemoryError"
	case errors.Is(err, exec.ErrWritesUnsupported):
		return "Neo.ClientError.Statement.NotSupported"
	case errors.Is(err, exec.ErrReadOnly):
		return "Neo.ClientError.Statement.AccessMode"
	case errors.Is(err, exec.ErrVertexHasEdges):
		// Neo4j's own code for DELETE of a node that still has
		// relationships: the client's mistake, which no retry fixes.
		return "Neo.ClientError.Schema.ConstraintValidationFailed"
	case errors.Is(err, qerr.ErrSyntax):
		// cypher.Error unwraps to it. Matched by sentinel, not by text: a
		// runtime error that quotes parser text is not the statement's
		// fault, and qerr imports nothing, so the generated parser stays out
		// of this package.
		return "Neo.ClientError.Statement.SyntaxError"
	case strings.Contains(msg, "plan:"):
		return "Neo.ClientError.Statement.SemanticError"
	default:
		return "Neo.DatabaseError.Statement.ExecutionFailed"
	}
}

// fail answers FAILURE and moves the session to FAILED. An auto-commit
// transaction ends with it, rolled back; an explicit one stays open,
// failed, until ROLLBACK or RESET.
func (c *conn) fail(code, msg string) error {
	c.failed = true
	c.releaseResult()
	c.rollbackAuto()
	return c.send(sigFAILURE, map[string]any{"code": code, "message": msg})
}

func (c *conn) send(sig byte, fields ...any) error {
	var p Packer
	if err := p.WriteStruct(sig, fields...); err != nil {
		return err
	}
	if err := writeMessage(c.rw.Writer, p.Bytes()); err != nil {
		return err
	}
	return c.rw.Flush()
}

// releaseResult lets go of every streaming result. None is closed here:
// its transaction owns it, and a commit drains what nobody pulled.
func (c *conn) releaseResult() {
	c.streams = nil
}

// rollbackTx and rollbackAuto end the explicit and the auto-commit
// transaction, if any. They run under a context that outlives the
// server's: a session cut off by shutdown still releases what it holds.
func (c *conn) rollbackTx() {
	if c.tx != nil {
		_ = c.tx.Rollback(context.WithoutCancel(c.ctx))
		c.tx = nil
	}
}

func (c *conn) rollbackAuto() {
	if c.auto != nil {
		_ = c.auto.Rollback(context.WithoutCancel(c.ctx))
		c.auto = nil
	}
}
