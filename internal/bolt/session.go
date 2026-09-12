package bolt

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"net"
	"strings"
	"time"
)

// conn is one Bolt session: HELLO, then a RUN/PULL loop, optionally inside
// an explicit transaction.
type conn struct {
	rw      *bufio.ReadWriter
	ex      Executor
	ctx     context.Context
	nc      net.Conn
	version Version

	res    Result // the streaming result of the last RUN
	failed bool   // in FAILURE state: everything but RESET is IGNORED
	inTx   bool   // between BEGIN and COMMIT/ROLLBACK
	hello  bool   // HELLO has been accepted

	// pending is the one-row lookahead buffered by the previous PULL (see
	// pull): the peek that proved has_more without consuming the row.
	pending     []any
	havePending bool
}

func (c *conn) serve() error {
	defer c.closeResult()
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
		if c.failed && sig != sigRESET && sig != sigGOODBYE {
			// Bolt requires everything after a failure to be ignored until
			// the client resets; answering normally would desynchronize it.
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
			err = c.begin()
		case sigCOMMIT:
			err = c.commit()
		case sigROLLBACK:
			err = c.rollback()
		case sigRESET:
			c.closeResult()
			c.failed = false
			c.inTx = false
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

// explicitTxWarning is sent in the SUCCESS metadata of BEGIN and COMMIT.
// Explicit transactions are accepted so driver managed-transaction APIs
// work, but statements inside them auto-commit one at a time: reads are
// per-statement snapshots and COMMIT acknowledges without atomicity.
const explicitTxWarning = "accepted but not atomic: statements auto-commit one at a time; see server docs"

// begin opens an explicit transaction.
//
// It is a NO-OP, and that is a known false promise rather than an oversight.
// Accepting BEGIN matters: the driver APIs everyone actually uses
// (executeRead, executeWrite, readTransaction, the managed-transaction
// helpers) send it, and rejecting it makes the server reachable only through
// bare auto-commit run(). So it is accepted and nothing happens.
//
// What that costs, stated plainly:
//
//   - Reads inside an explicit transaction are per-statement snapshots, not
//     one snapshot. Two reads of the same key in one transaction can differ.
//   - Writes inside an explicit transaction are auto-committed one statement
//     at a time, and COMMIT then reports success for an atomicity that was
//     never provided. A driver's managed write transaction is acknowledged
//     as having committed atomically; it did not.
//
// M2-5 built real snapshot isolation and Percolator 2PC, but this surface
// cannot reach them yet, and two owned gaps are why. internal/exec still
// reads the DIRECT keyspace rather than txn's, so there is no transactional
// read to scope; and in cluster mode a query reads remote partitions live at
// each replica's own applied index, so even pinning a local snapshot would
// scope only the base partition. Both are recorded in
// IMPLEMENTATION-STATUS.md as unclaimed. Closing either one alone does not
// make an honest transaction here; closing both does.
//
// Until then the wire is explicit: BEGIN and COMMIT carry a
// triegraph_explicit_tx warning in their SUCCESS metadata, so a client that
// inspects what it was told never mistakes this for atomicity. Drivers
// ignore unknown metadata keys, which is what makes the warning safe to
// send; the code comment above is what makes it honest to keep.
func (c *conn) begin() error {
	if c.inTx {
		return c.fail("Neo.ClientError.Request.Invalid", "already in a transaction")
	}
	c.closeResult()
	c.inTx = true
	return c.send(sigSUCCESS, map[string]any{"triegraph_explicit_tx": explicitTxWarning})
}

func (c *conn) commit() error {
	if !c.inTx {
		return c.fail("Neo.ClientError.Request.Invalid", "COMMIT outside a transaction")
	}
	c.closeResult()
	c.inTx = false
	return c.send(sigSUCCESS, map[string]any{"triegraph_explicit_tx": explicitTxWarning})
}

func (c *conn) rollback() error {
	if !c.inTx {
		return c.fail("Neo.ClientError.Request.Invalid", "ROLLBACK outside a transaction")
	}
	c.closeResult()
	c.inTx = false
	return c.send(sigSUCCESS, map[string]any{})
}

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
	c.closeResult()
	res, err := c.ex.Run(c.ctx, q, params)
	if err != nil {
		return c.fail(classify(err), err.Error())
	}
	c.res = res
	cols := make([]any, len(res.Columns()))
	for i, s := range res.Columns() {
		cols[i] = s
	}
	return c.send(sigSUCCESS, map[string]any{"fields": cols, "qid": int64(0)})
}

// pull streams up to n rows. emit==false is DISCARD: the rows are consumed
// and thrown away, which is not the same as closing the result — the client
// may still be paging through it.
func (c *conn) pull(fields []any, emit bool) error {
	if c.res == nil {
		return c.fail("Neo.ClientError.Request.Invalid", "PULL without RUN")
	}
	n := int64(-1) // -1 means "all"
	if len(fields) > 0 {
		if m, ok := fields[0].(map[string]any); ok {
			if v, ok := m["n"].(int64); ok {
				n = v
			}
		}
	}
	sent := int64(0)
	// nextRow yields the next unconsumed row, replaying the lookahead
	// buffered by the previous PULL first.
	nextRow := func() ([]any, bool) {
		if c.havePending {
			c.havePending = false
			return c.pending, true
		}
		if !c.res.Next() {
			return nil, false
		}
		return c.res.Row(), true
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
	if err := c.res.Err(); err != nil {
		// A mid-stream failure must not look like a clean end of results.
		return c.fail("Neo.DatabaseError.Statement.ExecutionFailed", err.Error())
	}
	// A PULL(n) that fills its quota cannot tell "exactly n rows" from "n
	// of many" without looking one row further — and reporting has_more on
	// an exhausted result costs the client a wasted round-trip for an empty
	// SUCCESS. Peek that row and buffer it: the next PULL replays it first
	// (counted against its own n), so the peek consumes nothing.
	hasMore := false
	if n >= 0 && sent == n {
		if row, ok := nextRow(); ok {
			c.pending = append([]any(nil), row...)
			c.havePending = true
			hasMore = true
		}
		if err := c.res.Err(); err != nil {
			return c.fail("Neo.DatabaseError.Statement.ExecutionFailed", err.Error())
		}
	}
	if !hasMore {
		c.closeResult()
	}
	return c.send(sigSUCCESS, map[string]any{"has_more": hasMore})
}

// classify maps an executor error onto the Bolt status code a driver keys
// its retry logic on. Reporting a storage failure as a syntax error tells
// the driver not to retry something it should, and reporting a syntax error
// as a database error makes it retry something that will never succeed.
func classify(err error) string {
	msg := err.Error()
	switch {
	case strings.Contains(msg, "cypher:"):
		return "Neo.ClientError.Statement.SyntaxError"
	case strings.Contains(msg, "plan:"):
		return "Neo.ClientError.Statement.SemanticError"
	default:
		return "Neo.DatabaseError.Statement.ExecutionFailed"
	}
}

func (c *conn) fail(code, msg string) error {
	c.failed = true
	c.closeResult()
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

func (c *conn) closeResult() {
	if c.res != nil {
		c.res.Close()
		c.res = nil
	}
	// A buffered lookahead belongs to the closed result; replaying it under
	// the next RUN would duplicate a row from a previous query.
	c.pending = nil
	c.havePending = false
}
