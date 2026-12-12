package exec

import (
	"context"
	"errors"
	"fmt"

	"triegraph/internal/index"
	"triegraph/internal/rpc"
)

// expandStream is the half of Expansion_ExpandClient this cursor uses.
//
// An interface rather than the generated type so the cursor can be tested
// against scripted adjacency: the contract under test is "does Seek land on
// the first key >= target", which has nothing to do with gRPC.
type expandStream interface {
	Send(*rpc.ExpandRequest) error
	Recv() (*rpc.ExpandResponse, error)
	CloseSend() error
}

// RemoteCursor is an index.Cursor whose neighbours live on another node.
//
// Every operation is a round trip. That is deliberate and it is why
// ExpandRemote exists: this cursor is the CORRECTNESS floor, used where
// batching does not apply, and an LTJ intersection over it pays a network
// hop per seek. The planner avoids emitting this shape when it can.
type RemoteCursor struct {
	stream expandStream

	key    uint64
	atEnd  bool
	err    error
	closed bool
}

var _ index.Cursor = (*RemoteCursor)(nil)

// OpenRemoteCursor opens a cursor against a remote partition.
func OpenRemoteCursor(ctx context.Context, cl rpc.ExpansionClient,
	pid uint32, vid uint64, out bool, etypes []uint16, readTS uint64) index.Cursor {
	st, err := cl.Expand(ctx)
	if err != nil {
		return index.NewErrCursor(fmt.Errorf("exec: open remote cursor: %w", err))
	}
	c := newRemoteCursor(st)
	es := make([]uint32, 0, len(etypes))
	for _, e := range etypes {
		es = append(es, uint32(e))
	}
	c.request(&rpc.ExpandRequest{Req: &rpc.ExpandRequest_Open{Open: &rpc.OpenCursor{
		Pid: pid, Vid: vid, Out: out, Etypes: es, ReadTs: readTS,
	}}})
	return c
}

func newRemoteCursor(st expandStream) *RemoteCursor {
	return &RemoteCursor{stream: st}
}

// request sends one command and folds the reply into the cursor's state.
func (c *RemoteCursor) request(req *rpc.ExpandRequest) {
	if c.closed || c.err != nil {
		return
	}
	if err := c.stream.Send(req); err != nil {
		c.fail(err)
		return
	}
	resp, err := c.stream.Recv()
	if err != nil {
		c.fail(err)
		return
	}
	// A server-side error arrives in the body. It must land in Err, not be
	// read as an exhausted cursor — an exhausted cursor is a valid answer,
	// and treating a failure as one drops rows without a trace.
	if msg := resp.GetError(); msg != "" {
		c.fail(errors.New(msg))
		return
	}
	c.atEnd = resp.GetAtEnd()
	c.key = resp.GetKey()
}

// fail records an error and exhausts the cursor, so a caller looping on
// AtEnd stops — and then finds out why from Err.
func (c *RemoteCursor) fail(err error) {
	if c.err == nil {
		c.err = fmt.Errorf("exec: remote cursor: %w", err)
	}
	c.atEnd = true
}

// Next advances one key.
//
// Open leaves the cursor positioned ON its first key — that is
// index.Cursor's contract, and SliceCursor and the Badger-backed cursors
// both honour it. So Next here always advances, and a caller drains with
// AtEnd/Key/Next rather than `for c.Next()`. A RemoteCursor that swallowed
// its first Next to "start" would be the one cursor in the engine that
// behaves differently, and every mixed-source query would then be wrong in
// one direction or the other.
func (c *RemoteCursor) Next() bool {
	if c.closed || c.err != nil {
		return false
	}
	c.request(&rpc.ExpandRequest{Req: &rpc.ExpandRequest_Next{Next: true}})
	return !c.atEnd && c.err == nil
}

// Seek advances to the first key >= target. One round trip, no local scan:
// the server does the seek, which is what keeps LTJ's O(log N) contract.
func (c *RemoteCursor) Seek(target uint64) {
	if c.closed || c.err != nil {
		return
	}
	c.request(&rpc.ExpandRequest{Req: &rpc.ExpandRequest_Seek{Seek: target}})
}

func (c *RemoteCursor) Key() uint64 { return c.key }
func (c *RemoteCursor) AtEnd() bool { return c.atEnd || c.err != nil || c.closed }
func (c *RemoteCursor) Err() error  { return c.err }

func (c *RemoteCursor) Close() {
	if c.closed {
		return
	}
	c.closed = true
	_ = c.stream.CloseSend()
}
