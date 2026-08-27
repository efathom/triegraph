package exec

import (
	"errors"
	"testing"

	"triegraph/internal/rpc"
)

// scriptedStream is a fake Expansion_ExpandClient over an in-memory
// adjacency list, so the cursor contract can be tested without a server.
type scriptedStream struct {
	keys   []uint64
	pos    int
	failAt int // 1-based request number that returns an error, 0 for none
	reqs   int
}

func (s *scriptedStream) Send(req *rpc.ExpandRequest) error {
	s.reqs++
	switch r := req.GetReq().(type) {
	case *rpc.ExpandRequest_Open:
		s.pos = 0
	case *rpc.ExpandRequest_Seek:
		s.pos = 0
		for s.pos < len(s.keys) && s.keys[s.pos] < r.Seek {
			s.pos++
		}
	case *rpc.ExpandRequest_Next:
		s.pos++
	}
	return nil
}

func (s *scriptedStream) Recv() (*rpc.ExpandResponse, error) {
	if s.failAt != 0 && s.reqs >= s.failAt {
		return nil, errors.New("stream broke")
	}
	if s.pos >= len(s.keys) {
		return &rpc.ExpandResponse{AtEnd: true}, nil
	}
	return &rpc.ExpandResponse{Key: s.keys[s.pos]}, nil
}

func (s *scriptedStream) CloseSend() error { return nil }

func newScripted(t *testing.T, keys ...uint64) (*RemoteCursor, *scriptedStream) {
	t.Helper()
	st := &scriptedStream{keys: keys}
	c := openOn(st)
	t.Cleanup(c.Close)
	return c, st
}

// openOn builds a cursor and issues the Open that positions it on its first
// key, which is what the real OpenRemoteCursor does.
func openOn(st expandStream) *RemoteCursor {
	c := newRemoteCursor(st)
	c.request(&rpc.ExpandRequest{Req: &rpc.ExpandRequest_Open{
		Open: &rpc.OpenCursor{Pid: 1, Vid: 1, Out: true, Etypes: []uint32{1}},
	}})
	return c
}

// The Cursor contract: strictly increasing keys, exhausting cleanly.
func TestRemoteCursorIterates(t *testing.T) {
	c, _ := newScripted(t, 3, 7, 11)
	// A fresh cursor is already positioned on its first key, so this is the
	// AtEnd/Key/Next shape, not `for c.Next()`. Getting that backwards
	// drops the first neighbour of every vertex.
	var got []uint64
	for !c.AtEnd() {
		got = append(got, c.Key())
		c.Next()
	}
	if err := c.Err(); err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 || got[0] != 3 || got[2] != 11 {
		t.Errorf("iterated %v, want [3 7 11]", got)
	}
	if !c.AtEnd() {
		t.Error("cursor is not at end after exhausting")
	}
}

// Seek is the operation LTJ's cost contract depends on. It must land on the
// first key >= target, not scan.
func TestRemoteCursorSeeks(t *testing.T) {
	c, st := newScripted(t, 10, 20, 30, 40)
	for _, tc := range []struct {
		target uint64
		want   uint64
		end    bool
	}{
		{5, 10, false},
		{20, 20, false},
		{25, 30, false},
		{40, 40, false},
		{41, 0, true},
	} {
		c.Seek(tc.target)
		if tc.end {
			if !c.AtEnd() {
				t.Errorf("Seek(%d) did not exhaust; key = %d", tc.target, c.Key())
			}
			continue
		}
		if c.AtEnd() || c.Key() != tc.want {
			t.Errorf("Seek(%d) = %d (end %v), want %d", tc.target, c.Key(), c.AtEnd(), tc.want)
		}
	}
	// One round trip per seek, not a scan. If this grows, the cursor is
	// scanning locally and LTJ's O(log N) contract is gone.
	if st.reqs > 8 {
		t.Errorf("%d requests for 5 seeks; the cursor is scanning, not seeking", st.reqs)
	}
}

// A broken stream must surface through Err, never as a clean exhaustion.
// Every AtEnd that is really a failure is a row silently dropped.
func TestRemoteCursorReportsAStreamFailure(t *testing.T) {
	// failAt 2: the Open succeeds, the first Next does not.
	st := &scriptedStream{keys: []uint64{1, 2, 3}, failAt: 2}
	c := openOn(st)
	defer c.Close()

	for !c.AtEnd() {
		c.Next()
	}
	if c.Err() == nil {
		t.Fatal("a broken stream exhausted cleanly; rows would be dropped silently")
	}
	if !c.AtEnd() {
		t.Error("a failed cursor should also report AtEnd, so callers stop")
	}
}

// A server-reported error travels in the response body, not the transport.
func TestRemoteCursorReportsAServerError(t *testing.T) {
	st := &erroringStream{msg: "partition is gone"}
	c := newRemoteCursor(st)
	defer c.Close()

	c.Seek(0)
	if !c.AtEnd() {
		t.Error("a cursor whose server reported an error yielded a key")
	}
	if c.Err() == nil {
		t.Fatal("a server-reported error did not reach Err")
	}
}

type erroringStream struct{ msg string }

func (e *erroringStream) Send(*rpc.ExpandRequest) error { return nil }
func (e *erroringStream) Recv() (*rpc.ExpandResponse, error) {
	return &rpc.ExpandResponse{AtEnd: true, Error: e.msg}, nil
}
func (e *erroringStream) CloseSend() error { return nil }

// Close is idempotent and stops further work.
func TestRemoteCursorCloseIsIdempotent(t *testing.T) {
	c, _ := newScripted(t, 1, 2)
	c.Close()
	c.Close()
	if c.Next() || !c.AtEnd() {
		t.Error("a closed cursor yielded a key")
	}
}
