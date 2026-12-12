package rpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"triegraph/internal/raftx"
	"triegraph/internal/snapfile"
)

// wait is how long a test waits for something that must happen. It is
// generous on purpose: it bounds a hang, it is not a performance claim.
const wait = 60 * time.Second

func recvWithin[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(wait):
		t.Fatalf("timed out waiting for %s", what)
		panic("unreachable")
	}
}

// genReader is a copy file of a given size whose bytes are computed, so a
// test can send hundreds of megabytes without holding or writing them.
type genReader struct{ size int64 }

func (g genReader) ReadAt(p []byte, off int64) (int, error) {
	if off >= g.size {
		return 0, io.EOF
	}
	n := int(min(int64(len(p)), g.size-off))
	for i := 0; i < n; i++ {
		p[i] = byte(off + int64(i))
	}
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

// fakeFiles is a SnapshotFiles for both ends of a test. As a sender it serves
// computed bytes; as a receiver it keeps only how much of each copy it holds,
// which is what resuming needs.
type fakeFiles struct {
	mu         sync.Mutex
	held       map[string]int64
	finished   map[string]bool
	stageCalls int
	active     int
	maxActive  int
	firstOffs  []int64 // the offset of the first chunk of each Stage
	writes     int
	free       uint64
	failWrite  int  // the nth WriteAt fails, 0 for never
	failFinish bool // Finish reports the copy did not verify
	gate       chan struct{}
	staged     chan struct{} // one value per Stage call
	opens      atomic.Int64
}

func newFakeFiles() *fakeFiles {
	return &fakeFiles{
		held: map[string]int64{}, finished: map[string]bool{},
		free: 1 << 50, staged: make(chan struct{}, 64),
	}
}

func (f *fakeFiles) Open(_ uint64, d snapfile.Descriptor) (io.ReaderAt, func(), error) {
	f.opens.Add(1)
	return genReader{size: int64(d.Size)}, func() {}, nil //nolint:gosec // test sizes are small
}

func (f *fakeFiles) FreeBytes() (uint64, error) { return f.free, nil }

func (f *fakeFiles) Stage(_ uint64, d snapfile.Descriptor) (SnapshotStage, error) {
	f.mu.Lock()
	f.stageCalls++
	f.active++
	f.maxActive = max(f.maxActive, f.active)
	f.firstOffs = append(f.firstOffs, -1)
	st := &fakeStage{f: f, d: d, off: f.held[d.ID()], idx: len(f.firstOffs) - 1}
	f.mu.Unlock()
	f.staged <- struct{}{}
	return st, nil
}

func (f *fakeFiles) heldOf(d snapfile.Descriptor) int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.held[d.ID()]
}

type fakeStage struct {
	f      *fakeFiles
	d      snapfile.Descriptor
	off    int64
	idx    int
	closed bool
}

func (s *fakeStage) Offset() int64 { return s.off }

func (s *fakeStage) WriteAt(off int64, p []byte, crc uint32) error {
	if g := s.f.gate; g != nil {
		<-g
	}
	s.f.mu.Lock()
	s.f.writes++
	n := s.f.writes
	if s.f.firstOffs[s.idx] < 0 {
		s.f.firstOffs[s.idx] = off
	}
	s.f.mu.Unlock()
	if s.f.failWrite != 0 && n == s.f.failWrite {
		return errors.New("a bad chunk")
	}
	if snapfile.ChunkCRC(p) != crc {
		return errors.New("chunk checksum mismatch")
	}
	if off > s.off {
		return fmt.Errorf("chunk at %d leaves a gap after %d", off, s.off)
	}
	s.off = max(s.off, off+int64(len(p)))
	return nil
}

func (s *fakeStage) Finish() error {
	if s.f.failFinish {
		return errors.New("the copy did not verify")
	}
	if s.off != int64(s.d.Size) { //nolint:gosec // test sizes are small
		return fmt.Errorf("staged %d bytes of %d", s.off, s.d.Size)
	}
	s.f.mu.Lock()
	s.f.finished[s.d.ID()] = true
	s.f.mu.Unlock()
	return nil
}

func (s *fakeStage) Close() {
	if s.closed {
		return
	}
	s.closed = true
	s.f.mu.Lock()
	s.f.held[s.d.ID()] = s.off
	s.f.active--
	s.f.mu.Unlock()
}

// delivery is what the router saw, and whether the copy was already complete
// when it saw it.
type delivery struct {
	group    uint64
	m        *raftpb.Message
	complete bool
}

// signalRouter reports each delivery on a channel. For a MsgSnap it also
// notes whether the receiver's copy had finished at that moment.
type signalRouter struct {
	files *fakeFiles
	got   chan delivery
}

func (r *signalRouter) Deliver(group uint64, m *raftpb.Message) error {
	d := delivery{group: group, m: m}
	if desc, ok := copyDescriptor(m); ok {
		r.files.mu.Lock()
		d.complete = r.files.finished[desc.ID()]
		r.files.mu.Unlock()
	}
	r.got <- d
	return nil
}

// chanReporter reports to channels what a group was told.
type chanReporter struct{ finished, failed, unreachable chan uint64 }

func newChanReporter() *chanReporter {
	return &chanReporter{
		finished: make(chan uint64, 64), failed: make(chan uint64, 64), unreachable: make(chan uint64, 64),
	}
}

func (r *chanReporter) ReportSnapshotFinish(to uint64)  { r.finished <- to }
func (r *chanReporter) ReportSnapshotFailure(to uint64) { r.failed <- to }
func (r *chanReporter) ReportUnreachable(to uint64)     { r.unreachable <- to }

// cutter breaks a copy transfer from the receiving side after a number of
// messages, once, the way a dropped connection would.
type cutter struct{ allow atomic.Int64 } // 0 means off

type cutStream struct {
	grpc.ServerStream
	c *cutter
	n int64
}

func (s *cutStream) RecvMsg(m any) error {
	s.n++
	if a := s.c.allow.Load(); a != 0 && s.n > a {
		s.c.allow.Store(0)
		return status.Error(codes.Unavailable, "the connection was cut")
	}
	return s.ServerStream.RecvMsg(m)
}

func (c *cutter) intercept(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, h grpc.StreamHandler) error {
	if info.FullMethod != SnapshotSendMethod {
		return h(srv, ss)
	}
	return h(srv, &cutStream{ServerStream: ss, c: c})
}

type rig struct {
	tr        *Transport
	send, rcv *fakeFiles
	router    *signalRouter
	rep       *chanReporter
	addr      string
}

// newRig wires node 1's transport to a live server for node 2.
func newRig(t *testing.T, opts TransportOptions, maxReceives int, srvOpts ...grpc.ServerOption) *rig {
	t.Helper()
	r := &rig{send: newFakeFiles(), rcv: newFakeFiles(), rep: newChanReporter()}
	r.router = &signalRouter{files: r.rcv, got: make(chan delivery, 4096)}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	r.addr = lis.Addr().String()
	gsrv := grpc.NewServer(append(ServerOptions(), srvOpts...)...)
	RegisterRaftTransportServer(gsrv, NewServer(r.router))
	RegisterSnapshotTransferServer(gsrv, NewSnapshotServer(r.router, r.rcv, maxReceives))
	go func() { _ = gsrv.Serve(lis) }()
	t.Cleanup(gsrv.Stop)
	reg, err := NewRegistry(1, map[uint64]string{1: "127.0.0.1:0", 2: r.addr}, DialOptions()...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reg.Close() })
	if opts.Snapshots == nil {
		opts.Snapshots = r.send
	}
	r.tr = NewTransport(reg, opts)
	t.Cleanup(r.tr.Close)
	return r
}

// group returns a group's transport with the rig's reporter attached.
func (r *rig) group(id uint64) raftx.Transport {
	g := r.tr.ForGroup(id)
	g.(raftx.ReportingTransport).SetReporter(r.rep)
	return g
}

func descOf(group uint32, size uint64) snapfile.Descriptor {
	return snapfile.Descriptor{Partition: group, Index: 5, Term: 1, Size: size}
}

func copyMsg(to uint64, d snapfile.Descriptor) *raftpb.Message {
	t := raftpb.MsgSnap
	return &raftpb.Message{
		Type: &t, To: proto.Uint64(to), From: proto.Uint64(1),
		Snapshot: &raftpb.Snapshot{Data: d.Marshal()},
	}
}

// smallChunks makes a test's copies span many chunks without being large.
func smallChunks(t *testing.T) {
	old := snapfile.ChunkBytes
	snapfile.ChunkBytes = 64 << 10
	t.Cleanup(func() { snapfile.ChunkBytes = old })
}

func TestACopyIsDeliveredOnlyAfterItIsComplete(t *testing.T) {
	smallChunks(t)
	r := newRig(t, TransportOptions{}, 0)
	d := descOf(7, 10*64<<10)
	r.group(7).Send([]*raftpb.Message{copyMsg(2, d)})

	got := recvWithin(t, r.router.got, "the MsgSnap")
	if got.group != 7 || got.m.GetType() != raftpb.MsgSnap {
		t.Fatalf("delivered %v to group %d", got.m.GetType(), got.group)
	}
	if !got.complete {
		t.Error("the MsgSnap reached its group before the copy had finished")
	}
	if to := recvWithin(t, r.rep.finished, "the finish report"); to != 2 {
		t.Errorf("finish reported for %d, want 2", to)
	}
	if h := r.rcv.heldOf(d); h != int64(d.Size) { //nolint:gosec // test sizes are small
		t.Errorf("receiver holds %d of %d bytes", h, d.Size)
	}
	select {
	case extra := <-r.router.got:
		t.Errorf("the MsgSnap was delivered twice: %v", extra.m.GetType())
	default:
	}
}

func TestATransferResumesAfterTheStreamBreaks(t *testing.T) {
	smallChunks(t)
	var c cutter
	r := newRig(t, TransportOptions{}, 0, grpc.ChainStreamInterceptor(c.intercept))
	const chunks = 10
	d := descOf(7, chunks*64<<10)
	g := r.group(7)

	// The begin and four chunks get through; the fifth chunk is cut at 40%.
	c.allow.Store(5)
	g.Send([]*raftpb.Message{copyMsg(2, d)})
	if to := recvWithin(t, r.rep.failed, "the failure report"); to != 2 {
		t.Fatalf("failure reported for %d, want 2", to)
	}
	held := r.rcv.heldOf(d)
	if held != 4*64<<10 {
		t.Fatalf("receiver held %d after the cut, want %d", held, 4*64<<10)
	}
	select {
	case <-r.router.got:
		t.Fatal("a cut transfer was delivered")
	default:
	}

	// Raft sends the snapshot again once it hears of the failure.
	g.Send([]*raftpb.Message{copyMsg(2, d)})
	recvWithin(t, r.router.got, "the MsgSnap")
	recvWithin(t, r.rep.finished, "the finish report")
	r.rcv.mu.Lock()
	defer r.rcv.mu.Unlock()
	if len(r.rcv.firstOffs) != 2 || r.rcv.firstOffs[0] != 0 || r.rcv.firstOffs[1] != held {
		t.Errorf("first chunk offsets per attempt = %v, want [0 %d]", r.rcv.firstOffs, held)
	}
}

func TestABadChunkFailsTheTransferAndReportsIt(t *testing.T) {
	smallChunks(t)
	for _, tc := range []struct {
		name string
		set  func(*fakeFiles)
	}{
		{"a chunk the receiver rejects", func(f *fakeFiles) { f.failWrite = 3 }},
		{"a copy that does not verify", func(f *fakeFiles) { f.failFinish = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t, TransportOptions{}, 0)
			tc.set(r.rcv)
			r.group(7).Send([]*raftpb.Message{copyMsg(2, descOf(7, 6*64<<10))})
			if to := recvWithin(t, r.rep.failed, "the failure report"); to != 2 {
				t.Errorf("failure reported for %d, want 2", to)
			}
			// The receiver answered before the sender reported, so a
			// delivery would already be here.
			select {
			case d := <-r.router.got:
				t.Errorf("the router got %v", d.m.GetType())
			default:
			}
			select {
			case to := <-r.rep.finished:
				t.Errorf("finish reported for %d as well", to)
			default:
			}
		})
	}
}

// rawBegin opens a transfer by hand and returns the receiver's first reply.
func rawBegin(t *testing.T, r *rig, group uint64, d snapfile.Descriptor) (SnapshotTransfer_SendClient, *SnapshotReply) {
	t.Helper()
	p, err := r.tr.reg.Peer(2)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := contextWithCancel(t)
	_ = cancel
	s, err := p.Snapshots().Send(ctx)
	if err != nil {
		t.Fatal(err)
	}
	b, err := proto.Marshal(copyMsg(2, d))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Send(&SnapshotUpload{Body: &SnapshotUpload_Begin{Begin: &SnapshotBegin{From: 1, Group: group, Msg: b}}}); err != nil {
		t.Fatal(err)
	}
	reply, err := s.Recv()
	if err != nil {
		t.Fatal(err)
	}
	return s, reply
}

func TestAThirdIncomingTransferIsRefused(t *testing.T) {
	smallChunks(t)
	r := newRig(t, TransportOptions{}, 2)
	d := func(g uint32) snapfile.Descriptor { return descOf(g, 4*64<<10) }
	// Two copies in flight: begun, and held there by never sending a chunk.
	for g := uint32(1); g <= 2; g++ {
		if _, reply := rawBegin(t, r, uint64(g), d(g)); reply.GetError() != "" {
			t.Fatalf("copy %d was refused: %s", g, reply.GetError())
		}
	}
	if _, reply := rawBegin(t, r, 3, d(3)); reply.GetError() == "" {
		t.Error("a third copy was accepted with two in flight")
	}
	// The same refusal, seen by a real sender, is a reported failure.
	r.group(3).Send([]*raftpb.Message{copyMsg(2, d(3))})
	if to := recvWithin(t, r.rep.failed, "the failure report"); to != 2 {
		t.Errorf("failure reported for %d, want 2", to)
	}
	if r.rcv.stageCalls != 2 {
		t.Errorf("%d copies were staged, want 2", r.rcv.stageCalls)
	}
}

func TestAThirdOutgoingTransferWaitsOrFails(t *testing.T) {
	smallChunks(t)
	r := newRig(t, TransportOptions{MaxSnapshotSends: 2}, 8)
	r.rcv.gate = make(chan struct{}) // holds every copy at its first chunk
	d := func(g uint32) snapfile.Descriptor { return descOf(g, 3*64<<10) }
	for g := uint64(1); g <= 3; g++ {
		r.group(g).Send([]*raftpb.Message{copyMsg(2, d(uint32(g)))})
	}
	// Two are on the wire and the third is parked for a slot. Nothing else
	// can move it, so what is seen now is stable.
	for r.tr.waitingSends.Load() != 1 || r.send.opens.Load() != 2 {
		select {
		case <-r.rep.failed:
			t.Fatal("a transfer failed")
		case <-time.After(time.Millisecond):
		}
	}
	close(r.rcv.gate)
	for i := 0; i < 3; i++ {
		recvWithin(t, r.rep.finished, "a finish report")
	}
	if got := r.rcv.maxActive; got > 2 {
		t.Errorf("%d copies were open at once, want at most 2", got)
	}
}

func TestTooLittleDiskRefusesBeforeAnyChunk(t *testing.T) {
	smallChunks(t)
	r := newRig(t, TransportOptions{}, 0)
	r.rcv.free = 1 << 20 // less than the margin alone
	d := descOf(7, 4*64<<10)
	if _, reply := rawBegin(t, r, 7, d); reply.GetError() == "" {
		t.Error("a copy was accepted with too little disk")
	}
	r.group(7).Send([]*raftpb.Message{copyMsg(2, d)})
	recvWithin(t, r.rep.failed, "the failure report")
	if r.rcv.stageCalls != 0 || r.rcv.writes != 0 {
		t.Errorf("staged %d times and wrote %d chunks, want none", r.rcv.stageCalls, r.rcv.writes)
	}
}

func TestADescriptorSnapshotWithoutFilesIsReportedFailed(t *testing.T) {
	r := newRig(t, TransportOptions{}, 0)
	// A nil Snapshots after construction stands for a node with none; the
	// rig fills the field in, so clear it on the built transport.
	r.tr.opts.Snapshots = nil
	r.group(7).Send([]*raftpb.Message{copyMsg(2, descOf(7, 100))})
	if to := recvWithin(t, r.rep.failed, "the failure report"); to != 2 {
		t.Errorf("failure reported for %d, want 2", to)
	}
	if len(r.router.got) != 0 {
		t.Error("the descriptor MsgSnap went out on the raft stream")
	}
}

func TestRaftTrafficFlowsDuringATransfer(t *testing.T) {
	const mib = 1 << 20
	r := newRig(t, TransportOptions{SnapshotBytesPerSec: 8 * mib}, 0)
	g := r.group(7)
	g.Send([]*raftpb.Message{copyMsg(2, descOf(7, 64*mib))})
	// Wait until the copy is really moving.
	recvWithin(t, r.rcv.staged, "the copy to start")

	for i := 0; i < 20; i++ {
		g.Send([]*raftpb.Message{msg(2)})
		for {
			d := recvWithin(t, r.router.got, "a heartbeat")
			if d.m.GetType() == raftpb.MsgHeartbeat {
				break
			}
			t.Fatalf("delivered %v during the transfer", d.m.GetType())
		}
	}
	// 64 MiB at 8 MiB/s takes seconds; twenty heartbeats took a few
	// milliseconds, so the transfer must still be running.
	select {
	case <-r.rep.finished:
		t.Fatal("the transfer finished before the heartbeats did; the test proves nothing")
	default:
	}
	recvWithin(t, r.rep.finished, "the transfer to finish")
}

func TestTransferMemoryIsBounded(t *testing.T) {
	const mib = 1 << 20
	r := newRig(t, TransportOptions{}, 0)
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	base := ms.HeapInuse

	var peak atomic.Uint64
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tick.C:
				var m runtime.MemStats
				runtime.ReadMemStats(&m)
				if m.HeapInuse > peak.Load() {
					peak.Store(m.HeapInuse)
				}
			}
		}
	}()
	r.group(7).Send([]*raftpb.Message{copyMsg(2, descOf(7, 256*mib))})
	recvWithin(t, r.rep.finished, "the transfer to finish")
	close(stop)
	<-done

	if p := peak.Load(); p > base && p-base > 32*mib {
		t.Errorf("heap grew by %d MiB sending a 256 MiB copy, want under 32", (p-base)/mib)
	}
}

func TestTheBandwidthCapHolds(t *testing.T) {
	const mib = 1 << 20
	r := newRig(t, TransportOptions{SnapshotBytesPerSec: 16 * mib}, 0)
	start := time.Now()
	r.group(7).Send([]*raftpb.Message{copyMsg(2, descOf(7, 32*mib))})
	recvWithin(t, r.rep.finished, "the transfer to finish")
	if took := time.Since(start); took < 1800*time.Millisecond {
		t.Errorf("32 MiB at 16 MiB/s took %v, want at least 1.8s", took)
	}
}

func contextWithCancel(t *testing.T) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	return ctx, cancel
}
