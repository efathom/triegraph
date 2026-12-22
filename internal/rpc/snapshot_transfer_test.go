package rpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime"
	"runtime/metrics"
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
	"triegraph/internal/testkit"
)

// wait is how long a test waits for something that must happen. It is
// generous on purpose: it bounds a hang, it is not a performance claim.
const wait = 60 * time.Second

func recvWithin[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	return recvBefore(t, wait, ch, what)
}

// recvBefore is recvWithin with a shorter limit, for a step a regression
// would otherwise only fail after the full wait. The limit is scaled by
// testkit.Slow.
func recvBefore[T any](t *testing.T, limit time.Duration, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(testkit.Scale(limit)):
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
	finishTook time.Duration
	finishHang chan struct{} // the first Finish verifies some bytes, then blocks until this closes
	finishes   atomic.Int64
	finishing  atomic.Int64 // Finish calls running now
	maxFinish  atomic.Int64 // the most that ran at once
	gate       chan struct{}
	staged     chan struct{} // one value per Stage call
	opens      atomic.Int64
	closes     atomic.Int64  // Close calls, counting repeats
	closedLive atomic.Int64  // Close calls made while that stage's Finish ran
	closeTook  time.Duration // how long each Close takes, as a sync of the .part file does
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

func (f *fakeFiles) FreeBytes() (uint64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.free, nil
}

func (f *fakeFiles) Held(_ uint64, d snapfile.Descriptor) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.held[d.ID()], nil
}

func (f *fakeFiles) Supersede(uint64, snapfile.Descriptor) error { return nil }

func (f *fakeFiles) setFree(n uint64) {
	f.mu.Lock()
	f.free = n
	f.mu.Unlock()
}

func (f *fakeFiles) setHeld(d snapfile.Descriptor, n int64) {
	f.mu.Lock()
	f.held[d.ID()] = n
	f.mu.Unlock()
}

// counts reads the counters a test asserts on.
func (f *fakeFiles) counts() (stages, writes, maxActive int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.stageCalls, f.writes, f.maxActive
}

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

	verified  atomic.Int64
	finishing atomic.Bool
}

func (s *fakeStage) Verified() int64 { return s.verified.Load() }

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
	grew := max(s.off, off+int64(len(p))) - s.off
	s.off += grew
	// The bytes written are no longer free.
	s.f.mu.Lock()
	s.f.free -= min(s.f.free, uint64(grew)) //nolint:gosec // grew is non-negative
	s.f.mu.Unlock()
	return nil
}

func (s *fakeStage) Finish() error {
	// Stands for reading a large file back: slowly, in steps, or until the
	// disk hangs.
	s.finishing.Store(true)
	defer s.finishing.Store(false)
	n := s.f.finishing.Add(1)
	defer s.f.finishing.Add(-1)
	for m := s.f.maxFinish.Load(); n > m && !s.f.maxFinish.CompareAndSwap(m, n); m = s.f.maxFinish.Load() {
	}
	if s.f.finishHang != nil && s.f.finishes.Add(1) == 1 {
		s.verified.Store(1)
		<-s.f.finishHang
		return errors.New("the disk never answered")
	}
	const steps = 5
	for i := 1; i <= steps && s.f.finishTook > 0; i++ {
		time.Sleep(s.f.finishTook / steps)
		s.verified.Store(int64(i))
	}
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

func (s *fakeStage) Discard() {
	s.Close()
	s.f.mu.Lock()
	delete(s.f.held, s.d.ID())
	s.f.mu.Unlock()
}

func (s *fakeStage) Close() {
	time.Sleep(s.f.closeTook)
	s.f.closes.Add(1)
	if s.finishing.Load() {
		s.f.closedLive.Add(1)
	}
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

// sendCutter fails the receiver's replies once set, the way a sender that
// timed out or a dropped link would.
type sendCutter struct{ on atomic.Bool }

type sendCutStream struct {
	grpc.ServerStream
	c *sendCutter
}

func (s *sendCutStream) SendMsg(m any) error {
	if s.c.on.Load() {
		return status.Error(codes.Unavailable, "the connection was cut")
	}
	return s.ServerStream.SendMsg(m)
}

func (c *sendCutter) intercept(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, h grpc.StreamHandler) error {
	if info.FullMethod != SnapshotSendMethod {
		return h(srv, ss)
	}
	return h(srv, &sendCutStream{ServerStream: ss, c: c})
}

type rig struct {
	tr        *Transport
	send, rcv *fakeFiles
	router    *signalRouter
	rep       *chanReporter
	addr      string
	srv       *SnapshotServer
	gsrv      *grpc.Server
	handlers  sync.WaitGroup // server handlers still running
}

// newRig wires node 1's transport to a live server for node 2.
func newRig(t *testing.T, opts TransportOptions, maxReceives int, srvOpts ...grpc.ServerOption) *rig {
	t.Helper()
	return newRigWith(t, opts, maxReceives, nil, srvOpts...)
}

// newRigWith is newRig with node 2 receiving into files of the test's
// choosing; nil means the rig's fakeFiles.
func newRigWith(t *testing.T, opts TransportOptions, maxReceives int, files SnapshotFiles, srvOpts ...grpc.ServerOption) *rig {
	t.Helper()
	r := &rig{send: newFakeFiles(), rcv: newFakeFiles(), rep: newChanReporter()}
	if files == nil {
		files = r.rcv
	}
	r.router = &signalRouter{files: r.rcv, got: make(chan delivery, 4096)}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	r.addr = lis.Addr().String()
	// Counting handlers lets cleanup wait for them: one still running when a
	// test restores a package variable it reads would be a data race.
	track := grpc.ChainStreamInterceptor(func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, h grpc.StreamHandler) error {
		r.handlers.Add(1)
		defer r.handlers.Done()
		return h(srv, ss)
	})
	gsrv := grpc.NewServer(append(append(ServerOptions(), track), srvOpts...)...)
	RegisterRaftTransportServer(gsrv, NewServer(r.router))
	r.srv = NewSnapshotServer(r.router, files, maxReceives)
	RegisterSnapshotTransferServer(gsrv, r.srv)
	r.gsrv = gsrv
	go func() { _ = gsrv.Serve(lis) }()
	t.Cleanup(func() { gsrv.Stop(); r.handlers.Wait() })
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
	// The receiver closes its file after it answers the sender, so the
	// finish report can come first.
	testkit.WaitFor(t, testkit.Scale(5*time.Second), func() bool {
		return r.rcv.heldOf(d) == int64(d.Size) //nolint:gosec // test sizes are small
	}, "the receiver to hold the whole copy")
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

// The transport counts the copies it delivers, and the transfers that
// resumed from bytes the receiver already held: a cluster test can only
// tell a resumed transfer from a restarted one by asking the sender.
func TestCopyStatsCountDeliveriesAndResumes(t *testing.T) {
	smallChunks(t)
	var c cutter
	r := newRig(t, TransportOptions{}, 0, grpc.ChainStreamInterceptor(c.intercept))
	d := descOf(7, 10*64<<10)
	g := r.group(7)

	c.allow.Store(5)
	g.Send([]*raftpb.Message{copyMsg(2, d)})
	recvWithin(t, r.rep.failed, "the failure report")
	if got := r.tr.CopyStats(); got != (CopyStats{}) {
		t.Errorf("after a cut transfer: %+v, want nothing counted", got)
	}

	g.Send([]*raftpb.Message{copyMsg(2, d)})
	recvWithin(t, r.rep.finished, "the finish report")
	if got := r.tr.CopyStats(); got != (CopyStats{Sent: 1, Resumed: 1}) {
		t.Errorf("after the resumed transfer: %+v, want one sent, one resumed", got)
	}

	d2 := snapfile.Descriptor{Partition: 7, Index: 6, Term: 1, Size: 64 << 10}
	g.Send([]*raftpb.Message{copyMsg(2, d2)})
	recvWithin(t, r.rep.finished, "the second finish report")
	if got := r.tr.CopyStats(); got != (CopyStats{Sent: 2, Resumed: 1}) {
		t.Errorf("after a whole transfer: %+v, want two sent, one resumed", got)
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
	ctx := contextWithCancel(t)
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
	if stages, _, _ := r.rcv.counts(); stages != 2 {
		t.Errorf("%d copies were staged, want 2", stages)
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
	until(t, "two transfers open and a third waiting", func() bool {
		select {
		case <-r.rep.failed:
			t.Fatal("a transfer failed")
		default:
		}
		return r.tr.waitingSends.Load() == 1 && r.send.opens.Load() == 2
	})
	close(r.rcv.gate)
	for i := 0; i < 3; i++ {
		recvWithin(t, r.rep.finished, "a finish report")
	}
	if _, _, got := r.rcv.counts(); got > 2 {
		t.Errorf("%d copies were open at once, want at most 2", got)
	}
}

func TestTooLittleDiskRefusesBeforeAnyChunk(t *testing.T) {
	smallChunks(t)
	r := newRig(t, TransportOptions{}, 0)
	r.rcv.setFree(1 << 20) // less than the margin alone
	d := descOf(7, 4*64<<10)
	if _, reply := rawBegin(t, r, 7, d); reply.GetError() == "" {
		t.Error("a copy was accepted with too little disk")
	}
	r.group(7).Send([]*raftpb.Message{copyMsg(2, d)})
	recvWithin(t, r.rep.failed, "the failure report")
	if stages, writes, _ := r.rcv.counts(); stages != 0 || writes != 0 {
		t.Errorf("staged %d times and wrote %d chunks, want none", stages, writes)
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
	// The live heap, as the last GC marked it, not HeapInuse: on a starved
	// runner the collector lags allocation, and the garbage a transfer
	// leaves between cycles counted as growth (CI: "heap grew by 40 MiB").
	// What a transfer holds on to is live, and a 256 MiB send triggers many
	// cycles, so a buffer that grows with the copy is still seen.
	sample := []metrics.Sample{{Name: "/gc/heap/live:bytes"}}
	live := func() uint64 {
		metrics.Read(sample)
		if sample[0].Value.Kind() != metrics.KindUint64 {
			t.Fatalf("runtime metric %s is unsupported", sample[0].Name)
		}
		return sample[0].Value.Uint64()
	}
	runtime.GC()
	base := live()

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
				metrics.Read(sample)
				if v := sample[0].Value.Uint64(); v > peak.Load() {
					peak.Store(v)
				}
			}
		}
	}()
	r.group(7).Send([]*raftpb.Message{copyMsg(2, descOf(7, 256*mib))})
	recvWithin(t, r.rep.finished, "the transfer to finish")
	close(stop)
	<-done

	if p := peak.Load(); p > base && p-base > 32*mib {
		t.Errorf("live heap grew by %d MiB sending a 256 MiB copy, want under 32", (p-base)/mib)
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

func contextWithCancel(t *testing.T) context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	return ctx
}

// shortStall makes a stalled transfer give up in a fraction of a second,
// scaled for the runner. It stays in force for the transfers a test then
// needs to succeed, so a gap between chunks or progress replies longer
// than it on a loaded -race runner would fail those as stalls; changing it
// back mid-test would race the transfers still reading it.
func shortStall(t *testing.T) {
	old := SnapshotStallTimeout
	SnapshotStallTimeout = testkit.Scale(300 * time.Millisecond)
	t.Cleanup(func() { SnapshotStallTimeout = old })
}

// until polls cond until it holds, failing the test after wait.
func until(t *testing.T, what string, cond func() bool) {
	t.Helper()
	untilWithin(t, wait, what, cond)
}

// untilWithin is until with its own limit, scaled by testkit.Slow.
func untilWithin(t *testing.T, limit time.Duration, what string, cond func() bool) {
	t.Helper()
	testkit.WaitFor(t, limit, cond, "%s", what)
}

// A sender that begins a copy and then goes silent must not hold a receive
// slot for good.
func TestASilentSenderFreesTheReceiveSlot(t *testing.T) {
	smallChunks(t)
	shortStall(t)
	r := newRig(t, TransportOptions{}, 1)
	d := descOf(1, 4*64<<10)
	if _, reply := rawBegin(t, r, 1, d); reply.GetError() != "" {
		t.Fatal(reply.GetError())
	}
	until(t, "the receive slot to free itself", func() bool { return len(r.srv.slots) == 0 })
	// The one slot is usable again, and the partial was kept for a resume.
	r.group(2).Send([]*raftpb.Message{copyMsg(2, descOf(2, 64<<10))})
	recvWithin(t, r.rep.finished, "the next copy")
}

// A receiver that stops reading mid-transfer must not hold a send slot for
// good, and raft must hear that the snapshot failed.
func TestAStalledReceiverFreesBothSlotsAndIsReported(t *testing.T) {
	smallChunks(t)
	shortStall(t)
	r := newRig(t, TransportOptions{MaxSnapshotSends: 1}, 1)
	gate := make(chan struct{})
	r.rcv.gate = gate
	// Far more than the flow-control windows hold, so the sender blocks.
	r.group(1).Send([]*raftpb.Message{copyMsg(2, descOf(1, 64<<20))})
	if to := recvWithin(t, r.rep.failed, "the failure report"); to != 2 {
		t.Fatalf("failure reported for %d, want 2", to)
	}
	until(t, "the send slot to free itself", func() bool { return len(r.tr.sendSlots) == 0 })
	// The receiver was stuck in its disk; it comes back and finds the
	// stream gone.
	close(gate)
	until(t, "the receive slot to free itself", func() bool { return len(r.srv.slots) == 0 })
	r.group(2).Send([]*raftpb.Message{copyMsg(2, descOf(2, 64<<10))})
	recvWithin(t, r.rep.finished, "the next copy")
}

// A resume is charged only for the bytes still to come, and a copy that is
// already whole only for the margin.
func TestAResumeNeedsOnlyTheRemainingSpace(t *testing.T) {
	smallChunks(t)
	r := newRig(t, TransportOptions{}, 4)
	const chunk = 64 << 10
	d := descOf(1, 10*chunk)
	margin := snapfile.Margin(d.Size)

	// Room for the last chunk and the margin, not for the whole copy.
	r.rcv.setHeld(d, 9*chunk)
	r.rcv.setFree(chunk + margin + 1)
	s, reply := rawBegin(t, r, 1, d)
	if reply.GetError() != "" {
		t.Fatalf("a resume with room for what remains was refused: %s", reply.GetError())
	}
	if reply.GetOffset() != 9*chunk {
		t.Errorf("resumed at %d, want %d", reply.GetOffset(), 9*chunk)
	}
	_ = s

	// Claims from receives in flight would blur the next cases, so each
	// gets its own receiver.
	r = newRig(t, TransportOptions{}, 4)
	whole := descOf(2, 10*chunk)
	r.rcv.setHeld(whole, int64(whole.Size)) //nolint:gosec // small
	r.rcv.setFree(margin)
	s, reply = rawBegin(t, r, 2, whole)
	if reply.GetError() != "" {
		t.Fatalf("a whole copy was refused with the margin free: %s", reply.GetError())
	}
	if up, err := s.Recv(); err != nil || !up.GetDone() {
		t.Errorf("a whole copy was not completed: %v %v", up, err)
	}

	r = newRig(t, TransportOptions{}, 4)
	r.rcv.setFree(chunk + margin + 1)
	if _, reply := rawBegin(t, r, 3, descOf(3, 10*chunk)); reply.GetError() == "" {
		t.Error("a copy with nothing held was accepted without room for all of it")
	}
}

// Two copies that each fit alone must not both be accepted onto a disk that
// holds one.
func TestConcurrentReceivesShareTheFreeSpace(t *testing.T) {
	smallChunks(t)
	r := newRig(t, TransportOptions{}, 4)
	const chunk = 64 << 10
	size := uint64(4 * chunk)
	r.rcv.setFree(size + snapfile.Margin(size) + chunk) // one copy, not two
	if _, reply := rawBegin(t, r, 1, descOf(1, size)); reply.GetError() != "" {
		t.Fatalf("the first copy was refused: %s", reply.GetError())
	}
	if _, reply := rawBegin(t, r, 2, descOf(2, size)); reply.GetError() == "" {
		t.Error("the second copy was accepted although the first has claimed the space")
	}
}

func TestACopyForAnotherGroupIsRefused(t *testing.T) {
	r := newRig(t, TransportOptions{}, 0)
	if _, reply := rawBegin(t, r, 9, descOf(1, 100)); reply.GetError() == "" {
		t.Error("a copy of partition 1 was accepted for group 9")
	}
}

// Closing the transport ends every transfer, in flight or waiting for a
// slot, and each reports its failure.
func TestClosingTheTransportFailsEveryTransfer(t *testing.T) {
	smallChunks(t)
	r := newRig(t, TransportOptions{MaxSnapshotSends: 1}, 4)
	gate := make(chan struct{})
	r.rcv.gate = gate
	defer close(gate)
	r.group(1).Send([]*raftpb.Message{copyMsg(2, descOf(1, 3*64<<10))})
	r.group(2).Send([]*raftpb.Message{copyMsg(2, descOf(2, 3*64<<10))})
	until(t, "one transfer open and one waiting", func() bool {
		return r.tr.waitingSends.Load() == 1 && r.send.opens.Load() == 1
	})
	r.tr.Close()
	for i := 0; i < 2; i++ {
		recvWithin(t, r.rep.failed, "a failure report")
	}
}

// Verifying a big file takes as long as the disk takes; that is not a stall
// as long as the receiver says it is still working.
func TestASlowVerifyIsNotAStall(t *testing.T) {
	smallChunks(t)
	old := SnapshotStallTimeout
	// Scaled: the receiver's progress replies come every third of it, and
	// on a loaded runner one late by more than the rest is a stall. The
	// verify still takes three times the timeout, which is the claim.
	SnapshotStallTimeout = testkit.Scale(600 * time.Millisecond)
	t.Cleanup(func() { SnapshotStallTimeout = old })
	r := newRig(t, TransportOptions{}, 0)
	r.rcv.finishTook = 3 * SnapshotStallTimeout
	r.group(1).Send([]*raftpb.Message{copyMsg(2, descOf(1, 3*64<<10))})
	select {
	case <-r.rep.failed:
		t.Fatal("a slow verify was taken for a stall")
	case <-r.rep.finished:
	case <-time.After(wait):
		t.Fatal("timed out")
	}
	recvWithin(t, r.router.got, "the MsgSnap")
}

// As a copy lands its bytes leave the free space, so the claim on them must
// leave too, or a second copy that fits is refused.
func TestTheClaimShrinksAsBytesLand(t *testing.T) {
	smallChunks(t)
	r := newRig(t, TransportOptions{}, 4)
	const chunk = 64 << 10
	size := uint64(4 * chunk)
	// Room for A's whole claim and a margin, and then for B only once half
	// of A has landed and A's claim has halved.
	r.rcv.setFree(8*chunk + snapfile.Margin(size))
	a := descOf(1, size)
	s, reply := rawBegin(t, r, 1, a)
	if reply.GetError() != "" {
		t.Fatal(reply.GetError())
	}
	for i := 0; i < 2; i++ {
		data := make([]byte, chunk)
		err := s.Send(&SnapshotUpload{Body: &SnapshotUpload_Chunk{Chunk: &SnapshotChunk{
			Offset: uint64(i * chunk), Data: data, Crc32C: snapfile.ChunkCRC(data),
		}}})
		if err != nil {
			t.Fatal(err)
		}
	}
	untilWithin(t, 5*time.Second, "half of the copy to be claimed back", func() bool {
		r.srv.spaceMu.Lock()
		defer r.srv.spaceMu.Unlock()
		return r.srv.reserved == 2*chunk
	})
	if _, reply := rawBegin(t, r, 2, descOf(2, size)); reply.GetError() != "" {
		t.Errorf("a copy that fits once the first is half landed was refused: %s", reply.GetError())
	}
}

// A receiver whose disk hangs mid-verify keeps answering but checks nothing
// more; that is a stall, and must free both slots and report.
func TestAHungVerifyIsAStall(t *testing.T) {
	smallChunks(t)
	shortStall(t)
	r := newRig(t, TransportOptions{MaxSnapshotSends: 1}, 1)
	hang := make(chan struct{})
	defer close(hang)
	r.rcv.finishHang = hang
	r.group(1).Send([]*raftpb.Message{copyMsg(2, descOf(1, 3*64<<10))})
	if to := recvWithin(t, r.rep.failed, "the failure report"); to != 2 {
		t.Fatalf("failure reported for %d, want 2", to)
	}
	until(t, "the send slot to free itself", func() bool { return len(r.tr.sendSlots) == 0 })
	until(t, "the receive slot to free itself", func() bool { return len(r.srv.slots) == 0 })
	select {
	case d := <-r.router.got:
		t.Errorf("a copy whose verify hung was delivered: %v", d.m.GetType())
	default:
	}
}

// A retry must not share a .part file with a verify the receiver gave up on
// but that is still running against it.
func TestARetryWaitsForAnAbandonedVerify(t *testing.T) {
	smallChunks(t)
	shortStall(t)
	r := newRig(t, TransportOptions{}, 4)
	hang := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(hang) }) }
	defer release()
	r.rcv.finishHang = hang
	d := descOf(1, 3*64<<10)
	g := r.group(1)

	g.Send([]*raftpb.Message{copyMsg(2, d)})
	recvWithin(t, r.rep.failed, "the first failure")
	until(t, "the receive slot to free itself", func() bool { return len(r.srv.slots) == 0 })

	// The verify is still running, so a retry is refused without staging.
	g.Send([]*raftpb.Message{copyMsg(2, d)})
	recvBefore(t, 5*time.Second, r.rep.failed, "the refusal of the retry")
	if stages, _, _ := r.rcv.counts(); stages != 1 {
		t.Errorf("the copy was staged %d times while its verify ran, want 1", stages)
	}

	release()
	until(t, "the copy to be released", func() bool { return !r.srv.busy(d.ID()) })
	g.Send([]*raftpb.Message{copyMsg(2, d)})
	recvWithin(t, r.router.got, "the MsgSnap")
	recvWithin(t, r.rep.finished, "the finish report")
	if m := r.rcv.maxFinish.Load(); m != 1 {
		t.Errorf("%d verifies of one copy ran at once", m)
	}
}

// A progress reply that cannot be sent (the sender timed out, or the link
// dropped) ends the receive while Finish still runs. The stage then belongs to
// Finish: it must not be closed under it, and the copy stays in use until
// Finish returns, so a retry cannot stage the same file meanwhile.
func TestAFailedProgressReplyLeavesTheStageToFinish(t *testing.T) {
	smallChunks(t)
	// Long enough that the first progress reply, a third of it in, comes
	// well before the receiver could take the verify for a stall.
	old := SnapshotStallTimeout
	SnapshotStallTimeout = 3 * time.Second
	// Registered before the rig, so it runs after the rig's handlers end.
	t.Cleanup(func() { SnapshotStallTimeout = old })
	var c sendCutter
	r := newRig(t, TransportOptions{}, 4, grpc.ChainStreamInterceptor(c.intercept))
	hang := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(hang) }) }
	defer release()
	r.rcv.finishHang = hang
	d := descOf(1, 3*64<<10)
	g := r.group(1)

	g.Send([]*raftpb.Message{copyMsg(2, d)})
	untilWithin(t, 5*time.Second, "the verify to start", func() bool { return r.rcv.finishing.Load() == 1 })
	c.on.Store(true)
	recvBefore(t, 5*time.Second, r.rep.failed, "the failure of the cut transfer")
	untilWithin(t, 5*time.Second, "the receive slot to free itself", func() bool { return len(r.srv.slots) == 0 })
	if n := r.rcv.closes.Load(); n != 0 {
		t.Fatalf("the stage was closed %d times while Finish ran, want 0", n)
	}
	if !r.srv.busy(d.ID()) {
		t.Fatal("the copy was released while Finish still ran")
	}

	// The link is back, but the verify still runs, so a retry is refused
	// without staging.
	c.on.Store(false)
	g.Send([]*raftpb.Message{copyMsg(2, d)})
	recvBefore(t, 5*time.Second, r.rep.failed, "the refusal of the retry")
	if stages, _, _ := r.rcv.counts(); stages != 1 {
		t.Errorf("the copy was staged %d times while its verify ran, want 1", stages)
	}

	release()
	untilWithin(t, 5*time.Second, "the copy to be released", func() bool { return !r.srv.busy(d.ID()) })
	if n, live := r.rcv.closes.Load(), r.rcv.closedLive.Load(); n != 1 || live != 0 {
		t.Errorf("the stage was closed %d times, %d of them under Finish; want once, after it", n, live)
	}
	g.Send([]*raftpb.Message{copyMsg(2, d)})
	recvBefore(t, 5*time.Second, r.router.got, "the MsgSnap")
	recvBefore(t, 5*time.Second, r.rep.finished, "the finish report")
	if m := r.rcv.maxFinish.Load(); m != 1 {
		t.Errorf("%d verifies of one copy ran at once", m)
	}
}

// A node that stops while a copy arrives must not reopen its copy files
// before the receive has closed its stage: grpc's Stop cancels the call but
// does not wait for the handler, and a restart that resumed from the .part
// file while the old handler still synced it would race it. Wait returns
// only once every receive has closed its stage.
func TestWaitReturnsOnlyAfterEveryReceiveClosedItsStage(t *testing.T) {
	smallChunks(t)
	r := newRig(t, TransportOptions{}, 2)
	r.rcv.closeTook = 300 * time.Millisecond
	if _, reply := rawBegin(t, r, 1, descOf(1, 4*64<<10)); reply.GetError() != "" {
		t.Fatalf("the copy was refused: %s", reply.GetError())
	}
	r.gsrv.Stop()
	r.srv.Wait()
	if n := r.rcv.closes.Load(); n != 1 {
		t.Fatalf("Wait returned with %d stages closed, want 1", n)
	}
}

// abandonedVerify starts a copy whose verify hangs on hang, and waits until
// the receive has given up on it (a stall) and returned, leaving Finish
// running with the stage.
func abandonedVerify(t *testing.T, hang chan struct{}) *rig {
	t.Helper()
	smallChunks(t)
	shortStall(t)
	r := newRig(t, TransportOptions{MaxSnapshotSends: 1}, 1)
	r.rcv.finishHang = hang
	r.group(1).Send([]*raftpb.Message{copyMsg(2, descOf(1, 3*64<<10))})
	recvWithin(t, r.rep.failed, "the failure report")
	until(t, "the receive slot to free itself", func() bool { return len(r.srv.slots) == 0 })
	if n := r.rcv.closes.Load(); n != 0 {
		t.Fatalf("the stage was closed %d times while Finish ran, want 0", n)
	}
	return r
}

// A verify the receive gave up on still holds the stage: Wait returns only
// once it has finished and closed it, so a node reopened on the same
// directory cannot race it.
func TestWaitCoversAnAbandonedVerify(t *testing.T) {
	hang := make(chan struct{})
	r := abandonedVerify(t, hang)
	r.gsrv.Stop()
	time.AfterFunc(300*time.Millisecond, func() { close(hang) })
	r.srv.Wait()
	if n := r.rcv.closes.Load(); n != 1 {
		t.Fatalf("Wait returned with %d stages closed, want 1: the abandoned verify still held one", n)
	}
}

// A verify hung for good cannot hold a node's Close for ever: Wait gives up
// at its bound.
func TestWaitGivesUpOnAHungVerifyAtItsBound(t *testing.T) {
	hang := make(chan struct{})
	t.Cleanup(func() { close(hang) })
	r := abandonedVerify(t, hang)
	old := SnapshotWaitBound
	SnapshotWaitBound = 200 * time.Millisecond
	t.Cleanup(func() { SnapshotWaitBound = old })
	r.gsrv.Stop()
	began := time.Now()
	r.srv.Wait()
	if took := time.Since(began); took < SnapshotWaitBound || took > 5*time.Second {
		t.Fatalf("Wait returned after %v, want about %v", took, SnapshotWaitBound)
	}
	if n := r.rcv.closes.Load(); n != 0 {
		t.Fatalf("%d stages closed while the verify hung, want 0", n)
	}
}
