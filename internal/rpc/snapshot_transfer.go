package rpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"triegraph/internal/snapfile"
)

// SnapshotFiles is what the transfer stream needs from the node's copy
// files: the sending side opens a finished copy to read, the receiving side
// stages one to write.
type SnapshotFiles interface {
	// Open returns the copy for reading. release must be called when the
	// reader is no longer needed; until then the copy is not deleted.
	Open(group uint64, d snapfile.Descriptor) (r io.ReaderAt, release func(), err error)
	// Stage opens or resumes the receiving side of a copy.
	Stage(group uint64, d snapfile.Descriptor) (SnapshotStage, error)
	// FreeBytes is the free space where copies are staged, so a receiver can
	// refuse a copy that would fill the disk.
	FreeBytes() (uint64, error)
	// Held is the byte count already on disk for this copy's partial file,
	// after a torn tail has been cut: what a resumed Stage would start from,
	// or d.Size for a copy already staged.
	// It is read before staging so that the space check charges a resume
	// only for what is still to come.
	Held(group uint64, d snapfile.Descriptor) (int64, error)
	// Supersede deletes what is held of the group's older copies, which d
	// replaces, so that they no longer take up the disk d is checked
	// against. It runs before the space check.
	Supersede(group uint64, d snapfile.Descriptor) error
}

// SnapshotStallTimeout is how long a copy transfer may go without progress,
// on either end, before it is abandoned. Without it a peer that stops
// reading, or stops sending, pins a transfer slot for good and leaves raft
// waiting on a snapshot that will never report. It is a variable so tests can
// shorten it; production code never writes to it.
var SnapshotStallTimeout = 30 * time.Second

// SnapshotWaitBound is how long SnapshotServer.Wait waits for receives and
// the verifies they left running, so that a disk hung for good cannot hold
// a node's Close for ever. A variable so tests can shorten it.
var SnapshotWaitBound = SnapshotStallTimeout

// SnapshotStage is the receiving side of one copy. *snapfile.Stage is one.
type SnapshotStage interface {
	// Offset is how many bytes are already held; the sender resumes there.
	Offset() int64
	WriteAt(off int64, p []byte, crc uint32) error
	// Finish verifies the whole file and makes it durable.
	Finish() error
	// Verified is how many bytes Finish has checked so far. It lets the
	// receiver tell a slow disk from a hung one while Finish runs.
	Verified() int64
	Close()
	// Discard closes the stage and deletes what it received, for a copy
	// given up on because it cannot fit: resuming it later could only fill
	// the disk again.
	Discard()
}

// copyDescriptor returns the descriptor of a MsgSnap that names a copy file.
// Any other message, including a MsgSnap with the data in line (PD's), is not
// a copy.
func copyDescriptor(m *raftpb.Message) (snapfile.Descriptor, bool) {
	if m.GetType() != raftpb.MsgSnap || !snapfile.IsDescriptor(m.GetSnapshot().GetData()) {
		return snapfile.Descriptor{}, false
	}
	d, err := snapfile.ParseDescriptor(m.GetSnapshot().GetData())
	return d, err == nil
}

// pacer spaces sends so that their average rate stays at or below a limit.
// It is a token bucket with no burst: each send reserves the time its bytes
// would take, and the next send starts after that. One pacer is shared by
// every transfer, so the cap holds for the node, not per copy.
type pacer struct {
	mu   sync.Mutex
	rate int64 // bytes per second; 0 means unlimited
	next time.Time
}

func newPacer(rate int64) *pacer { return &pacer{rate: rate} }

// wait blocks until n bytes may be sent, or ctx ends.
func (p *pacer) wait(ctx context.Context, n int) error {
	if p.rate <= 0 {
		return ctx.Err()
	}
	p.mu.Lock()
	now := time.Now()
	start := p.next
	if start.Before(now) {
		start = now
	}
	p.next = start.Add(time.Duration(int64(n) * int64(time.Second) / p.rate))
	p.mu.Unlock()
	if d := time.Until(start); d > 0 {
		tm := time.NewTimer(d)
		defer tm.Stop()
		select {
		case <-tm.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return ctx.Err()
}

// startTransfer hands a copy MsgSnap to a background sender. It runs on the
// group's loop goroutine and so must not block: the goroutine, not this call,
// waits for a free send slot.
func (t *Transport) startTransfer(from *groupTransport, peer uint64, msg []byte, d snapfile.Descriptor) {
	item := &queued{snap: true, from: from}
	t.xferMu.Lock()
	if t.xferClosed {
		t.xferMu.Unlock()
		t.failed(peer, []*queued{item}, false)
		return
	}
	t.xfers.Add(1)
	t.xferMu.Unlock()
	go func() {
		defer t.xfers.Done()
		began := time.Now()
		from0, unreachable, err := t.transfer(from.group, peer, msg, d)
		if err != nil {
			if t.ctx.Err() == nil {
				log.Printf("rpc: copy %s to node %d failed: %v", d.ID(), peer, err)
			}
			t.failed(peer, []*queued{item}, unreachable)
			return
		}
		// Logged on success too: an operator watching a replica catch up
		// wants to see the copy arrive, and how much of it a resume saved.
		t.copiesSent.Add(1)
		log.Printf("rpc: copy %s sent to node %d: %d bytes, from offset %d, in %v",
			d.ID(), peer, d.Size, from0, time.Since(began).Round(time.Millisecond))
		if r := from.reporter(); r != nil {
			r.ReportSnapshotFinish(peer)
		}
	}()
}

// transfer sends one copy and returns once the receiver has delivered it.
// from is the offset the receiver asked it to start at, past what it held
// already; unreachable is true when the peer could not be reached at all.
func (t *Transport) transfer(group, peer uint64, msg []byte, d snapfile.Descriptor) (from int64, unreachable bool, err error) {
	t.waitingSends.Add(1)
	select {
	case t.sendSlots <- struct{}{}:
		t.waitingSends.Add(-1)
		defer func() { <-t.sendSlots }()
	case <-t.ctx.Done():
		t.waitingSends.Add(-1)
		return from, false, t.ctx.Err()
	}

	files := t.opts.Snapshots
	r, release, err := files.Open(group, d)
	if err != nil {
		return from, false, fmt.Errorf("open copy: %w", err)
	}
	defer release()

	p, err := t.reg.Peer(peer)
	if err != nil {
		return from, true, err
	}
	// The stream is exempt from the deadline rule; Close and this function's
	// return end it through the context.
	ctx, cancel := context.WithCancel(t.ctx)
	defer cancel()
	// A peer that stops reading or answering would otherwise hold this slot
	// for good, and raft would wait on the snapshot with no report. Every
	// sign of progress below pushes the deadline back.
	stall := SnapshotStallTimeout
	wd := time.AfterFunc(stall, cancel)
	defer wd.Stop()
	s, err := p.Snapshots().Send(ctx)
	if err != nil {
		return from, true, err
	}
	begin := &SnapshotUpload{Body: &SnapshotUpload_Begin{Begin: &SnapshotBegin{
		From: t.reg.Self(), Group: group, Msg: msg,
	}}}
	if err := s.Send(begin); err != nil {
		return from, true, upErr(s, err)
	}
	reply, err := s.Recv()
	if err != nil {
		return from, true, err
	}
	wd.Reset(stall)
	if reply.GetError() != "" {
		return from, false, errors.New(reply.GetError())
	}

	off := int64(reply.GetOffset()) //nolint:gosec // bounded by the size check below
	if off < 0 || uint64(off) > d.Size {
		return from, false, fmt.Errorf("receiver resumes at %d of a %d byte copy", off, d.Size)
	}
	from = off
	if off > 0 {
		t.copiesResumed.Add(1)
	}
	buf := make([]byte, snapfile.ChunkBytes)
	for uint64(off) < d.Size {
		n := min(int64(len(buf)), int64(d.Size)-off) //nolint:gosec // size fits int64
		if _, err := r.ReadAt(buf[:n], off); err != nil {
			return from, false, fmt.Errorf("read copy at %d: %w", off, err)
		}
		// Waiting for the bandwidth cap is this side's own doing, not a
		// stall by the peer.
		wd.Stop()
		if err := t.pace.wait(ctx, int(n)); err != nil {
			return from, false, err
		}
		wd.Reset(stall)
		chunk := &SnapshotUpload{Body: &SnapshotUpload_Chunk{Chunk: &SnapshotChunk{
			Offset: uint64(off), //nolint:gosec // off is non-negative
			Data:   buf[:n],
			Crc32C: snapfile.ChunkCRC(buf[:n]),
		}}}
		if err := s.Send(chunk); err != nil {
			// The receiver ended the stream; its reply says why.
			return from, false, upErr(s, err)
		}
		off += n
		wd.Reset(stall)
	}
	_ = s.CloseSend()
	// The receiver now verifies the whole file, however long that takes, and
	// reports how much it has checked. Only a rising count is progress: a
	// receiver whose disk hangs keeps replying but checks nothing more.
	wd.Reset(stall)
	var verified uint64
	for {
		reply, err = s.Recv()
		if err != nil {
			return from, false, err
		}
		if reply.GetError() != "" {
			return from, false, errors.New(reply.GetError())
		}
		if reply.GetDone() {
			return from, false, nil
		}
		if reply.GetOffset() > verified {
			verified = reply.GetOffset()
			wd.Reset(stall)
		}
	}
}

// SnapshotServer is the SnapshotTransfer service: the receiving end of copy
// transfers.
type SnapshotServer struct {
	UnimplementedSnapshotTransferServer
	router Router
	files  SnapshotFiles
	slots  chan struct{}

	// calls is the receives still running, and the verifies a receive gave
	// up on but that still hold their stage; see Wait.
	calls sync.WaitGroup

	// reserved is the bytes the receives in flight still expect to write.
	// Each space check subtracts it from the free space, or two copies that
	// each fit alone would both be accepted onto a disk that holds one.
	spaceMu  sync.Mutex
	reserved uint64

	// inUse is the copies being received, from accept until their stage is
	// closed. A second receive of the same copy would share its .part file,
	// so it is refused; this includes a copy whose verify was abandoned but
	// is still running.
	useMu sync.Mutex
	inUse map[string]bool
}

// markUse claims a copy id, reporting false if it is already in use.
func (s *SnapshotServer) markUse(id string) bool {
	s.useMu.Lock()
	defer s.useMu.Unlock()
	if s.inUse[id] {
		return false
	}
	if s.inUse == nil {
		s.inUse = map[string]bool{}
	}
	s.inUse[id] = true
	return true
}

func (s *SnapshotServer) clearUse(id string) {
	s.useMu.Lock()
	delete(s.inUse, id)
	s.useMu.Unlock()
}

// busy reports whether a copy id is in use.
func (s *SnapshotServer) busy(id string) bool {
	s.useMu.Lock()
	defer s.useMu.Unlock()
	return s.inUse[id]
}

// NewSnapshotServer builds the receiver. maxReceives bounds how many copies
// may arrive at once, 0 meaning 2; one more is refused rather than queued, so
// a burst of senders cannot pin streams open on a node that cannot take them.
func NewSnapshotServer(r Router, files SnapshotFiles, maxReceives int) *SnapshotServer {
	if maxReceives <= 0 {
		maxReceives = 2
	}
	return &SnapshotServer{router: r, files: files, slots: make(chan struct{}, maxReceives)}
}

// Wait blocks until every receive has returned and every stage it opened
// is closed, including one a verify the receive gave up on still holds.
// Call it after the gRPC server has stopped, which ends the calls but does
// not wait for them, and before the copy files are opened again: a node
// reopened on the same directory would otherwise resume a .part file the
// old receive is still writing, syncing or reading back.
//
// It gives up after SnapshotWaitBound, logging, so that a verify hung on a
// dead disk cannot hold the node's Close for ever.
func (s *SnapshotServer) Wait() {
	done := make(chan struct{})
	go func() {
		s.calls.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(SnapshotWaitBound):
		log.Printf("rpc: copy receives still hold their files after %v; not waiting for them any longer", SnapshotWaitBound)
	}
}

func refuse(s SnapshotTransfer_SendServer, format string, args ...any) error {
	return s.Send(&SnapshotReply{Error: fmt.Sprintf(format, args...)})
}

// Send receives one copy. Any failure is told to the sender as a reply and
// ends the call cleanly, since the stream itself is not at fault.
func (s *SnapshotServer) Send(stream SnapshotTransfer_SendServer) error {
	s.calls.Add(1)
	defer s.calls.Done()
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	begin := first.GetBegin()
	if begin == nil {
		return refuse(stream, "the first message of a copy transfer must be a begin")
	}
	var m raftpb.Message
	if err := proto.Unmarshal(begin.GetMsg(), &m); err != nil {
		return refuse(stream, "undecodable message from node %d: %v", begin.GetFrom(), err)
	}
	d, ok := copyDescriptor(&m)
	if !ok {
		return refuse(stream, "the message does not name a copy")
	}
	if uint64(d.Partition) != begin.GetGroup() {
		return refuse(stream, "the copy is of partition %d but the transfer is for group %d",
			d.Partition, begin.GetGroup())
	}
	if s.files == nil {
		return refuse(stream, "this node cannot receive copies")
	}
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
	default:
		return refuse(stream, "too many copies are arriving; try again later")
	}

	if !s.markUse(d.ID()) {
		return refuse(stream, "copy %s is already being received or verified; try again later", d.ID())
	}
	// Cleared when the stage is closed, which for an abandoned verify is
	// later, by the goroutine that is still running it.
	clearUse := true
	defer func() {
		if clearUse {
			s.clearUse(d.ID())
		}
	}()

	// A receiver keeps only the newest copy of a partition. The older ones
	// go first, so that the space check does not count them: on a disk with
	// room for one copy, an older partial would otherwise keep every newer
	// copy out for good.
	if err := s.files.Supersede(begin.GetGroup(), d); err != nil {
		return refuse(stream, "%v", err)
	}
	// Checked before anything is staged: a copy that cannot fit must cost
	// the receiver nothing, not a file it then has to clean up. Bytes already
	// held count as used, so a resume needs only what is still to come, and
	// bytes other receives have yet to write are not free.
	held, err := s.files.Held(begin.GetGroup(), d)
	if err != nil {
		return refuse(stream, "cannot tell how much of the copy is held: %v", err)
	}
	remaining := d.Size - min(d.Size, uint64(max(held, 0))) //nolint:gosec // held is clamped non-negative
	claim, err := s.reserve(remaining, d.Size)
	if err != nil {
		return refuse(stream, "%v", err)
	}
	defer claim.release()
	st, err := s.files.Stage(begin.GetGroup(), d)
	if err != nil {
		return refuse(stream, "cannot stage the copy: %v", err)
	}
	closeStage := true
	defer func() {
		if closeStage {
			st.Close()
		}
	}()

	if err := stream.Send(&SnapshotReply{Offset: uint64(st.Offset())}); err != nil { //nolint:gosec // never negative
		return err
	}
	// Recv runs in its own goroutine so that a sender that goes silent can be
	// abandoned: returning from this handler is what ends the stream and
	// unblocks that Recv.
	type upload struct {
		up  *SnapshotUpload
		err error
	}
	ups := make(chan upload)
	done := make(chan struct{})
	defer close(done)
	go func() {
		for {
			up, err := stream.Recv()
			select {
			case ups <- upload{up, err}:
			case <-done:
				return
			}
			if err != nil {
				return
			}
		}
	}()
	stall := time.NewTimer(SnapshotStallTimeout)
	defer stall.Stop()
	written := st.Offset()
	for uint64(st.Offset()) < d.Size { //nolint:gosec // never negative
		var u upload
		select {
		case u = <-ups:
		case <-stall.C:
			// What was received stays staged; the next attempt resumes.
			return refuse(stream, "no chunk arrived for %v", SnapshotStallTimeout)
		}
		if u.err != nil {
			// The sender went away. What was received stays staged, and
			// the next attempt resumes from it.
			if errors.Is(u.err, io.EOF) {
				return nil
			}
			return u.err
		}
		c := u.up.GetChunk()
		if c == nil {
			return refuse(stream, "expected a chunk")
		}
		// The check before the receive is a forecast: the data store and
		// raftdb share this disk and keep writing while the copy lands. A
		// full disk fails their writes too, and stops every group on the
		// node, so each chunk is checked again and the receive gives up
		// while the margin is still free. Its partial goes with it: a
		// resume of a copy that does not fit could only fill the disk.
		if err := claim.fits(uint64(len(c.GetData())), d.Size); err != nil {
			closeStage = false
			st.Discard()
			return refuse(stream, "%v", err)
		}
		if err := st.WriteAt(int64(c.GetOffset()), c.GetData(), c.GetCrc32C()); err != nil { //nolint:gosec // WriteAt rejects what does not fit
			// A disk that filled anyway, under some other writer, is
			// given back at once rather than held for a resume.
			if errors.Is(err, syscall.ENOSPC) {
				closeStage = false
				st.Discard()
			}
			return refuse(stream, "%v", err)
		}
		// The bytes now on disk are no longer free, so the claim on them
		// would count them twice.
		claim.shrink(uint64(max(st.Offset()-written, 0))) //nolint:gosec // clamped
		written = max(written, st.Offset())
		if !stall.Stop() {
			select {
			case <-stall.C:
			default:
			}
		}
		stall.Reset(SnapshotStallTimeout)
	}
	// The group sees the MsgSnap only now, after Finish has checked the whole
	// file: raft never holds a snapshot whose copy is incomplete.
	// The verify is counted in calls on its own, since it can outlive the
	// receive: late, run when an abandoned Finish returns, is what ends it.
	s.calls.Add(1)
	late := func() {
		st.Close()
		s.clearUse(d.ID())
		s.calls.Done()
	}
	abandoned, err := finishWithProgress(stream, st, late)
	if !abandoned {
		s.calls.Done()
	}
	if err != nil {
		if abandoned {
			// Finish is still running against the file, so closing the
			// stage under it would race; late closes it and releases the
			// copy when Finish returns.
			clearUse = false
			closeStage = false
		}
		return refuse(stream, "the copy did not verify: %v", err)
	}
	if err := s.router.Deliver(begin.GetGroup(), &m); err != nil {
		return refuse(stream, "group %d: %v", begin.GetGroup(), err)
	}
	return stream.Send(&SnapshotReply{Offset: d.Size, Done: true})
}

// finishWithProgress runs Finish, which reads the whole file back, while
// telling the sender how many bytes it has verified. The sender treats only a
// rising count as progress, so this gives up the same way when the count stops
// rising for SnapshotStallTimeout: a hung disk must not hold a receive slot.
//
// Whoever returns second owns the stage. If Finish returns first, the caller
// gets its result and closes the stage as usual. If this returns first, for
// any reason (a stall, a reply that cannot be sent, the stream's end), it
// reports abandoned, and late runs when Finish returns, to close the stage and
// release the copy: nothing may close the stage while Finish still reads it.
func finishWithProgress(stream SnapshotTransfer_SendServer, st SnapshotStage, late func()) (abandoned bool, err error) {
	const running, finished, gaveUp = 0, 1, 2
	var state atomic.Int32
	res := make(chan error, 1)
	go func() {
		err := st.Finish()
		if state.CompareAndSwap(running, finished) {
			res <- err
			return
		}
		late()
	}()
	// leave hands the stage to the Finish goroutine, unless Finish has just
	// returned, in which case its result stands and the caller keeps it.
	leave := func(why error) (bool, error) {
		if state.CompareAndSwap(running, gaveUp) {
			return true, why
		}
		return false, <-res
	}
	tick := time.NewTicker(SnapshotStallTimeout / 3)
	defer tick.Stop()
	last, advanced := int64(0), time.Now()
	for {
		select {
		case err := <-res:
			return false, err
		case <-stream.Context().Done():
			return leave(stream.Context().Err())
		case <-tick.C:
			v := st.Verified()
			if v > last {
				last, advanced = v, time.Now()
			} else if time.Since(advanced) >= SnapshotStallTimeout {
				return leave(fmt.Errorf("no progress verifying for %v", SnapshotStallTimeout))
			}
			if err := stream.Send(&SnapshotReply{Offset: uint64(last)}); err != nil { //nolint:gosec // never negative
				return leave(err)
			}
		}
	}
}

// upErr explains a failed Send. A stream that ends under a sender reports
// io.EOF, which says nothing; the reason is the receiver's last reply, or the
// stream's own status.
func upErr(s SnapshotTransfer_SendClient, err error) error {
	if !errors.Is(err, io.EOF) {
		return err
	}
	r, rerr := s.Recv()
	if rerr != nil {
		return rerr
	}
	if r.GetError() != "" {
		return errors.New(r.GetError())
	}
	return err
}

// claim is what one receive has reserved of the free space.
type claim struct {
	s         *SnapshotServer
	remaining uint64
}

// shrink lowers the claim by n bytes that have been written, so they are
// counted once, in the free space, rather than again in the claim.
func (c *claim) shrink(n uint64) {
	c.s.spaceMu.Lock()
	defer c.s.spaceMu.Unlock()
	n = min(n, c.remaining)
	c.remaining -= n
	c.s.reserved -= n
}

// fits reports whether n more bytes of a copy of the given size can land
// and still leave its margin free, counting the space other receives have
// claimed as used. This receive's own claim is not counted: those are the
// bytes it is about to write.
func (c *claim) fits(n, size uint64) error {
	c.s.spaceMu.Lock()
	defer c.s.spaceMu.Unlock()
	free, err := c.s.files.FreeBytes()
	if err != nil {
		return fmt.Errorf("cannot tell how much disk is free: %w", err)
	}
	others := c.s.reserved - c.remaining
	if need := others + n + snapfile.Margin(size); free < need {
		return fmt.Errorf("the disk ran short part way: %d free, %d promised to other copies, "+
			"and the next %d bytes would leave less than the %d to keep free", free, others, n, snapfile.Margin(size))
	}
	return nil
}

// release gives back whatever is still claimed. It must run on every exit.
func (c *claim) release() {
	c.shrink(c.remaining)
}

// reserve claims the space a receive still needs, refusing it when the free
// space, less what other receives have claimed, cannot hold it with the
// margin.
func (s *SnapshotServer) reserve(remaining, size uint64) (*claim, error) {
	s.spaceMu.Lock()
	defer s.spaceMu.Unlock()
	free, err := s.files.FreeBytes()
	if err != nil {
		return nil, fmt.Errorf("cannot tell how much disk is free: %w", err)
	}
	need := remaining + snapfile.Margin(size)
	if free < s.reserved || free-s.reserved < need {
		return nil, fmt.Errorf("not enough disk for the %d bytes of a %d byte copy still to come: %d free, %d promised to other copies, %d needed",
			remaining, size, free, s.reserved, need)
	}
	s.reserved += remaining
	return &claim{s: s, remaining: remaining}, nil
}
