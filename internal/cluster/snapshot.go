package cluster

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"slices"
	"sync"
	"time"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"triegraph/internal/catalog"
	"triegraph/internal/kv"
	"triegraph/internal/raftx"
	"triegraph/internal/rpc"
	"triegraph/internal/snapfile"
)

// A partition copy is a file: a header naming the partition, its store mode
// and the Raft index it is labelled with, then the partition's rows in
// batches, each a WriteBatch in the codec a write uses -- every version of
// every key, tombstones included, at its own version. The leader builds one
// when a follower needs it (OpenSnapshot), the transfer stream stages it on
// the follower, and the follower installs it batch by batch
// (InstallSnapshot). Nothing holds more than one batch in memory, so a
// partition of any size can be copied.

// batchOverhead is what a batch's WriteBatch adds beyond its ops: the
// partition id's tag and varint.
const batchOverhead = 16

// snapshotBuild is one copy being built. Its read is fixed when it is
// opened; Write walks it later, off the group's loop.
type snapshotBuild struct {
	n   *Node
	pid uint32
	h   snapfile.Header
	// applied is the applied state the copy carries: the label's index and
	// the partition's L at it, taken on the loop. See OpenSnapshot.
	applied kv.Op

	mu sync.Mutex
	// x is the read the copy is taken from and scan the walk of it, both
	// nil once Write or Abort has taken them. Only the goroutine holding
	// them may close them.
	x    *kv.Txn
	scan *kv.VersionScan
	// cancel stops a running Write; nil when none runs.
	cancel context.CancelFunc
}

// OpenSnapshot fixes a consistent read of partition pid for a copy labelled
// index, term and cs, and returns the build that writes it.
//
// raftx calls it on the partition's apply loop between applied entries, so
// what the store holds for pid now is exactly what was applied through
// index. Write reads it later, off the loop, while the loop goes on
// applying, so the read has to keep out what lands after index:
//
//   - On an unmanaged store the read transaction is a snapshot as of its
//     start, which is now.
//   - A managed store has no such snapshot: a read sees every version at
//     or below its timestamp, whenever it was written. So the read is at L,
//     the newest store timestamp the partition has applied. Every entry
//     after index that lands rows at its own timestamp is above L
//     (requireFresh refuses it otherwise), so none of its rows is seen,
//     and every row applied through index is at or below L.
//
// A few writers land rows below their own timestamp, and a read at L can
// see such rows from an entry after index: a merge's moved rows keep the
// donor's versions, and a direct commit's rows go at its commit_ts. Raft
// applies every entry after index again over the copy, and both of those
// are idempotent over their own rows (the replay tests check each kind),
// as they already had to be over a crash between their two commits.
//
// The copy's applied state is not scanned but taken here, on the loop:
// index, and L as of index. A row scanned at L could not give it, since an
// install writes its applied state at a version of its own, above L.
//
// A managed partition with no L yet (an applied state from before L, or
// none) is not copied: there is no timestamp to read it at that keeps out
// the commands landing under the read. The refusal is raftx.ErrCopyNotYet,
// which raftx asks again after shortly and does not count as a failed
// build. The partition's first timestamped command gives it an L; on an
// idle one that is a close, which the closer proposes within its interval
// (Config.CloseInterval, one second by default). With the closer off, such
// a partition is copied only after its next write.
//
// The read's iterator is opened here too, which pins the store's tables as
// they are now (see kv.VersionScan): a discard timestamp moving past L
// before Write starts cannot reclaim a version the read needs.
func (n *Node) OpenSnapshot(pid uint32, index, term uint64, cs *raftpb.ConfState) (raftx.SnapshotBuild, error) {
	// An undecodable applied state is corruption, refused here as the
	// install would refuse it, rather than shipped to a follower that
	// stops on it.
	_, l, err := n.readAppliedState(pid)
	if err != nil {
		return nil, fmt.Errorf("cluster: partition %d: read the copy's applied state: %w", pid, err)
	}
	switch {
	case !n.data.Managed():
		l = 0
	case l == 0:
		return nil, fmt.Errorf("cluster: partition %d: no copy at %d before the partition has a newest "+
			"timestamp: %w", pid, index, raftx.ErrCopyNotYet)
	}
	return n.openCopy(pid, index, term, cs, l, l)
}

// openCopy opens a copy of pid labelled index, read at readTS (zero: the
// newest) and carrying l as its L. OpenSnapshot reads at l; a test can read
// newer rows than the label to model the writers that land rows below
// their own timestamp.
func (n *Node) openCopy(pid uint32, index, term uint64, cs *raftpb.ConfState, readTS, l uint64) (*snapshotBuild, error) {
	csb, err := proto.Marshal(cs)
	if err != nil {
		return nil, fmt.Errorf("cluster: partition %d: encode the copy's conf state: %w", pid, err)
	}
	x, err := n.data.NewReadTxn(readTS)
	if err != nil {
		return nil, fmt.Errorf("cluster: partition %d: open the copy's read: %w", pid, err)
	}
	applied := appliedOp(pid, index, l)
	if n.data.Managed() {
		// Every row of a managed copy has a version; the install writes its
		// own applied state and takes only L from this one.
		applied.Version = max(l, 1)
	}
	return &snapshotBuild{n: n, pid: pid, x: x, scan: x.OpenVersionScan(kv.PartitionPrefix(pid)), applied: applied,
		h: snapfile.Header{Partition: pid, Index: index, Term: term, Managed: n.data.Managed(), ConfState: csb}}, nil
}

// release closes the scan and discards the read.
func release(x *kv.Txn, scan *kv.VersionScan) {
	scan.Close()
	x.Discard()
}

// Abort abandons the build. A running Write is cancelled and lets go of the
// read itself; one not started yet never will start.
func (b *snapshotBuild) Abort() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.cancel != nil {
		b.cancel()
		return
	}
	if b.x != nil {
		release(b.x, b.scan)
		b.x, b.scan = nil, nil
	}
}

// Write writes the copy and returns its descriptor. Whatever it returns, it
// lets go of the read and leaves no file behind but a finished copy.
func (b *snapshotBuild) Write(ctx context.Context) ([]byte, error) {
	b.mu.Lock()
	x, scan := b.x, b.scan
	if x == nil {
		b.mu.Unlock()
		return nil, fmt.Errorf("cluster: partition %d: the copy at %d was abandoned", b.pid, b.h.Index)
	}
	b.x, b.scan = nil, nil
	ctx, cancel := context.WithCancel(ctx)
	b.cancel = cancel
	b.mu.Unlock()
	defer func() {
		b.mu.Lock()
		b.cancel = nil
		b.mu.Unlock()
		cancel()
		release(x, scan)
	}()
	d, err := b.n.writeCopy(ctx, scan, b.h, b.applied)
	if err != nil {
		return nil, err
	}
	return d.Marshal(), nil
}

// copyFlushed is called after each batch a copy writes. A variable so that
// a test can land writes while a copy is being read.
var copyFlushed = func() {}

// writeCopy streams the partition's rows from scan into a new copy file,
// with applied as its applied state in place of the scanned one.
func (n *Node) writeCopy(ctx context.Context, scan *kv.VersionScan, h snapfile.Header, applied kv.Op) (snapfile.Descriptor, error) {
	pid := h.Partition
	// Refused up front, never abandoned half way: a copy that fills the
	// disk takes the data store down with it. The size is an estimate from
	// table metadata, value log included (kv.Store.PartitionCopySize): an
	// exact one would be a second pass over the partition.
	size, err := n.data.PartitionCopySize(pid)
	if err != nil {
		return snapfile.Descriptor{}, fmt.Errorf("cluster: partition %d: size a copy: %w", pid, err)
	}
	free, err := freeBytes(n.snapDir)
	if err != nil {
		return snapfile.Descriptor{}, fmt.Errorf("cluster: partition %d: read free space for a copy: %w", pid, err)
	}
	if need := size + snapfile.Margin(size); free < need {
		return snapfile.Descriptor{}, fmt.Errorf("cluster: partition %d: no copy at %d: %d bytes free in %s, "+
			"and a copy of about %d bytes needs %d", pid, h.Index, free, n.snapDir, size, need)
	}
	p, err := n.snaps.Create(h)
	if err != nil {
		return snapfile.Descriptor{}, fmt.Errorf("cluster: partition %d: create a copy: %w", pid, err)
	}
	committed := false
	defer func() {
		if !committed {
			p.Abort()
		}
	}()

	limit := snapfile.BatchBytes - batchOverhead
	var (
		ops       []kv.Op
		used      int
		one       rpc.Op
		appliedAt = kv.AppliedIndexKey(pid)
	)
	flush := func() error {
		if len(ops) == 0 {
			return nil
		}
		data, err := encodeSnapshotBatch(pid, ops)
		if err != nil {
			return err
		}
		// Checked again at every batch: the estimate can be far short of
		// the copy, and the disk is the data store's too, which fails
		// every write on the node if it fills. The build gives up while
		// the margin is still free; the deferred Abort removes the file.
		free, err := freeBytes(n.snapDir)
		if err != nil {
			return fmt.Errorf("read free space: %w", err)
		}
		if margin := snapfile.Margin(size); free < margin+uint64(len(data)) {
			return fmt.Errorf("%d bytes free in %s, and the next batch of %d would leave less than "+
				"the %d to keep free: the copy is larger than its estimate of %d", free, n.snapDir,
				len(data), margin, size)
		}
		if err := p.Writer().WriteBatch(data); err != nil {
			return err
		}
		ops, used = ops[:0], 0
		copyFlushed()
		return nil
	}
	add := func(op kv.Op) error {
		// What the op adds to the encoded batch, exactly.
		one.Key, one.Val, one.Del, one.Version = op.Key, op.Val, op.Delete, op.Version
		size := protowire.SizeBytes(proto.Size(&one)) + 1
		// A row larger than a batch's target goes in a batch of its own;
		// one larger than any batch cannot have come through a raft entry.
		if size > snapfile.MaxBatchBytes-batchOverhead {
			return fmt.Errorf("cluster: partition %d: row %x is %d bytes, over a copy batch's %d",
				pid, op.Key, size, snapfile.MaxBatchBytes-batchOverhead)
		}
		if len(ops) > 0 && used+size > limit {
			if err := flush(); err != nil {
				return err
			}
		}
		ops = append(ops, op)
		used += size
		return nil
	}
	// A key's versions go into the copy oldest first, though the scan
	// gives them newest first. The installer writes the batches in order,
	// in separate commits, and the store may flush and compact between two
	// of them. Newest first, a key's tombstone can be pushed down and
	// dropped by compaction, once below the discard point, before the
	// older versions beneath it are even written; they then land above
	// where it was, and the deleted key has a value again. Oldest first,
	// every version is written before the ones that supersede it, which is
	// the order the store's compaction is built for.
	var key []kv.Op
	addKey := func() error {
		for i := len(key) - 1; i >= 0; i-- {
			if err := add(key[i]); err != nil {
				return err
			}
		}
		key = key[:0]
		return nil
	}
	err = scan.Each(func(op kv.Op) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		// The scanned applied state is left out; the copy carries the one
		// taken on the loop.
		if bytes.Equal(op.Key, appliedAt) {
			return nil
		}
		if len(key) > 0 && !bytes.Equal(key[0].Key, op.Key) {
			if err := addKey(); err != nil {
				return err
			}
		}
		key = append(key, op)
		return nil
	})
	if err == nil {
		err = addKey()
	}
	if err == nil {
		err = add(applied)
	}
	if err == nil {
		err = flush()
	}
	if err != nil {
		return snapfile.Descriptor{}, fmt.Errorf("cluster: partition %d: write the copy at %d: %w", pid, h.Index, err)
	}
	d, err := p.Commit()
	if err != nil {
		return snapfile.Descriptor{}, fmt.Errorf("cluster: partition %d: finish the copy at %d: %w", pid, h.Index, err)
	}
	committed = true
	n.copiesBuilt.Add(1)
	return d, nil
}

// CheckSnapshot reports whether InstallSnapshot would accept data for pid,
// without changing anything. raftx calls it before persisting a received
// snapshot (GroupConfig.CheckSnapshot), so one this replica can never
// install stops only its group instead of failing every restart.
//
// For a copy that is its descriptor, the staged file it names and that
// file's header: partition, store mode and index. The rows are checked as
// they are installed; the file's checksum was verified when it was staged.
// Old-format bytes, a whole dump, are decoded and checked in full as they
// always were.
func (n *Node) CheckSnapshot(pid uint32, data []byte) error {
	if !snapfile.IsDescriptor(data) {
		_, _, _, err := n.checkSnapshot(pid, data)
		return err
	}
	d, err := n.checkDescriptor(pid, data)
	if err != nil {
		return err
	}
	f, _, err := n.openStaged(pid, d)
	if err != nil {
		return err
	}
	return f.Close()
}

// checkDescriptor decodes a copy's descriptor and checks it names pid and
// this replica's store mode.
func (n *Node) checkDescriptor(pid uint32, data []byte) (snapfile.Descriptor, error) {
	d, err := snapfile.ParseDescriptor(data)
	if err != nil {
		return d, fmt.Errorf("cluster: partition %d: %w", pid, err)
	}
	if d.Partition != pid {
		return d, fmt.Errorf("cluster: copy of partition %d installed into partition %d", d.Partition, pid)
	}
	return d, n.checkCopyMode(pid, d.Managed)
}

// checkCopyMode refuses a copy from a replica in the other store mode.
func (n *Node) checkCopyMode(pid uint32, managed bool) error {
	if managed == n.data.Managed() {
		return nil
	}
	return fmt.Errorf("%w: partition %d: this replica is %s and the copy is from a %s replica",
		ErrModeMismatch, pid, storeModeName(n.data.Managed()), storeModeName(managed))
}

func storeModeName(managed bool) string {
	if managed {
		return "managed"
	}
	return "unmanaged"
}

// openStaged opens the staged file of copy d and checks its header against
// the descriptor. The caller closes the file.
func (n *Node) openStaged(pid uint32, d snapfile.Descriptor) (*os.File, *snapfile.Reader, error) {
	path, ok := n.snaps.Staged(d)
	if !ok {
		return nil, nil, fmt.Errorf("cluster: partition %d: copy %s is not staged here", pid, d.ID())
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, fmt.Errorf("cluster: partition %d: open copy %s: %w", pid, d.ID(), err)
	}
	r, h, err := snapfile.NewReader(bufio.NewReaderSize(f, 1<<20))
	if err == nil && (h.Partition != d.Partition || h.Index != d.Index || h.Term != d.Term) {
		err = fmt.Errorf("its header is for partition %d at %d (term %d)", h.Partition, h.Index, h.Term)
	}
	if err != nil {
		_ = f.Close()
		return nil, nil, fmt.Errorf("cluster: partition %d: copy %s: %w", pid, d.ID(), err)
	}
	if err := n.checkCopyMode(pid, h.Managed); err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	return f, r, nil
}

// checkSnapshot decodes and checks an old-format snapshot payload, one
// whole dump: the rows to install, the sender's L and, on a managed store,
// the newest version it carries.
func (n *Node) checkSnapshot(pid uint32, data []byte) (ops []kv.Op, newest, top uint64, err error) {
	var wb rpc.WriteBatch
	if err := proto.Unmarshal(data, &wb); err != nil {
		return nil, 0, 0, fmt.Errorf("cluster: partition %d: undecodable snapshot: %w", pid, err)
	}
	ops, newest, top, _, err = n.checkRows(pid, &wb, false)
	if err != nil {
		return nil, 0, 0, err
	}
	// On a managed store a dump with no versions at all is an unmanaged
	// sender's. (A copy file says its mode in its header instead.)
	if n.data.Managed() && top == 0 {
		return nil, 0, 0, fmt.Errorf("%w: partition %d: this replica is managed and the snapshot carries "+
			"no versions (an unmanaged sender)", ErrModeMismatch, pid)
	}
	return ops, newest, top, nil
}

// checkRows checks one batch of a copy or a whole old-format dump: its
// partition, and that every row has a version on a managed store and none
// on an unmanaged one. It returns the rows, the sender's L when the batch
// carries its applied state (haveL), and the newest version among the rows.
// haveApplied says an earlier batch already carried the applied state.
func (n *Node) checkRows(pid uint32, wb *rpc.WriteBatch, haveApplied bool) (ops []kv.Op, newest, top uint64, haveL bool, err error) {
	if wb.GetPid() != pid {
		return nil, 0, 0, false, fmt.Errorf("cluster: snapshot for partition %d installed into partition %d",
			wb.GetPid(), pid)
	}
	managed := n.data.Managed()
	ops = make([]kv.Op, 0, len(wb.GetOps()))
	// The sender's L rides in its applied state, newest version first.
	// Installing it is what keeps the ordering rule a replicated fact: a
	// replica caught up by snapshot must refuse exactly the commands its
	// peers refuse, so it must hold the L they hold. A legacy 8-byte value
	// carries none, and reads as zero on every replica alike.
	want := kv.AppliedIndexKey(pid)
	for _, op := range wb.GetOps() {
		v := op.GetVersion()
		switch {
		case managed && v == 0:
			return nil, 0, 0, false, fmt.Errorf("%w: partition %d: this replica is managed and the snapshot "+
				"carries a row with no version (an unmanaged sender)", ErrModeMismatch, pid)
		case !managed && v != 0:
			return nil, 0, 0, false, fmt.Errorf("%w: partition %d: this replica is unmanaged and the snapshot carries "+
				"versioned rows (a managed sender)", ErrModeMismatch, pid)
		}
		ops = append(ops, kv.Op{Key: op.GetKey(), Val: op.GetVal(), Delete: op.GetDel(), Version: v})
		top = max(top, v)
		if !haveApplied && !haveL && !op.GetDel() && bytes.Equal(op.GetKey(), want) {
			// Refused, not defaulted to zero: a replica installing L=0
			// would accept commands its peers reject, and diverge.
			_, l, err := decodeAppliedState(pid, op.GetVal())
			if err != nil {
				return nil, 0, 0, false, fmt.Errorf("cluster: partition %d: snapshot: %w", pid, err)
			}
			newest, haveL = l, true
		}
	}
	return ops, newest, top, haveL, nil
}

// freeBytes reports the space left where copies are written. A variable
// so that a test can make the disk look full.
var freeBytes = snapfile.FreeBytes

// An install waits for compaction before a batch while the store's level 0
// is nearly full (kv.PaceWrites), and the waits are bounded twice over.
// One wait lasts at most installPaceLimit: a compaction that has not
// drained level 0 by then is not coming soon. All of an install's waits
// together last at most installPaceBudget, after which it writes its other
// batches without waiting: the install runs on the partition's raft loop,
// which nothing else moves meanwhile, and level 0 is the whole store's, so
// another partition's steady writes could otherwise hold it back batch
// after batch. Badger's own stall still bounds an install that stops
// waiting. Variables so that a test can make the budget run out quickly.
var (
	installPaceLimit  = time.Minute
	installPaceBudget = 2 * time.Minute
)

// paceWrites is kv.Store.PaceWrites, a variable so that a test can hold an
// install back as if compaction had stopped.
var paceWrites = (*kv.Store).PaceWrites

// installRows writes a batch of a snapshot's rows. A variable so that a
// test can kill an install part way.
var installRows = (*kv.Store).ApplyVersionedOps

// InstallSnapshot replaces a partition's data with a copy's: data is the
// copy's descriptor, and the copy is the file staged for it here. Old-format
// bytes, a whole dump, go to installLegacy.
//
// The rows are more than one Badger commit can hold, so a kill can land in
// the middle of them, and what makes that harmless is that a torn install
// never looks finished:
//
//   - The applied state is written LAST, in a commit of its own. The copy
//     carries the sender's, as a row like any other, and it is left out
//     here: landing among the first rows it would say "applied through
//     N" over a fraction of N's rows, for good -- nothing would ever be
//     installed over it again, and reads here would be short.
//   - A marker outside the partition's prefix says the install is under
//     way. The rows include the partition's range record, by which a
//     partition born of a split is found at the next start, and its seal,
//     by which a merged-away one is found and dropped: a torn copy of
//     either is wrong. See recoverInstalls.
//   - The staged file is removed only once the marker is cleared and the
//     data store is synced, so a torn install is redone from it at the
//     next start: raftx persisted the snapshot before installing it, and
//     installs it again when the partition's data is behind it.
//
// It DROPS the prefix first. Merging would leave behind whatever this node
// holds that the copy does not -- state from a history it is abandoning,
// which is precisely what a snapshot install exists to discard. Before the
// drop the descriptor and the file's header are checked: partition, store
// mode and index. Each batch is then decoded, checked and written in its
// own store write, so memory holds one batch, whatever the partition's
// size.
func (n *Node) InstallSnapshot(pid uint32, index uint64, data []byte) error {
	if !snapfile.IsDescriptor(data) {
		return n.installLegacy(pid, index, data)
	}
	d, err := n.checkDescriptor(pid, data)
	if err != nil {
		return err
	}
	if d.Index != index {
		return fmt.Errorf("cluster: partition %d: copy %s installed at index %d", pid, d.ID(), index)
	}
	f, r, err := n.openStaged(pid, d)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	began := time.Now()

	if err := n.markInstalling(pid); err != nil {
		return err
	}
	if err := n.data.DropPrefix(kv.PartitionPrefix(pid)); err != nil {
		return fmt.Errorf("cluster: partition %d: drop before install: %w", pid, err)
	}
	var (
		newest, top uint64
		haveApplied bool
		applied     = kv.AppliedIndexKey(pid)
		batches     int
		installed   uint64
		paced       time.Duration
		pacing      = true
	)
	for {
		b, err := r.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("cluster: partition %d: read copy %s: %w", pid, d.ID(), err)
		}
		batches++
		if hook := n.cfg.InstallBatchHook; hook != nil {
			if err := hook(pid, batches); err != nil {
				return fmt.Errorf("cluster: partition %d: install copy %s at batch %d: %w", pid, d.ID(), batches, err)
			}
		}
		var wb rpc.WriteBatch
		if err := proto.Unmarshal(b, &wb); err != nil {
			return fmt.Errorf("cluster: partition %d: undecodable batch in copy %s: %w", pid, d.ID(), err)
		}
		ops, l, t, haveL, err := n.checkRows(pid, &wb, haveApplied)
		if err != nil {
			return err
		}
		if haveL {
			newest, haveApplied = l, true
		}
		top = max(top, t)
		// The rows, each at the version it had on the sender, so this
		// replica's history matches its peers' -- without the sender's
		// applied state.
		rows := slices.DeleteFunc(ops, func(op kv.Op) bool { return bytes.Equal(op.Key, applied) })
		// At compaction's pace, so that the memory the store takes for the
		// install does not grow with the partition, within the budget.
		if pacing {
			// gcOff closes as the node starts to close, before it stops
			// the groups and waits for their loops, this install's among
			// them: the install stops waiting then, not at its budget.
			waited, gaveUp := paceWrites(n.data, n.gcOff, min(installPaceLimit, installPaceBudget-paced))
			paced += waited
			if gaveUp && waited >= installPaceLimit {
				log.Printf("cluster: partition %d: install of copy %s waited %v for compaction before batch %d, "+
					"and goes on without it", pid, d.ID(), waited.Round(time.Millisecond), batches)
			}
			if paced >= installPaceBudget {
				pacing = false
				log.Printf("cluster: partition %d: install of copy %s has spent its %v budget waiting for compaction, "+
					"with %d batches written; it writes the rest without waiting", pid, d.ID(),
					paced.Round(time.Millisecond), batches-1)
			}
		}
		if err := installRows(n.data, rows); err != nil {
			return fmt.Errorf("cluster: partition %d: install: %w", pid, err)
		}
		installed += uint64(len(b))
		n.copyReached(d, d.Size+installed)
	}
	if err := n.finishInstall(pid, index, newest, top); err != nil {
		return err
	}
	// Only now: until the marker was cleared and the store synced, a
	// crash left an install to redo from this file.
	n.snaps.Remove(d)
	n.copyInstalled(InstalledCopy{Partition: pid, Index: d.Index, Term: d.Term})
	log.Printf("cluster: partition %d: installed copy %s, %d bytes in %d batches, in %v, %v of it waiting for compaction",
		pid, d.ID(), d.Size, batches, time.Since(began).Round(time.Millisecond), paced.Round(time.Millisecond))
	return nil
}

// InstalledCopy names a copy a replica installed.
type InstalledCopy struct {
	Partition   uint32
	Index, Term uint64
}

// maxInstalledCopies bounds the record InstalledCopiesForTest reads, so a
// long-running node does not grow it for ever.
const maxInstalledCopies = 256

// copyInstalled counts an install and records it.
func (n *Node) copyInstalled(c InstalledCopy) {
	n.copiesInstalled.Add(1)
	n.installedMu.Lock()
	defer n.installedMu.Unlock()
	if len(n.installedCopies) == maxInstalledCopies {
		n.installedCopies = slices.Delete(n.installedCopies, 0, 1)
	}
	n.installedCopies = append(n.installedCopies, c)
}

// InstalledCopiesForTest returns the copies this node has installed since
// it started, oldest first (the newest maxInstalledCopies of them). A test
// reads it to check the order installs happened in, which no count shows.
func (n *Node) InstalledCopiesForTest() []InstalledCopy {
	n.installedMu.Lock()
	defer n.installedMu.Unlock()
	return slices.Clone(n.installedCopies)
}

// CopyStats is what a node has done with partition copies since it
// started: copies built for followers, copies sent and how many of those
// transfers resumed a broken one, and copies installed from a leader.
type CopyStats struct {
	Built, Sent, Resumed, Installed uint64
}

// CopyStats reports the node's copies. An operator reads the same events
// in the log; tests read them here.
func (n *Node) CopyStats() CopyStats {
	tr := n.tr.CopyStats()
	return CopyStats{
		Built: n.copiesBuilt.Load(), Sent: tr.Sent, Resumed: tr.Resumed,
		Installed: n.copiesInstalled.Load(),
	}
}

// SnapshotsSent is how many partition copies this node has delivered to
// followers since it started.
func (n *Node) SnapshotsSent() uint64 { return n.tr.CopyStats().Sent }

// finishInstall completes an install whose rows have all landed: the lock
// index, the applied state, the marker, a sync, and L.
func (n *Node) finishInstall(pid uint32, index, newest, top uint64) error {
	managed := n.data.Managed()
	if !managed {
		newest, top = 0, index // listeners hear of an unmanaged install by its index
	}
	// The installed locks hold L back, so they are indexed before L is set.
	if err := n.rebuildLocks(pid); err != nil {
		return err
	}
	// Now it is complete, and says so. On a managed store the applied
	// state goes at the newest version any row carries: above everything
	// installed, so a read at latest finds it, and no newer than the
	// sender's own state. A copy of a partition with no rows yet has no
	// version to take, and the applied state, which must have one, takes
	// the lowest.
	idx := appliedOp(pid, index, newest)
	if managed {
		idx.Version = max(top, 1)
	}
	if err := n.data.ApplyVersionedOps([]kv.Op{idx}); err != nil {
		return fmt.Errorf("cluster: partition %d: install: record applied: %w", pid, err)
	}
	// The marker cleared and, for a placeholder, its record made normal,
	// in one synced write: a crash leaves the install to redo and the
	// placeholder, or neither.
	if err := n.completeInstall(pid); err != nil {
		return err
	}
	if managed {
		// Set, not merely forgotten, once the rows are in: the install runs
		// on the partition's own apply loop, so no check races it, and an
		// unconditional set overrides whatever a concurrent
		// NewestAppliedTS cached from the store while the prefix was
		// dropped.
		n.setNewestTS(pid, newest)
	}
	return n.installed(pid, top)
}

// markInstalling marks pid's install under way. At writeMeta's version,
// as its clearing is (installDoneOps): a mark at the auto counter would
// land below a clear written above a split's PD timestamp, and stay
// hidden under it.
func (n *Node) markInstalling(pid uint32) error {
	if err := n.writeMeta([]kv.Op{{Key: kv.InstallingKey(pid), Val: []byte{1}}}); err != nil {
		return fmt.Errorf("cluster: partition %d: mark install: %w", pid, err)
	}
	return nil
}

// installLegacy installs an old-format snapshot, a whole dump held in
// memory, as every snapshot was installed before copies were files. raftx
// uses it once, at startup, for a raftdb record written by an older
// release, which is at most 32 MiB; it then empties the record. So the
// install is synced before it returns: the record is the only other copy.
func (n *Node) installLegacy(pid uint32, index uint64, data []byte) error {
	ops, newest, top, err := n.checkSnapshot(pid, data)
	if err != nil {
		return err
	}
	// Dropped only once the payload has been read and checked in full, so
	// every refusal above leaves this replica's state as it was.
	if err := n.markInstalling(pid); err != nil {
		return err
	}
	if err := n.data.DropPrefix(kv.PartitionPrefix(pid)); err != nil {
		return fmt.Errorf("cluster: partition %d: drop before install: %w", pid, err)
	}
	applied := kv.AppliedIndexKey(pid)
	rows := slices.DeleteFunc(ops, func(op kv.Op) bool { return bytes.Equal(op.Key, applied) })
	if err := installRows(n.data, rows); err != nil {
		return fmt.Errorf("cluster: partition %d: install: %w", pid, err)
	}
	return n.finishInstall(pid, index, newest, top)
}

// recoverInstalls finds the partitions whose snapshot install a kill cut
// off, drops what was installed of each, and returns them: they are hosted
// here, whatever their rows say. raftx persists a snapshot before
// installing it, so starting such a partition's group with nothing applied
// installs it again, from the staged file, which is kept until the install
// finishes. Run at open, before anything reads the rows.
func (n *Node) recoverInstalls() ([]uint32, error) {
	var torn []uint32
	if err := n.data.ViewAt(0, func(x *kv.Txn) error {
		return x.ScanPrefix(kv.InstallingPrefix(), func(k, v []byte) error {
			if len(v) > 0 {
				torn = append(torn, kv.MetaPIDOf(k))
			}
			return nil
		})
	}); err != nil {
		return nil, err
	}
	for _, pid := range torn {
		if err := n.data.DropPrefix(kv.PartitionPrefix(pid)); err != nil {
			return nil, fmt.Errorf("cluster: partition %d: drop an unfinished install: %w", pid, err)
		}
	}
	return torn, nil
}

// installing reports whether an install of pid is under way or was cut off.
func (n *Node) installing(pid uint32) bool {
	var set bool
	_ = n.data.ViewAt(0, func(x *kv.Txn) error {
		v, err := x.Get(kv.InstallingKey(pid))
		set = err == nil && len(v) > 0
		return nil
	})
	return set
}

// installed finishes an install: the partition's catalog rows were replaced
// under the shared handle, which must re-read them, and listeners are told.
func (n *Node) installed(pid uint32, ts uint64) error {
	if err := catalog.Refresh(n.data, pid); err != nil {
		return fmt.Errorf("cluster: partition %d: reload catalog after install: %w", pid, err)
	}
	n.notifyInstalled(pid, ts)
	return nil
}

// keepCopy is the sweep's verdict on a staged or partly received copy: it
// stays while it can still be installed here -- its partition is hosted, or
// has an install under way, and the copy is not behind the partition's log.
// A copy behind the log is superseded, by a newer one or by the log itself,
// and would never be installed.
func (n *Node) keepCopy(d snapfile.Descriptor) bool {
	n.mu.RLock()
	_, hosted := n.groups[d.Partition]
	n.mu.RUnlock()
	if !hosted && !n.installing(d.Partition) {
		return false
	}
	// Read without registering the group: the partition may not be
	// hosted, only marked as installing, and must not join raftdb's GC.
	first, err := n.raft.FirstIndex(uint64(d.Partition))
	if err != nil {
		return true // kept when it cannot be judged
	}
	return d.Index+1 >= first
}

// sweepCopies deletes the copy files that are no longer of use: finished
// copies nobody has opened for a while, and staged ones keepCopy rejects.
func (n *Node) sweepCopies(now time.Time) {
	n.snaps.Sweep(now, n.keepCopy)
}

// nodeSnapshotFiles is the transfer stream's view of the node's copy
// directory: the finished copies it sends and the copies it receives.
type nodeSnapshotFiles struct{ n *Node }

var _ rpc.SnapshotFiles = nodeSnapshotFiles{}

// checkGroup refuses a copy that does not belong to the group it is sent
// for, or comes from a replica in the other store mode: refused before a
// byte of it is sent, rather than after it has filled the disk.
func (f nodeSnapshotFiles) checkGroup(group uint64, d snapfile.Descriptor) error {
	if uint64(d.Partition) != group {
		return fmt.Errorf("cluster: copy %s is not group %d's", d.ID(), group)
	}
	return f.n.checkCopyMode(d.Partition, d.Managed)
}

func (f nodeSnapshotFiles) Open(group uint64, d snapfile.Descriptor) (io.ReaderAt, func(), error) {
	if uint64(d.Partition) != group {
		return nil, nil, fmt.Errorf("cluster: copy %s is not group %d's", d.ID(), group)
	}
	r, release, err := f.n.snaps.Open(d)
	if err != nil {
		return nil, nil, err
	}
	return r, release, nil
}

func (f nodeSnapshotFiles) Stage(group uint64, d snapfile.Descriptor) (rpc.SnapshotStage, error) {
	if err := f.checkGroup(group, d); err != nil {
		return nil, err
	}
	st, err := f.n.snaps.Stage(d)
	if err != nil {
		return nil, err
	}
	return countedStage{SnapshotStage: st, n: f.n, d: d}, nil
}

// countedStage marks how far a copy's stage has got, as copy progress.
type countedStage struct {
	rpc.SnapshotStage
	n *Node
	d snapfile.Descriptor
}

func (s countedStage) WriteAt(off int64, p []byte, crc uint32) error {
	if err := s.SnapshotStage.WriteAt(off, p, crc); err != nil {
		return err
	}
	s.n.copyReached(s.d, uint64(off)+uint64(len(p))) //nolint:gosec // the stage refuses a negative offset
	return nil
}

// copyMark is how far this node has got with a copy of a partition: which
// copy, by its raft snapshot's index and term, and the furthest it got --
// the furthest byte received, then, past the copy's size, the bytes
// installed.
type copyMark struct {
	index, term, furthest uint64
}

// copyReached records that this node has got to at in copy d. The mark is
// a high-water mark for one copy: a copy started again from its first
// byte, or an install redone, leaves it where it was. A different copy
// starts a mark of its own.
func (n *Node) copyReached(d snapfile.Descriptor, at uint64) {
	n.copyMu.Lock()
	defer n.copyMu.Unlock()
	if n.copyMarks == nil {
		n.copyMarks = map[uint32]copyMark{}
	}
	m := n.copyMarks[d.Partition]
	if m.index != d.Index || m.term != d.Term {
		m = copyMark{index: d.Index, term: d.Term}
	}
	m.furthest = max(m.furthest, at)
	n.copyMarks[d.Partition] = m
}

// copyMarkOf is pid's copy mark: see copyReached.
func (n *Node) copyMarkOf(pid uint32) copyMark {
	n.copyMu.Lock()
	defer n.copyMu.Unlock()
	return n.copyMarks[pid]
}

// Supersede deletes the partition's older copies on disk, which d replaces.
// A staged one an install may still read stays: see installMayRead.
func (f nodeSnapshotFiles) Supersede(group uint64, d snapfile.Descriptor) error {
	if err := f.checkGroup(group, d); err != nil {
		return err
	}
	if hook := f.n.cfg.ReceiveCopyHook; hook != nil {
		if err := hook(d.Partition, d.ID()); err != nil {
			return err
		}
	}
	f.n.snaps.Supersede(d, f.n.installMayRead)
	return nil
}

// installMayRead reports whether an install may still read staged copy x.
// It may while the partition's install marker is set: an install cut off
// part way is redone from the file. It may also when x is the copy raft
// has accepted -- raftdb's snapshot record names its index and term --
// since raft saves the record before the install sets the marker, and a
// crash between the two leaves the install to be done at the next start.
// Deleting that file would fail the install and stop the group for good.
// When the record cannot be read, the file is kept.
func (n *Node) installMayRead(x snapfile.Descriptor) bool {
	if n.installing(x.Partition) {
		return true
	}
	index, term, err := n.raft.SnapshotID(uint64(x.Partition))
	if err != nil {
		return true
	}
	return index == x.Index && term == x.Term
}

func (f nodeSnapshotFiles) FreeBytes() (uint64, error) { return freeBytes(f.n.snapDir) }

func (f nodeSnapshotFiles) Held(group uint64, d snapfile.Descriptor) (int64, error) {
	if err := f.checkGroup(group, d); err != nil {
		return 0, err
	}
	return f.n.snaps.Held(d)
}
