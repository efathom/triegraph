package rpc

import (
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"go.etcd.io/raft/v3/raftpb"

	"triegraph/internal/snapfile"
)

// dirFiles receives into a real copy directory on a pretend disk of a fixed
// capacity: what the directory's files hold is what is no longer free. It
// shows how the transfer and the directory together spend the disk.
type dirFiles struct {
	t        *testing.T
	dir      *snapfile.Dir
	path     string
	capacity uint64
	// shrink, when set, is taken off the free space, standing for other
	// writers on the same disk.
	shrink atomic.Uint64
	// frees counts FreeBytes calls; shrinkAt, when non-zero, is the call
	// from which shrinkBy is taken off too, for a disk that fills part way.
	frees              atomic.Int64
	shrinkAt, shrinkBy uint64
}

func newDirFiles(t *testing.T, capacity uint64) *dirFiles {
	t.Helper()
	path := filepath.Join(t.TempDir(), "snaps")
	d, err := snapfile.OpenDir(path)
	if err != nil {
		t.Fatal(err)
	}
	return &dirFiles{t: t, dir: d, path: path, capacity: capacity}
}

func (f *dirFiles) Open(uint64, snapfile.Descriptor) (io.ReaderAt, func(), error) {
	return nil, nil, os.ErrNotExist
}

func (f *dirFiles) Stage(_ uint64, d snapfile.Descriptor) (SnapshotStage, error) {
	return f.dir.Stage(d)
}

func (f *dirFiles) Held(_ uint64, d snapfile.Descriptor) (int64, error) { return f.dir.Held(d) }

func (f *dirFiles) Supersede(_ uint64, d snapfile.Descriptor) error {
	f.dir.Supersede(d, nil)
	return nil
}

func (f *dirFiles) used() uint64 {
	var n uint64
	es, _ := os.ReadDir(f.path)
	for _, e := range es {
		if info, err := e.Info(); err == nil {
			n += uint64(info.Size()) //nolint:gosec // sizes are non-negative
		}
	}
	return n
}

func (f *dirFiles) FreeBytes() (uint64, error) {
	used := f.used() + f.shrink.Load()
	if n := uint64(f.frees.Add(1)); f.shrinkAt != 0 && n >= f.shrinkAt { //nolint:gosec // a count
		used += f.shrinkBy
	}
	return f.capacity - min(f.capacity, used), nil
}

// files lists the directory, for failure messages and checks.
func (f *dirFiles) files() []string {
	es, _ := os.ReadDir(f.path)
	var out []string
	for _, e := range es {
		out = append(out, e.Name())
	}
	return out
}

// partial leaves half of a copy staged, as a killed sender or a leader
// change does.
func (f *dirFiles) partial(d snapfile.Descriptor) {
	f.t.Helper()
	st, err := f.dir.Stage(d)
	if err != nil {
		f.t.Fatal(err)
	}
	half := make([]byte, d.Size/2)
	if err := st.WriteAt(0, half, snapfile.ChunkCRC(half)); err != nil {
		f.t.Fatal(err)
	}
	st.Close()
}

// On a disk with room for one copy, a partial of an older copy of the
// partition must not keep the newer one out: the older can never be
// installed once a newer exists, so the newer replaces it.
func TestANewerCopyIsAcceptedOverAnOlderPartialOnATightDisk(t *testing.T) {
	smallChunks(t)
	const chunk = 64 << 10
	size := uint64(8 * chunk)
	files := newDirFiles(t, size+snapfile.Margin(size)+chunk) // one copy, not one and a half
	old := snapfile.Descriptor{Partition: 1, Index: 5, Term: 1, Size: size, CRC: 1}
	files.partial(old)
	r := newRigWith(t, TransportOptions{}, 0, files)

	newer := snapfile.Descriptor{Partition: 1, Index: 9, Term: 1, Size: size, CRC: 2}
	if _, reply := rawBegin(t, r, 1, newer); reply.GetError() != "" {
		t.Fatalf("the newer copy was refused: %s (files %v)", reply.GetError(), files.files())
	}
	if m, _ := filepath.Glob(filepath.Join(files.path, old.ID()+".*")); len(m) != 0 {
		t.Errorf("the older partial is still on disk: %v", m)
	}
}

// crcOf is the descriptor checksum of the bytes genReader serves.
func crcOf(size int64) uint32 {
	b := make([]byte, size)
	_, _ = genReader{size: size}.ReadAt(b, 0)
	return crc32.Checksum(b, crc32.MakeTable(crc32.Castagnoli))
}

// The space check before a receive is only a forecast: other writers on
// the disk -- the data store, and raftdb's log -- can take the room while
// the copy lands. The receive must notice before it fills the disk they
// share, give up while the margin is still free, and leave no partial
// behind, since one that cannot fit would only hold the disk. The node goes
// on: the slot and the space claimed are given back, and the next copy that
// fits is received.
func TestAReceiveGivesUpWhenTheDiskRunsShortPartWay(t *testing.T) {
	smallChunks(t)
	const chunk = 64 << 10
	size := uint64(16 * chunk)
	files := newDirFiles(t, 1<<40)
	files.shrinkAt, files.shrinkBy = 5, 1<<40-snapfile.Margin(size) // the margin, barely
	r := newRigWith(t, TransportOptions{}, 0, files)

	d := snapfile.Descriptor{Partition: 1, Index: 5, Term: 1, Size: size, CRC: crcOf(int64(size))}
	r.group(1).Send([]*raftpb.Message{copyMsg(2, d)})
	recvWithin(t, r.rep.failed, "the failure report")
	until(t, "the receive slot to free itself", func() bool { return len(r.srv.slots) == 0 })
	if files.frees.Load() < 5 {
		t.Errorf("free space was read %d times; the receive never checked it after the start", files.frees.Load())
	}
	if left := files.files(); len(left) != 0 {
		t.Errorf("a receive the disk could not hold left %v", left)
	}
	r.srv.spaceMu.Lock()
	reserved := r.srv.reserved
	r.srv.spaceMu.Unlock()
	if reserved != 0 {
		t.Errorf("%d bytes are still claimed after the receive gave up", reserved)
	}

	files.shrinkAt = 0
	next := snapfile.Descriptor{Partition: 2, Index: 5, Term: 1, Size: size, CRC: crcOf(int64(size))}
	r.group(2).Send([]*raftpb.Message{copyMsg(2, next)})
	recvWithin(t, r.rep.finished, "the next copy to be received")
	if _, ok := files.dir.Staged(next); !ok {
		t.Errorf("the next copy is not staged: %v", files.files())
	}
}
