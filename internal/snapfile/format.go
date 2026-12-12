// Package snapfile is the on-disk form of a raft snapshot copy.
//
// A copy is written once to a file, then streamed to a receiver in chunks and
// re-verified there, so a partition far larger than memory can be copied. The
// package has no dependency on the rest of triegraph or on raft.
//
// File layout, all integers little-endian:
//
//	magic      "TGSNAP01"                                   8
//	header     Partition u32, Index u64, Term u64,
//	           Managed u8, ConfState length u32, ConfState  25 + n
//	batches    repeated: length u32, CRC32C of data u32, data
//	trailer    sentinel 0xFFFFFFFF u32, batch count u64,
//	           byte count u64, CRC32C u32                   24
//
// The trailer's byte count and CRC describe every byte before the trailer. The Descriptor's CRC
// covers the whole file, trailer included. A file without a valid trailer is
// never accepted, so a truncated or half-written file cannot pass for a
// complete one.
package snapfile

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
)

var (
	castagnoli = crc32.MakeTable(crc32.Castagnoli)
	fileMagic  = [8]byte{'T', 'G', 'S', 'N', 'A', 'P', '0', '1'}
)

const (
	trailerSentinel = 0xFFFFFFFF
	trailerLen      = 4 + 8 + 8 + 4
	// maxConfState bounds the header allocation a corrupt length could force.
	maxConfState = 1 << 20
)

// Header is what a copy records about the state it was taken from.
type Header struct {
	Partition uint32
	Index     uint64
	Term      uint64
	Managed   bool
	// ConfState is an opaque marshalled raftpb.ConfState, kept opaque so this
	// package needs no raft dependency.
	ConfState []byte
}

// Writer writes a copy to an io.Writer.
type Writer struct {
	w       io.Writer
	header  Header
	sum     hash.Hash32
	size    uint64
	batches uint64
	closed  bool
	err     error
}

// NewWriter writes the magic and header and returns a Writer for the batches.
func NewWriter(w io.Writer, h Header) (*Writer, error) {
	if len(h.ConfState) > maxConfState {
		return nil, fmt.Errorf("snapfile: conf state is %d bytes, over %d", len(h.ConfState), maxConfState)
	}
	fw := &Writer{w: w, header: h, sum: crc32.New(castagnoli)}
	b := make([]byte, 0, 8+25+len(h.ConfState))
	b = append(b, fileMagic[:]...)
	b = binary.LittleEndian.AppendUint32(b, h.Partition)
	b = binary.LittleEndian.AppendUint64(b, h.Index)
	b = binary.LittleEndian.AppendUint64(b, h.Term)
	if h.Managed {
		b = append(b, 1)
	} else {
		b = append(b, 0)
	}
	b = binary.LittleEndian.AppendUint32(b, uint32(len(h.ConfState)))
	b = append(b, h.ConfState...)
	if err := fw.write(b); err != nil {
		return nil, err
	}
	return fw, nil
}

// write sends p to the destination and into the running checksum. Errors are
// sticky: after one failed write the file is unusable, so later calls refuse.
func (w *Writer) write(p []byte) error {
	if w.err != nil {
		return w.err
	}
	if _, err := w.w.Write(p); err != nil {
		w.err = err
		return err
	}
	w.sum.Write(p)
	w.size += uint64(len(p))
	return nil
}

// WriteBatch appends one framed batch.
func (w *Writer) WriteBatch(b []byte) error {
	if w.closed {
		return errors.New("snapfile: write after close")
	}
	if len(b) > BatchBytes {
		return fmt.Errorf("snapfile: batch is %d bytes, over %d", len(b), BatchBytes)
	}
	var frame [8]byte
	binary.LittleEndian.PutUint32(frame[:], uint32(len(b)))
	binary.LittleEndian.PutUint32(frame[4:], crc32.Checksum(b, castagnoli))
	if err := w.write(frame[:]); err != nil {
		return err
	}
	if err := w.write(b); err != nil {
		return err
	}
	w.batches++
	return nil
}

// Close writes the trailer and returns the file's total size and its
// whole-file CRC32C, which together fill a Descriptor.
func (w *Writer) Close() (size uint64, crc uint32, err error) {
	if w.closed {
		return 0, 0, errors.New("snapfile: already closed")
	}
	w.closed = true
	// The trailer carries the checksum of everything before it, so it is
	// captured before the trailer's own bytes enter the running sum. Close
	// then returns the sum including the trailer, which is the Descriptor's.
	t := make([]byte, 0, trailerLen)
	t = binary.LittleEndian.AppendUint32(t, trailerSentinel)
	t = binary.LittleEndian.AppendUint64(t, w.batches)
	t = binary.LittleEndian.AppendUint64(t, w.size)
	t = binary.LittleEndian.AppendUint32(t, w.sum.Sum32())
	if err := w.write(t); err != nil {
		return 0, 0, err
	}
	return w.size, w.sum.Sum32(), nil
}

// Reader reads a copy back and verifies it as it goes.
type Reader struct {
	r       io.Reader
	sum     hash.Hash32
	size    uint64
	batches uint64
	done    bool
}

// NewReader reads and checks the magic and header.
func NewReader(r io.Reader) (*Reader, Header, error) {
	fr := &Reader{r: r, sum: crc32.New(castagnoli)}
	var m [8]byte
	if err := fr.read(m[:]); err != nil {
		return nil, Header{}, err
	}
	if m != fileMagic {
		return nil, Header{}, errors.New("snapfile: bad magic")
	}
	var fixed [25]byte
	if err := fr.read(fixed[:]); err != nil {
		return nil, Header{}, err
	}
	h := Header{
		Partition: binary.LittleEndian.Uint32(fixed[:]),
		Index:     binary.LittleEndian.Uint64(fixed[4:]),
		Term:      binary.LittleEndian.Uint64(fixed[12:]),
	}
	switch fixed[20] {
	case 0:
	case 1:
		h.Managed = true
	default:
		return nil, Header{}, fmt.Errorf("snapfile: managed flag is %d", fixed[20])
	}
	n := binary.LittleEndian.Uint32(fixed[21:])
	if n > maxConfState {
		return nil, Header{}, fmt.Errorf("snapfile: conf state length %d is implausible", n)
	}
	if n > 0 {
		h.ConfState = make([]byte, n)
		if err := fr.read(h.ConfState); err != nil {
			return nil, Header{}, err
		}
	}
	return fr, h, nil
}

// read fills p and feeds it to the running checksum. A short read is always
// io.ErrUnexpectedEOF: the trailer marks the real end, so running out of bytes
// early means the file is truncated, never that it is finished.
func (r *Reader) read(p []byte) error {
	if _, err := io.ReadFull(r.r, p); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return err
	}
	r.sum.Write(p)
	r.size += uint64(len(p))
	return nil
}

// Next returns the next batch, or io.EOF once the trailer has been read and
// verified. The returned slice belongs to the caller.
func (r *Reader) Next() ([]byte, error) {
	if r.done {
		return nil, io.EOF
	}
	before, sum := r.size, r.sum.Sum32()
	var lenb [4]byte
	if err := r.read(lenb[:]); err != nil {
		return nil, err
	}
	n := binary.LittleEndian.Uint32(lenb[:])
	if n == trailerSentinel {
		return nil, r.finish(before, sum)
	}
	if int64(n) > int64(BatchBytes) {
		return nil, fmt.Errorf("snapfile: batch length %d is implausible", n)
	}
	var crcb [4]byte
	if err := r.read(crcb[:]); err != nil {
		return nil, err
	}
	data := make([]byte, n)
	if err := r.read(data); err != nil {
		return nil, err
	}
	if crc32.Checksum(data, castagnoli) != binary.LittleEndian.Uint32(crcb[:]) {
		return nil, errors.New("snapfile: batch checksum mismatch")
	}
	r.batches++
	return data, nil
}

// finish checks the trailer against what was read and that nothing follows
// it. before and sum are the byte count and checksum taken ahead of the
// sentinel, which is what the writer recorded.
func (r *Reader) finish(before uint64, sum uint32) error {
	var t [20]byte
	if err := r.read(t[:]); err != nil {
		return err
	}
	if got := binary.LittleEndian.Uint64(t[:]); got != r.batches {
		return fmt.Errorf("snapfile: trailer counts %d batches, read %d", got, r.batches)
	}
	if got := binary.LittleEndian.Uint64(t[8:]); got != before {
		return fmt.Errorf("snapfile: trailer counts %d bytes, read %d", got, before)
	}
	if got := binary.LittleEndian.Uint32(t[16:]); got != sum {
		return errors.New("snapfile: trailer checksum mismatch")
	}
	var extra [1]byte
	// ReadFull, not Read: a (0, nil) result is legal and is not data.
	if _, err := io.ReadFull(r.r, extra[:]); !errors.Is(err, io.EOF) {
		return errors.New("snapfile: data after the trailer")
	}
	r.done = true
	return io.EOF
}
