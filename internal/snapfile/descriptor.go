package snapfile

import (
	"encoding/binary"
	"errors"
	"fmt"
	"time"
)

// ChunkBytes is the size of one piece of a copy on the wire. It is a variable
// so that tests can shrink it; production code never writes to it.
var ChunkBytes = 1 << 20

// BatchBytes is the size a copy's writer aims each batch at, which bounds
// the memory a copy takes on either side to about one batch. A batch holding
// a single row larger than this is let through, up to MaxBatchBytes. It is
// a variable for the same reason as ChunkBytes.
var BatchBytes = 4 << 20

// MaxBatchBytes is the largest single batch a Writer accepts and a Reader
// reads, which bounds what a corrupt length can make a Reader allocate. It
// matches rpc.MaxMessageBytes, the gRPC frame cap (spec 11.4), without
// importing rpc: every row arrived through a raft entry inside one such
// frame, so any row fits a batch of its own. Batches are cut into
// ChunkBytes pieces on the wire, so a large one costs the transfer nothing.
const MaxBatchBytes = 32 << 20

// UnusedAfter is how long a copy may sit unopened before Sweep deletes it.
// It is a variable for the same reason as ChunkBytes.
var UnusedAfter = 10 * time.Minute

// descriptorMagic starts every marshalled Descriptor. Its first byte (0x54)
// decodes as protobuf wire type 4, which is invalid, so no protobuf message
// can be mistaken for a descriptor.
var descriptorMagic = [4]byte{'T', 'G', 'S', 'D'}

const descriptorLen = 4 + 4 + 8 + 8 + 8 + 4 + 1

// descriptorWithConfVerLen is the length of a descriptor that carries a
// ConfVer: the old layout and 8 bytes more.
const descriptorWithConfVerLen = descriptorLen + 8

// Descriptor names a copy and carries what the receiver needs to verify it:
// the exact size and the CRC32C of the whole file. It travels in the raft
// snapshot payload in place of the data itself.
//
// Layout, little-endian: magic "TGSD" (4), Partition (4), Index (8), Term (8),
// Size (8), CRC (4), Managed (1), and then, only when HasConfVer, ConfVer
// (8). A descriptor without one is the old layout byte for byte, so a node
// that predates the field still reads it.
type Descriptor struct {
	Partition uint32
	Index     uint64
	Term      uint64
	Size      uint64
	CRC       uint32
	Managed   bool
	// ConfVer is the group's count of applied membership changes at Index
	// (raftx.Group.ConfVer), when HasConfVer. A replica filled by the copy
	// takes it as its own: it never applies the changes the copy covers.
	ConfVer    uint64
	HasConfVer bool
}

// ID is the stable name of the copy, used for its file names.
func (d Descriptor) ID() string {
	return fmt.Sprintf("%d-%d-%d", d.Partition, d.Index, d.Term)
}

// Marshal encodes the descriptor.
func (d Descriptor) Marshal() []byte {
	b := make([]byte, 0, descriptorWithConfVerLen)
	b = append(b, descriptorMagic[:]...)
	b = binary.LittleEndian.AppendUint32(b, d.Partition)
	b = binary.LittleEndian.AppendUint64(b, d.Index)
	b = binary.LittleEndian.AppendUint64(b, d.Term)
	b = binary.LittleEndian.AppendUint64(b, d.Size)
	b = binary.LittleEndian.AppendUint32(b, d.CRC)
	managed := byte(0)
	if d.Managed {
		managed = 1
	}
	b = append(b, managed)
	if d.HasConfVer {
		b = binary.LittleEndian.AppendUint64(b, d.ConfVer)
	}
	return b
}

// IsDescriptor reports whether b starts with the descriptor magic. It is how
// a receiver tells a streamed copy from an in-memory snapshot payload.
func IsDescriptor(b []byte) bool {
	return len(b) >= len(descriptorMagic) && [4]byte(b[:4]) == descriptorMagic
}

// ParseDescriptor decodes a marshalled Descriptor.
func ParseDescriptor(b []byte) (Descriptor, error) {
	if !IsDescriptor(b) {
		return Descriptor{}, errors.New("snapfile: not a descriptor")
	}
	if len(b) != descriptorLen && len(b) != descriptorWithConfVerLen {
		return Descriptor{}, fmt.Errorf("snapfile: descriptor is %d bytes, want %d or %d",
			len(b), descriptorLen, descriptorWithConfVerLen)
	}
	b = b[4:]
	d := Descriptor{
		Partition: binary.LittleEndian.Uint32(b),
		Index:     binary.LittleEndian.Uint64(b[4:]),
		Term:      binary.LittleEndian.Uint64(b[12:]),
		Size:      binary.LittleEndian.Uint64(b[20:]),
		CRC:       binary.LittleEndian.Uint32(b[28:]),
	}
	switch b[32] {
	case 0:
	case 1:
		d.Managed = true
	default:
		return Descriptor{}, fmt.Errorf("snapfile: descriptor managed flag is %d", b[32])
	}
	if len(b) > 33 {
		d.ConfVer, d.HasConfVer = binary.LittleEndian.Uint64(b[33:]), true
	}
	return d, nil
}
