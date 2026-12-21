package snapfile

import (
	"bytes"
	"errors"
	"io"
	"math/rand/v2"
	"testing"
)

func writeCopy(t *testing.T, h Header, batches [][]byte) ([]byte, uint64, uint32) {
	t.Helper()
	var buf bytes.Buffer
	w, err := NewWriter(&buf, h)
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range batches {
		if err := w.WriteBatch(b); err != nil {
			t.Fatal(err)
		}
	}
	size, crc, err := w.Close()
	if err != nil {
		t.Fatal(err)
	}
	return buf.Bytes(), size, crc
}

// readAll drains a reader and returns the batches and the terminating error.
func readAll(b []byte) ([][]byte, Header, error) {
	r, h, err := NewReader(bytes.NewReader(b))
	if err != nil {
		return nil, h, err
	}
	var out [][]byte
	for {
		batch, err := r.Next()
		if err != nil {
			return out, h, err
		}
		out = append(out, batch)
	}
}

func randomBatches(rng *rand.Rand, n int) [][]byte {
	out := make([][]byte, n)
	for i := range out {
		b := make([]byte, rng.IntN(BatchBytes+1))
		for j := range b {
			b[j] = byte(rng.Uint32())
		}
		out[i] = b
	}
	return out
}

func TestARoundTripKeepsEveryBatch(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	batches := randomBatches(rng, 50)
	h := Header{Partition: 3, Index: 99, Term: 7, Managed: true, ConfState: []byte("voters")}
	file, size, _ := writeCopy(t, h, batches)
	if size != uint64(len(file)) {
		t.Fatalf("Close reported size %d, file is %d bytes", size, len(file))
	}
	got, gh, err := readAll(file)
	if !errors.Is(err, io.EOF) {
		t.Fatalf("read ended with %v, want io.EOF", err)
	}
	if gh.Partition != h.Partition || gh.Index != h.Index || gh.Term != h.Term || !gh.Managed || !bytes.Equal(gh.ConfState, h.ConfState) {
		t.Fatalf("header %+v, want %+v", gh, h)
	}
	if len(got) != len(batches) {
		t.Fatalf("read %d batches, wrote %d", len(got), len(batches))
	}
	for i := range got {
		if !bytes.Equal(got[i], batches[i]) {
			t.Fatalf("batch %d differs", i)
		}
	}
}

// BatchBytes is what a writer aims for, not a cap: a batch holding one row
// larger than it is written and read back whole, up to MaxBatchBytes.
func TestABatchOverBatchBytesRoundTripsUpToTheCap(t *testing.T) {
	var buf bytes.Buffer
	w, err := NewWriter(&buf, Header{})
	if err != nil {
		t.Fatal(err)
	}
	big := bytes.Repeat([]byte{7}, BatchBytes+1)
	if err := w.WriteBatch(big); err != nil {
		t.Fatalf("a batch of %d bytes, under the %d cap: %v", len(big), MaxBatchBytes, err)
	}
	if _, _, err := w.Close(); err != nil {
		t.Fatal(err)
	}
	r, _, err := NewReader(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := r.Next(); err != nil || !bytes.Equal(got, big) {
		t.Fatalf("read back %d bytes, %v; want the %d written", len(got), err, len(big))
	}
}

func TestAWriterRefusesABatchOverTheCap(t *testing.T) {
	w, err := NewWriter(io.Discard, Header{})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.WriteBatch(make([]byte, MaxBatchBytes+1)); err == nil {
		t.Fatal("a batch over MaxBatchBytes was accepted")
	}
}

func TestACorruptByteIsRefused(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	batches := make([][]byte, 5)
	for i := range batches {
		batches[i] = make([]byte, 1000+rng.IntN(1000))
		for j := range batches[i] {
			batches[i][j] = byte(rng.Uint32())
		}
	}
	file, _, _ := writeCopy(t, Header{Index: 1, ConfState: []byte("cs")}, batches)
	for range 200 {
		pos := rng.IntN(len(file))
		bad := bytes.Clone(file)
		bad[pos] ^= 1 << rng.IntN(8)
		if _, _, err := readAll(bad); err == nil || errors.Is(err, io.EOF) {
			t.Fatalf("a flipped bit at %d of %d was not refused (err %v)", pos, len(file), err)
		}
	}
}

func TestATruncatedFileIsRefused(t *testing.T) {
	rng := rand.New(rand.NewPCG(5, 6))
	file, _, _ := writeCopy(t, Header{ConfState: []byte("cs")}, randomBatches(rng, 4))
	for i := range 10 {
		cut := i * len(file) / 10
		if _, _, err := readAll(file[:cut]); err == nil || errors.Is(err, io.EOF) {
			t.Fatalf("a file cut at %d of %d ended with %v", cut, len(file), err)
		}
	}
	if _, _, err := readAll(file[:len(file)-1]); err == nil || errors.Is(err, io.EOF) {
		t.Fatalf("a file missing its last byte ended with %v", err)
	}
}

func TestDataAfterTheTrailerIsRefused(t *testing.T) {
	file, _, _ := writeCopy(t, Header{}, [][]byte{[]byte("a")})
	if _, _, err := readAll(append(file, 0)); err == nil || errors.Is(err, io.EOF) {
		t.Fatalf("trailing data ended with %v", err)
	}
}

func TestDescriptorRoundTripsAndIsRecognised(t *testing.T) {
	d := Descriptor{Partition: 4, Index: 1 << 40, Term: 9, Size: 1 << 33, CRC: 0xdeadbeef, Managed: true}
	got, err := ParseDescriptor(d.Marshal())
	if err != nil || got != d {
		t.Fatalf("round trip gave %+v, %v; want %+v", got, err, d)
	}
	if !IsDescriptor(d.Marshal()) {
		t.Fatal("a descriptor is not recognised")
	}
	if d.ID() != "4-1099511627776-9" {
		t.Fatalf("ID is %q", d.ID())
	}
	// Protobuf field 1, length-delimited, holding some bytes: the shape of
	// today's in-memory snapshot payload.
	payload := append([]byte{0x0a, 5}, "hello"...)
	if IsDescriptor(payload) || IsDescriptor(nil) || IsDescriptor([]byte{}) {
		t.Fatal("a non-descriptor was recognised")
	}
	if _, err := ParseDescriptor(payload); err == nil {
		t.Fatal("a protobuf payload parsed as a descriptor")
	}
	if _, err := ParseDescriptor(d.Marshal()[:10]); err == nil {
		t.Fatal("a short descriptor parsed")
	}
}

// A descriptor may carry the group's ConfVer at its index. One without it
// keeps the old layout, byte for byte, so that a node that does not know
// the field still parses it; and an old one parses with HasConfVer false.
func TestADescriptorCarriesTheConfVerOnlyWhenKnown(t *testing.T) {
	d := Descriptor{Partition: 4, Index: 10, Term: 2, Size: 8, CRC: 1, ConfVer: 7, HasConfVer: true}
	got, err := ParseDescriptor(d.Marshal())
	if err != nil || got != d {
		t.Fatalf("round trip gave %+v, %v; want %+v", got, err, d)
	}
	old := Descriptor{Partition: 4, Index: 10, Term: 2, Size: 8, CRC: 1}
	if n := len(old.Marshal()); n != 4+4+8+8+8+4+1 {
		t.Fatalf("a descriptor without a ConfVer is %d bytes, want the old 37", n)
	}
	got, err = ParseDescriptor(old.Marshal())
	if err != nil || got != old || got.HasConfVer {
		t.Fatalf("an old descriptor parsed as %+v, %v; want %+v", got, err, old)
	}
	if _, err := ParseDescriptor(d.Marshal()[:40]); err == nil {
		t.Fatal("a descriptor cut inside its ConfVer parsed")
	}
}

// zeroReader returns (0, nil) on every other call, which io.Reader permits.
type zeroReader struct {
	r    io.Reader
	flip bool
}

func (z *zeroReader) Read(p []byte) (int, error) {
	z.flip = !z.flip
	if z.flip {
		return 0, nil
	}
	return z.r.Read(p)
}

func TestAnEmptyReadAfterTheTrailerIsNotData(t *testing.T) {
	file, _, _ := writeCopy(t, Header{}, [][]byte{[]byte("a")})
	r, _, err := NewReader(&zeroReader{r: bytes.NewReader(file)})
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := r.Next(); err != nil {
			if !errors.Is(err, io.EOF) {
				t.Fatalf("ended with %v", err)
			}
			return
		}
	}
}
