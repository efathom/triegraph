package sampling

import (
	"encoding/binary"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestEdgeColumnsRoundTrip(t *testing.T) {
	in := []Edge{
		{Seed: 1, Src: 1, Dst: 2, EType: 3, Hop: 0, Weight: 0.5},
		{Seed: 1, Src: 2, Dst: 9, EType: 3, Hop: 1, Weight: 1.5},
		{Seed: 7, Src: 7, Dst: 0, EType: 65535, Hop: 0, Weight: 0},
	}
	for _, withW := range []bool{false, true} {
		b := EncodeEdges(in, withW)
		if string(b[:4]) != edgeMagic {
			t.Fatalf("magic = %q", b[:4])
		}
		if n := binary.LittleEndian.Uint32(b[8:12]); n != 3 {
			t.Fatalf("n = %d, want 3", n)
		}
		// Layout: header, then seed/src/dst (8 each), etype (2), hop (1), weight (4 iff flag).
		want := edgeHeaderLen + 3*(8+8+8+2+1)
		if withW {
			want += 3 * 4
		}
		if len(b) != want {
			t.Fatalf("withWeights=%v: len = %d, want %d", withW, len(b), want)
		}
		out, err := DecodeEdges(b)
		if err != nil {
			t.Fatal(err)
		}
		for i := range in {
			exp := in[i]
			if !withW {
				exp.Weight = 0
			}
			if out[i] != exp {
				t.Errorf("withWeights=%v: edge %d = %+v, want %+v", withW, i, out[i], exp)
			}
		}
	}
}

func TestEdgeColumnsRejectGarbage(t *testing.T) {
	if _, err := DecodeEdges([]byte("nope")); err == nil {
		t.Error("a 4-byte buffer decoded")
	}
	b := EncodeEdges([]Edge{{Seed: 1}}, false)
	if _, err := DecodeEdges(b[:len(b)-1]); err == nil {
		t.Error("a truncated buffer decoded")
	}
}

func TestVIDColumnsRoundTrip(t *testing.T) {
	in := []uint64{5, 0, 1 << 63}
	out, err := DecodeVIDs(EncodeVIDs(in))
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 3 || out[0] != 5 || out[1] != 0 || out[2] != 1<<63 {
		t.Errorf("got %v", out)
	}
	if _, err := DecodeVIDs([]byte{1, 2, 3}); err == nil {
		t.Error("a 3-byte buffer decoded as vids")
	}
}

// The Python reader in sidecar/ decodes what Go writes. Skipped where uv is
// not installed.
func TestPythonReaderDecodesGoBlocks(t *testing.T) {
	if _, err := exec.LookPath("uv"); err != nil {
		t.Skip("uv not installed")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "edges.bin")
	b := EncodeEdges([]Edge{
		{Seed: 1, Src: 1, Dst: 2, EType: 3},
		{Seed: 1, Src: 2, Dst: 9, EType: 3, Hop: 1},
		{Seed: 7, Src: 7, Dst: 0, EType: 65535},
	}, false)
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("uv", "run", "--with", "pytest", "--with", "numpy", "pytest", "-q", "test_blocks.py")
	cmd.Dir = filepath.Join("..", "..", "sidecar")
	cmd.Env = append(os.Environ(), "TRIEGRAPH_EDGE_BLOCK="+path)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("python reader: %v\n%s", err, out)
	}
}
