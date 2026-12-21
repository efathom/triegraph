//go:build chaos

package cluster

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"triegraph/internal/pd"
)

// A chaos build's resolver dials the address the harness's file names
// ahead of PD's, and reads the file again on every lookup, so a node added
// while the others run is reached through the proxy the harness made for
// it. An id the file does not name is left to PD.
func TestThePeerAddressFileComesBeforePD(t *testing.T) {
	path := filepath.Join(t.TempDir(), "peers.json")
	old := peerAddrOverride
	t.Cleanup(func() { peerAddrOverride = old })
	peerAddrOverride = func(id uint64) (string, bool) { return peerAddrFrom(path, id) }

	d := pd.NewDirectory()
	d.Stores[7] = &pd.Store{ID: 7, Addr: "pd-7"}
	d.Stores[8] = &pd.Store{ID: 8, Addr: "pd-8"}
	r := newPDResolver(&fakePeers{}, func(context.Context) (*pd.Directory, error) { return d, nil })

	if a, ok := r.resolve(context.Background(), 7); !ok || a != "pd-7" {
		t.Errorf("no file: resolve(7) = %q, %v; want PD's pd-7", a, ok)
	}
	if err := os.WriteFile(path, []byte(`{"7":"proxy-7"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if a, ok := r.resolve(context.Background(), 7); !ok || a != "proxy-7" {
		t.Errorf("file written: resolve(7) = %q, %v; want proxy-7", a, ok)
	}
	if a, ok := r.resolve(context.Background(), 8); !ok || a != "pd-8" {
		t.Errorf("an id the file does not name: resolve(8) = %q, %v; want PD's pd-8", a, ok)
	}
	if err := os.WriteFile(path, []byte(`{"7":"proxy-7b"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if a, _ := r.resolve(context.Background(), 7); a != "proxy-7b" {
		t.Errorf("file rewritten: resolve(7) = %q, want proxy-7b", a)
	}
}
