package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"triegraph/internal/kv"
)

// A managed directory marked only with kv.ModeFile -- what triegraphd
// creates -- is managed to the bench's readers too.
func TestTheBenchReadsTheStoreModeMarker(t *testing.T) {
	for _, managed := range []bool{true, false} {
		dir := t.TempDir()
		if _, err := kv.ResolveMode(dir, false, nil, &managed); err != nil {
			t.Fatal(err)
		}
		got, err := storeIsManaged(dir)
		if err != nil || got != managed {
			t.Fatalf("storeIsManaged over store-mode=%v = %v, %v", managed, got, err)
		}
	}
	// And the legacy MANAGED file alone still reads managed.
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, managedMarker), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if got, err := storeIsManaged(dir); err != nil || !got {
		t.Fatalf("storeIsManaged over MANAGED = %v, %v", got, err)
	}
}

// A load writes kv.ModeFile, so cluster.Open and triegraphd open what the
// bench loaded in the mode it was loaded in; a managed load keeps writing
// MANAGED for older bench binaries.
func TestABenchLoadWritesTheStoreModeMarker(t *testing.T) {
	for _, managed := range []bool{true, false} {
		dir := t.TempDir()
		n, err := openForLoad(dir, managed)
		if err != nil {
			t.Fatal(err)
		}
		if n.Store().Managed() != managed {
			t.Fatalf("opened managed=%v, want %v", n.Store().Managed(), managed)
		}
		if err := n.Close(); err != nil {
			t.Fatal(err)
		}
		if err := markLoaded(dir, managed); err != nil {
			t.Fatal(err)
		}
		b, err := os.ReadFile(filepath.Join(dir, kv.ModeFile))
		want := map[bool]string{true: "managed", false: "unmanaged"}[managed]
		if err != nil || strings.TrimSpace(string(b)) != want {
			t.Fatalf("%s = %q, %v; want %s", kv.ModeFile, b, err, want)
		}
		if _, err := os.Stat(filepath.Join(dir, managedMarker)); (err == nil) != managed {
			t.Fatalf("MANAGED present=%v for a managed=%v load", err == nil, managed)
		}
		// Reloading in the other mode is refused, not loaded into.
		if n, err := openForLoad(dir, !managed); err == nil {
			_ = n.Close()
			t.Fatalf("a %s directory opened for a %s load", want, map[bool]string{true: "managed", false: "unmanaged"}[!managed])
		}
	}
}
