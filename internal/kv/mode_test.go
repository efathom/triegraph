package kv

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func boolp(b bool) *bool { return &b }

// A directory `bench load --managed` marked with MANAGED alone is managed:
// opened with no setting it opens managed, and an explicit unmanaged
// setting is refused as a contradiction.
func TestALegacyManagedMarkerIsManaged(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "data.vlog"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, LegacyManagedFile), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if m, err := ResolveMode(dir, false, nil, boolp(false)); err != nil || !m {
		t.Fatalf("ResolveMode = %v, %v; want managed", m, err)
	}
	_, err := ResolveMode(dir, false, boolp(false), nil)
	if err == nil || !strings.Contains(err.Error(), "its "+LegacyManagedFile+" file") || !strings.Contains(err.Error(), "managed") || !strings.Contains(err.Error(), "unmanaged") {
		t.Fatalf("explicit unmanaged over MANAGED = %v, want a refusal naming both", err)
	}
}

// A crash mid-write leaves ModeFile.tmp in an otherwise empty directory.
// That is still a new directory: it takes the default and is marked, and
// the stray file is gone.
func TestAStrayMarkerTempFileLeavesTheDirectoryNew(t *testing.T) {
	dir := t.TempDir()
	tmp := filepath.Join(dir, ModeFile+".tmp")
	if err := os.WriteFile(tmp, []byte("manag"), 0o644); err != nil {
		t.Fatal(err)
	}
	if state, _, err := StoredMode(dir); err != nil || state != DirNew {
		t.Fatalf("StoredMode = %v, %v; want DirNew", state, err)
	}
	if m, err := ResolveMode(dir, false, nil, boolp(true)); err != nil || !m {
		t.Fatalf("ResolveMode = %v, %v; want managed (the default)", m, err)
	}
	if _, err := os.Stat(tmp); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stray %s survived: %v", tmp, err)
	}
	if state, m, err := StoredMode(dir); err != nil || state != DirMarked || !m {
		t.Fatalf("after: StoredMode = %v, %v, %v; want marked managed", state, m, err)
	}
}

// With neither a setting nor a default, a new directory is refused and
// left unmarked.
func TestANewDirectoryWithNoDefaultIsRefused(t *testing.T) {
	dir := t.TempDir()
	if _, err := ResolveMode(dir, false, nil, nil); !errors.Is(err, ErrNoMode) {
		t.Fatalf("ResolveMode = %v, want ErrNoMode", err)
	}
	if state, _, _ := StoredMode(dir); state != DirNew {
		t.Fatalf("a refused directory is %v, want still new", state)
	}
}
