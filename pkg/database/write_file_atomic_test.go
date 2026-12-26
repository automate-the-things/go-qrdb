package database

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// TestWriteFileAtomic_FailuresAreTypedAndLeaveNoTemp: a write that cannot
// create its temp file, or cannot rename it into place, returns a
// *MetaWriteError naming the target, and leaves no temp file behind.
func TestWriteFileAtomic_FailuresAreTypedAndLeaveNoTemp(t *testing.T) {
	root := t.TempDir()

	missing := filepath.Join(root, "missing")
	err := writeFileAtomic(missing, "meta.json", []byte("{}"))
	var mw *MetaWriteError
	if !errors.As(err, &mw) || mw.Path != filepath.Join(missing, "meta.json") || !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("writeFileAtomic into a missing dir = %v, want *MetaWriteError for its path wrapping ErrNotExist", err)
	}

	// A non-empty directory where the file goes refuses the rename.
	dir := filepath.Join(root, "dir")
	if err := os.MkdirAll(filepath.Join(dir, "meta.json", "child"), 0o700); err != nil {
		t.Fatal(err)
	}
	err = writeFileAtomic(dir, "meta.json", []byte("{}"))
	if !errors.As(err, &mw) || mw.Path != filepath.Join(dir, "meta.json") {
		t.Fatalf("writeFileAtomic onto a directory = %v, want *MetaWriteError for its path", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "meta.json" {
		t.Fatalf("dir holds %v after the failed write, want only meta.json", entries)
	}

	// The same write succeeds once the path is free, with the data intact.
	if err := os.RemoveAll(filepath.Join(dir, "meta.json")); err != nil {
		t.Fatal(err)
	}
	if err := writeFileAtomic(dir, "meta.json", []byte(`{"a":1}`)); err != nil {
		t.Fatalf("writeFileAtomic: %v", err)
	}
	if got, err := os.ReadFile(filepath.Join(dir, "meta.json")); err != nil || string(got) != `{"a":1}` {
		t.Fatalf("meta.json = %q, %v; want the written data", got, err)
	}
}
