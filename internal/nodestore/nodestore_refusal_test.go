// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package nodestore

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

func skipNoSymlinks(t *testing.T) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("symlinks need privileges on windows")
	}
}

// danglingChain makes first a chain of n symlinks, each to the next, the
// last to a path that does not exist, and returns first.
func danglingChain(t *testing.T, dir string, n int) string {
	t.Helper()
	for i := 0; i < n; i++ {
		if err := os.Symlink(filepath.Join(dir, fmt.Sprintf("l%d", i+1)), filepath.Join(dir, fmt.Sprintf("l%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	return filepath.Join(dir, "l0")
}

// A root that is a symlink to an absent target (an unmounted volume) may
// hold a store: Holds refuses it instead of reporting no store.
func TestHolds_UnresolvedRoot(t *testing.T) {
	skipNoSymlinks(t)
	dataDir := t.TempDir()
	root := rootDir(t, database.BackendPebble)
	if err := os.Symlink(filepath.Join(t.TempDir(), "unmounted"), filepath.Join(dataDir, root)); err != nil {
		t.Fatal(err)
	}
	held, err := Holds(dataDir, database.BackendPebble)
	var ure *UnresolvedRootError
	if held || !errors.As(err, &ure) {
		t.Fatalf("Holds(dangling root) = %v, %v; want UnresolvedRootError", held, err)
	}
	if ure.Path != filepath.Join(dataDir, root) {
		t.Fatalf("UnresolvedRootError.Path = %q", ure.Path)
	}
	if msg := err.Error(); !strings.Contains(msg, "exists but cannot be resolved") || !strings.Contains(msg, ure.Path) {
		t.Fatalf("UnresolvedRootError = %q", msg)
	}
}

// TestFindOther_RootCreatedDuringScan places a concurrent opener's creation
// of its root between the scan's open of that root and its Lstat: the root is
// read as the store it is, not as a root that exists but cannot be resolved.
func TestFindOther_RootCreatedDuringScan(t *testing.T) {
	dataDir := t.TempDir()
	root := filepath.Join(dataDir, rootDir(t, database.BackendPebble))
	opens := 0
	openRoot = func(name string) (*os.File, error) {
		f, err := os.Open(name) //nolint:gosec // G304: test path under t.TempDir.
		if name == root && opens == 0 {
			opens++
			if err := os.MkdirAll(root, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(root, "MANIFEST"), []byte("m"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		return f, err
	}
	t.Cleanup(func() { openRoot = os.Open })
	found, held, err := FindOther(dataDir, database.BackendFile)
	if err != nil || !held || found != database.BackendPebble {
		t.Fatalf("FindOther(root created during scan) = %q, %v, %v; want pebble, true, nil", found, held, err)
	}
	if opens != 1 {
		t.Fatalf("the creation ran %d times, want 1", opens)
	}
}

// TestHolds_DirectoryNeverOpens bounds the reopen of a root directory whose
// open keeps reporting it absent: it is refused as unresolved.
func TestHolds_DirectoryNeverOpens(t *testing.T) {
	dataDir := t.TempDir()
	root := filepath.Join(dataDir, rootDir(t, database.BackendPebble))
	if err := os.Mkdir(root, 0o700); err != nil {
		t.Fatal(err)
	}
	opens := 0
	openRoot = func(name string) (*os.File, error) {
		opens++
		return nil, &os.PathError{Op: "open", Path: name, Err: os.ErrNotExist}
	}
	t.Cleanup(func() { openRoot = os.Open })
	held, err := Holds(dataDir, database.BackendPebble)
	var ure *UnresolvedRootError
	if held || !errors.As(err, &ure) || ure.Path != root {
		t.Fatalf("Holds(directory never opens) = %v, %v; want UnresolvedRootError for %s", held, err, root)
	}
	if opens != rootOpenAttempts {
		t.Fatalf("opened %d times, want %d", opens, rootOpenAttempts)
	}
}

// A path behind more symlinks than the kernel follows is refused, not
// resolved: CheckPath returns the error for the path and for a root.
func TestCheckPath_TooManyLinks(t *testing.T) {
	skipNoSymlinks(t)
	chain := danglingChain(t, t.TempDir(), maxLinks+2)
	if _, err := resolve(chain); err == nil || !strings.Contains(err.Error(), "too many levels of symbolic links") {
		t.Fatalf("resolve(%d-link chain) = %v", maxLinks+2, err)
	}
	if err := CheckPath(t.TempDir(), database.BackendPebble, "storage.wal_dir", filepath.Join(chain, "wal")); err == nil {
		t.Fatal("CheckPath through a too-deep chain = nil")
	}

	dataDir := t.TempDir()
	other := rootDir(t, database.BackendFile)
	deep := danglingChain(t, t.TempDir(), maxLinks+2)
	if err := os.Symlink(deep, filepath.Join(dataDir, other)); err != nil {
		t.Fatal(err)
	}
	err := CheckPath(dataDir, database.BackendPebble, "storage.wal_dir", filepath.Join(t.TempDir(), "wal"))
	if err == nil || !strings.Contains(err.Error(), "too many levels of symbolic links") {
		t.Fatalf("CheckPath with a too-deep root = %v", err)
	}
}

// A chain within the limit still resolves into its target.
func TestResolve_ChainWithinLimit(t *testing.T) {
	skipNoSymlinks(t)
	dir := t.TempDir()
	chain := danglingChain(t, dir, 3)
	got, err := resolve(filepath.Join(chain, "x"))
	if err != nil {
		t.Fatal(err)
	}
	real, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join(real, "l3", "x"); got != want {
		t.Fatalf("resolve = %q, want %q", got, want)
	}
}

func TestUnprovenFactoryStoreError(t *testing.T) {
	msg := (&UnprovenFactoryStoreError{DataDir: "/data", Configured: database.BackendPebble}).Error()
	if !strings.Contains(msg, "/data holds a pebble store") || !strings.Contains(msg, "Unwrap() storage.Storage") {
		t.Fatalf("UnprovenFactoryStoreError = %q", msg)
	}
}

// selfUnwrapping names itself as the store it wraps, which proves nothing.
type selfUnwrapping struct{ storage.Storage }

func (s *selfUnwrapping) Unwrap() storage.Storage { return s }

func TestBackendOf_SelfUnwrap(t *testing.T) {
	mem := memory.NewStorage()
	t.Cleanup(func() { _ = mem.Close() })
	if got, proven := BackendOf(&selfUnwrapping{mem}); got != "" || proven {
		t.Fatalf("BackendOf(self-unwrapping) = %q %v, want unproven", got, proven)
	}
}

func rootDir(t *testing.T, b database.BackendType) string {
	t.Helper()
	for _, r := range Roots {
		if r.Backend == b {
			return r.Dir
		}
	}
	t.Fatalf("no root for %s", b)
	return ""
}
