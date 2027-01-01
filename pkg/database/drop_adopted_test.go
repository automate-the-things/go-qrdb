package database

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync"
)

// removalLog records every single removal fsync.RemoveAll makes, and makes it
// below the directory install names.
type removalLog struct {
	mu    sync.Mutex
	paths []string
}

func (l *removalLog) install(t *testing.T, base string) {
	t.Helper()
	t.Cleanup(fsync.SetRemoveForTest(func(p string) error {
		l.mu.Lock()
		l.paths = append(l.paths, p)
		l.mu.Unlock()
		return removeIn(base, p)
	}))
}

func (l *removalLog) under(dir string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []string
	for _, p := range l.paths {
		if p == dir || strings.HasPrefix(p, dir+string(filepath.Separator)) {
			out = append(out, p)
		}
	}
	return out
}

// TestDrop_AdoptedDataDir_KeepsForeignFiles proves invariant D1
// (docs/plans/923.md, P0 manager.go:~1206): a drop removes only the store
// entries its database created, each through fsync.RemoveAll, and keeps an
// adopted data_dir with every file it held before the create. A second
// database beside it keeps all of its data.
func TestDrop_AdoptedDataDir_KeepsForeignFiles(t *testing.T) {
	for _, raft := range []bool{false, true} {
		mode := "standalone"
		if raft {
			mode = "raft"
		}
		t.Run(mode, func(t *testing.T) {
			base := t.TempDir()
			node := filepath.Join(base, "node")
			catalogPath := filepath.Join(base, "catalog.json")
			appDir := filepath.Join(base, "app-data")
			otherDir := filepath.Join(base, "other-data")
			foreign := []string{"operator-notes.txt", filepath.Join("keep", "x")}
			foreignTop := []string{"keep", "operator-notes.txt"}
			writeForeign(t, appDir, foreign...)

			m := newDropCrashManager(t, base, node, catalogPath, raft)
			if _, err := m.Create(dropCrashConfig(appDir, raft)); err != nil {
				t.Fatalf("Create: %v", err)
			}
			other := dropCrashConfig(otherDir, raft)
			other.Name = "other"
			if _, err := m.Create(other); err != nil {
				t.Fatalf("Create other: %v", err)
			}
			otherBefore := entryNames(t, otherDir)
			if len(otherBefore) == 0 {
				t.Fatal("the second database's store wrote nothing to its root")
			}
			if got := entryNames(t, appDir); len(got) <= len(foreignTop) {
				t.Fatalf("entries before the drop = %v, want the store's beside the foreign ones", got)
			}

			var removed removalLog
			removed.install(t, base)
			if err := m.Drop(context.Background(), dropCrashName); err != nil {
				t.Fatalf("Drop: %v", err)
			}

			// The store's entries went through fsync.RemoveAll, so a
			// power loss cannot bring back one a later step relied on.
			if len(removed.under(appDir)) == 0 {
				t.Fatalf("the drop removed nothing under %s through fsync.RemoveAll", appDir)
			}
			for _, p := range removed.under(appDir) {
				rel, _ := filepath.Rel(appDir, p)
				if rel == "." || containsString(foreignTop, strings.SplitN(rel, string(filepath.Separator), 2)[0]) {
					t.Fatalf("the drop removed %s, which the database did not create", p)
				}
			}
			if got := removed.under(otherDir); len(got) != 0 {
				t.Fatalf("the drop removed %v of the other database", got)
			}
			requireForeign(t, "after the drop", appDir, foreign, foreignTop)
			// Before the restart: a reopen of pebble writes its own new
			// manifest and log, so the root is compared while untouched.
			if got := entryNames(t, otherDir); !equalStrings(got, otherBefore) {
				t.Fatalf("other's root after the drop = %v, want %v", got, otherBefore)
			}
			if err := m.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			// The other database reopens whole.
			restarted := newDropCrashManager(t, base, node, catalogPath, raft)
			if err := restarted.OpenAll(context.Background()); err != nil {
				t.Fatalf("OpenAll: %v", err)
			}
			if _, err := restarted.Get("other"); err != nil {
				t.Fatalf("other after the restart: %v", err)
			}
			var notFound *NotFoundError
			if _, err := restarted.GetIgnoringFence(dropCrashName); !errors.As(err, &notFound) {
				t.Fatalf("dropped database after the restart: %v, want NotFound", err)
			}
			if err := restarted.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
		})
	}
}

// TestDrop_SharedAdoptedDataDir_KeepsTheOtherDatabase pins the round 5 P1
// (earlier 6) of go-qrdb#923 (D1, docs/plans/923.md): two persistent
// databases adopt the same pre-existing data_dir, each in a store root of
// its own; dropping one leaves the directory's own files and the other's
// store, and the other reopens after a restart with its acknowledged data.
func TestDrop_SharedAdoptedDataDir_KeepsTheOtherDatabase(t *testing.T) {
	for _, raft := range []bool{false, true} {
		mode := "standalone"
		if raft {
			mode = "raft"
		}
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			base := t.TempDir()
			node := filepath.Join(base, "node")
			catalogPath := filepath.Join(base, "catalog.json")
			shared := filepath.Join(base, "shared-data")
			foreign := []string{"operator-notes.txt"}
			writeForeign(t, shared, foreign...)

			m := newDropCrashManager(t, base, node, catalogPath, raft)
			if _, err := m.Create(dropCrashConfig(shared, raft)); err != nil {
				t.Fatalf("Create: %v", err)
			}
			other := dropCrashConfig(shared, raft)
			other.Name = "other"
			otherDB, err := m.Create(other)
			if err != nil {
				t.Fatalf("Create other in the same data_dir: %v", err)
			}
			if err := otherDB.Backend().Put(ctx, []byte("acked"), []byte("kept")); err != nil {
				t.Fatalf("Put to other: %v", err)
			}
			if err := m.Drop(ctx, dropCrashName); err != nil {
				t.Fatalf("Drop: %v", err)
			}
			for _, f := range foreign {
				if _, err := os.Stat(filepath.Join(shared, f)); err != nil {
					t.Fatalf("the shared directory's own %s after the drop: %v", f, err)
				}
			}
			if err := m.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			restarted := newDropCrashManager(t, base, node, catalogPath, raft)
			if err := restarted.OpenAll(ctx); err != nil {
				t.Fatalf("OpenAll: %v", err)
			}
			reopened, err := restarted.Get("other")
			if err != nil {
				t.Fatalf("other after the restart: %v", err)
			}
			got, err := reopened.Backend().Get(ctx, []byte("acked"))
			if err != nil || string(got) != "kept" {
				t.Fatalf("other's acknowledged key after the restart = %q, %v; want kept", got, err)
			}
			var notFound *NotFoundError
			if _, err := restarted.GetIgnoringFence(dropCrashName); !errors.As(err, &notFound) {
				t.Fatalf("dropped database after the restart: %v, want NotFound", err)
			}
			if err := restarted.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
		})
	}
}

// TestRemoveStoreRoot_RefusesSwappedRoot proves invariant D4 (low
// adopted_root.go:76): the store root a drop removes is acted on only while
// it is still the directory the create made or adopted. A root swapped for a
// symlink to another directory is not followed: nothing under the target is
// removed, and the drop fails with *StoreRootSwappedError.
func TestRemoveStoreRoot_RefusesSwappedRoot(t *testing.T) {
	for _, adopted := range []bool{false, true} {
		name := "created-root"
		if adopted {
			name = "adopted-root"
		}
		t.Run(name, func(t *testing.T) {
			base := t.TempDir()
			node := filepath.Join(base, "node")
			catalogPath := filepath.Join(base, "catalog.json")
			appDir := filepath.Join(base, "app-data")
			if adopted {
				writeForeign(t, appDir, "operator-notes.txt")
			}
			victim := filepath.Join(base, "victim")
			victimFiles := []string{"a.sst", "MANIFEST", filepath.Join("sub", "b")}
			writeForeign(t, victim, victimFiles...)
			victimTop := entryNames(t, victim)

			m := newDropCrashManager(t, base, node, catalogPath, false)
			t.Cleanup(func() { _ = m.Close() })
			if _, err := m.Create(dropCrashConfig(appDir, false)); err != nil {
				t.Fatalf("Create: %v", err)
			}
			if err := os.Rename(appDir, appDir+".moved"); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(victim, appDir); err != nil {
				t.Fatal(err)
			}

			err := m.Drop(context.Background(), dropCrashName)
			var swapped *StoreRootSwappedError
			if !errors.As(err, &swapped) {
				t.Fatalf("Drop over a swapped root = %v, want *StoreRootSwappedError", err)
			}
			if swapped.Root != appDir {
				t.Fatalf("StoreRootSwappedError.Root = %q, want %q", swapped.Root, appDir)
			}
			requireForeign(t, "after the refused drop", victim, victimFiles, victimTop)
			if fi, err := os.Lstat(appDir); err != nil || fi.Mode()&os.ModeSymlink == 0 {
				t.Fatalf("the swapped root after the refused drop: %v, %v; want the symlink left", fi, err)
			}
		})
	}
}
