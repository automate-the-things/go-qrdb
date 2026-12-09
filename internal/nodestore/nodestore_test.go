package nodestore

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/file"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
)

// onDiskPebble is a Pebble store New opened on a data directory.
func onDiskPebble(t *testing.T) *pebbleStorage.PebbleStorage {
	t.Helper()
	s, err := pebbleStorage.New(pebbleStorage.DefaultConfig(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// memFSPebble is a Pebble store New opened over pebble's in-memory file
// system.
func memFSPebble(t *testing.T) *pebbleStorage.PebbleStorage {
	t.Helper()
	cfg := pebbleStorage.DefaultConfig(t.TempDir())
	cfg.FS = vfs.NewMem()
	s, err := pebbleStorage.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// memPebble is a Pebble store NewFromDB wraps over pebble's in-memory file
// system: its type names Pebble, but nothing it holds survives a restart.
func memPebble(t *testing.T) *pebbleStorage.PebbleStorage {
	t.Helper()
	db, err := pebble.Open("", &pebble.Options{FS: vfs.NewMem()})
	if err != nil {
		t.Fatal(err)
	}
	s := pebbleStorage.NewFromDB(db, true)
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func mkStore(t *testing.T, dataDir, root string) {
	t.Helper()
	dir := filepath.Join(dataDir, root)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "MANIFEST"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
}

// chmodDirHeld sets dir's mode through a handle opened on it first, and at
// cleanup puts owner rwx back through the same handle, so t.TempDir can
// remove the tree whatever mode the test left on dir.
func chmodDirHeld(t *testing.T, dir string, mode os.FileMode) {
	t.Helper()
	d, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = d.Chmod(0o700)
		_ = d.Close()
	})
	if err := d.Chmod(mode); err != nil {
		t.Fatal(err)
	}
}

func TestFindOther(t *testing.T) {
	t.Run("no data dir", func(t *testing.T) {
		b, found, err := FindOther("", database.BackendPebble)
		if err != nil || found || b != "" {
			t.Fatalf("got %q %v %v", b, found, err)
		}
	})
	t.Run("absent and empty roots are not stores", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "file"), 0o700); err != nil {
			t.Fatal(err)
		}
		_, found, err := FindOther(dir, database.BackendPebble)
		if err != nil || found {
			t.Fatalf("found=%v err=%v", found, err)
		}
	})
	t.Run("own root is skipped", func(t *testing.T) {
		dir := t.TempDir()
		mkStore(t, dir, "pebble")
		_, found, err := FindOther(dir, database.BackendPebble)
		if err != nil || found {
			t.Fatalf("found=%v err=%v", found, err)
		}
	})
	for _, root := range Roots {
		t.Run("finds "+root.Dir, func(t *testing.T) {
			dir := t.TempDir()
			mkStore(t, dir, root.Dir)
			b, found, err := FindOther(dir, database.BackendMemory)
			if err != nil || !found || b != root.Backend {
				t.Fatalf("got %q %v %v, want %q", b, found, err, root.Backend)
			}
		})
	}
	t.Run("a root that is a file is an error", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "pebble"), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, _, err := FindOther(dir, database.BackendFile); err == nil {
			t.Fatal("want an error reading a root that is a regular file")
		}
	})
	t.Run("an unreadable root is an error", func(t *testing.T) {
		if runtime.GOOS == "windows" || os.Geteuid() == 0 {
			t.Skip("permission bits do not bind here")
		}
		dir := t.TempDir()
		mkStore(t, dir, "file")
		chmodDirHeld(t, filepath.Join(dir, "file"), 0)
		if _, _, err := FindOther(dir, database.BackendPebble); !errors.Is(err, fs.ErrPermission) {
			t.Fatalf("err = %v, want permission denied", err)
		}
	})
}

func TestCheckPath(t *testing.T) {
	dir := t.TempDir()
	if err := CheckPath("", database.BackendPebble, "storage.wal_dir", "/x"); err != nil {
		t.Fatal(err)
	}
	if err := CheckPath(dir, database.BackendPebble, "storage.wal_dir", ""); err != nil {
		t.Fatal(err)
	}
	if err := CheckPath(dir, database.BackendPebble, "storage.wal_dir", filepath.Join(dir, "pebble", "wal")); err != nil {
		t.Fatalf("own root refused: %v", err)
	}
	if err := CheckPath(dir, database.BackendPebble, "storage.wal_dir", filepath.Join(dir, "wal")); err != nil {
		t.Fatalf("path outside every root refused: %v", err)
	}
	if err := CheckPath(dir, database.BackendPebble, "storage.wal_dir", filepath.Join(dir, "filewal")); err != nil {
		t.Fatalf("sibling sharing a prefix refused: %v", err)
	}

	err := CheckPath(dir, database.BackendPebble, "storage.wal_dir", filepath.Join(dir, "file", "wal"))
	var overlap *PathOverlapError
	if !errors.As(err, &overlap) {
		t.Fatalf("err = %v, want *PathOverlapError", err)
	}
	if overlap.Backend != database.BackendFile || overlap.Root != filepath.Join(dir, "file") || overlap.Setting != "storage.wal_dir" {
		t.Fatalf("overlap = %+v", overlap)
	}
	if msg := overlap.Error(); !strings.Contains(msg, "storage.wal_dir") || !strings.Contains(msg, "file node store root") {
		t.Fatalf("message = %q", msg)
	}

	if err := CheckPath(dir, database.BackendPebble, "storage.wal_dir", filepath.Join(dir, ObjstoreLSMDir)); !errors.As(err, &overlap) || overlap.Backend != database.BackendObjstore {
		t.Fatalf("root itself: err = %v", err)
	}
}

func TestCheckPath_Symlinks(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlinks need privileges on windows")
	}
	dir := t.TempDir()
	var overlap *PathOverlapError

	// A link to an existing root.
	mkStore(t, dir, "file")
	link := filepath.Join(t.TempDir(), "wal-link")
	if err := os.Symlink(filepath.Join(dir, "file"), link); err != nil {
		t.Fatal(err)
	}
	if err := CheckPath(dir, database.BackendPebble, "storage.wal_dir", filepath.Join(link, "wal")); !errors.As(err, &overlap) {
		t.Fatalf("link into an existing root: err = %v", err)
	}

	// A dangling relative link to a root that does not exist yet.
	other := t.TempDir()
	dangling := filepath.Join(other, "dangling")
	rel, err := filepath.Rel(other, filepath.Join(dir, "pebble"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(rel, dangling); err != nil {
		t.Fatal(err)
	}
	if err := CheckPath(dir, database.BackendFile, "storage.wal_dir", filepath.Join(dangling, "wal")); !errors.As(err, &overlap) || overlap.Backend != database.BackendPebble {
		t.Fatalf("dangling link into a missing root: err = %v", err)
	}

	// A link loop is refused rather than followed forever.
	a, b := filepath.Join(other, "a"), filepath.Join(other, "b")
	if err := os.Symlink(b, a); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(a, b); err != nil {
		t.Fatal(err)
	}
	if err := CheckPath(dir, database.BackendPebble, "storage.wal_dir", filepath.Join(a, "wal")); err == nil {
		t.Fatal("want an error for a symlink loop")
	}
}

func TestResolve_NothingExists(t *testing.T) {
	got, err := resolve("/qrdb-nodestore-test-absent/x/y")
	if err != nil || got != "/qrdb-nodestore-test-absent/x/y" {
		t.Fatalf("got %q %v", got, err)
	}
}

func TestWithin(t *testing.T) {
	for _, c := range []struct {
		dir, target string
		want        bool
	}{
		{"/d/file", "/d/file", true},
		{"/d/file", "/d/file/wal", true},
		{"/d/file", "/d/filewal", false},
		{"/d/file", "/d", false},
		{"/d/file", "/d/..file", false},
		{"/d/file", "relative", false},
	} {
		if got := within(c.dir, c.target); got != c.want {
			t.Errorf("within(%q, %q) = %v, want %v", c.dir, c.target, got, c.want)
		}
	}
}

type reporting struct{ storage.Storage }

func (reporting) NodeStoreBackend() database.BackendType { return database.BackendObjstore }

type opaque struct{ storage.Storage }

type unwrapping struct{ storage.Storage }

func (u unwrapping) Unwrap() storage.Storage { return u.Storage }

func TestHolds(t *testing.T) {
	dataDir := t.TempDir()
	for _, b := range []database.BackendType{database.BackendPebble, database.BackendFile, database.BackendObjstore, database.BackendMemory} {
		if held, err := Holds(dataDir, b); err != nil || held {
			t.Fatalf("Holds(empty, %s) = %v, %v", b, held, err)
		}
	}
	if held, err := Holds("", database.BackendPebble); err != nil || held {
		t.Fatalf("Holds(\"\") = %v, %v", held, err)
	}
	mkStore(t, dataDir, "pebble")
	if held, err := Holds(dataDir, database.BackendPebble); err != nil || !held {
		t.Fatalf("Holds(pebble root) = %v, %v; want true", held, err)
	}
	if held, err := Holds(dataDir, database.BackendFile); err != nil || held {
		t.Fatalf("Holds(file) over a pebble root = %v, %v; want false", held, err)
	}
}

func TestBackendOf(t *testing.T) {
	mem := memory.NewStorage()
	t.Cleanup(func() { _ = mem.Close() })
	for _, c := range []struct {
		name   string
		stg    storage.Storage
		want   database.BackendType
		proven bool
	}{
		{"memory", mem, database.BackendMemory, true},
		{"file", (*file.Engine)(nil), database.BackendFile, true},
		{"pebble nil", (*pebbleStorage.PebbleStorage)(nil), database.BackendPebble, false},
		{"pebble on disk", onDiskPebble(t), database.BackendPebble, true},
		{"pebble NewFromDB on vfs.NewMem", memPebble(t), database.BackendPebble, false},
		{"pebble New on vfs.NewMem", memFSPebble(t), database.BackendPebble, false},
		{"unwrapping memory", unwrapping{mem}, database.BackendMemory, true},
		{"unwrapping on-disk pebble", unwrapping{onDiskPebble(t)}, database.BackendPebble, true},
		{"unwrapping opaque", unwrapping{opaque{mem}}, "", false},
		{"reporter", reporting{mem}, database.BackendObjstore, true},
		{"opaque wrapper", opaque{mem}, "", false},
		{"nil", nil, "", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, proven := BackendOf(c.stg)
			if got != c.want || proven != c.proven {
				t.Fatalf("BackendOf = %q %v, want %q %v", got, proven, c.want, c.proven)
			}
		})
	}
}

func TestErrors(t *testing.T) {
	if msg := (&NoDataDirError{Backend: database.BackendPebble}).Error(); !strings.Contains(msg, "pebble node store needs a data directory") {
		t.Fatalf("NoDataDirError = %q", msg)
	}
	msg := (&FactoryBackendError{Opened: database.BackendMemory, Configured: database.BackendPebble}).Error()
	if !strings.Contains(msg, "opened a memory store") || !strings.Contains(msg, `storage.backend is "pebble"`) {
		t.Fatalf("FactoryBackendError = %q", msg)
	}
}
