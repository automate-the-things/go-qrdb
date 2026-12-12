package database

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

// readAdoptedRoots reads adopted-roots.json through an os.Root at the
// catalog directory: a missing directory or file is an empty record, a
// written record parses, and a symlink that leads out of the catalog
// directory is refused rather than followed.
func TestReadAdoptedRoots_RootedRead(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "no-such-catalog")
	got, err := readAdoptedRoots(missing)
	if err != nil || len(got) != 0 {
		t.Fatalf("missing catalog dir: %v, %v; want an empty record", got, err)
	}

	dbDir := t.TempDir()
	got, err = readAdoptedRoots(dbDir)
	if err != nil || len(got) != 0 {
		t.Fatalf("no %s yet: %v, %v; want an empty record", adoptedRootsFile, got, err)
	}

	want := map[string][]string{"app": {"/srv/app/" + adoptedStorePrefix + "app"}}
	if err := os.WriteFile(filepath.Join(dbDir, adoptedRootsFile), []byte(`{"app":["/srv/app/`+adoptedStorePrefix+`app"]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err = readAdoptedRoots(dbDir)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("written record: %v, %v; want %v", got, err, want)
	}

	escaping := t.TempDir()
	outside := filepath.Join(t.TempDir(), "elsewhere.json")
	if err := os.WriteFile(outside, []byte(`{"other":["/etc"]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(escaping, adoptedRootsFile)); err != nil {
		t.Fatal(err)
	}
	if got, err := readAdoptedRoots(escaping); err == nil {
		t.Fatalf("symlink out of the catalog dir: %v, nil error; want the read refused", got)
	}
}

// SyncStoreTree syncs every directory and regular file under a store
// directory through an os.Root at it, skips a symlink without following it,
// and treats a missing directory as nothing to sync.
func TestSyncStoreTree_RootedWalk(t *testing.T) {
	if err := SyncStoreTree(filepath.Join(t.TempDir(), "absent")); err != nil {
		t.Fatalf("missing dir: %v; want nil", err)
	}

	dir := filepath.Join(t.TempDir(), "store.keyed")
	if err := os.MkdirAll(filepath.Join(dir, "a", "b"), 0o700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"MANIFEST", filepath.Join("a", "000001.sst"), filepath.Join("a", "b", "000002.log")} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(name), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	outside := filepath.Join(t.TempDir(), "outside")
	if err := os.WriteFile(outside, []byte("not the store's"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(dir, "a", "link")); err != nil {
		t.Fatal(err)
	}
	if err := SyncStoreTree(dir); err != nil {
		t.Fatalf("SyncStoreTree: %v", err)
	}
	for _, name := range []string{"MANIFEST", filepath.Join("a", "000001.sst"), filepath.Join("a", "b", "000002.log")} {
		data, err := readFileRooted(filepath.Join(dir, name))
		if err != nil || string(data) != name {
			t.Fatalf("%s after sync = %q, %v; want it unchanged", name, data, err)
		}
	}
}
