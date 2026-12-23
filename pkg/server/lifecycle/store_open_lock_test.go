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

package lifecycle_test

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/nodestore"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// TestNewLocalStorage_ConcurrentFirstOpens_OneBackendWins: two first opens of
// different backends on one empty data directory, started together. The scan
// and the open run under one data-directory lock, so exactly one creates its
// store and the other is refused with the typed mismatch naming the winner.
func TestNewLocalStorage_ConcurrentFirstOpens_OneBackendWins(t *testing.T) {
	pairs := [][2]database.BackendType{
		{database.BackendFile, database.BackendPebble},
		{database.BackendPebble, database.BackendObjstore},
		{database.BackendObjstore, database.BackendFile},
	}
	for _, pair := range pairs {
		t.Run(string(pair[0])+"_"+string(pair[1]), func(t *testing.T) {
			for round := 0; round < 10; round++ {
				dataDir := t.TempDir()
				var (
					wg    sync.WaitGroup
					start = make(chan struct{})
					stgs  [2]storage.Storage
					errs  [2]error
				)
				for i, backend := range pair {
					wg.Add(1)
					go func() {
						defer wg.Done()
						<-start
						stgs[i], errs[i] = lifecycle.NewLocalStorage(backend, dataDir, nil, qrdbconfig.StorageConfig{})
					}()
				}
				close(start)
				wg.Wait()
				opened := 0
				for i := range stgs {
					if errs[i] == nil {
						opened++
						if err := stgs[i].Set([]byte("k"), []byte("v")); err != nil {
							t.Fatalf("Set on %s: %v", pair[i], err)
						}
						_ = stgs[i].Close()
					}
				}
				if opened != 1 {
					t.Fatalf("round %d: %d stores opened (errs %v), want exactly 1", round, opened, errs)
				}
				for i := range errs {
					if errs[i] != nil {
						wantMismatch(t, errs[i], dataDir, pair[1-i], pair[i])
					}
				}
			}
		})
	}
}

// TestNewLocalStorage_EmptyDataDir_RefusesPersistentBackends: with no data
// directory, a persistent backend is refused rather than opened relative to
// the working directory; memory, which writes nothing, still opens.
func TestNewLocalStorage_EmptyDataDir_RefusesPersistentBackends(t *testing.T) {
	wd := t.TempDir()
	t.Chdir(wd)
	for _, backend := range []database.BackendType{database.BackendFile, database.BackendPebble, database.BackendObjstore} {
		stg, err := lifecycle.NewLocalStorage(backend, "", nil, qrdbconfig.StorageConfig{})
		if stg != nil {
			_ = stg.Close()
		}
		var de *nodestore.NoDataDirError
		if !errors.As(err, &de) || de.Backend != backend {
			t.Fatalf("NewLocalStorage(%s, \"\") err = %v (%T), want *nodestore.NoDataDirError{%s}", backend, err, err, backend)
		}
	}
	entries, err := os.ReadDir(wd)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("working directory holds %d entries after the refusals, want none", len(entries))
	}
	stg, err := lifecycle.NewLocalStorage(database.BackendMemory, "", nil, qrdbconfig.StorageConfig{})
	if err != nil {
		t.Fatalf("NewLocalStorage(memory, \"\") = %v, want nil", err)
	}
	_ = stg.Close()
}

// dirEntries lists the names under dir, recursively, relative to it.
func dirEntries(t *testing.T, dir string) []string {
	t.Helper()
	var names []string
	err := filepath.WalkDir(dir, func(p string, _ os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, p)
		if err != nil {
			return err
		}
		names = append(names, rel)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return names
}

// TestNewLocalStorage_StorePathInOtherBackendRoot_Refused: a path the
// configured backend writes outside its own root (pebble's or objstore's
// storage.wal_dir, the local objstore provider's settings.path) that is, or
// lies inside, another backend's store root would make that root look like a
// store, and the next boot with the same configuration would refuse its own
// store. It is refused before anything is created, a path reached through a
// symlink into the root (dangling or not) included; paths outside every other
// root open and reopen.
func TestNewLocalStorage_StorePathInOtherBackendRoot_Refused(t *testing.T) {
	type tc struct {
		name    string
		backend database.BackendType
		setting string
		cfg     func(dataDir string) (qrdbconfig.StorageConfig, string)
		prepare func(t *testing.T, dataDir string)
	}
	wal := func(sub string) func(string) (qrdbconfig.StorageConfig, string) {
		return func(dataDir string) (qrdbconfig.StorageConfig, string) {
			p := filepath.Join(dataDir, sub)
			return qrdbconfig.StorageConfig{WALDir: p}, p
		}
	}
	bucket := func(sub string) func(string) (qrdbconfig.StorageConfig, string) {
		return func(dataDir string) (qrdbconfig.StorageConfig, string) {
			p := filepath.Join(dataDir, sub)
			return qrdbconfig.StorageConfig{Objstore: qrdbconfig.ObjstoreConfig{Provider: "local", Settings: map[string]string{"path": p}}}, p
		}
	}
	linkToFileRoot := func(t *testing.T, dataDir string) {
		t.Helper()
		if err := os.Mkdir(filepath.Join(dataDir, "file"), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(filepath.Join(dataDir, "file"), filepath.Join(dataDir, "link")); err != nil {
			t.Fatal(err)
		}
	}
	danglingLinkToFileRoot := func(t *testing.T, dataDir string) {
		t.Helper()
		if err := os.Symlink("file", filepath.Join(dataDir, "link")); err != nil {
			t.Fatal(err)
		}
	}
	const walSetting, pathSetting = "storage.wal_dir", "storage.objstore.settings.path"
	cases := []tc{
		{name: "pebble_wal_file", backend: database.BackendPebble, setting: walSetting, cfg: wal("file")},
		{name: "pebble_wal_file_sub", backend: database.BackendPebble, setting: walSetting, cfg: wal(filepath.Join("file", "wal"))},
		{name: "pebble_wal_objstore_lsm", backend: database.BackendPebble, setting: walSetting, cfg: wal("objstore-lsm")},
		{name: "pebble_wal_objstore", backend: database.BackendPebble, setting: walSetting, cfg: wal("objstore")},
		{name: "pebble_wal_through_symlink", backend: database.BackendPebble, setting: walSetting, cfg: wal(filepath.Join("link", "wal")), prepare: linkToFileRoot},
		{name: "pebble_wal_through_dangling_symlink", backend: database.BackendPebble, setting: walSetting, cfg: wal(filepath.Join("link", "wal")), prepare: danglingLinkToFileRoot},
		{name: "objstore_wal_file", backend: database.BackendObjstore, setting: walSetting, cfg: wal(filepath.Join("file", "wal"))},
		{name: "objstore_wal_pebble", backend: database.BackendObjstore, setting: walSetting, cfg: wal("pebble")},
		{name: "objstore_wal_through_symlink", backend: database.BackendObjstore, setting: walSetting, cfg: wal(filepath.Join("link", "wal")), prepare: linkToFileRoot},
		{name: "objstore_bucket_file", backend: database.BackendObjstore, setting: pathSetting, cfg: bucket(filepath.Join("file", "bucket"))},
		{name: "objstore_bucket_pebble", backend: database.BackendObjstore, setting: pathSetting, cfg: bucket("pebble")},
		{name: "objstore_bucket_through_symlink", backend: database.BackendObjstore, setting: pathSetting, cfg: bucket(filepath.Join("link", "bucket")), prepare: linkToFileRoot},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			dataDir := t.TempDir()
			if c.prepare != nil {
				c.prepare(t, dataDir)
			}
			before := dirEntries(t, dataDir)
			cfg, path := c.cfg(dataDir)
			stg, err := lifecycle.NewLocalStorage(c.backend, dataDir, nil, cfg)
			if stg != nil {
				_ = stg.Close()
			}
			var oe *nodestore.PathOverlapError
			if !errors.As(err, &oe) || oe.Path != path || oe.Setting != c.setting {
				t.Fatalf("err = %v (%T), want *nodestore.PathOverlapError{%s %s}", err, err, c.setting, path)
			}
			if after := dirEntries(t, dataDir); !slices.Equal(before, after) {
				t.Fatalf("data directory after the refusal = %v, want %v", after, before)
			}
		})
	}

	for _, backend := range []database.BackendType{database.BackendPebble, database.BackendObjstore} {
		t.Run(string(backend)+"_outside_other_roots_reopens", func(t *testing.T) {
			dataDir := t.TempDir()
			cfg := qrdbconfig.StorageConfig{WALDir: filepath.Join(dataDir, "store-wal")}
			if backend == database.BackendObjstore {
				cfg.Objstore = qrdbconfig.ObjstoreConfig{Provider: "local", Settings: map[string]string{"path": filepath.Join(dataDir, "bucket")}}
			}
			for i := 0; i < 2; i++ {
				stg, err := lifecycle.NewLocalStorage(backend, dataDir, nil, cfg)
				if err != nil {
					t.Fatalf("open %d with paths outside the other roots: %v", i, err)
				}
				if err := stg.Set([]byte("k"), []byte("v")); err != nil {
					t.Fatal(err)
				}
				_ = stg.Close()
			}
		})
	}
}

// TestNewLocalStorage_MismatchRefusalCreatesNothing: the store scan runs
// read-only before the data-directory lock is created, so a refused open
// leaves an existing directory as it was (no lock file), and a directory the
// node may read but not write is refused with the typed mismatch, not with a
// lock-creation error.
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

func TestNewLocalStorage_MismatchRefusalCreatesNothing(t *testing.T) {
	dataDir := t.TempDir()
	writeNodeStore(t, database.BackendFile, dataDir, []byte("k"), []byte("v"))
	if err := os.Remove(filepath.Join(dataDir, nodestore.LockName)); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	before := dirEntries(t, dataDir)

	stg, err := lifecycle.NewLocalStorage(database.BackendPebble, dataDir, nil, qrdbconfig.StorageConfig{})
	if stg != nil {
		_ = stg.Close()
	}
	wantMismatch(t, err, dataDir, database.BackendFile, database.BackendPebble)
	if after := dirEntries(t, dataDir); !slices.Equal(before, after) {
		t.Fatalf("data directory after the refusal = %v, want %v", after, before)
	}

	if os.Geteuid() == 0 {
		return // root writes through the mode bits
	}
	chmodDirHeld(t, dataDir, 0o500)
	stg, err = lifecycle.NewLocalStorage(database.BackendPebble, dataDir, nil, qrdbconfig.StorageConfig{})
	if stg != nil {
		_ = stg.Close()
	}
	wantMismatch(t, err, dataDir, database.BackendFile, database.BackendPebble)
}
