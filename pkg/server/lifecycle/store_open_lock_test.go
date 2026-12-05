package lifecycle_test

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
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
		var de *lifecycle.NodeStoreDataDirError
		if !errors.As(err, &de) || de.Backend != backend {
			t.Fatalf("NewLocalStorage(%s, \"\") err = %v (%T), want *lifecycle.NodeStoreDataDirError{%s}", backend, err, err, backend)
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

// TestNewLocalStorage_PebbleWALInOtherBackendRoot_Refused: a pebble WAL
// directory inside another backend's node store root would make that root look
// like a store, and the node would refuse its own store on restart. It is
// refused before anything is opened; a WAL directory outside every other root
// opens and reopens.
func TestNewLocalStorage_PebbleWALInOtherBackendRoot_Refused(t *testing.T) {
	for _, sub := range []string{"file", filepath.Join("file", "wal"), "objstore-lsm", "objstore"} {
		dataDir := t.TempDir()
		walDir := filepath.Join(dataDir, sub)
		stg, err := lifecycle.NewLocalStorage(database.BackendPebble, dataDir, nil, qrdbconfig.StorageConfig{WALDir: walDir})
		if stg != nil {
			_ = stg.Close()
		}
		var oe *lifecycle.WALDirOverlapError
		if !errors.As(err, &oe) || oe.WALDir != walDir {
			t.Fatalf("wal_dir %s: err = %v (%T), want *lifecycle.WALDirOverlapError", sub, err, err)
		}
		if _, statErr := os.Stat(filepath.Join(dataDir, "pebble")); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("wal_dir %s: pebble root after the refusal: stat err = %v, want not exist", sub, statErr)
		}
	}

	dataDir := t.TempDir()
	cfg := qrdbconfig.StorageConfig{WALDir: filepath.Join(dataDir, "pebble-wal")}
	for i := 0; i < 2; i++ {
		stg, err := lifecycle.NewLocalStorage(database.BackendPebble, dataDir, nil, cfg)
		if err != nil {
			t.Fatalf("open %d with wal_dir outside the other roots: %v", i, err)
		}
		if err := stg.Set([]byte("k"), []byte("v")); err != nil {
			t.Fatal(err)
		}
		_ = stg.Close()
	}
}

// TestOpenNodeStore_OpenedStoreCheckedByItsBackend: an opener (a composer's
// StorageFactory) that returns a fresh memory store over an existing pebble
// store, with pebble configured, is refused and its store closed: the check
// follows the store that was opened, not the configured backend.
func TestOpenNodeStore_OpenedStoreCheckedByItsBackend(t *testing.T) {
	dataDir := t.TempDir()
	writeNodeStore(t, database.BackendPebble, dataDir, []byte("k"), []byte("v"))

	opened := memory.NewStorage()
	stg, err := lifecycle.OpenNodeStore(dataDir, database.BackendPebble, func() (storage.Storage, error) {
		return opened, nil
	})
	if stg != nil {
		_ = stg.Close()
	}
	wantMismatch(t, err, dataDir, database.BackendPebble, database.BackendMemory)
}
