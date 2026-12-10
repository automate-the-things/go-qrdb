// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package localengine

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/nodestore"
	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
)

// TestNewStorage_ObjstoreNotLinked: with no objstore opener registered (a
// binary that does not link objstorelsm), an objstore open is refused with
// *ObjstoreNotLinkedError before anything is created under the data dir.
func TestNewStorage_ObjstoreNotLinked(t *testing.T) {
	saved := objstoreOpener
	RegisterObjstoreOpener(nil)
	t.Cleanup(func() { RegisterObjstoreOpener(saved) })

	dataDir := filepath.Join(t.TempDir(), "node")
	stg, err := NewStorage(database.BackendObjstore, dataDir, nil, qrdbconfig.StorageConfig{})
	var notLinked *ObjstoreNotLinkedError
	if stg != nil || !errors.As(err, &notLinked) {
		t.Fatalf("NewStorage = %v, %v; want *ObjstoreNotLinkedError", stg, err)
	}
	if !strings.Contains(err.Error(), "objstorelsm") {
		t.Fatalf("error %q does not name the package to link", err)
	}
	if _, statErr := os.Stat(dataDir); !errors.Is(statErr, fs.ErrNotExist) {
		t.Fatalf("data dir after the refusal: stat err = %v; want it absent", statErr)
	}
}

// TestNewStorage_RegisteredOpenerServesObjstore: NewStorage's objstore case
// opens through the registered opener, under the data dir's lock, and wraps
// the opener's failure as *LocalStorageError.
func TestNewStorage_RegisteredOpenerServesObjstore(t *testing.T) {
	saved := objstoreOpener
	t.Cleanup(func() { RegisterObjstoreOpener(saved) })

	dataDir := t.TempDir()
	var gotDir string
	RegisterObjstoreOpener(func(dir string, _ *atrest.Encryptor, _ qrdbconfig.StorageConfig) (storage.Storage, error) {
		gotDir = dir
		if _, err := os.Stat(filepath.Join(dir, nodestore.LockName)); err != nil {
			t.Errorf("opener ran without the node store lock file: %v", err)
		}
		return memory.NewStorage(), nil
	})
	stg, err := NewStorage(database.BackendObjstore, dataDir, nil, qrdbconfig.StorageConfig{})
	if err != nil {
		t.Fatalf("NewStorage: %v", err)
	}
	_ = stg.Close()
	if gotDir != dataDir {
		t.Fatalf("opener got dir %q, want %q", gotDir, dataDir)
	}

	boom := errors.New("bucket unreachable")
	RegisterObjstoreOpener(func(string, *atrest.Encryptor, qrdbconfig.StorageConfig) (storage.Storage, error) {
		return nil, boom
	})
	_, err = NewStorage(database.BackendObjstore, t.TempDir(), nil, qrdbconfig.StorageConfig{})
	var lse *LocalStorageError
	if !errors.As(err, &lse) || lse.Backend != database.BackendObjstore || !errors.Is(err, boom) {
		t.Fatalf("err = %v; want *LocalStorageError{objstore} wrapping the opener's error", err)
	}
}

// TestNewStorage_SealedObjstoreErrorText: the sealed objstore refusal names
// the sealed barrier.
func TestNewStorage_SealedObjstoreErrorText(t *testing.T) {
	enc := atrest.New(newTestBarrier(t, true))
	_, err := NewStorage(database.BackendObjstore, t.TempDir(), enc, qrdbconfig.StorageConfig{})
	var sealed *ObjstoreBarrierSealedError
	if !errors.As(err, &sealed) || !strings.Contains(err.Error(), "barrier is sealed") {
		t.Fatalf("err = %v; want *ObjstoreBarrierSealedError naming the sealed barrier", err)
	}
}

// TestOpenLocked runs the lock-and-open helper the tenant home store shares
// with NewStorage over each refusal and the open itself.
func TestOpenLocked(t *testing.T) {
	opened := func() (storage.Storage, error) { return memory.NewStorage(), nil }
	mustNotOpen := func(t *testing.T) func() (storage.Storage, error) {
		return func() (storage.Storage, error) {
			t.Fatal("open ran after a refusal")
			return nil, nil
		}
	}

	t.Run("empty dir", func(t *testing.T) {
		_, err := OpenLocked(database.BackendPebble, "", mustNotOpen(t))
		var noDir *nodestore.NoDataDirError
		if !errors.As(err, &noDir) {
			t.Fatalf("err = %v; want *nodestore.NoDataDirError", err)
		}
	})

	t.Run("another backend's store", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "file"), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "file", "data"), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := OpenLocked(database.BackendPebble, dir, mustNotOpen(t))
		var mismatch *StoreBackendMismatchError
		if !errors.As(err, &mismatch) || mismatch.Found != database.BackendFile {
			t.Fatalf("err = %v; want *StoreBackendMismatchError finding file", err)
		}
		for _, want := range []string{strconvQuote(dir), "holds a file node store", "set storage.backend to \"file\""} {
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("error %q does not contain %q", err, want)
			}
		}
		if _, statErr := os.Stat(filepath.Join(dir, nodestore.LockName)); !errors.Is(statErr, fs.ErrNotExist) {
			t.Fatalf("lock file after the refusal: stat err = %v; want it absent", statErr)
		}
	})

	t.Run("dir under a regular file", func(t *testing.T) {
		parent := filepath.Join(t.TempDir(), "plain")
		if err := os.WriteFile(parent, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := OpenLocked(database.BackendPebble, filepath.Join(parent, "home"), mustNotOpen(t))
		var lse *LocalStorageError
		if !errors.As(err, &lse) || !errors.Is(err, syscall.ENOTDIR) {
			t.Fatalf("err = %v; want *LocalStorageError wrapping ENOTDIR", err)
		}
	})

	t.Run("dir is a regular file", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "plain")
		if err := os.WriteFile(dir, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := OpenLocked(database.BackendPebble, dir, mustNotOpen(t))
		var lse *LocalStorageError
		if !errors.As(err, &lse) {
			t.Fatalf("err = %v; want *LocalStorageError", err)
		}
	})

	t.Run("lock file unopenable", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.Mkdir(filepath.Join(dir, nodestore.LockName), 0o700); err != nil {
			t.Fatal(err)
		}
		_, err := OpenLocked(database.BackendPebble, dir, mustNotOpen(t))
		var lse *LocalStorageError
		if !errors.As(err, &lse) || lse.Backend != database.BackendPebble {
			t.Fatalf("err = %v; want *LocalStorageError{pebble}", err)
		}
	})

	t.Run("open fails", func(t *testing.T) {
		boom := errors.New("engine refused")
		_, err := OpenLocked(database.BackendPebble, t.TempDir(), func() (storage.Storage, error) { return nil, boom })
		var lse *LocalStorageError
		if !errors.As(err, &lse) || !errors.Is(err, boom) {
			t.Fatalf("err = %v; want *LocalStorageError wrapping the open error", err)
		}
	})

	t.Run("opens", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "a", "b")
		stg, err := OpenLocked(database.BackendPebble, dir, opened)
		if err != nil || stg == nil {
			t.Fatalf("OpenLocked = %v, %v", stg, err)
		}
		_ = stg.Close()
		if _, err := os.Stat(filepath.Join(dir, nodestore.LockName)); err != nil {
			t.Fatalf("lock file: %v", err)
		}
	})
}

func strconvQuote(s string) string { return `"` + s + `"` }

// TestNewStorage_BackendOpenFailures: a file or pebble store that cannot be
// opened is reported as *LocalStorageError naming the backend.
func TestNewStorage_BackendOpenFailures(t *testing.T) {
	t.Run("file", func(t *testing.T) {
		dataDir := t.TempDir()
		// A regular file where the file store's directory belongs.
		if err := os.WriteFile(filepath.Join(dataDir, "file"), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := NewStorage(database.BackendFile, dataDir, nil, qrdbconfig.StorageConfig{})
		var lse *LocalStorageError
		if !errors.As(err, &lse) || lse.Backend != database.BackendFile {
			t.Fatalf("err = %v; want *LocalStorageError{file}", err)
		}
	})
	t.Run("pebble", func(t *testing.T) {
		dataDir := t.TempDir()
		walFile := filepath.Join(t.TempDir(), "wal")
		if err := os.WriteFile(walFile, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := NewStorage(database.BackendPebble, dataDir, nil, qrdbconfig.StorageConfig{WALDir: walFile})
		var lse *LocalStorageError
		if !errors.As(err, &lse) || lse.Backend != database.BackendPebble {
			t.Fatalf("err = %v; want *LocalStorageError{pebble}", err)
		}
	})
}

// TestNewEngine_TimeSeriesFromOutside: the time-series option NewEngine is
// handed is built over the engine's own storage and attached; a nil one or
// one that fails leaves the engine without time series.
func TestNewEngine_TimeSeriesFromOutside(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })

	var built *timeseries.Storage
	var gotStg storage.Storage
	ts := func(s storage.Storage) (engine.MVCCOption, error) {
		gotStg = s
		tsStorage, err := timeseries.New(s)
		if err != nil {
			return nil, err
		}
		built = tsStorage
		return engine.WithMVCCTimeSeries(tsStorage), nil
	}
	eng, err := NewEngine(database.BackendMemory, stg, nil, nil, ts)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	if gotStg != stg {
		t.Fatal("the time-series option was not built over the engine's storage")
	}
	if got := eng.(*engine.MVCCEngine).TimeSeries(); got == nil || got != built {
		t.Fatalf("engine time series = %p, want the one built (%p)", got, built)
	}

	for name, fn := range map[string]TimeSeriesFunc{
		"nil": nil,
		"failing": func(storage.Storage) (engine.MVCCOption, error) {
			return nil, errors.New("time series unavailable")
		},
	} {
		eng, err := NewEngine(database.BackendMemory, stg, nil, nil, fn)
		if err != nil {
			t.Fatalf("%s: NewEngine: %v", name, err)
		}
		if got := eng.(*engine.MVCCEngine).TimeSeries(); got != nil {
			t.Fatalf("%s: engine has time series %p, want none", name, got)
		}
	}
}

// TestHomeEnginesExhaustedError_Text names the max_open bound and that the
// refusal is retryable.
func TestHomeEnginesExhaustedError_Text(t *testing.T) {
	got := (&HomeEnginesExhaustedError{MaxOpen: 7}).Error()
	for _, want := range []string{"all 7 tenant home engines", "storage.tenant_homes.max_open", "retry"} {
		if !strings.Contains(got, want) {
			t.Fatalf("Error() = %q, does not contain %q", got, want)
		}
	}
}

// TestFileLimit_RealProcessLimit checks CheckFileLimit against the running
// process's RLIMIT_NOFILE and RequiredFiles' floor for a negative bound.
func TestFileLimit_RealProcessLimit(t *testing.T) {
	if got := RequiredFiles(-3); got != NodeFileReserve {
		t.Fatalf("RequiredFiles(-3) = %d, want %d", got, NodeFileReserve)
	}
	var rl syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &rl); err != nil {
		t.Fatalf("Getrlimit: %v", err)
	}
	over := int((rl.Cur-NodeFileReserve)/HomeFileBudget) + 1
	if rl.Cur < NodeFileReserve {
		over = 0
	}
	err := CheckFileLimit(over)
	var limitErr *FileLimitError
	if !errors.As(err, &limitErr) || limitErr.Limit != rl.Cur || limitErr.Required != RequiredFiles(over) {
		t.Fatalf("CheckFileLimit(%d) = %v; want *FileLimitError at limit %d", over, err, rl.Cur)
	}
	if rl.Cur >= RequiredFiles(0) {
		if err := CheckFileLimit(0); err != nil {
			t.Fatalf("CheckFileLimit(0) under limit %d: %v", rl.Cur, err)
		}
	}
}
