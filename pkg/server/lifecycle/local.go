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

package lifecycle

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/file"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
	"github.com/jeremyhahn/go-qrdb/pkg/util/filelock"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// local.go is the canonical raft-free storage/engine composition shared by
// every LocalBackend composition root: the qrdbd daemon's mode:standalone
// branch, sdk/go/node.NewStandaloneNode, and the SDK's embedded transport.
// Keeping it here (the same package that composes the service graph over
// the resulting engine) prevents the three roots from drifting.

// NewLocalStorage creates the node-local storage backend for a raft-free
// composition and returns its storage interface. No raw Pebble handle leaves the store:
// every read and write goes through the store's seal gate. enc is the at-rest encryption every on-disk backend writes
// through: the pebble backend installs its file system and the file backend
// does its record I/O through it, so both are encrypted under the same
// barrier by the same mechanism (the seal barrier's encfs). The objstore
// backend is the Pebble engine with its SSTables in the configured bucket
// and its WAL and MANIFEST under <dataDir>/objstore-lsm (object-storage-lsm):
// when enc is on, the local files go through the same encfs and every
// SSTable object is encrypted under the same barrier. A nil or disabled enc
// leaves them plaintext; the memory backend holds nothing on disk and
// ignores it. storageCfg is the node's storage configuration: the objstore
// backend reads its Objstore section, and the pebble and objstore backends
// take their block cache size, WAL directory and open-file limit from
// CacheSize, WALDir and MaxOpenFiles, a zero value keeping
// pebbleStorage.DefaultConfig's.
//
// Before it creates or opens anything, NewLocalStorage refuses with
// *StoreBackendMismatchError when dataDir already holds a node store of
// another backend (CheckNodeStoreBackend).
func NewLocalStorage(backendType database.BackendType, dataDir string, enc *atrest.Encryptor, storageCfg qrdbconfig.StorageConfig) (storage.Storage, error) {
	if backendType == database.BackendPebble {
		if err := checkWALDirOverlap(dataDir, storageCfg.WALDir); err != nil {
			return nil, err
		}
	}
	return OpenNodeStore(dataDir, backendType, func() (storage.Storage, error) {
		return openLocalBackend(backendType, dataDir, enc, storageCfg)
	})
}

// CheckNodeStore runs, read-only, the checks NewLocalStorage runs before it
// opens backend's node store under dataDir: a pebble storage.wal_dir inside
// another backend's store root (*WALDirOverlapError) and a store of another
// backend in the data directory (*StoreBackendMismatchError). It creates and
// writes nothing, so a daemon calls it before it writes any boot state;
// NewLocalStorage checks again, under the data-directory lock, at the open.
func CheckNodeStore(dataDir string, backend database.BackendType, storageCfg qrdbconfig.StorageConfig) error {
	if backend == database.BackendPebble {
		if err := checkWALDirOverlap(dataDir, storageCfg.WALDir); err != nil {
			return err
		}
	}
	return CheckNodeStoreBackend(dataDir, backend)
}

// openLocalBackend opens backendType's node store under dataDir. Only
// OpenNodeStore calls it, under the data directory's node store lock.
func openLocalBackend(backendType database.BackendType, dataDir string, enc *atrest.Encryptor, storageCfg qrdbconfig.StorageConfig) (storage.Storage, error) {
	switch backendType {
	case database.BackendMemory:
		return memory.NewStorage(), nil

	case database.BackendFile:
		stg, err := file.New(filepath.Join(dataDir, "file"), file.WithEncryptor(enc))
		if err != nil {
			return nil, &LocalStorageError{Backend: backendType, Err: err}
		}
		return stg, nil

	case database.BackendObjstore:
		stg, err := newObjstoreLSMStorage(dataDir, enc, storageCfg)
		if err != nil {
			return nil, &LocalStorageError{Backend: backendType, Err: err}
		}
		return stg, nil

	case database.BackendPebble:
		cfg := localPebbleConfig(filepath.Join(dataDir, "pebble"), enc, storageCfg)
		stg, err := pebbleStorage.New(cfg)
		if err != nil {
			return nil, &LocalStorageError{Backend: backendType, Err: err}
		}
		return stg, nil

	default:
		return nil, &UnsupportedLocalBackendError{Backend: backendType}
	}
}

// nodeStoreLockName names the lock file in a node's data directory that
// serializes the store-root scan with the open of the node store, for every
// backend and for a composer's StorageFactory alike: the backends' own locks
// cover their own roots only, so two first opens of different backends would
// otherwise both scan an empty directory and both create a store. The file
// holds no data and names no backend, so it is not a store marker; it is never
// removed (see filelock.Open).
const nodeStoreLockName = ".qrdb-node-store.lock"

// OpenNodeStore opens a standalone node's store through open, refusing a data
// directory that holds another backend's node store (CheckNodeStoreBackend).
// configured is the backend open is expected to open.
//
// The scan and the open run under one lock on the data directory
// (nodeStoreLockName), so of two concurrent first opens of different backends
// exactly one creates its store and the other is refused. After open returns,
// the store it opened is checked again by its own backend, when it is one of
// the built-in stores: a composer's StorageFactory may open another backend
// than the configured one (a fresh memory store, say), and a store of that
// backend over another backend's data is refused and closed. A store of a type
// this package does not know is taken to be the configured backend's.
//
// A persistent backend needs a data directory: with an empty dataDir only the
// memory backend opens, and every other backend is refused with a
// *NodeStoreDataDirError rather than opened relative to the working directory.
func OpenNodeStore(dataDir string, configured database.BackendType, open func() (storage.Storage, error)) (storage.Storage, error) {
	if dataDir == "" {
		if configured != database.BackendMemory {
			return nil, &NodeStoreDataDirError{Backend: configured}
		}
		stg, err := open()
		if err != nil {
			return nil, err
		}
		if opened, known := nodeStoreBackendOf(stg); known && opened != database.BackendMemory {
			_ = stg.Close()
			return nil, &NodeStoreDataDirError{Backend: opened}
		}
		return stg, nil
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, &LocalStorageError{Backend: configured, Err: err}
	}
	lock, err := filelock.Open(filepath.Join(dataDir, nodeStoreLockName))
	if err != nil {
		return nil, &LocalStorageError{Backend: configured, Err: err}
	}
	defer func() { _ = lock.Close() }()
	if err := lock.Lock(); err != nil {
		return nil, &LocalStorageError{Backend: configured, Err: err}
	}
	if err := CheckNodeStoreBackend(dataDir, configured); err != nil {
		return nil, err
	}
	stg, err := open()
	if err != nil {
		return nil, err
	}
	if opened, known := nodeStoreBackendOf(stg); known && opened != configured {
		if err := CheckNodeStoreBackend(dataDir, opened); err != nil {
			_ = stg.Close()
			return nil, err
		}
	}
	return stg, nil
}

// nodeStoreBackendOf names the backend of a built-in node store, and reports
// false for a store type this package does not know.
func nodeStoreBackendOf(stg storage.Storage) (database.BackendType, bool) {
	switch stg.(type) {
	case *memory.MemoryStorage:
		return database.BackendMemory, true
	case *file.Engine:
		return database.BackendFile, true
	case *pebbleStorage.PebbleStorage:
		return database.BackendPebble, true
	case *objstoreLSMStorage:
		return database.BackendObjstore, true
	default:
		return "", false
	}
}

// checkWALDirOverlap refuses a pebble WAL directory that is, or lies inside,
// the root of another backend's node store under dataDir: the WAL's files
// would make that root look like a store of the other backend, and the node
// would refuse its own store on the next boot (CheckNodeStoreBackend). It runs
// before anything is opened, so it is also the diagnostic for a data directory
// laid out that way by an earlier version.
func checkWALDirOverlap(dataDir, walDir string) error {
	if dataDir == "" || walDir == "" {
		return nil
	}
	wal, err := filepath.Abs(walDir)
	if err != nil {
		return &LocalStorageError{Backend: database.BackendPebble, Err: err}
	}
	for _, root := range nodeStoreRoots {
		if root.backend == database.BackendPebble {
			continue
		}
		dir, err := filepath.Abs(filepath.Join(dataDir, root.dir))
		if err != nil {
			return &LocalStorageError{Backend: database.BackendPebble, Err: err}
		}
		rel, err := filepath.Rel(dir, wal)
		if err != nil {
			continue
		}
		if rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))) {
			return &WALDirOverlapError{WALDir: walDir, Root: filepath.Join(dataDir, root.dir), Backend: root.backend}
		}
	}
	return nil
}

// nodeStoreRoots lists, in a fixed order, the directories under a data
// directory that hold a standalone node store, and the backend each means.
// <dataDir>/objstore is the local object-store provider's default bucket
// (resolveObjstoreSettings), set when storage.objstore names no path.
var nodeStoreRoots = []struct {
	dir     string
	backend database.BackendType
}{
	{dir: "pebble", backend: database.BackendPebble},
	{dir: "file", backend: database.BackendFile},
	{dir: objstoreLSMDir, backend: database.BackendObjstore},
	{dir: "objstore", backend: database.BackendObjstore},
}

// CheckNodeStoreBackend refuses to serve the configured backend's node store
// over a data directory that already holds a node store of another backend.
// It reads the node store roots under dataDir (nodeStoreRoots): a root that
// exists and is not empty is a store; an absent or empty root is not. When a
// root of a backend other than configured holds a store, it returns
// *StoreBackendMismatchError. The memory backend refuses too: a memory store
// is a fresh store. An empty dataDir holds no store. It only reads: it
// writes no marker, migrates nothing and deletes nothing. A root it cannot
// read is returned as *LocalStorageError. Per-database store roots are not
// node stores and are not inspected.
func CheckNodeStoreBackend(dataDir string, configured database.BackendType) error {
	if dataDir == "" {
		return nil
	}
	for _, root := range nodeStoreRoots {
		if root.backend == configured {
			continue
		}
		held, err := rootHoldsStore(filepath.Join(dataDir, root.dir))
		if err != nil {
			return &LocalStorageError{Backend: configured, Err: err}
		}
		if held {
			return &StoreBackendMismatchError{DataDir: dataDir, Found: root.backend, Configured: configured}
		}
	}
	return nil
}

// rootHoldsStore reports whether dir exists and is not empty. An absent dir
// holds no store.
func rootHoldsStore(dir string) (bool, error) {
	f, err := os.Open(dir) //nolint:gosec // G304: dir is a fixed root under the node's configured data directory.
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	defer func() { _ = f.Close() }()
	names, err := f.Readdirnames(1)
	if err != nil {
		if errors.Is(err, io.EOF) {
			return false, nil
		}
		return false, err
	}
	return len(names) > 0, nil
}

// localPebbleConfig is the Pebble configuration of a node-local Pebble store
// in dir: the storage section's cache size, open-file limit and WAL directory,
// and the at-rest encrypting VFS when the barrier is on. The pebble backend
// and the objstore LSM opener (its local WAL and MANIFEST) share it.
func localPebbleConfig(dir string, enc *atrest.Encryptor, storageCfg qrdbconfig.StorageConfig) *pebbleStorage.Config {
	cfg := pebbleStorage.DefaultConfig(dir)
	if storageCfg.CacheSize > 0 {
		cfg.CacheSize = storageCfg.CacheSize
	}
	if storageCfg.MaxOpenFiles > 0 {
		cfg.MaxOpenFiles = storageCfg.MaxOpenFiles
	}
	cfg.WALDir = storageCfg.WALDir
	if enc.Enabled() {
		cfg.FS = pebbleStorage.WrapVFS(nil, enc.Wrap)
	}
	return cfg
}

// resolveObjstoreSettings derives the go-objstore provider and settings for
// an objstore-backed node. An empty provider defaults to "local"; for the
// local provider an empty "path" is rooted at <dataDir>/objstore so the
// backend works out of the box. The caller's settings map is never mutated.
func resolveObjstoreSettings(objCfg qrdbconfig.ObjstoreConfig, dataDir string) (string, map[string]string) {
	provider := objCfg.Provider
	if provider == "" {
		provider = "local"
	}
	settings := make(map[string]string, len(objCfg.Settings)+1)
	for k, v := range objCfg.Settings {
		settings[k] = v
	}
	if provider == "local" && settings["path"] == "" {
		settings["path"] = filepath.Join(dataDir, "objstore")
	}
	return provider, settings
}

// NewLocalEngine creates the store engine for a raft-free composition. Every
// backend -- memory, file, pebble and objstore alike -- composes the
// MVCC-capable engine: secondary indexes and time series are storage-backed
// (pkg/index.StoragePebbleIndex, pkg/timeseries.Storage), so they work
// identically over any storage.Storage and their writes land in the same
// apply batch as the rest of the entry's effect. The plain KV engine
// (pkg/engine/kv_engine.go) is no longer composed here.
//
// hub is the node's watch hub and MUST be the same instance handed to
// Infra.WatchHub: the engine is the only publisher of change events, so an
// engine built without the hub leaves the WatchService subscribed to a hub
// nothing ever writes to — watches then "work" but never deliver.
//
// lr is the node's lessor and MUST be the same instance the composer runs the
// expiry sweeper over (lease.Lessor.RunExpiry, see StartLocalLeaseExpiry):
// the engine rebuilds the durable leases into it on open, and an engine whose
// lessor nothing sweeps grants leases whose keys are never deleted.
//
// LocalEngineKeepsLeases reports whether the engine NewLocalEngine composes
// for backendType keeps leases. Every backend now composes the MVCC-capable
// engine, which always does; the predicate stays so the composers that gate
// lease-backed features on it -- the volume-pool health Reporter among them --
// do not need their own copy of this reasoning.
func LocalEngineKeepsLeases(_ database.BackendType) bool {
	return true
}

// The MVCC engine also always gets a fresh log registry, vlog.Chain, the
// replicated audit chain's instance among its logs (engine.WithMVCCLogs):
// unlike hub and lr, nothing outside the engine
// needs to share this instance, so one is constructed here rather than
// threaded in from the caller. It is attached unconditionally for the same
// reason the raft composition in cmd/qrdbd/start.go attaches one
// unconditionally to every mvcc/pebble state machine: a standalone node is a
// single replica, so there is no sibling to diverge from, but the opcode
// handler itself has no notion of "standalone" and would otherwise refuse
// every protocol.OpAuditAppend this composition root receives with
// *statemachine.ServiceNotConfiguredError.
func NewLocalEngine(_ database.BackendType, stg storage.Storage, hub *watch.Hub, lr *lease.Lessor) (backend.SMAdapter, error) {
	mvccOpts := []engine.MVCCOption{engine.WithMVCCLogs(vlog.NewChain())}
	if lr != nil {
		mvccOpts = append(mvccOpts, engine.WithMVCCLessor(lr))
	}
	if hub != nil {
		mvccOpts = append(mvccOpts, engine.WithMVCCWatchHub(hub))
	}

	// Time series rides the same storage.Storage the engine itself is built
	// over, on every backend -- not only pebble -- so its writes land in the
	// same apply batch as everything else the entry does.
	if tsStorage, err := timeseries.New(stg); err == nil {
		mvccOpts = append(mvccOpts, engine.WithMVCCTimeSeries(tsStorage))
	}

	eng, err := engine.NewMVCCEngine(stg, mvccOpts...)
	if err != nil {
		return nil, &LocalEngineError{Err: err}
	}
	return eng, nil
}

// StartLocalLeaseExpiry starts the lease-expiry sweeper of a raft-free
// composition. The sweeper also stops when ctx is cancelled.
//
// A standalone node is the only replica of its data, so it is always the one
// that sweeps: the leader gate RunExpiry consults in raft mode is constant
// here. The revoke still goes through leaseSvc -- the same apply path a raft
// leader's revoke takes -- so an expired lease deletes its keys, removes its
// durable records and notifies watchers exactly as in raft mode. Without the
// sweeper a lease's Done channel closes on time but nothing deletes the keys
// bound to it, which leaves a dead holder's lock held for good.
//
// The returned stop function cancels the sweeper and WAITS for it to exit.
// A composer calls it before closing the backend the sweeper revokes
// through: cancelling alone would leave a revoke in flight against a backend
// that is closing. It is safe to call more than once, and the sweeper also
// stops when ctx is cancelled.
//
// It starts nothing, and returns a no-op stop, when lr or leaseSvc is nil (a
// composition without leases).
func StartLocalLeaseExpiry(ctx context.Context, lr *lease.Lessor, leaseSvc service.LeaseServicer, logger *slog.Logger) (stop func()) {
	if lr == nil || leaseSvc == nil {
		return func() {}
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		lr.RunExpiry(ctx, lease.DefaultExpiryInterval, alwaysSweeps, leaseSvc.Revoke, logger)
	}()
	return func() {
		cancel()
		<-done
	}
}

// alwaysSweeps is the leader gate of a node that is the only replica.
func alwaysSweeps() bool { return true }
