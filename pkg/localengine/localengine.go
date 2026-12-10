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
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"syscall"

	"github.com/jeremyhahn/go-qrdb/internal/nodestore"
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
	"github.com/jeremyhahn/go-qrdb/pkg/util/filelock"
	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// Package localengine is the canonical raft-free storage/engine composition
// shared by every LocalBackend composition root: the qrdbd daemon's
// mode:standalone branch, sdk/go/node.NewStandaloneNode, the SDK's embedded
// transport, and pkg/server's per-tenant home engines (LocalHomeEngines).
// Keeping one copy prevents the roots from drifting; it lives outside
// pkg/server/lifecycle so pkg/server can build a tenant's home through it.

// NewStorage creates the node-local storage backend for a raft-free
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
// Before it creates anything, the lock file included, NewStorage runs
// read-only checks and refuses: a persistent backend with no data directory;
// a path the backend writes that is, or lies inside, another backend's store
// root under dataDir (storage.wal_dir for pebble and objstore, and the local
// object-store provider's settings.path for objstore), compared with existing
// symlink ancestors resolved; and a data directory that already holds a node
// store of another backend (*StoreBackendMismatchError, CheckNodeStoreBackend).
// A refused open leaves the directory as it was. It then takes the data
// directory's node store lock, checks the store roots again under it, and
// opens, so of two concurrent first opens of different backends exactly one
// creates its store. The lock file holds no data and names no backend, so it
// is not a store marker.
func NewStorage(backendType database.BackendType, dataDir string, enc *atrest.Encryptor, storageCfg qrdbconfig.StorageConfig) (storage.Storage, error) {
	switch backendType {
	case database.BackendMemory, database.BackendFile, database.BackendObjstore, database.BackendPebble:
	default:
		return nil, &UnsupportedLocalBackendError{Backend: backendType}
	}
	if dataDir == "" {
		if backendType != database.BackendMemory {
			return nil, &LocalStorageError{Backend: backendType, Err: &nodestore.NoDataDirError{Backend: backendType}}
		}
		return openLocalBackend(backendType, dataDir, enc, storageCfg)
	}
	for _, p := range localStorePaths(backendType, dataDir, storageCfg) {
		if err := nodestore.CheckPath(dataDir, backendType, p.setting, p.path); err != nil {
			return nil, &LocalStorageError{Backend: backendType, Err: err}
		}
	}
	if err := CheckNodeStoreBackend(dataDir, backendType); err != nil {
		return nil, err
	}
	// A sealed objstore open is refused before anything is created: the
	// refusal leaves a fresh path absent and reports the sealed barrier,
	// not a lock-creation error, on a read-only path.
	if backendType == database.BackendObjstore {
		if objstoreOpener == nil {
			return nil, &LocalStorageError{Backend: backendType, Err: &ObjstoreNotLinkedError{}}
		}
		if enc.Enabled() && enc.Barrier().IsSealed() {
			return nil, &LocalStorageError{Backend: backendType, Err: &ObjstoreBarrierSealedError{}}
		}
	}
	return OpenLocked(backendType, dataDir, func() (storage.Storage, error) {
		return openLocalBackend(backendType, dataDir, enc, storageCfg)
	})
}

// OpenLocked runs open under dir's node store lock: it refuses an empty dir
// and a dir already holding another backend's store (CheckNodeStoreBackend),
// creates dir durably, takes the lock, checks the store roots again under
// it, and opens. The lock is released once open returns: the opened store
// holds its own engine lock. A failure of any step but the backend check,
// open's included, is returned as *LocalStorageError. NewStorage and the
// tenant home store (pkg/localengine/homestore) open through it.
func OpenLocked(backendType database.BackendType, dir string, open func() (storage.Storage, error)) (storage.Storage, error) {
	if dir == "" {
		return nil, &LocalStorageError{Backend: backendType, Err: &nodestore.NoDataDirError{Backend: backendType}}
	}
	if err := CheckNodeStoreBackend(dir, backendType); err != nil {
		return nil, err
	}
	if err := mkdirAllDurable(dir); err != nil {
		return nil, &LocalStorageError{Backend: backendType, Err: err}
	}
	lock, err := filelock.Open(filepath.Join(dir, nodestore.LockName))
	if err != nil {
		return nil, &LocalStorageError{Backend: backendType, Err: err}
	}
	defer func() { _ = lock.Close() }()
	if err := lock.Lock(); err != nil {
		return nil, &LocalStorageError{Backend: backendType, Err: err}
	}
	if err := CheckNodeStoreBackend(dir, backendType); err != nil {
		return nil, err
	}
	stg, err := open()
	if err != nil {
		return nil, &LocalStorageError{Backend: backendType, Err: err}
	}
	return stg, nil
}

// ObjstoreOpener opens the objstore node store in dataDir after NewStorage's
// checks, under its lock.
type ObjstoreOpener func(dataDir string, enc *atrest.Encryptor, storageCfg qrdbconfig.StorageConfig) (storage.Storage, error)

// objstoreOpener is the registered ObjstoreOpener; nil until
// pkg/localengine/objstorelsm is linked.
var objstoreOpener ObjstoreOpener

// RegisterObjstoreOpener installs the objstore node store's opener. Package
// pkg/localengine/objstorelsm calls it from its init, so NewStorage serves
// database.BackendObjstore exactly in the binaries that link it and an
// embedder that does not compiles no object-store client.
func RegisterObjstoreOpener(open ObjstoreOpener) {
	objstoreOpener = open
}

// TimeSeriesFunc builds the time-series option of an engine over its storage
// (NewEngine).
type TimeSeriesFunc func(stg storage.Storage) (engine.MVCCOption, error)

// mkdirAllDurable creates dir and every missing parent with mode 0o700 and
// fsyncs the parent of each component it creates, so a data path created
// by the first open survives a power loss once a write under it is
// acknowledged. It keeps the file engine's mkdirAllDurable contract: the
// engine stops recursing at an existing dataDir, so the ancestors this
// call creates are durable only if this call syncs them. An existing dir
// has its parent synced too, so a caller that lost the creation race
// returns only once the entry is durable.
func mkdirAllDurable(dir string) error {
	dir = filepath.Clean(dir)
	info, err := os.Stat(dir)
	switch {
	case err == nil:
		if !info.IsDir() {
			return &os.PathError{Op: "mkdir", Path: dir, Err: syscall.ENOTDIR}
		}
		// An existing directory's entry was synced when this function
		// created it; syncing its parent again on every open would need
		// read access to that parent, which a reopen never needed.
		return nil
	case !os.IsNotExist(err):
		return err
	}
	if parent := filepath.Dir(dir); parent != dir {
		if err := mkdirAllDurable(parent); err != nil {
			return err
		}
	}
	if err := os.Mkdir(dir, 0o700); err != nil && !os.IsExist(err) {
		return err
	}
	return fsync.Dir(filepath.Dir(dir))
}

// localStorePath is a configured path a backend writes its files to.
type localStorePath struct {
	setting string
	path    string
}

// localStorePaths lists the configured paths outside its own root that
// backendType writes to under dataDir: pebble's and objstore's WAL directory,
// and the local object-store provider's bucket. Each must stay out of every
// other backend's store root, or the next boot would find a store of that
// backend there and refuse its own.
func localStorePaths(backendType database.BackendType, dataDir string, storageCfg qrdbconfig.StorageConfig) []localStorePath {
	switch backendType {
	case database.BackendPebble:
		return []localStorePath{{setting: "storage.wal_dir", path: storageCfg.WALDir}}
	case database.BackendObjstore:
		paths := []localStorePath{{setting: "storage.wal_dir", path: storageCfg.WALDir}}
		if provider, settings := ObjstoreSettings(storageCfg.Objstore, dataDir); provider == "local" {
			paths = append(paths, localStorePath{setting: "storage.objstore.settings.path", path: settings["path"]})
		}
		return paths
	default:
		return nil
	}
}

// openLocalBackend opens backendType's node store under dataDir. Only
// NewStorage calls it, after its checks; OpenLocked wraps its error.
func openLocalBackend(backendType database.BackendType, dataDir string, enc *atrest.Encryptor, storageCfg qrdbconfig.StorageConfig) (storage.Storage, error) {
	switch backendType {
	case database.BackendMemory:
		return memory.NewStorage(), nil
	case database.BackendFile:
		return file.New(filepath.Join(dataDir, "file"), file.WithEncryptor(enc))
	case database.BackendObjstore:
		return objstoreOpener(dataDir, enc, storageCfg)
	default: // database.BackendPebble: NewStorage refused every other type
		return pebbleStorage.New(PebbleConfig(filepath.Join(dataDir, "pebble"), enc, storageCfg))
	}
}

// CheckNodeStoreBackend refuses to serve the configured backend's node store
// over a data directory that already holds a node store of another backend.
// It reads the node store roots under dataDir (<dataDir>/pebble, /file,
// /objstore-lsm, and /objstore, the local object-store provider's default
// bucket): a root that exists and is not empty is a store; an absent or empty
// root is not. When a root of a backend other than configured holds a store,
// it returns *StoreBackendMismatchError. The memory backend refuses too: a
// memory store is a fresh store. An empty dataDir holds no store. It only
// reads: it writes no marker, migrates nothing and deletes nothing. A root it
// cannot read is returned as *LocalStorageError. Per-database store roots are
// not node stores and are not inspected.
func CheckNodeStoreBackend(dataDir string, configured database.BackendType) error {
	found, held, err := nodestore.FindOther(dataDir, configured)
	if err != nil {
		return &LocalStorageError{Backend: configured, Err: err}
	}
	if held {
		return &StoreBackendMismatchError{DataDir: dataDir, Found: found, Configured: configured}
	}
	return nil
}

// PebbleConfig is the Pebble configuration of a node-local Pebble store
// in dir: the storage section's cache size, open-file limit and WAL directory,
// and the at-rest encrypting VFS when the barrier is on. The pebble backend
// and the objstore LSM opener (its local WAL and MANIFEST) share it.
func PebbleConfig(dir string, enc *atrest.Encryptor, storageCfg qrdbconfig.StorageConfig) *pebbleStorage.Config {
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

// ObjstoreSettings derives the go-objstore provider and settings for
// an objstore-backed node. An empty provider defaults to "local"; for the
// local provider an empty "path" is rooted at <dataDir>/objstore so the
// backend works out of the box. The caller's settings map is never mutated.
func ObjstoreSettings(objCfg qrdbconfig.ObjstoreConfig, dataDir string) (string, map[string]string) {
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

// NewEngine creates the store engine for a raft-free composition. Every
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
// expiry sweeper over (lease.Lessor.RunExpiry, see StartLeaseExpiry):
// the engine rebuilds the durable leases into it on open, and an engine whose
// lessor nothing sweeps grants leases whose keys are never deleted.
//
// EngineKeepsLeases reports whether the engine NewEngine composes
// for backendType keeps leases. Every backend now composes the MVCC-capable
// engine, which always does; the predicate stays so the composers that gate
// lease-backed features on it -- the volume-pool health Reporter among them --
// do not need their own copy of this reasoning.
func EngineKeepsLeases(_ database.BackendType) bool {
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
//
// ts builds the engine's time-series option over stg; pkg/server's
// TimeSeriesOption is the stock one. It is passed in rather than built here
// so pkg/localengine links no time-series code of its own. A nil ts, or one
// that fails, leaves the engine without time series: a time-series request
// is then refused as not configured.
func NewEngine(_ database.BackendType, stg storage.Storage, hub *watch.Hub, lr *lease.Lessor, ts TimeSeriesFunc) (backend.SMAdapter, error) {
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
	if ts != nil {
		if opt, err := ts(stg); err == nil {
			mvccOpts = append(mvccOpts, opt)
		}
	}

	eng, err := engine.NewMVCCEngine(stg, mvccOpts...)
	if err != nil {
		return nil, &LocalEngineError{Err: err}
	}
	return eng, nil
}

// StartLeaseExpiry starts the lease-expiry sweeper of a raft-free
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
func StartLeaseExpiry(ctx context.Context, lr *lease.Lessor, leaseSvc service.LeaseServicer, logger *slog.Logger) (stop func()) {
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
