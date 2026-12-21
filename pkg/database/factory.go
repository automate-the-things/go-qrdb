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

package database

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/file"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
	"github.com/jeremyhahn/go-qrdb/pkg/syncwatch"
)

// BackendFactory creates Backend instances for a given database configuration.
// Implementations select the appropriate storage backend based on the
// database mode and backend type.
type BackendFactory interface {
	// Create creates a new Backend for the given config and data directory.
	Create(cfg DatabaseConfig, dataDir string) (Backend, error)

	// Close releases any resources held by the factory.
	Close() error
}

// DataRootOwner is implemented by a Backend that owns a store directory
// outside the Manager's own per-database directory, such as a materialized
// local binding's root. Drop removes that directory after closing the
// backend; an empty DataRoot (a memory store) owns nothing on disk.
type DataRootOwner interface {
	DataRoot() string
}

// ExternalDirOwner is implemented by a Backend whose store also writes in
// directories outside its DataRoot (a Pebble binding's write-ahead log under
// the node's storage.wal_dir). The paths are the backend's own, never shared
// with another database; Drop removes them once the backend is closed, so a
// recreate never replays the dropped store's files.
type ExternalDirOwner interface {
	ExternalDirs() []string
}

// EmbeddedBackendFactory creates standalone backends backed by local storage
// engines (memory, file, pebble).
type EmbeddedBackendFactory struct {
	objectStorage          ObjectStorageOpener
	objectStorageValidate  ObjectStorageSettingsValidator
	objectStorageNamespace ObjectStorageNamespacer
	objectStorageCheck     ObjectStorageMarkerCheck
	// objstore opens the store of a database with backend "objstore" and
	// no Objstore block, in the node's configured provider (row #1862); nil
	// refuses such a database with *ObjstoreOpenerRequiredError. A database
	// with its own Objstore block opens through objectStorage (row #1566).
	objstore ObjstoreOpener
}

// ObjectStorageSettingsValidator checks a database's Objstore provider
// settings before the database is written to the catalog, which replicates
// them to every node: it refuses an inline credential, returning
// *ObjstoreCredentialSettingError. pkg/database does not link go-objstore,
// which owns the set of credential setting names, so the node composer
// supplies it (pkg/database/objstoredb.ValidateSettings).
type ObjectStorageSettingsValidator func(settings map[string]string) error

// ObjectStorageOpener opens the storage of a `backend: objstore` database
// from its DatabaseConfig. pkg/database does not link an object-storage
// engine itself, so a lean embedder stays free of go-objstore; the node
// composer supplies the opener (pkg/database/objstoredb.Open).
type ObjectStorageOpener func(cfg DatabaseConfig) (storage.Storage, error)

// EmbeddedBackendFactoryOption configures an EmbeddedBackendFactory.
type EmbeddedBackendFactoryOption func(*EmbeddedBackendFactory)

// WithObjectStorage supplies the opener for `backend: objstore` databases.
// Without it the factory refuses such a database with
// *ObjectStorageNotWiredError. The store the opener returns must implement
// storage.Reclaimer, so a drop can delete the data it keeps with its
// provider; a store without it is closed and the database refused with
// *ObjectStorageNotReclaimableError.
func WithObjectStorage(open ObjectStorageOpener) EmbeddedBackendFactoryOption {
	return func(f *EmbeddedBackendFactory) {
		f.objectStorage = open
	}
}

// WithObjectStorageValidator supplies the settings validator for a
// database's Objstore block, whatever its backend. Without it the factory
// refuses any Objstore block with *ObjectStorageNotWiredError.
func WithObjectStorageValidator(validate ObjectStorageSettingsValidator) EmbeddedBackendFactoryOption {
	return func(f *EmbeddedBackendFactory) {
		f.objectStorageValidate = validate
	}
}

// ValidateObjectStorage checks cfg's Objstore block through the
// WithObjectStorageValidator validator. A config without one is valid; one
// with a block and no validator wired is refused with
// *ObjectStorageNotWiredError. The Manager calls it before the catalog write.
func (f *EmbeddedBackendFactory) ValidateObjectStorage(cfg DatabaseConfig) error {
	if cfg.Objstore == nil {
		return nil
	}
	if f.objectStorageValidate == nil {
		return &ObjectStorageNotWiredError{Name: cfg.Name}
	}
	return f.objectStorageValidate(cfg.Objstore.Settings)
}

// objectStorageValidating is a BackendFactory that validates a database's
// Objstore block (EmbeddedBackendFactory.ValidateObjectStorage).
type objectStorageValidating interface {
	ValidateObjectStorage(cfg DatabaseConfig) error
}

// validateObjectStorage checks cfg's Objstore block through factory. A
// factory that cannot validate one refuses it with *ObjectStorageNotWiredError,
// so an unchecked setting never reaches the catalog.
func validateObjectStorage(factory BackendFactory, cfg DatabaseConfig) error {
	if cfg.Objstore == nil {
		return nil
	}
	v, ok := factory.(objectStorageValidating)
	if !ok {
		return &ObjectStorageNotWiredError{Name: cfg.Name}
	}
	return v.ValidateObjectStorage(cfg)
}

// ObjectStorageNamespacer names the provider namespace an object-storage
// database's configuration resolves to: two configurations with one key
// address one namespace (a symlinked local root and its target, two
// spellings of one endpoint). A seam, as ObjectStorageSettingsValidator is,
// so this package does not import the object-storage engine.
type ObjectStorageNamespacer func(cfg DatabaseConfig) (string, error)

// ErrObjectStorageNamespaceUnknown is returned by ObjectStorageNamespace
// when no ObjectStorageNamespacer is wired: the namespace of a configuration
// cannot be told, so nothing may be released on the strength of it.
var ErrObjectStorageNamespaceUnknown = errors.New("database: object-storage namespace unknown: no namespacer is wired")

// WithObjectStorageNamespace wires the namespacer the manager uses to tell
// whether a dropped database's namespace is the one a re-created database of
// its name holds (the namespace release retry).
func WithObjectStorageNamespace(ns ObjectStorageNamespacer) EmbeddedBackendFactoryOption {
	return func(f *EmbeddedBackendFactory) {
		f.objectStorageNamespace = ns
	}
}

// ObjectStorageNamespace returns the namespace key of cfg's object storage
// (ObjectStorageNamespacer), or ErrObjectStorageNamespaceUnknown when no
// namespacer is wired.
func (f *EmbeddedBackendFactory) ObjectStorageNamespace(cfg DatabaseConfig) (string, error) {
	if f.objectStorageNamespace == nil {
		return "", ErrObjectStorageNamespaceUnknown
	}
	return f.objectStorageNamespace(cfg)
}

// objectStorageNamespacing is the namespacer side of a BackendFactory.
type objectStorageNamespacing interface {
	ObjectStorageNamespace(cfg DatabaseConfig) (string, error)
}

// objectStorageNamespace returns the namespace key of cfg's object storage
// through factory, or ErrObjectStorageNamespaceUnknown when factory has no
// namespacer.
func objectStorageNamespace(factory BackendFactory, cfg DatabaseConfig) (string, error) {
	n, ok := factory.(objectStorageNamespacing)
	if !ok {
		return "", ErrObjectStorageNamespaceUnknown
	}
	return n.ObjectStorageNamespace(cfg)
}

// ObjectStorageMarkerCheck reports whether the owner marker of an
// object-storage database's namespace names cfg's incarnation, without
// opening the engine: no claim, no journal replay, no reclaim. Release
// recovery checks it before opening a dropped incarnation's namespace, so a
// completed release is never re-claimed and an unowned store reusing the
// namespace is never reclaimed as the dropped incarnation. A seam, as
// ObjectStorageNamespacer is.
type ObjectStorageMarkerCheck func(cfg DatabaseConfig) (bool, error)

// ErrObjectStorageMarkerCheckUnknown is returned when no
// ObjectStorageMarkerCheck is wired: the release cannot be shown safe to
// open, so its entry stays.
var ErrObjectStorageMarkerCheckUnknown = errors.New("database: object-storage owner marker check unknown: no checker is wired")

// WithObjectStorageMarkerCheck wires the owner-marker check release recovery
// runs before it opens a dropped incarnation's namespace.
func WithObjectStorageMarkerCheck(c ObjectStorageMarkerCheck) EmbeddedBackendFactoryOption {
	return func(f *EmbeddedBackendFactory) {
		f.objectStorageCheck = c
	}
}

// ObjectStorageMarkerHeld runs the wired ObjectStorageMarkerCheck, or
// returns ErrObjectStorageMarkerCheckUnknown.
func (f *EmbeddedBackendFactory) ObjectStorageMarkerHeld(cfg DatabaseConfig) (bool, error) {
	if f.objectStorageCheck == nil {
		return false, ErrObjectStorageMarkerCheckUnknown
	}
	return f.objectStorageCheck(cfg)
}

// objectStorageMarkerChecking is the marker-check side of a BackendFactory.
type objectStorageMarkerChecking interface {
	ObjectStorageMarkerHeld(cfg DatabaseConfig) (bool, error)
}

// objectStorageMarkerHeld checks cfg's owner marker through factory, or
// returns ErrObjectStorageMarkerCheckUnknown when factory has no checker.
func objectStorageMarkerHeld(factory BackendFactory, cfg DatabaseConfig) (bool, error) {
	c, ok := factory.(objectStorageMarkerChecking)
	if !ok {
		return false, ErrObjectStorageMarkerCheckUnknown
	}
	return c.ObjectStorageMarkerHeld(cfg)
}

// NewEmbeddedBackendFactory creates a new EmbeddedBackendFactory.
func NewEmbeddedBackendFactory(opts ...EmbeddedBackendFactoryOption) *EmbeddedBackendFactory {
	f := &EmbeddedBackendFactory{}
	for _, opt := range opts {
		opt(f)
	}
	return f
}

// newEmbeddedBackendFactoryWith creates an EmbeddedBackendFactory whose
// "objstore" databases are opened by o (nil: refused).
func newEmbeddedBackendFactoryWith(o ObjstoreOpener) *EmbeddedBackendFactory {
	return &EmbeddedBackendFactory{objstore: o}
}

// Create creates a StandaloneBackend for the given configuration.
func (f *EmbeddedBackendFactory) Create(cfg DatabaseConfig, dataDir string) (Backend, error) {
	store, err := openStorage(cfg, dataDir, f.objectStorage, f.objstore)
	if err != nil {
		return nil, err
	}
	backend := NewStandaloneBackend(store)
	if root := embeddedDataRoot(cfg, dataDir); root != "" {
		return &rootedStandaloneBackend{StandaloneBackend: backend, root: root}, nil
	}
	return backend, nil
}

// RecordRoot names the store root Create gives the database cfg describes
// (RecordRootResolver): its explicit DataDir on a persistent backend, as
// the record holds it, and none for a default directory or a store with no
// directory of its own. A record a drop fenced whose store no longer opens
// keeps it, so the retried drop removes what is left of the store.
func (f *EmbeddedBackendFactory) RecordRoot(cfg DatabaseConfig) (string, error) {
	return embeddedDataRoot(cfg, cfg.DataDir), nil
}

// rootedStandaloneBackend is a StandaloneBackend whose persistent store lives
// in an explicit data directory outside the Manager's own per-database
// directory: it reports that root (DataRootOwner), so Drop removes it with
// the ownership checks of removeStoreRoot and a recreate never opens it.
type rootedStandaloneBackend struct {
	*StandaloneBackend
	root string
}

// DataRoot reports the store root Drop removes.
func (b *rootedStandaloneBackend) DataRoot() string { return b.root }

// embeddedDataRoot is the store root an embedded backend owns outside the
// Manager's per-database directory: the explicit data directory of a store
// kept on disk (pebble, file) or of an object-storage database's local state
// (its instance marker, LSM and object cache), which Drop removes after the
// store's objects are destroyed. A memory store and the default directory,
// which Drop clears with the database's own directory, own none.
func embeddedDataRoot(cfg DatabaseConfig, dataDir string) string {
	if strings.TrimSpace(cfg.DataDir) == "" || cfg.DataDirDefault || strings.TrimSpace(dataDir) == "" {
		return ""
	}
	switch cfg.Backend {
	case BackendPebble, BackendFile, BackendObjstore:
		return filepath.Clean(dataDir)
	default:
		return ""
	}
}

// Close is a no-op for the embedded factory.
func (f *EmbeddedBackendFactory) Close() error {
	return nil
}

// RemoteBackend proxies Backend operations through an SDK transport to a
// remote qrdb server.
type RemoteBackend struct {
	transport RemoteTransport
}

// RemoteTransport defines the minimal interface that RemoteBackend requires
// to proxy operations to a remote qrdb server.
type RemoteTransport interface {
	Get(ctx context.Context, key []byte) ([]byte, error)
	Put(ctx context.Context, key, value []byte) error
	Delete(ctx context.Context, key []byte) error
	DeleteRange(ctx context.Context, start, end []byte) error
	List(ctx context.Context, prefix string) ([]string, error)
	Range(ctx context.Context, start, end []byte, limit int) ([]KeyValue, error)
	Batch(ctx context.Context, ops []BatchOp) error
	Close() error
}

// NewRemoteBackend creates a new RemoteBackend proxying through the given
// transport.
func NewRemoteBackend(transport RemoteTransport) *RemoteBackend {
	return &RemoteBackend{transport: transport}
}

// Get retrieves a value by key from the remote server.
func (b *RemoteBackend) Get(ctx context.Context, key []byte) ([]byte, error) {
	return b.transport.Get(ctx, key)
}

// Put stores a key-value pair on the remote server.
func (b *RemoteBackend) Put(ctx context.Context, key, value []byte) error {
	return b.transport.Put(ctx, key, value)
}

// Delete removes a key from the remote server.
func (b *RemoteBackend) Delete(ctx context.Context, key []byte) error {
	return b.transport.Delete(ctx, key)
}

func (b *RemoteBackend) DeleteRange(ctx context.Context, start, end []byte) error {
	return b.transport.DeleteRange(ctx, start, end)
}

// List returns all keys matching the prefix from the remote server.
func (b *RemoteBackend) List(ctx context.Context, prefix string) ([]string, error) {
	return b.transport.List(ctx, prefix)
}

// Range scans a key range on the remote server.
func (b *RemoteBackend) Range(ctx context.Context, start, end []byte, limit int) ([]KeyValue, error) {
	return b.transport.Range(ctx, start, end, limit)
}

// Batch executes a batch of operations on the remote server.
func (b *RemoteBackend) Batch(ctx context.Context, ops []BatchOp) error {
	return b.transport.Batch(ctx, ops)
}

// Close shuts down the remote transport connection.
func (b *RemoteBackend) Close() error {
	return b.transport.Close()
}

// openStorage creates a storage.Storage for the given backend type.
func openStorage(cfg DatabaseConfig, dataDir string, objectStorage ObjectStorageOpener, objstore ObjstoreOpener) (storage.Storage, error) {
	name, backend := cfg.Name, cfg.Backend
	switch backend {
	case BackendMemory:
		return memory.NewStorage(), nil
	case BackendFile:
		store, err := file.New(dataDir, file.WithSyncObserver(storageSyncs(syncwatch.BackendFile, name, dataDir)))
		if err != nil {
			return nil, &StorageCreateError{Name: name, Backend: string(backend), Err: err}
		}
		return store, nil
	case BackendPebble:
		cfg := pebble.DefaultConfig(dataDir)
		store, err := pebble.New(cfg, pebble.WithSyncObserver(storageSyncs(syncwatch.BackendPebble, name, dataDir)))
		if err != nil {
			return nil, &StorageCreateError{Name: name, Backend: string(backend), Err: err}
		}
		return store, nil
	case BackendObjstore:
		if cfg.Objstore == nil {
			// No Objstore block: the store lives in the node's configured
			// provider (ObjstoreOpener, row #1862), so this package imports
			// no go-objstore and no Pebble remote storage.
			if objstore == nil {
				return nil, &StorageCreateError{Name: name, Backend: string(backend), Err: &ObjstoreOpenerRequiredError{Name: name}}
			}
			store, err := objstore.Open(objstoreStoreFor(cfg, dataDir))
			if err != nil {
				return nil, &StorageCreateError{Name: name, Backend: string(backend), Err: err}
			}
			return store, nil
		}
		// The database's own Objstore block: the objstore engine keeps its
		// data in that provider, not under the database's data root. The
		// opener comes from the node composer, so a lean embedder without
		// one refuses the database.
		if objectStorage == nil {
			return nil, &ObjectStorageNotWiredError{Name: name}
		}
		store, err := objectStorage(cfg)
		if err != nil {
			return nil, &StorageCreateError{Name: name, Backend: string(backend), Err: err}
		}
		// The store's data lives with its provider, so only the store can
		// delete it: a drop reclaims it through storage.Reclaimer
		// (StandaloneBackend.Reclaim). A store without one is refused here,
		// before any write, rather than left for a drop that would reclaim
		// nothing.
		if _, ok := store.(storage.Reclaimer); !ok {
			refused := &ObjectStorageNotReclaimableError{Name: name, Store: fmt.Sprintf("%T", store)}
			return nil, errors.Join(refused, store.Close())
		}
		return store, nil
	case BackendRaft:
		// A dedicated-raft database's authoritative data plane is a per-database
		// Raft shard hosted on the shared system Host by the server-layer
		// RaftBackendFactory (IsolationRaft): the shard's state-machine data lives
		// under the tenant's DataRoot ({DataRoot}/databases/{db}/shard-<N>) and is
		// reached through the request resolver, not through this Backend. The
		// Manager still opens a Backend so the database's catalog record, open-map
		// membership, and shard-ID allocation are tracked uniformly with every
		// other backend; that bookkeeping role is served by a lightweight
		// in-memory placeholder. The placeholder is never used for the data plane.
		return memory.NewStorage(), nil
	default:
		return nil, &InvalidBackendError{Backend: string(backend)}
	}
}

// storageSyncs is the sync observer for database name's storage: its syncs
// record under backend, and a slow one warns naming the database and its
// data directory.
func storageSyncs(backend, name, dataDir string) *syncwatch.Observer {
	return syncwatch.ForStorage(backend, syncwatch.WithAttrs(slog.String("database", name), slog.String("dir", dataDir)))
}
