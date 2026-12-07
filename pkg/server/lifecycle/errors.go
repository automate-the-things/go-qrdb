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
	"strconv"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

// NilHostError is returned when Infra.Host is nil.
type NilHostError struct{}

// Error implements the error interface.
func (e *NilHostError) Error() string {
	return "lifecycle: infra.Host must not be nil"
}

// NilWatchHubError is returned when Infra.WatchHub is nil.
type NilWatchHubError struct{}

// Error implements the error interface.
func (e *NilWatchHubError) Error() string {
	return "lifecycle: infra.WatchHub must not be nil"
}

// NilSealBarrierError is returned when Infra.SealBarrier is required but
// nil. Used by BuildSealServicesOnly which cannot construct a barrier
// service without one.
type NilSealBarrierError struct{}

// Error implements the error interface.
func (e *NilSealBarrierError) Error() string {
	return "lifecycle: infra.SealBarrier must not be nil"
}

// NilCredentialCoreError is returned when Infra.CredentialCoreSvc is
// required but nil. Used by BuildSealServicesOnly because the ceremony
// service cannot be constructed without a credential service.
type NilCredentialCoreError struct{}

// Error implements the error interface.
func (e *NilCredentialCoreError) Error() string {
	return "lifecycle: infra.CredentialCoreSvc must not be nil"
}

// LockServiceError is returned when the distributed lock service fails
// to initialize.
type LockServiceError struct {
	Err error
}

// Error returns a human-readable description.
func (e *LockServiceError) Error() string {
	return "lifecycle: lock service initialization failed: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *LockServiceError) Unwrap() error {
	return e.Err
}

// EmptyVectorDataDirError is returned by BuildServices when infra.Backend
// is a persistent engine (anything other than database.BackendMemory) and
// infra.DataDir is empty.
//
// A persistent primary engine with no data directory is a configuration
// mistake, not a request for an ephemeral vector store: the Pebble-backed
// path (PebbleVectorStorage) needs a real directory to open, and silently
// substituting MemoryVectorStorage would make vector data vanish on every
// restart for a node whose OTHER data the operator very much intends to
// keep. The caller requests the in-memory path explicitly, by setting
// infra.Backend to database.BackendMemory (go-qrdb#578); nothing else does.
type EmptyVectorDataDirError struct {
	// Backend is the primary engine's declared backend type.
	Backend database.BackendType
}

// Error returns a human-readable description naming the backend.
func (e *EmptyVectorDataDirError) Error() string {
	return "lifecycle: vector storage requires a non-empty data directory for backend " +
		string(e.Backend) + "; set Infra.Backend to database.BackendMemory to opt into an in-memory vector store instead"
}

// BackupServiceError is returned when the backup service fails to
// initialize -- e.g. an injected WithKeyWrapProvider collided with a
// provider ID already registered (go-qrdb security review,
// backup-encrypt-default #B6).
type BackupServiceError struct {
	Err error
}

// Error returns a human-readable description.
func (e *BackupServiceError) Error() string {
	return "lifecycle: backup service initialization failed: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *BackupServiceError) Unwrap() error {
	return e.Err
}

// VectorStorageError is returned when the vector storage backend fails
// to initialize.
type VectorStorageError struct {
	Err error
}

// Error returns a human-readable description.
func (e *VectorStorageError) Error() string {
	return "lifecycle: vector storage initialization failed: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *VectorStorageError) Unwrap() error {
	return e.Err
}

// VectorServiceError is returned when the vector service fails to
// initialize.
type VectorServiceError struct {
	Err error
}

// Error returns a human-readable description.
func (e *VectorServiceError) Error() string {
	return "lifecycle: vector service initialization failed: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *VectorServiceError) Unwrap() error {
	return e.Err
}

// CeremonyServiceError is returned when the ceremony service fails to
// initialize.
type CeremonyServiceError struct {
	Err error
}

// Error returns a human-readable description.
func (e *CeremonyServiceError) Error() string {
	return "lifecycle: ceremony service initialization failed: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *CeremonyServiceError) Unwrap() error {
	return e.Err
}

// NilSealStoreError is returned when the node-local seal store a PIN
// backend is built over is nil.
type NilSealStoreError struct{}

// Error implements the error interface.
func (e *NilSealStoreError) Error() string {
	return "lifecycle: the node-local seal store must not be nil"
}

// TenantServiceError is returned when the tenant lifecycle service fails
// to initialize.
type TenantServiceError struct {
	Err error
}

// Error returns a human-readable description.
func (e *TenantServiceError) Error() string {
	return "lifecycle: tenant service initialization failed: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *TenantServiceError) Unwrap() error {
	return e.Err
}

// BarrierServiceError is returned when the barrier service of a node with
// the seal subsystem disabled fails to initialize.
type BarrierServiceError struct {
	Err error
}

// Error returns a human-readable description.
func (e *BarrierServiceError) Error() string {
	return "lifecycle: barrier service initialization failed: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *BarrierServiceError) Unwrap() error {
	return e.Err
}

// UserServiceError is returned when the user store fails to initialize.
type UserServiceError struct {
	Err error
}

// Error returns a human-readable description.
func (e *UserServiceError) Error() string {
	return "lifecycle: user service initialization failed: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *UserServiceError) Unwrap() error {
	return e.Err
}

// DatabaseBarrierManagerError is returned when the per-database barrier
// manager cannot be built over the system barrier.
type DatabaseBarrierManagerError struct {
	Err error
}

// Error returns a human-readable description.
func (e *DatabaseBarrierManagerError) Error() string {
	return "lifecycle: database barrier manager initialization failed: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *DatabaseBarrierManagerError) Unwrap() error {
	return e.Err
}

// DatabaseCatalogError is returned when the database catalog cannot be
// built, or the databases it records cannot be listed, at boot.
type DatabaseCatalogError struct {
	Err error
}

// Error returns a human-readable description.
func (e *DatabaseCatalogError) Error() string {
	return "lifecycle: database catalog initialization failed: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *DatabaseCatalogError) Unwrap() error {
	return e.Err
}

// RoleServiceError is returned when the role store fails to initialize.
type RoleServiceError struct {
	Err error
}

// GroupServiceError is returned when the IAM group store cannot be built.
type GroupServiceError struct {
	Err error
}

// Error returns a human-readable description.
func (e *GroupServiceError) Error() string {
	return "lifecycle: group service initialization failed: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *GroupServiceError) Unwrap() error {
	return e.Err
}

// Error returns a human-readable description.
func (e *RoleServiceError) Error() string {
	return "lifecycle: role service initialization failed: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *RoleServiceError) Unwrap() error {
	return e.Err
}

// UserAuthFactorServiceError is returned when the tenant-routed user
// auth-factor service fails to initialize, including when the go-qrdb#393
// migration of legacy untenanted records could not be completed. A REFUSED
// record does not produce this error — see
// service.NewMigratedRoutingUserAuthFactorService — only a run whose outcome
// is unknown does.
type UserAuthFactorServiceError struct {
	Err error
}

// Error returns a human-readable description.
func (e *UserAuthFactorServiceError) Error() string {
	return "lifecycle: user auth-factor service initialization failed: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *UserAuthFactorServiceError) Unwrap() error {
	return e.Err
}

// EmbeddingCacheError is returned when the embedding LRU cache fails to
// initialize.
type EmbeddingCacheError struct {
	Err error
}

// Error returns a human-readable description.
func (e *EmbeddingCacheError) Error() string {
	return "lifecycle: embedding cache initialization failed: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *EmbeddingCacheError) Unwrap() error {
	return e.Err
}

// EmbeddingProviderError is returned when an embedding provider fails to
// initialize or register.
type EmbeddingProviderError struct {
	// Name is the provider name from the configuration.
	Name string
	Err  error
}

// Error returns a human-readable description.
func (e *EmbeddingProviderError) Error() string {
	return "lifecycle: embedding provider " + e.Name + " initialization failed: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *EmbeddingProviderError) Unwrap() error {
	return e.Err
}

// RAGChunkDefaultsError is returned when the rag configuration's chunking
// defaults are a set the chunker refuses, such as an overlap not below the
// chunk size or an unknown strategy.
type RAGChunkDefaultsError struct {
	Err error
}

// Error returns a human-readable description.
func (e *RAGChunkDefaultsError) Error() string {
	return "lifecycle: rag chunking defaults invalid: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *RAGChunkDefaultsError) Unwrap() error {
	return e.Err
}

// LocalStorageError is returned when NewLocalStorage fails to open the
// node-local storage backend for a raft-free composition.
type LocalStorageError struct {
	// Backend is the storage backend that failed to open.
	Backend database.BackendType
	Err     error
}

// BindingTenantUnavailableError is returned by the lookup
// TenantServiceBindingLookup builds while the tenant service is not yet
// available. The binding factory fails closed on it: a tenant whose
// isolation cannot be read is never treated as prefix, so a barrier
// tenant's database can never land in a node-encrypted binding store.
type BindingTenantUnavailableError struct {
	TenantID string
}

// Error returns a human-readable description of the missing tenant service.
func (e *BindingTenantUnavailableError) Error() string {
	return "lifecycle: binding tenant " + strconv.Quote(e.TenantID) + ": tenant service not available"
}

// BindingBarrierUnavailableError is returned by the lookup
// TenantBarrierEncryptorLookup builds while the barrier registry is not yet
// available. The binding factory fails closed on it: a barrier tenant's
// database is never written through the node encryptor instead.
type BindingBarrierUnavailableError struct {
	TenantID string
}

// Error returns a human-readable description of the missing barrier registry.
func (e *BindingBarrierUnavailableError) Error() string {
	return "lifecycle: binding tenant " + strconv.Quote(e.TenantID) + ": barrier registry not available"
}

// BindingBarrierSealedError is returned by the lookup
// TenantBarrierEncryptorLookup builds when the tenant's own barrier is
// sealed: a barrier tenant's database cannot be opened until the tenant
// barrier is unsealed.
type BindingBarrierSealedError struct {
	TenantID string
}

// Error returns a human-readable description of the sealed tenant barrier.
func (e *BindingBarrierSealedError) Error() string {
	return "lifecycle: binding tenant " + strconv.Quote(e.TenantID) + ": tenant barrier sealed"
}

// BindingOpenError reports that a database's materialized local binding
// could not be opened: its tenant could not be looked up, or its store or
// engine failed to open under the binding root. It is never answered by
// falling back to the node's shared store.
type BindingOpenError struct {
	TenantID string
	Database string
	Backend  database.BackendType
	Err      error
}

func (e *BindingOpenError) Error() string {
	return "lifecycle: open binding " + e.TenantID + "/" + e.Database + " (" + string(e.Backend) + "): " + errText(e.Err)
}

func (e *BindingOpenError) Unwrap() error { return e.Err }

// errText renders a possibly-nil wrapped error.
// RemoteObjstoreBindingUnsupportedError reports that an objstore database
// would be materialized on a remote object-store provider. Its own store
// would share the node's provider settings, so every such database of every
// tenant would share one unprefixed keyspace and journal; the binding is
// refused instead.
type RemoteObjstoreBindingUnsupportedError struct {
	TenantID string
	Database string
	Provider string
}

func (e *RemoteObjstoreBindingUnsupportedError) Error() string {
	return "lifecycle: binding " + e.TenantID + "/" + e.Database + ": objstore provider " + e.Provider + " cannot hold a materialized database (only the local provider can)"
}

// IsolationPolicyUnavailableError reports that a materialized database's
// vector service was asked for the cluster isolation policy before the
// tenant service that keeps it exists; the create fails closed.
type IsolationPolicyUnavailableError struct{}

func (e *IsolationPolicyUnavailableError) Error() string {
	return "lifecycle: cluster isolation policy unavailable: the tenant service is not built yet"
}

func errText(err error) string {
	if err == nil {
		return "<nil>"
	}
	return err.Error()
}

// Error returns a human-readable description.
func (e *LocalStorageError) Error() string {
	return "lifecycle: local " + string(e.Backend) + " storage: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *LocalStorageError) Unwrap() error {
	return e.Err
}

// BackupDestinationError reports a backup.destination that could not be
// opened. The message names the provider and the cause, never a settings
// value.
type BackupDestinationError struct {
	// Provider is the go-objstore provider the destination names.
	Provider string
	Err      error
}

func (e *BackupDestinationError) Error() string {
	if e.Provider == "" {
		return "lifecycle: backup destination: " + e.Err.Error()
	}
	return "lifecycle: backup destination " + e.Provider + ": " + e.Err.Error()
}

func (e *BackupDestinationError) Unwrap() error {
	return e.Err
}

// UnsupportedLocalBackendError is returned when NewLocalStorage is asked
// for a backend type it does not recognize.
type UnsupportedLocalBackendError struct {
	// Backend is the unrecognized backend type.
	Backend database.BackendType
}

// Error returns a human-readable description.
func (e *UnsupportedLocalBackendError) Error() string {
	return "lifecycle: unsupported local storage backend " + strconv.Quote(string(e.Backend))
}

// StoreBackendMismatchError is returned by CheckNodeStoreBackend (and so by
// NewLocalStorage and a standalone node's boot) when the data directory
// already holds a node store of another backend than the configured one.
// Opening the configured backend would serve a fresh, empty store beside the
// existing data, so the node refuses before it creates or opens anything:
// no marker is written, nothing is migrated and nothing is deleted. The way
// out is to set storage.backend to the backend the directory holds (Found).
type StoreBackendMismatchError struct {
	// DataDir is the node's data directory.
	DataDir string
	// Found is the backend whose node store the directory holds.
	Found database.BackendType
	// Configured is the backend storage.backend selects.
	Configured database.BackendType
}

// Error returns a human-readable description naming storage.backend.
func (e *StoreBackendMismatchError) Error() string {
	return "lifecycle: data directory " + strconv.Quote(e.DataDir) + " holds a " + string(e.Found) +
		" node store, but storage.backend is " + strconv.Quote(string(e.Configured)) +
		"; set storage.backend to " + strconv.Quote(string(e.Found)) + " to serve it"
}

// LocalEngineError is returned when NewLocalEngine fails to construct the
// store engine for a raft-free composition.
type LocalEngineError struct {
	Err error
}

// Error returns a human-readable description.
func (e *LocalEngineError) Error() string {
	return "lifecycle: local engine: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *LocalEngineError) Unwrap() error {
	return e.Err
}

// ShardClaimerError reports that the cluster-wide shard ID claimer could not
// be built over the replicated system store. A node without it would issue
// shard IDs another node may already hold, so the build refuses.
type ShardClaimerError struct {
	Err error
}

func (e *ShardClaimerError) Error() string {
	return "lifecycle: build shard ID claimer: " + e.Err.Error()
}

func (e *ShardClaimerError) Unwrap() error { return e.Err }

// ClusterMigStoreError reports that the cluster-migration coordination store
// could not be built over the replicated system store. Its intent record is
// written only by compare-and-swap, so a store without one is refused.
type ClusterMigStoreError struct {
	Err error
}

func (e *ClusterMigStoreError) Error() string {
	return "lifecycle: build cluster migration store: " + e.Err.Error()
}

func (e *ClusterMigStoreError) Unwrap() error { return e.Err }

// DEKServiceError is returned when the tenant DEK keyring service cannot be
// constructed.
type DEKServiceError struct {
	Err error
}

func (e *DEKServiceError) Error() string {
	return "lifecycle: build tenant DEK service: " + e.Err.Error()
}

func (e *DEKServiceError) Unwrap() error { return e.Err }

// PolicyServiceError is returned when the tenant ABAC policy service cannot
// be constructed.
type PolicyServiceError struct {
	Err error
}

func (e *PolicyServiceError) Error() string {
	return "lifecycle: build abac policy service: " + e.Err.Error()
}

func (e *PolicyServiceError) Unwrap() error { return e.Err }

// CertStoreError is returned when the guarded KV store backing CertProv
// (Key B) and ClusterCAProv (Key A) cannot be built. In production this
// never happens -- n.Transaction is wired unconditionally before
// buildSealServices runs -- so this surfaces only a hand-rolled Node built
// without one.
type CertStoreError struct {
	Err error
}

func (e *CertStoreError) Error() string {
	return "lifecycle: build guarded cert store: " + e.Err.Error()
}

func (e *CertStoreError) Unwrap() error { return e.Err }

// CertProviderConflictError reports an Infra carrying both CertProvider and
// CertKeyProviderFactory. The factory supplies the built-in provider's
// per-tenant keys and an injected provider replaces the built-in provider, so
// one of the two would be silently ignored; BuildServices refuses instead.
type CertProviderConflictError struct{}

func (e *CertProviderConflictError) Error() string {
	return "lifecycle: CertProvider and CertKeyProviderFactory are mutually exclusive: the key factory configures only the built-in certificate provider"
}

// ObjstoreBarrierSealedError reports an objstore LSM store (object-storage-lsm)
// opened while the at-rest barrier is sealed. Its SSTables are sealed by the
// barrier, so the open fails closed before any store is opened or file
// created, rather than reading ciphertext it cannot decrypt.
type ObjstoreBarrierSealedError struct{}

// Error returns a human-readable description of the refusal.
func (e *ObjstoreBarrierSealedError) Error() string {
	return "lifecycle: the storage barrier is sealed; an objstore LSM store cannot open until it is unsealed (object-storage-lsm, fails closed)"
}

// RunModeMismatchError is returned when a data directory belongs to the
// other run mode: its marker records that mode.
type RunModeMismatchError struct {
	DataDir    string
	Recorded   string
	Configured string
}

func (e *RunModeMismatchError) Error() string {
	return "lifecycle: data directory " + e.DataDir + " was initialized in mode: " + e.Recorded +
		" but this node is configured for mode: " + e.Configured +
		"; the two modes keep separate stores and no migration exists: start with mode: " +
		e.Recorded + ", or use a fresh data directory"
}

// RunModeMarkerError is returned when the run-mode marker cannot be read or
// written, or records no known mode (Content).
type RunModeMarkerError struct {
	Path    string
	Content string
	Err     error
}

func (e *RunModeMarkerError) Error() string {
	if e.Err == nil {
		return "lifecycle: run-mode marker " + e.Path + " records unknown mode " + strconv.Quote(e.Content) +
			"; want standalone or raft"
	}
	return "lifecycle: run-mode marker " + e.Path + ": " + e.Err.Error()
}

func (e *RunModeMarkerError) Unwrap() error { return e.Err }

// RunModeInvalidError is returned when the configured run mode is neither
// standalone nor raft. The guard refuses it before it touches the data
// directory, so no marker records the unknown mode.
type RunModeInvalidError struct {
	Mode string
}

func (e *RunModeInvalidError) Error() string {
	return "lifecycle: unknown run mode " + strconv.Quote(e.Mode) + "; want standalone or raft"
}
