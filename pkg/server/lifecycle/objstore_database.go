// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package lifecycle

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/objstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/util/securefile"
)

// objstoreInstanceFile is the file in a database's data directory naming
// the instance of its objstore store: 16 random bytes in hex, generated at
// the first open. The store's objects live under the bucket prefix
// objstoreDatabasePrefix + instance.
const objstoreInstanceFile = "QRDB-OBJSTORE-INSTANCE"

// objstoreDatabasePrefix starts the bucket prefix of every database store.
// The node store's prefix, objstoreLSMPrefix, never starts with it.
const objstoreDatabasePrefix = "db-"

// objstoreInstanceBytes is the length of an instance id before hex encoding.
const objstoreInstanceBytes = 16

// errObjstoreDataDirRequired is the cause of the ObjstoreInstanceError for
// a store named without a data directory.
var errObjstoreDataDirRequired = errors.New("the database has no data directory")

// errObjstoreInstanceMalformed is the cause of the ObjstoreInstanceError
// for an instance marker that does not hold one hex instance id.
var errObjstoreInstanceMalformed = errors.New("the instance marker does not hold a 32-character lowercase hex instance id")

// errObjstoreInstanceMissing is the cause of the ObjstoreInstanceError for
// a store whose local Pebble state exists without its instance marker.
var errObjstoreInstanceMissing = errors.New("the instance marker is missing but the store's local state exists")

// ObjstoreInstanceError reports a database objstore store whose instance
// marker cannot be read or written, or does not name a valid instance. The
// open fails closed: the store's bucket prefix is unknown, so no object is
// read or written.
type ObjstoreInstanceError struct {
	// Path is the instance marker's path.
	Path string
	// Err is the cause.
	Err error
}

// Error returns a human-readable description of the refusal.
func (e *ObjstoreInstanceError) Error() string {
	return fmt.Sprintf("lifecycle: objstore database store instance marker %s: %v", e.Path, e.Err)
}

// Unwrap returns the cause.
func (e *ObjstoreInstanceError) Unwrap() error { return e.Err }

// DatabaseObjstoreOpener opens and reclaims the store of a database created
// with backend objstore (storage-engines, object-storage-provider). Each
// store is the Pebble engine over the node's configured go-objstore backend,
// as the node's own objstore store is, under a bucket prefix of its own:
// "db-<instance>", the instance read from <DataDir>/QRDB-OBJSTORE-INSTANCE.
// Its WAL and MANIFEST stay in <DataDir>/objstore-lsm and its object cache
// in <DataDir>/objstore-lsm-cache. Objects and local files are sealed under
// the owning tenant's key: a barrier-isolated tenant's under its tenant
// barrier, the system tenant's (and a prefix tenant's) under the node
// barrier. A sealed barrier, or a tenant barrier that cannot be resolved,
// fails the open closed; a tenant-key store never falls back to the node key.
//
// No tenant id, database name or key is part of any object name.
type DatabaseObjstoreOpener struct {
	nodeDataDir string
	storageCfg  qrdbconfig.StorageConfig
	enc         func() *atrest.Encryptor
	tenantEnc   ObjstoreTenantEncryptor
}

// ObjstoreTenantEncryptor resolves, at each open, the at-rest encryptor of a
// non-system tenant's objstore database. It returns a nil encryptor and nil
// error when the tenant's placement is the node encryptor
// (database.EncryptorNode), the tenant barrier's encryptor when it is
// database.EncryptorTenant, and an error when either cannot be resolved.
type ObjstoreTenantEncryptor func(s database.ObjstoreStore) (*atrest.Encryptor, error)

// DatabaseObjstoreOption configures a DatabaseObjstoreOpener.
type DatabaseObjstoreOption func(*DatabaseObjstoreOpener)

// WithObjstoreTenantEncryptor seals each non-system tenant's objstore
// database under the encryptor resolve returns. Without it the opener serves
// only the system tenant's stores: a non-system tenant's open is refused with
// ObjstoreTenantKeyError, never sealed under the node key.
func WithObjstoreTenantEncryptor(resolve ObjstoreTenantEncryptor) DatabaseObjstoreOption {
	return func(o *DatabaseObjstoreOpener) { o.tenantEnc = resolve }
}

// ObjstoreTenantKeyError reports an objstore database open refused because
// the owning tenant's key could not be resolved: the tenant, its isolation or
// its barrier is unknown. The open fails closed before any marker, directory
// or object is created.
type ObjstoreTenantKeyError struct {
	// TenantID owns the database.
	TenantID string
	// Name is the database.
	Name string
	// Err is the cause.
	Err error
}

// Error returns a human-readable description of the refusal.
func (e *ObjstoreTenantKeyError) Error() string {
	return fmt.Sprintf("lifecycle: objstore database %q of tenant %q: cannot resolve the tenant's at-rest key (fails closed): %v", e.Name, e.TenantID, e.Err)
}

// Unwrap returns the cause.
func (e *ObjstoreTenantKeyError) Unwrap() error { return e.Err }

// NewObjstoreTenantEncryptor builds the ObjstoreTenantEncryptor of a node
// whose data directory is nodeDataDir. isolation reads the tenant's isolation
// at open time; barrier returns the tenant's barrier. The scope comes from
// database.ResolveBinding, so a tenant bound to its barrier
// (Binding.TenantBarrierBound) gets atrest.New over that barrier, as every
// tenant data plane does (newDataPlaneCreateFunc), and a sealed barrier is
// refused with ObjstoreBarrierSealedError.
func NewObjstoreTenantEncryptor(
	nodeDataDir string,
	isolation func(ctx context.Context, tenantID string) (tenant.IsolationType, error),
	barrier func(tenantID string) (*seal.TenantBarrier, error),
) ObjstoreTenantEncryptor {
	return func(s database.ObjstoreStore) (*atrest.Encryptor, error) {
		iso, err := isolation(context.Background(), s.TenantID)
		if err != nil {
			return nil, err
		}
		b, err := database.ResolveBinding(
			&database.DatabaseConfig{Name: s.Name, Backend: database.BackendObjstore, DataDir: s.DataDir},
			database.BindingTenant{ID: s.TenantID, Isolation: iso},
			database.BindingNode{DataDir: nodeDataDir},
		)
		if err != nil {
			return nil, err
		}
		if !b.TenantBarrierBound() {
			return nil, nil
		}
		tb, err := barrier(s.TenantID)
		if err != nil {
			return nil, err
		}
		if tb == nil || tb.Barrier() == nil {
			return nil, errObjstoreTenantBarrierMissing
		}
		if tb.IsSealed() {
			return nil, &ObjstoreBarrierSealedError{}
		}
		return atrest.New(tb.Barrier()), nil
	}
}

// objstoreTenantIsolation reads tenantID's isolation from the node's tenant
// service for NewObjstoreTenantEncryptor. The service is set after the
// database Manager is built, so it is read at each open; before it is set,
// or for an unknown tenant, the open fails closed.
func (n *Node) objstoreTenantIsolation(ctx context.Context, tenantID string) (tenant.IsolationType, error) {
	if n.Tenant == nil {
		return "", errObjstoreTenantServiceMissing
	}
	info, err := n.Tenant.GetTenant(ctx, tenantID)
	if err != nil {
		return "", err
	}
	if info == nil {
		return "", tenant.ErrTenantNotFound
	}
	return info.EffectiveIsolationType(), nil
}

// errObjstoreTenantServiceMissing is the cause of an ObjstoreTenantKeyError
// for a tenant store opened before the node's tenant service exists.
var errObjstoreTenantServiceMissing = errors.New("the node's tenant service is not running")

// errObjstoreTenantBarrierMissing is the cause of an ObjstoreTenantKeyError
// when a barrier-bound tenant has no barrier on this node.
var errObjstoreTenantBarrierMissing = errors.New("the tenant has no barrier on this node")

// errObjstoreTenantResolverMissing is the cause of an ObjstoreTenantKeyError
// for a non-system tenant's store on an opener built without
// WithObjstoreTenantEncryptor.
var errObjstoreTenantResolverMissing = errors.New("the opener has no tenant key resolver")

// NewNodeObjstoreTenantEncryptor is NewObjstoreTenantEncryptor for a
// composition whose service node and barrier registry are built after its
// database Manager (qrdbd, the GUI server, the SDK node): node and barriers
// are read at each open, and while either returns nil a tenant whose store
// needs them is refused (fails closed), never sealed under the node key.
func NewNodeObjstoreTenantEncryptor(nodeDataDir string, node func() *Node, barriers func() *seal.BarrierRegistry) ObjstoreTenantEncryptor {
	isolation := func(ctx context.Context, tenantID string) (tenant.IsolationType, error) {
		n := node()
		if n == nil {
			return "", errObjstoreTenantServiceMissing
		}
		return n.objstoreTenantIsolation(ctx, tenantID)
	}
	barrier := func(tenantID string) (*seal.TenantBarrier, error) {
		reg := barriers()
		if reg == nil {
			return nil, errObjstoreTenantBarrierMissing
		}
		return reg.GetTenant(tenantID)
	}
	return NewObjstoreTenantEncryptor(nodeDataDir, isolation, barrier)
}

var _ database.ObjstoreOpener = (*DatabaseObjstoreOpener)(nil)

// NewDatabaseObjstoreOpener returns the opener of the node whose data
// directory is nodeDataDir (the local provider's bucket defaults under it,
// as for the node store) and whose storage section is storageCfg. enc
// resolves the node's at-rest encryptor at each open, not here: a database
// Manager is built before the node's store. A nil enc, or one returning nil,
// means the barrier is off. WithObjstoreTenantEncryptor seals tenant stores
// under their tenant's key.
func NewDatabaseObjstoreOpener(nodeDataDir string, storageCfg qrdbconfig.StorageConfig, enc func() *atrest.Encryptor, opts ...DatabaseObjstoreOption) *DatabaseObjstoreOpener {
	o := &DatabaseObjstoreOpener{nodeDataDir: nodeDataDir, storageCfg: storageCfg, enc: enc}
	for _, opt := range opts {
		opt(o)
	}
	return o
}

// Open opens the store of s, creating its instance on the first open.
func (o *DatabaseObjstoreOpener) Open(s database.ObjstoreStore) (storage.Storage, error) {
	// Fail closed before the instance marker or any directory is created.
	enc, err := o.storeEncryptor(s)
	if err != nil {
		return nil, err
	}
	if enc.Enabled() && enc.Barrier().IsSealed() {
		return nil, &ObjstoreBarrierSealedError{}
	}
	instance, err := ensureObjstoreInstance(s.DataDir)
	if err != nil {
		return nil, err
	}
	return openObjstoreLSM(objstoreLSMLayout{
		prefix:      objstoreDatabasePrefix + instance,
		localDir:    s.DataDir,
		providerDir: o.nodeDataDir,
	}, enc, o.storageCfg)
}

// Destroy deletes every bucket object of the store of s, then its local
// state (the Pebble directory and the object cache), then its instance
// marker, in that order so an interrupted Destroy is resumed by the next.
// The store must be closed. A store with no marker and no local state is
// already destroyed; one with local state but no marker has no known
// prefix, so only its local state is removed. A provider error is returned
// with the local state kept for the retry.
//
// The data directory is opened once, before anything is read in it, and
// every step after acts through that open directory alone: the marker the
// prefix is read from and the local state removed are the same directory's,
// even when another directory is renamed into DataDir's place while the
// provider deletes (invariant D4, docs/plans/923.md). s.Root, when set, is
// that directory, opened by a caller that proved it the database's own.
func (o *DatabaseObjstoreOpener) Destroy(ctx context.Context, s database.ObjstoreStore) error {
	if s.DataDir == "" {
		return &ObjstoreInstanceError{Err: errObjstoreDataDirRequired}
	}
	dir := s.Root
	if dir == nil {
		opened, err := os.OpenRoot(s.DataDir)
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return &ObjstoreInstanceError{Path: s.DataDir, Err: err}
		}
		defer func() { _ = opened.Close() }()
		dir = opened
	}
	marker := filepath.Join(s.DataDir, objstoreInstanceFile)
	raw, err := dir.ReadFile(objstoreInstanceFile)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return removeObjstoreLocalStateIn(dir)
	case err != nil:
		return &ObjstoreInstanceError{Path: marker, Err: err}
	}
	instance, err := parseObjstoreInstance(marker, raw)
	if err != nil {
		return err
	}
	store, err := openObjstoreStore(o.storageCfg, o.nodeDataDir)
	if err != nil {
		return err
	}
	if _, err := objstore.DeletePrefix(ctx, store, objstoreDatabasePrefix+instance); err != nil {
		return err
	}
	if hook := objstorePrefixDeletedHook; hook != nil {
		hook(s)
	}
	if err := removeObjstoreLocalStateIn(dir); err != nil {
		return err
	}
	if err := dir.Remove(objstoreInstanceFile); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// objstorePrefixDeletedHook, when set, runs in Destroy once the provider
// has deleted the store's prefix and before its local state goes. It is nil
// outside tests, which set it to swap the data directory there.
var objstorePrefixDeletedHook func(database.ObjstoreStore)

// encryptor resolves the node encryptor; nil means the barrier is off.
func (o *DatabaseObjstoreOpener) encryptor() *atrest.Encryptor {
	if o.enc == nil {
		return nil
	}
	return o.enc()
}

// storeEncryptor returns the encryptor s is sealed under: the node's for the
// system tenant, or when no tenant resolver is wired or it places the tenant
// on the node key; otherwise the tenant barrier's. A resolver error is never
// answered with the node key.
func (o *DatabaseObjstoreOpener) storeEncryptor(s database.ObjstoreStore) (*atrest.Encryptor, error) {
	if tenantid.IsSystem(s.TenantID) {
		return o.encryptor(), nil
	}
	if o.tenantEnc == nil {
		// Without a resolver the opener cannot tell a barrier-isolated
		// tenant from one placed on the node key: it fails closed and never
		// seals a tenant's objects under the node key on a guess.
		return nil, &ObjstoreTenantKeyError{TenantID: s.TenantID, Name: s.Name, Err: errObjstoreTenantResolverMissing}
	}
	enc, err := o.tenantEnc(s)
	if err != nil {
		var sealed *ObjstoreBarrierSealedError
		if errors.As(err, &sealed) {
			return nil, sealed
		}
		return nil, &ObjstoreTenantKeyError{TenantID: s.TenantID, Name: s.Name, Err: err}
	}
	if enc == nil {
		return o.encryptor(), nil
	}
	return enc, nil
}

// ensureObjstoreInstance returns the instance id recorded in dataDir,
// generating and recording a fresh one when there is no marker and no local
// store state. A store whose local directory was lost therefore opens empty
// under a new prefix; its old objects stay in the bucket (plan #1862 Q5 a).
func ensureObjstoreInstance(dataDir string) (string, error) {
	if dataDir == "" {
		return "", &ObjstoreInstanceError{Err: errObjstoreDataDirRequired}
	}
	marker := filepath.Join(dataDir, objstoreInstanceFile)
	instance, err := readObjstoreInstance(marker)
	if err == nil {
		return instance, nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return "", err
	}
	// Local Pebble state without a marker names objects under an unknown
	// prefix: a fresh prefix would not find them, so refuse.
	if _, statErr := os.Stat(filepath.Join(dataDir, objstoreLSMDir)); statErr == nil {
		return "", &ObjstoreInstanceError{Path: marker, Err: errObjstoreInstanceMissing}
	} else if !errors.Is(statErr, fs.ErrNotExist) {
		return "", &ObjstoreInstanceError{Path: marker, Err: statErr}
	}
	raw := make([]byte, objstoreInstanceBytes)
	if _, err := rand.Read(raw); err != nil {
		return "", &ObjstoreInstanceError{Path: marker, Err: err}
	}
	instance = hex.EncodeToString(raw)
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return "", &ObjstoreInstanceError{Path: marker, Err: err}
	}
	if err := securefile.WriteFileAtomic(marker, []byte(instance), 0o600); err != nil {
		return "", &ObjstoreInstanceError{Path: marker, Err: err}
	}
	return instance, nil
}

// readObjstoreInstance reads and validates the instance marker. A missing
// marker returns an error matching fs.ErrNotExist; any other failure an
// *ObjstoreInstanceError.
func readObjstoreInstance(marker string) (string, error) {
	raw, err := os.ReadFile(marker)
	if errors.Is(err, fs.ErrNotExist) {
		return "", err
	}
	if err != nil {
		return "", &ObjstoreInstanceError{Path: marker, Err: err}
	}
	return parseObjstoreInstance(marker, raw)
}

// parseObjstoreInstance validates raw, the content of the instance marker
// at marker.
func parseObjstoreInstance(marker string, raw []byte) (string, error) {
	instance := string(raw)
	if !validObjstoreInstance(instance) {
		return "", &ObjstoreInstanceError{Path: marker, Err: errObjstoreInstanceMalformed}
	}
	return instance, nil
}

// validObjstoreInstance reports whether s is a hex-encoded instance id.
func validObjstoreInstance(s string) bool {
	if len(s) != 2*objstoreInstanceBytes {
		return false
	}
	for _, c := range s {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// removeObjstoreLocalStateIn removes the store's local Pebble directory and
// its object cache in dataDir, the open data directory: never a directory
// put at its path since it was opened. Missing directories are success.
func removeObjstoreLocalStateIn(dataDir *os.Root) error {
	for _, dir := range []string{objstoreLSMDir, objstoreLSMCacheDir} {
		if err := dataDir.RemoveAll(dir); err != nil {
			return err
		}
	}
	return nil
}
