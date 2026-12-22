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

package service

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/mldsa"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/lock"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

// TenantTransferTenants is the part of the tenant service the tenant
// export/import store needs.
type TenantTransferTenants interface {
	GetTenant(ctx context.Context, tenantID string) (*tenant.TenantInfo, error)
	CreateTenant(ctx context.Context, id, name string, isolationType tenant.IsolationType, opts ...tenant.CreateTenantOption) (*tenant.TenantInfo, error)
}

// TenantTransferDatabases is the part of the database manager the tenant
// export/import store needs. *database.Manager implements it.
type TenantTransferDatabases interface {
	TenantDatabases(ctx context.Context, tenantID string) ([]string, error)
	GetOwned(name, tenantID string) (*database.Database, error)
	CreateForTenant(ctx context.Context, cfg database.DatabaseConfig) (*database.Database, error)
	DropForTenant(ctx context.Context, name string) error
}

// tenantUndoer is the tenant service's UndoCreateTenant: a rollback of a
// create that, where the tenant-undo feature is active, leaves the id
// free to import again. UndoAvailable answers whether it is active.
type tenantUndoer interface {
	UndoCreateTenant(ctx context.Context, tenantID string) error
	UndoAvailable() error
}

// TenantTransferStore is the TenantDatabaseSource and TenantImportTarget
// over a node's database manager and tenant service: a tenant database's
// snapshot is its configuration and every key-value pair its data-plane
// view holds (SetDatabaseViews), and a restore creates the database for
// the tenant and writes those pairs through the new database's view.
type TenantTransferStore struct {
	dbs        TenantTransferDatabases
	tenants    TenantTransferTenants
	onboarding func() TenantOnboardingServicer
	provision  func() TenantDatabaseProvisioner
	views      atomic.Pointer[tenantDatabaseViewsBox]
	// kek resolves a tenant's own key-encryption key from its DEK keyring
	// (dek.Keyring.CurrentKeyWrap). A store without it refuses every strict tenant's
	// export: the binding to the tenant's key cannot be established.
	kek func(ctx context.Context, tenantID string) (keywrap.Provider, string, error)
	// marked names, per tenant, the implicit databases an import running
	// on this node wrote an import incarnation record into
	// (markImportIncarnation), for releaseImportIncarnations.
	markedMu sync.Mutex
	marked   map[string][]string
}

// TenantDatabaseProvisioner creates and drops a tenant's databases the way
// the database API does: for a raft-isolated tenant that includes the
// database's dedicated shard and its placement entry, without which its
// data-plane view does not resolve. service.DatabaseServicer implements it.
type TenantDatabaseProvisioner interface {
	CreateForTenant(ctx context.Context, cfg database.DatabaseConfig) (*database.DatabaseInfo, error)
	DropForTenant(ctx context.Context, name string) error
}

// WithTenantDatabaseProvisioner names the database service an import
// creates its databases through, and a failed import drops them through.
// provision is read at each call: a node may wire its database service
// after the store is built. Without one, or when it returns nil, the
// store's TenantTransferDatabases creates and drops them.
func WithTenantDatabaseProvisioner(provision func() TenantDatabaseProvisioner) TenantTransferStoreOption {
	return func(s *TenantTransferStore) {
		s.provision = provision
	}
}

// tenantDatabasePlacement reads a database's replication factor from the
// replicated placement table. DatabaseService implements it; an export
// through a provisioner that does not keeps the local configuration's.
type tenantDatabasePlacement interface {
	PlacedReplicas(ctx context.Context, tenantID, name string) (replicas int, placed bool, err error)
}

// provisioner returns the configured TenantDatabaseProvisioner, or nil.
func (s *TenantTransferStore) provisioner() TenantDatabaseProvisioner {
	if s.provision == nil {
		return nil
	}
	return s.provision()
}

// SetTenantTransferViews installs views on the TenantTransferStore that
// SetTenantTransferStore installed on svc (TenantTransferStore.
// SetDatabaseViews). A svc with no such store, or a nil views, is left
// unchanged.
func SetTenantTransferViews(svc BackupServicer, views TenantDatabaseViews) {
	bs, ok := svc.(*BackupService)
	if !ok || bs == nil || views == nil {
		return
	}
	bs.transfer.mu.RLock()
	src, dst := bs.transfer.src, bs.transfer.dst
	bs.transfer.mu.RUnlock()
	for _, store := range []any{src, dst} {
		if ts, ok := store.(*TenantTransferStore); ok && ts != nil {
			ts.SetDatabaseViews(views)
		}
	}
}

// TenantDatabaseViews resolves the per-(tenant, database) key-value view
// the data plane serves a database through: the "<tenant>/<db>/" namespace
// of the shared or volume store, or a raft-isolated database's own shard.
// It is where every API write to the database lands, so it is what an
// export reads and an import writes; the database's own Backend() holds
// none of that data. The server's service.Registry implements it.
//
// MVCCService is preferred: an export reads the database at one pinned
// revision through it and carries each key's lease. A node whose state
// machine is not MVCC (--sm pebble) refuses it with
// *MVCCBackendRequiredError, and the store then reads and writes through
// KVService instead; such a node has no revisions and no leases to carry.
type TenantDatabaseViews interface {
	MVCCService(tenantID, db string) (MVCCKVServicer, error)
	KVService(tenantID, db string) (KVServicer, error)
	LeaseService(tenantID, db string) (LeaseServicer, error)
}

type tenantDatabaseViewsBox struct {
	views TenantDatabaseViews
}

// SetDatabaseViews installs the resolver SnapshotTenantDatabase reads and
// RestoreTenantDatabase writes through. A node installs its server's
// service registry once the server is built, after the store. A nil views
// leaves the store unchanged.
func (s *TenantTransferStore) SetDatabaseViews(views TenantDatabaseViews) {
	if views == nil {
		return
	}
	s.views.Store(&tenantDatabaseViewsBox{views: views})
}

// databaseView returns (tenantID, name)'s MVCC view, or (nil, kv) with
// its KV view when the serving state machine is not MVCC. It refuses
// (TenantTransferViewsNotInstalledError) when no resolver is installed.
func (s *TenantTransferStore) databaseView(ctx context.Context, tenantID, name string) (MVCCKVServicer, KVServicer, error) {
	mvcc, kv, _, err := s.databaseViewAt(ctx, tenantID, name)
	return mvcc, kv, err
}

// databaseViewAt is databaseView, with the revision the MVCC view answered
// its probe at (0 for a KV view): a snapshot pins it.
func (s *TenantTransferStore) databaseViewAt(ctx context.Context, tenantID, name string) (MVCCKVServicer, KVServicer, int64, error) {
	box := s.views.Load()
	if box == nil || box.views == nil {
		return nil, nil, 0, &TenantTransferViewsNotInstalledError{}
	}
	name = viewDatabase(name)
	view, err := box.views.MVCCService(tenantID, name)
	if err == nil && view != nil {
		// A node whose state machine is not MVCC still installs the MVCC
		// handle; it is the handle's first read that refuses.
		rev, err := view.CurrentRevision(tenant.WithTenantID(ctx, tenantID))
		if err == nil {
			return view, view, rev, nil
		}
		if !mvccNotServed(err) {
			return nil, nil, 0, err
		}
	}
	if err != nil && !mvccNotServed(err) {
		return nil, nil, 0, err
	}
	kv, err := box.views.KVService(tenantID, name)
	if err != nil {
		return nil, nil, 0, err
	}
	if kv == nil {
		return nil, nil, 0, &TenantTransferViewsNotInstalledError{}
	}
	return nil, kv, 0, nil
}

// mvccNotServed reports the answer of a database whose store keeps no MVCC
// history: *MVCCBackendRequiredError from a read through the MVCC handle a
// non-MVCC node installs, or *CapabilityUnsupportedError from a dedicated
// KV-only store asked for the handle.
func mvccNotServed(err error) bool {
	var notMVCC *MVCCBackendRequiredError
	var unsupported *CapabilityUnsupportedError
	return errors.As(err, &notMVCC) || errors.As(err, &unsupported)
}

// leaseView returns (tenantID, name)'s lease view.
func (s *TenantTransferStore) leaseView(tenantID, name string) (LeaseServicer, error) {
	box := s.views.Load()
	if box == nil || box.views == nil {
		return nil, &TenantTransferViewsNotInstalledError{}
	}
	leases, err := box.views.LeaseService(tenantID, viewDatabase(name))
	if err != nil {
		return nil, err
	}
	if leases == nil {
		return nil, &TenantTransferViewsNotInstalledError{}
	}
	return leases, nil
}

// TenantTransferViewsNotInstalledError refuses a tenant export or import
// on a store with no data-plane views installed (SetDatabaseViews): a
// database's own Backend() holds none of the data the API wrote to it, so
// reading or writing it there would move nothing.
type TenantTransferViewsNotInstalledError struct{}

func (e *TenantTransferViewsNotInstalledError) Error() string {
	return "service: tenant export and import need the node's data-plane views, and none are installed"
}

// TenantTransferStoreOption configures a TenantTransferStore.
type TenantTransferStoreOption func(*TenantTransferStore)

// WithTenantImportOnboarding names the tenant-create service an import
// creates its tenant through, so an imported tenant gets its first admin
// exactly as a created one does. onboarding is read at each import: a
// node wires its tenant-create service after the store is built.
func WithTenantImportOnboarding(onboarding func() TenantOnboardingServicer) TenantTransferStoreOption {
	return func(s *TenantTransferStore) {
		s.onboarding = onboarding
	}
}

// tenantKeyWrapKeyring is a DEK provider that resolves the key-encryption
// key its tenant's current version is wrapped under: the software
// dek.Keyring (dek.Keyring.CurrentKeyWrap).
type tenantKeyWrapKeyring interface {
	CurrentKeyWrap(ctx context.Context, tenantID string) (keywrap.Provider, string, error)
}

// WithTenantDEKKeyring binds the store to the node's tenant DEK keyring, so
// a strict tenant's export is sealed under the tenant's own key-encryption
// key (dek.Keyring.CurrentKeyWrap). The keyring is read on the node's behalf, not the
// caller's: the export's own authorization has already admitted the
// operator. A DEK service over a provider that resolves no current key
// (a composer's device) leaves the store unbound, and a strict tenant's
// export is refused (TenantExportStrictKeyError).
func WithTenantDEKKeyring(svc DEKServicer) TenantTransferStoreOption {
	return func(s *TenantTransferStore) {
		d, ok := svc.(*DEKService)
		if !ok || d == nil {
			return
		}
		keyring, ok := d.provider.(tenantKeyWrapKeyring)
		if !ok {
			return
		}
		s.kek = keyring.CurrentKeyWrap
	}
}

// NewTenantTransferStore returns the store over dbs and tenants.
func NewTenantTransferStore(dbs TenantTransferDatabases, tenants TenantTransferTenants, opts ...TenantTransferStoreOption) *TenantTransferStore {
	s := &TenantTransferStore{dbs: dbs, tenants: tenants}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

var (
	_ TenantDatabaseSource = (*TenantTransferStore)(nil)
	_ TenantImportTarget   = (*TenantTransferStore)(nil)
)

// DescribeTenant returns the tenant's name and isolation rung.
func (s *TenantTransferStore) DescribeTenant(ctx context.Context, tenantID string) (string, tenant.IsolationType, error) {
	info, err := s.tenants.GetTenant(ctx, tenantID)
	if err != nil {
		return "", "", err
	}
	return info.Name, info.IsolationType, nil
}

// TenantExportStrict reports whether tenantID's effective isolation
// policy is strict: the cluster floor or the tenant's own policy is
// strict, and the tenant is isolated (the policy governs barrier, volume
// and raft tenants only; a shared prefix tenant is never bound by it). A
// policy that cannot be read refuses the export rather than letting it
// through as operator-access.
func (s *TenantTransferStore) TenantExportStrict(ctx context.Context, tenantID string) (bool, error) {
	info, err := s.tenants.GetTenant(ctx, tenantID)
	if err != nil {
		return false, err
	}
	if !dedicatedIsolation(info.IsolationType) {
		return false, nil
	}
	reader, ok := s.tenants.(tenant.ClusterIsolationPolicyReader)
	if !ok {
		return false, &TenantIsolationPolicyUnreadableError{TenantID: tenantID}
	}
	floor, err := reader.ClusterIsolationPolicy(ctx)
	if err != nil {
		return false, &TenantIsolationPolicyUnreadableError{TenantID: tenantID, Err: err}
	}
	return tenant.EffectiveIsolationPolicy(floor, info.IsolationPolicy) == tenant.ClusterIsolationPolicyStrict, nil
}

// TenantIsolationPolicyUnreadableError refuses a tenant export whose
// tenant's effective isolation policy cannot be decided: the cluster
// floor did not read, or the tenant service cannot report it.
type TenantIsolationPolicyUnreadableError struct {
	TenantID string
	Err      error
}

func (e *TenantIsolationPolicyUnreadableError) Error() string {
	msg := "service: the isolation policy of tenant " + e.TenantID + " cannot be read, so its export is refused"
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

func (e *TenantIsolationPolicyUnreadableError) Unwrap() error { return e.Err }

var _ tenantExportPolicySource = (*TenantTransferStore)(nil)

// tenantExportKey resolves the tenant's own key-encryption key through
// the store's DEK keyring binding, refusing when the store has none.
func (s *TenantTransferStore) tenantExportKey(ctx context.Context, tenantID string) (keywrap.Provider, string, error) {
	if s.kek == nil {
		return nil, "", &TenantExportStrictKeyError{TenantID: tenantID}
	}
	return s.kek(ctx, tenantID)
}

var _ tenantExportKeySource = (*TenantTransferStore)(nil)

// ListTenantDatabases returns the names of every database tenantID owns.
func (s *TenantTransferStore) ListTenantDatabases(ctx context.Context, tenantID string) ([]string, error) {
	info, err := s.tenants.GetTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	names, err := s.dbs.TenantDatabases(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	owned := make(map[string]bool, len(names))
	for _, name := range names {
		owned[name] = true
	}
	implicit, err := s.implicitDatabases(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	for _, name := range implicit {
		// A raft-isolated tenant has no implicit database: every database
		// is its own placed shard, so the catalog lists them all, and no
		// shard is placed under the default's empty name or a shared SQL
		// name the tenant never created.
		if owned[name] || info.IsolationType == tenant.IsolationRaft {
			continue
		}
		populated, err := s.implicitPopulated(ctx, tenantID, name)
		if err != nil {
			return nil, err
		}
		if populated {
			names = append(names, name)
		}
	}
	return names, nil
}

// implicitDatabases names the databases the node serves every tenant
// without a catalog record: the tenant's default database, which a client
// that names no database writes, and each database the data-plane views
// share with every tenant (tenantSharedDatabaseViews: the configured
// default SQL database a MySQL or PostgreSQL client connects to).
func (s *TenantTransferStore) implicitDatabases(ctx context.Context, tenantID string) ([]string, error) {
	names := []string{tenant.DefaultDatabase}
	box := s.views.Load()
	if box == nil {
		return names, nil
	}
	shared, ok := box.views.(tenantSharedDatabaseViews)
	if !ok {
		return names, nil
	}
	sharedNames, err := shared.SharedDatabaseNames(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	for _, name := range sharedNames {
		if name != "" && !slices.Contains(names, name) {
			names = append(names, name)
		}
	}
	return names, nil
}

// implicitDatabase reports whether name is one of implicitDatabases.
func (s *TenantTransferStore) implicitDatabase(ctx context.Context, tenantID, name string) (bool, error) {
	names, err := s.implicitDatabases(ctx, tenantID)
	if err != nil {
		return false, err
	}
	return slices.Contains(names, name), nil
}

// unownedImplicit reports whether name is one of tenantID's implicit
// databases (implicitDatabases) that holds no catalog record of the
// tenant's, so there is no record to drop.
func (s *TenantTransferStore) unownedImplicit(ctx context.Context, tenantID, name string) (bool, error) {
	_, err := s.dbs.GetOwned(name, tenantID)
	var dropping *database.DroppingError
	if err == nil || errors.As(err, &dropping) {
		// A record (fenced for a drop or not) is the tenant's to drop.
		return false, nil
	}
	// Only a typed absence establishes that there is no record: a failed
	// lookup must never select the key clear and leave a record behind.
	var notFound *database.NotFoundError
	if !errors.As(err, &notFound) {
		return false, fmt.Errorf("service: look up database %q of tenant %s: %w", name, tenantID, err)
	}
	return s.implicitDatabase(ctx, tenantID, name)
}

// implicitPopulated reports whether tenantID's implicit database name holds
// a key, a lease or any engine content (engineContent), so an export never
// drops it whole (one holding engine content is then refused by
// SnapshotTenantDatabase), and the provisioning reconcile clears an
// import that had granted a lease before writing its first key.
func (s *TenantTransferStore) implicitPopulated(ctx context.Context, tenantID, name string) (bool, error) {
	_, kv, err := s.databaseView(ctx, tenantID, name)
	if err != nil {
		return false, err
	}
	keys, err := kv.ListAll(tenant.WithTenantID(ctx, tenantID), "")
	if err != nil {
		return false, err
	}
	if len(keys) > 0 {
		return true, nil
	}
	leased, err := s.databaseLeased(ctx, tenantID, name)
	if err != nil || leased {
		return leased, err
	}
	box := s.views.Load()
	if box == nil {
		return false, &TenantTransferViewsNotInstalledError{}
	}
	content, err := engineContent(ctx, box.views, tenantID, name)
	if err != nil {
		return false, err
	}
	return content != "", nil
}

// databaseLeased reports whether (tenantID, name)'s lease view lists a
// lease. A database whose store holds no leases (no MVCC state machine)
// has none.
func (s *TenantTransferStore) databaseLeased(ctx context.Context, tenantID, name string) (bool, error) {
	view, err := s.leaseView(tenantID, name)
	if err != nil {
		if mvccNotServed(err) {
			return false, nil
		}
		return false, fmt.Errorf("lease view of database %s: %w", name, err)
	}
	leases, err := view.Leases(tenant.WithTenantID(ctx, tenantID))
	if err != nil {
		if mvccNotServed(err) {
			return false, nil
		}
		return false, fmt.Errorf("list leases of database %s: %w", name, err)
	}
	for _, l := range leases {
		if l != nil {
			return true, nil
		}
	}
	return false, nil
}

// tenantSharedDatabaseViews names the databases the data-plane views serve
// every tenant without a catalog record, each in the tenant's own
// "<tenant>/<db>/" namespace. The server's service registry implements it
// when the node has a SQL surface.
type tenantSharedDatabaseViews interface {
	SharedDatabaseNames(ctx context.Context, tenantID string) ([]string, error)
}

// SnapshotTenantDatabase reads one of tenantID's databases whole.
func (s *TenantTransferStore) SnapshotTenantDatabase(ctx context.Context, tenantID, name string) ([]byte, error) {
	db, err := s.dbs.GetOwned(name, tenantID)
	var missing *database.NotFoundError
	implicit := false
	if err != nil && errors.As(err, &missing) {
		var lookupErr error
		if implicit, lookupErr = s.implicitDatabase(ctx, tenantID, name); lookupErr != nil {
			return nil, lookupErr
		}
	}
	if err != nil && !implicit {
		return nil, err
	}
	// A remote database's data lives on another server, reached through a
	// connection the bundle does not carry: the destination could not
	// create it.
	if !implicit && db.Config().Mode == database.ModeRemote {
		return nil, &TenantDatabaseRemoteError{TenantID: tenantID, Database: name}
	}
	// A database sealed under its own barrier keeps its content on a
	// dedicated store behind that barrier. The bundle records neither, so
	// an import would recreate it unprotected on the shared store: refuse
	// before reading a pair.
	if !implicit && databaseBarrierProtected(db) {
		return nil, &TenantDatabaseBarrierError{TenantID: tenantID, Database: name}
	}
	if err := s.refuseEngineContent(ctx, tenantID, name); err != nil {
		return nil, err
	}
	pairs, leases, err := s.snapshotPairs(ctx, tenantID, name)
	if err != nil {
		return nil, err
	}
	if err := refuseLiveLocks(tenantID, name, pairs); err != nil {
		return nil, err
	}
	if implicit {
		return encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{ImplicitDefault: true, Leases: leases}, pairs)
	}
	cfg := db.Config()
	// This node's copy of the configuration keeps the factor it opened a
	// distributed raft database with; a scale committed on another node
	// changed only the placement table's, which is the one exported.
	if placed, ok := s.provisioner().(tenantDatabasePlacement); ok {
		rf, found, err := placed.PlacedReplicas(ctx, tenantID, name)
		if err != nil {
			return nil, err
		}
		if found {
			cfg.Replicas = rf
		}
	}
	return encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{
		Backend:      cfg.Backend,
		Protocol:     cfg.Protocol,
		Mode:         cfg.Mode,
		StorageCodec: cfg.StorageCodec,
		DedicatedWAL: cfg.DedicatedWAL,
		Replicas:     cfg.Replicas,
		SQL:          cfg.SQL,
		Leases:       leases,
	}, pairs)
}

// viewDatabase is the name the data-plane views resolve a database by:
// the tenant's default database, which has no catalog record, is the
// empty name.
func viewDatabase(name string) string {
	if name == tenant.DefaultDatabase {
		return ""
	}
	return name
}

// tenantDatabaseEngineViews resolves the engines that keep a database's
// content outside its key-value namespace. The server's service.Registry
// implements it.
type tenantDatabaseEngineViews interface {
	IndexService(tenantID, db string) (IndexServicer, error)
	TimeSeriesService(tenantID, db string) (TimeSeriesServicer, error)
	VectorService(tenantID, db string) (VectorServicer, error)
}

// tenantDatabaseLogViews resolves the verifiable-log service that holds a
// database's logs. The server's service registry implements it when the
// node serves verifiable logs.
type tenantDatabaseLogViews interface {
	LogService(tenantID, db string) (LogService, error)
}

// tenantLogInventory lists a tenant's logs on the node's behalf, without
// confining the caller to its own tenant as ListLogs does: an export run by
// the system-tenant backup operator reads the exported tenant's logs. The
// node's log service implements it.
type tenantLogInventory interface {
	tenantLogs(ctx context.Context, tenantID, database string) ([]vlog.LogID, error)
}

// probeTenantLogs lists tenantID's logs in database through the node's
// inventory when logs offers one, else through ListLogs. A dedicated
// (volume or raft) tenant holds no log: the log route refuses it with
// *DedicatedTenantAuditNotSupportedError, so no log of it was ever
// created, and that refusal answers none -- the rule a database drop
// follows (logService.databaseLogs).
func probeTenantLogs(ctx context.Context, logs LogService, tenantID, database string) ([]vlog.LogID, error) {
	ids, err := listTenantLogs(ctx, logs, tenantID, database)
	if _, dedicated := errors.AsType[*DedicatedTenantAuditNotSupportedError](err); dedicated {
		return nil, nil
	}
	return ids, err
}

// listTenantLogs lists tenantID's logs in database through the node's
// inventory when logs offers one, else through ListLogs.
func listTenantLogs(ctx context.Context, logs LogService, tenantID, database string) ([]vlog.LogID, error) {
	if inv, ok := logs.(tenantLogInventory); ok {
		return inv.tenantLogs(ctx, tenantID, database)
	}
	resp, err := logs.ListLogs(ctx, &ListLogsRequest{TenantID: tenantID, Database: database})
	if err != nil || resp == nil {
		return nil, err
	}
	return resp.Logs, nil
}

// refuseEngineContent refuses the export of a database that holds
// content outside the "<tenant>/<db>/" namespace a snapshot reads
// (engineContent): a bundle of it would silently lose that content.
func (s *TenantTransferStore) refuseEngineContent(ctx context.Context, tenantID, name string) error {
	box := s.views.Load()
	if box == nil {
		return &TenantTransferViewsNotInstalledError{}
	}
	content, err := engineContent(ctx, box.views, tenantID, name)
	if err != nil {
		return err
	}
	if content != "" {
		return &TenantDatabaseEngineContentError{TenantID: tenantID, Database: name, Content: content}
	}
	return nil
}

// engineContent names the first kind of content tenantID's database name
// holds outside its key-value namespace: secondary-index definitions,
// time-series points, vectors or verifiable logs (the tenant's audit log,
// which the node writes of the tenant and not the tenant itself, aside).
// It answers "" when the database holds none. An engine the node does not
// serve holds nothing.
func engineContent(ctx context.Context, views TenantDatabaseViews, tenantID, name string) (string, error) {
	tctx := tenant.WithTenantID(ctx, tenantID)
	if engines, ok := views.(tenantDatabaseEngineViews); ok {
		idx, err := engines.IndexService(tenantID, viewDatabase(name))
		switch {
		case err != nil && !engineNotServed(err):
			return "", err
		case err == nil && idx != nil:
			names, err := idx.ListIndexes(tctx)
			if err != nil && !engineNotServed(err) {
				return "", err
			}
			if len(names) > 0 {
				return "secondary indexes", nil
			}
		}
		ts, err := engines.TimeSeriesService(tenantID, viewDatabase(name))
		switch {
		case err != nil && !engineNotServed(err):
			return "", err
		case err == nil && ts != nil:
			metrics, err := ts.ListMetricsWithConsistency(tctx, "", 1, consistency.ReadOptions{})
			if err != nil && !engineNotServed(err) {
				return "", err
			}
			if len(metrics) > 0 {
				return "time-series points", nil
			}
		}
		vec, err := engines.VectorService(tenantID, viewDatabase(name))
		switch {
		case err != nil && !engineNotServed(err):
			return "", err
		case err == nil && vec != nil:
			resp, err := vec.ListNamespaces(tctx, &ListNamespacesRequest{Limit: 1})
			if err != nil && !engineNotServed(err) {
				return "", err
			}
			if err == nil && resp != nil && (len(resp.Namespaces) > 0 || resp.TotalCount > 0) {
				return "vectors", nil
			}
		}
	}
	if logViews, ok := views.(tenantDatabaseLogViews); ok {
		logs, err := logViews.LogService(tenantID, viewDatabase(name))
		switch {
		case err != nil && !engineNotServed(err):
			return "", err
		case err == nil && logs != nil:
			ids, err := probeTenantLogs(tctx, logs, tenantID, name)
			if err != nil && !engineNotServed(err) {
				return "", err
			}
			if err == nil {
				for _, id := range ids {
					if id.Database != vlog.AuditDatabase || id.Log != vlog.AuditLog {
						return "verifiable logs", nil
					}
				}
			}
		}
	}
	return "", nil
}

// engineNotServed reports an error that says the node serves no such
// engine for the database.
func engineNotServed(err error) bool {
	var unsupported *CapabilityUnsupportedError
	var unconfigured *SubsystemNotConfiguredError
	var notMVCC *MVCCBackendRequiredError
	var notCompiled *timeseries.NotCompiledError
	return errors.As(err, &unsupported) || errors.As(err, &unconfigured) || errors.As(err, &notMVCC) || errors.As(err, &notCompiled)
}

// TenantDatabaseEngineContentError refuses the export of a tenant database
// holding content a bundle does not carry (secondary indexes, time-series
// points), before any bundle is made.
type TenantDatabaseEngineContentError struct {
	TenantID string
	Database string
	Content  string
}

// TenantDatabaseRemoteError refuses to export a database in remote mode:
// its data is on another server, and the bundle carries no connection a
// destination could create it with.
type TenantDatabaseRemoteError struct {
	TenantID string
	Database string
}

func (e *TenantDatabaseRemoteError) Error() string {
	return "service: tenant " + e.TenantID + " database " + e.Database +
		" is in remote mode; a tenant bundle carries no connection to restore it with"
}

// databaseBarrierProtected reports whether db is sealed under its own
// encryption barrier, by its live state or by its configuration: either
// alone means its content must not leave that barrier.
func databaseBarrierProtected(db *database.Database) bool {
	if db.BarrierEnabled() {
		return true
	}
	b := db.Config().Barrier
	return b != nil && b.Enabled
}

// TenantDatabaseBarrierError refuses to export a database sealed under its
// own encryption barrier: a tenant bundle carries neither the barrier nor
// the dedicated store it guards, so the destination would hold the
// database's content without that protection.
type TenantDatabaseBarrierError struct {
	TenantID string
	Database string
}

func (e *TenantDatabaseBarrierError) Error() string {
	return "service: tenant " + e.TenantID + " database " + e.Database +
		" is sealed under its own barrier; a tenant bundle cannot carry that protection to restore it with"
}

// TenantDatabaseLiveLockError refuses to export a database that holds a
// lock: a lock's fencing token is its record's create revision and its
// record names the lease it renews, and neither survives a restore, which
// writes the record at a new revision under a newly granted lease. Its
// holder could then neither extend nor release it, so the export waits
// for the lock to be released.
type TenantDatabaseLiveLockError struct {
	TenantID string
	Database string
	Lock     string
}

func (e *TenantDatabaseLiveLockError) Error() string {
	return "service: tenant " + e.TenantID + " database " + e.Database + " holds lock " + e.Lock +
		"; its fencing token and lease cannot be restored, so release it before the export"
}

// refuseLiveLocks returns *TenantDatabaseLiveLockError for the first lock
// record among pairs.
func refuseLiveLocks(tenantID, name string, pairs []tenantDatabasePair) error {
	prefix := []byte(lock.RecordKey(""))
	for _, pair := range pairs {
		if bytes.HasPrefix(pair.Key, prefix) {
			return &TenantDatabaseLiveLockError{TenantID: tenantID, Database: name, Lock: string(pair.Key[len(prefix):])}
		}
	}
	return nil
}

// TenantDatabaseDefaultUnsupportedError refuses to import a tenant's
// default database onto the raft rung: every database there is its own
// shard, and none is placed under the default's empty name, so a client
// there could never read the keys. Import onto prefix, barrier or volume,
// or move the keys into a named database before the export.
type TenantDatabaseDefaultUnsupportedError struct {
	TenantID  string
	Isolation tenant.IsolationType
}

func (e *TenantDatabaseDefaultUnsupportedError) Error() string {
	return "service: tenant " + e.TenantID + " carries keys in its default database, which a tenant on " +
		string(e.Isolation) + " isolation does not have; import onto another rung or move the keys into a named database"
}

// TenantDatabaseDedicatedWALError refuses to import a database whose Raft
// log was kept in a dedicated WAL under the tenant's key onto a
// destination that cannot keep one: a tenant off the raft rung, or a host
// that creates the database without it.
type TenantDatabaseDedicatedWALError struct {
	TenantID  string
	Database  string
	Isolation tenant.IsolationType
}

func (e *TenantDatabaseDedicatedWALError) Error() string {
	return "service: tenant " + e.TenantID + " database " + e.Database +
		" keeps its Raft log in a dedicated WAL, which the destination (" + string(e.Isolation) + " isolation) cannot keep"
}

func (e *TenantDatabaseEngineContentError) Error() string {
	return "service: tenant " + e.TenantID + " database " + e.Database + " holds " + e.Content + ", which a tenant bundle does not carry; drop them or move them out before the export"
}

// CreateImportedTenant creates the tenant on the given rung through the
// tenant-create service (WithTenantImportOnboarding), with the first admin
// firstAdmin names: the same request, checks and tenant.WithFirstAdmin
// binder a tenant create runs, so an admin that cannot be bound leaves no
// tenant behind. The tenant's id, name and rung are the import's; nothing
// about the admin comes from the bundle. An import that names no admin is
// refused as a create that names none is.
func (s *TenantTransferStore) CreateImportedTenant(ctx context.Context, tenantID, name string, isolation tenant.IsolationType, firstAdmin *OnboardTenantRequest, restore, discard func(ctx context.Context) error) (*OnboardTenantResult, error) {
	if firstAdmin == nil || firstAdmin.AdminUsername == "" {
		return nil, &TenantOnboardingFieldError{Field: "admin_username"}
	}
	// A self-managed barrier is created sealed and uninitialised: nothing
	// can be restored into it before its admin initialises it, which only
	// a staged import could wait for.
	if dedicatedIsolation(isolation) && !firstAdmin.BarrierAutoUnseal {
		return nil, &TenantImportSelfManagedBarrierError{TenantID: tenantID, Isolation: isolation}
	}
	// A failed import is rolled back by undoing the create, which leaves
	// the tenant ID free for the retry. Deleting the tenant instead would
	// write a retirement tombstone, so without an undo nothing is created.
	undoer, ok := s.tenants.(tenantUndoer)
	if !ok {
		return nil, &TenantImportUndoUnavailableError{TenantID: tenantID}
	}
	if err := undoer.UndoAvailable(); err != nil {
		return nil, &TenantImportUndoUnavailableError{TenantID: tenantID, Err: err}
	}
	var onboarding TenantOnboardingServicer
	if s.onboarding != nil {
		onboarding = s.onboarding()
	}
	if onboarding == nil {
		return nil, &TenantOnboardingNotConfiguredError{}
	}
	// One deadline bounds the create, the restore and the activation: the
	// onboarding's own budget is sized for a create, and a restore that
	// spent it would leave the activation no time.
	ictx, cancel := context.WithTimeout(ctx, TenantImportTimeout)
	defer cancel()
	req := *firstAdmin
	req.ID, req.Name, req.IsolationType = tenantID, name, isolation
	req.timeout = TenantImportTimeout
	req.importing = true
	ran, restored, discarded := false, false, false
	var created0 tenant.TenantInfo
	req.beforeActivate = func(_ context.Context, info *tenant.TenantInfo) error {
		ran = true
		if info != nil {
			created0 = *info
		}
		if restore == nil {
			return nil
		}
		// The restore runs on the import's context (the caller's identity),
		// under the deadline the activation runs under too.
		if err := restore(ictx); err != nil {
			return err
		}
		restored = true
		return nil
	}
	// A failed activation drops the restored databases before the create
	// is undone (tenant.ActivationFailureHandler), while the failed create
	// still holds the id: once the undo frees it another create may take
	// it, and nothing may then be dropped or undone under it.
	req.onActivateFailed = func(hctx context.Context, _ *tenant.TenantInfo) error {
		if !restored || discard == nil {
			return nil
		}
		discarded = true
		dctx, dcancel := context.WithTimeout(context.WithoutCancel(hctx), TenantImportUndoTimeout)
		defer dcancel()
		return discard(dctx)
	}
	created, err := onboarding.OnboardTenant(ictx, &req)
	if err != nil {
		if restored && discard != nil && !discarded {
			return nil, s.discardUnactivated(ctx, undoer, &created0, err, discard)
		}
		return nil, err
	}
	if !ran {
		// The onboarding activated the tenant without running the
		// restore: undo it rather than publish a tenant without its data.
		refused := &TenantImportRestoreSkippedError{TenantID: tenantID}
		if undoErr := undoer.UndoCreateTenant(context.WithoutCancel(ctx), tenantID); undoErr != nil {
			return nil, errors.Join(refused, &TenantImportRollbackError{TenantID: tenantID, Err: undoErr})
		}
		return nil, refused
	}
	s.releaseImportIncarnations(ctx, tenantID)
	return created, nil
}

// releaseImportIncarnations removes the import incarnation records an
// activated import left in tenantID's implicit databases
// (tenantImportIncarnationKey; the ones this node's import marked): the
// tenant is active, so no provisioning
// cleanup will act under them, and they are not the tenant's data. Each is
// removed only while it holds the value read, and a removal that fails
// leaves an internal record no cleanup of an active tenant consults.
func (s *TenantTransferStore) releaseImportIncarnations(ctx context.Context, tenantID string) {
	s.markedMu.Lock()
	names := s.marked[tenantID]
	delete(s.marked, tenantID)
	s.markedMu.Unlock()
	tctx := tenant.WithTenantID(context.WithoutCancel(ctx), tenantID)
	for _, name := range names {
		gctx, token, present, err := s.importIncarnationScope(tctx, tenantID, name)
		if err != nil || !present {
			continue
		}
		if _, kv, err := s.databaseView(gctx, tenantID, name); err == nil {
			_, _ = kv.CompareAndDelete(gctx, tenantImportIncarnationKey, token)
		}
	}
}

// discardUnactivated cleans up after an import whose restore completed but
// whose create failed (cause) on a tenant-create service that ran no
// activation-failure hook. The create's own undo may have run: refused
// while the restored databases remained, or, with none left to refuse it,
// committed, after which the id is free for another create. So the drop
// and the second undo run only while the id still names the import's own
// create, still provisioning, created at the time the restore saw; any
// other tenant under the id is left alone. Both run on a context detached
// from the request's, whose expiry is a usual cause.
func (s *TenantTransferStore) discardUnactivated(ctx context.Context, undoer tenantUndoer, created *tenant.TenantInfo, cause error, discard func(ctx context.Context) error) error {
	tenantID := created.ID
	dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), TenantImportUndoTimeout)
	defer cancel()
	current, err := s.tenants.GetTenant(dctx, tenantID)
	switch {
	case errors.Is(err, tenant.ErrTenantNotFound):
		// The create's undo committed: nothing of this import holds the id.
		return cause
	case err != nil:
		return errors.Join(cause, &TenantImportRollbackError{TenantID: tenantID, Err: err})
	case current.Status != tenant.StatusProvisioning || !current.CreatedAt.Equal(created.CreatedAt):
		return errors.Join(cause, &TenantImportRollbackError{TenantID: tenantID, Err: &TenantImportReplacedError{TenantID: tenantID}})
	}
	if err := discard(dctx); err != nil {
		return errors.Join(cause, &TenantImportRollbackError{TenantID: tenantID, Err: err})
	}
	if err := undoer.UndoCreateTenant(dctx, tenantID); err != nil && !errors.Is(err, tenant.ErrTenantNotFound) {
		return errors.Join(cause, &TenantImportRollbackError{TenantID: tenantID, Err: err})
	}
	return cause
}

// TenantImportReplacedError reports that a failed import's cleanup found
// the tenant ID held by a create other than the import's own, which the
// cleanup therefore left alone.
type TenantImportReplacedError struct {
	TenantID string
}

func (e *TenantImportReplacedError) Error() string {
	return fmt.Sprintf("tenant %q is no longer the failed import's create; its cleanup left it alone", e.TenantID)
}

// RestoreTenantDatabase creates the database for tenantID and writes the
// snapshot's pairs into it. A restore that fails undoes what it wrote: a
// database it created is dropped, and the keys it wrote into the implicit
// default database are deleted.
func (s *TenantTransferStore) RestoreTenantDatabase(ctx context.Context, tenantID, name string, data []byte) error {
	cfg, pairs, err := decodeTenantDatabaseSnapshot(data)
	if err != nil {
		return err
	}
	// A snapshot signed before the export refused lock records still
	// decodes: refuse its lock records here too, before anything is
	// written, since a restored record keeps the source lease id.
	if err := refuseLiveLocks(tenantID, name, pairs); err != nil {
		return err
	}
	if s.views.Load() == nil {
		return &TenantTransferViewsNotInstalledError{}
	}
	tctx := tenant.WithTenantID(ctx, tenantID)
	if cfg.ImplicitDefault {
		implicit, err := s.implicitDatabase(ctx, tenantID, name)
		if err != nil {
			return err
		}
		if !implicit {
			return &TenantDatabaseSnapshotError{Reason: "database " + name + " has no catalog record on the source, and this node serves it to no tenant without one"}
		}
		info, err := s.tenants.GetTenant(ctx, tenantID)
		if err != nil {
			return err
		}
		if name == tenant.DefaultDatabase && info.IsolationType == tenant.IsolationRaft {
			return &TenantDatabaseDefaultUnsupportedError{TenantID: tenantID, Isolation: info.IsolationType}
		}
		// The import's incarnation record goes in before any of its keys,
		// so every key it writes is covered by the record the cleanup's
		// deletes are guarded on (importIncarnationScope).
		if err := s.markImportIncarnation(tctx, tenantID, name); err != nil {
			return err
		}
		written, err := s.restorePairs(tctx, tenantID, name, cfg, withoutImportIncarnation(pairs))
		if err != nil {
			if undoErr := s.deletePairs(context.WithoutCancel(tctx), tenantID, name, written); undoErr != nil {
				return errors.Join(err, &TenantImportRollbackError{TenantID: tenantID, Err: undoErr})
			}
		}
		return err
	}
	dbCfg := database.DatabaseConfig{
		Name:         name,
		Backend:      cfg.Backend,
		Protocol:     cfg.Protocol,
		Mode:         cfg.Mode,
		StorageCodec: cfg.StorageCodec,
		DedicatedWAL: cfg.DedicatedWAL,
		Replicas:     cfg.Replicas,
		SQL:          cfg.SQL,
	}
	if cfg.DedicatedWAL {
		info, err := s.tenants.GetTenant(ctx, tenantID)
		if err != nil {
			return err
		}
		if info.IsolationType != tenant.IsolationRaft {
			return &TenantDatabaseDedicatedWALError{TenantID: tenantID, Database: name, Isolation: info.IsolationType}
		}
	}
	honoured := false
	if p := s.provisioner(); p != nil {
		var info *database.DatabaseInfo
		if info, err = p.CreateForTenant(tctx, dbCfg); err == nil && info != nil {
			honoured = info.DedicatedWAL
		}
	} else {
		var db *database.Database
		if db, err = s.dbs.CreateForTenant(tctx, dbCfg); err == nil && db != nil {
			honoured = db.Config().DedicatedWAL
		}
	}
	if err != nil {
		return err
	}
	if cfg.DedicatedWAL && !honoured {
		refused := &TenantDatabaseDedicatedWALError{TenantID: tenantID, Database: name, Isolation: tenant.IsolationRaft}
		if dropErr := s.dropDatabase(tctx, name); dropErr != nil {
			return errors.Join(refused, dropErr)
		}
		return refused
	}
	if _, err := s.restorePairs(tctx, tenantID, name, cfg, pairs); err != nil {
		// A restore whose leases could not all be revoked keeps its
		// database unfenced, the leases listable: a drop fences it, and a
		// fenced database's drop is resumed without a revoke
		// (DropProvisioningDatabase), which would leave those leases live.
		// The provisioning reconcile revokes them and then drops it.
		var unrevoked *TenantImportRollbackError
		if errors.As(err, &unrevoked) {
			return err
		}
		if dropErr := s.dropDatabase(context.WithoutCancel(tctx), name); dropErr != nil {
			return errors.Join(err, &TenantImportRollbackError{TenantID: tenantID, Err: dropErr})
		}
		return err
	}
	return nil
}

// restorePairs writes a snapshot's pairs, with their leases, through
// (tenantID, name)'s data-plane view.
func (s *TenantTransferStore) restorePairs(tctx context.Context, tenantID, name string, cfg tenantDatabaseSnapshotConfig, pairs []tenantDatabasePair) ([]string, error) {
	if len(pairs) == 0 {
		return nil, nil
	}
	mvcc, kv, err := s.databaseView(tctx, tenantID, name)
	if err != nil {
		return nil, err
	}
	granted, err := s.grantSnapshotLeases(tctx, tenantID, name, mvcc, cfg.Leases)
	if err != nil {
		return nil, err
	}
	written := make([]string, 0, len(pairs))
	for _, pair := range pairs {
		// A write that errored may still have landed; count it written.
		written = append(written, string(pair.Key))
		if pair.Lease == 0 {
			err = kv.Put(tctx, string(pair.Key), pair.Value)
		} else {
			_, err = mvcc.PutWithLease(tctx, string(pair.Key), pair.Value, granted[pair.Lease])
		}
		if err != nil {
			if len(granted) > 0 {
				view, viewErr := s.leaseView(tenantID, name)
				if viewErr == nil {
					viewErr = revokeGrantedLeases(context.WithoutCancel(tctx), view, granted)
				}
				if viewErr != nil {
					return written, errors.Join(err, &TenantImportRollbackError{TenantID: tenantID, Err: viewErr})
				}
			}
			return written, err
		}
	}
	return written, nil
}

// deletePairs deletes keys a failed restore wrote through (tenantID,
// name)'s data-plane view.
func (s *TenantTransferStore) deletePairs(tctx context.Context, tenantID, name string, keys []string) error {
	if len(keys) == 0 {
		return nil
	}
	_, kv, err := s.databaseView(tctx, tenantID, name)
	if err != nil {
		return err
	}
	var errs []error
	for i, key := range keys {
		// Under a reconcile pass's cleanup claim, the claim is re-taken
		// before the first delete and every provisioningFenceEvery after.
		if i%provisioningFenceEvery == 0 {
			if err := tenant.CheckProvisioningFence(tctx); err != nil {
				return errors.Join(append(errs, fmt.Errorf("delete keys of database %s of tenant %s: %w", name, tenantID, err))...)
			}
		}
		if err := kv.Delete(tctx, key); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// grantSnapshotLeases grants, on the destination, one lease per lease the
// snapshot carries, for the TTL it was granted at the source, so a client
// renewing it at its old interval keeps its keys; and returns the source
// lease id -> granted id map. The lease service grants a lease with its
// whole TTL remaining, so an imported lease expires at most its granted
// TTL after the import rather than at the time it had left. A grant that
// fails revokes the ones before it. A destination with no MVCC view
// cannot attach a lease, and a leased key written without one would
// never expire, so it is refused.
func (s *TenantTransferStore) grantSnapshotLeases(ctx context.Context, tenantID, name string, mvcc MVCCKVServicer, leases map[int64]tenantSnapshotLease) (map[int64]int64, error) {
	if len(leases) == 0 {
		return nil, nil
	}
	if mvcc == nil {
		return nil, &TenantDatabaseSnapshotError{Reason: "the destination's state machine cannot hold the snapshot's leased keys"}
	}
	view, err := s.leaseView(tenantID, name)
	if err != nil {
		return nil, err
	}
	granted := make(map[int64]int64, len(leases))
	for src, l := range leases {
		g, err := view.Grant(ctx, l.Granted)
		if err != nil {
			if revokeErr := revokeGrantedLeases(context.WithoutCancel(ctx), view, granted); revokeErr != nil {
				return nil, errors.Join(err, &TenantImportRollbackError{TenantID: tenantID, Err: revokeErr})
			}
			return nil, err
		}
		granted[src] = g.ID
	}
	return granted, nil
}

// revokeGrantedLeases revokes the destination leases a failed restore
// granted (source id -> granted id). A lease already gone is not an error.
func revokeGrantedLeases(ctx context.Context, view LeaseServicer, granted map[int64]int64) error {
	var errs []error
	for _, id := range granted {
		if err := view.Revoke(ctx, id); err != nil && !leaseGone(nil, err) {
			errs = append(errs, fmt.Errorf("revoke imported lease %d: %w", id, err))
		}
	}
	return errors.Join(errs...)
}

// revokeDatabaseLeases revokes every lease (tenantID, name)'s lease view
// lists: the leases an earlier restore of a failed import granted. Dropping
// the database's namespace does not end them, since a shared store keeps
// lease ownership outside it. A database whose store holds no leases (no
// MVCC state machine) has nothing to revoke. A node whose data-plane views
// are not installed yet has no authoritative lease inventory, so it refuses
// (TenantTransferViewsNotInstalledError) rather than report the leases
// revoked: the caller keeps the database, and the tenant id, for a later
// pass.
func (s *TenantTransferStore) revokeDatabaseLeases(tctx context.Context, tenantID, name string) error {
	view, err := s.leaseView(tenantID, name)
	if err != nil {
		if mvccNotServed(err) {
			return nil
		}
		return fmt.Errorf("lease view of imported database %s: %w", name, err)
	}
	leases, err := view.Leases(tctx)
	if err != nil {
		if mvccNotServed(err) {
			return nil
		}
		return fmt.Errorf("list leases of imported database %s: %w", name, err)
	}
	granted := make(map[int64]int64, len(leases))
	for _, l := range leases {
		if l != nil {
			granted[l.ID] = l.ID
		}
	}
	return revokeGrantedLeases(tctx, view, granted)
}

// snapshotPairs returns every key of (tenantID, name), sorted, read
// through the database's data-plane view (keys relative to its
// namespace), and the granted and remaining TTL of every lease a key is
// attached to.
//
// Through an MVCC view the whole database is read at one pinned
// revision, so a concurrent multi-key write is either wholly in the
// snapshot or wholly out of it; a revision compacted under the read
// fails the export. A KV-only view (no MVCC state machine) has no
// revision to pin: it is read from one backend snapshot, with its lease
// attachments, or the export is refused
// (TenantDatabaseSnapshotUnsupportedError).
//
// The internal records (time-series indexes, collection documents) are
// the database's data too, so nothing is filtered.
func (s *TenantTransferStore) snapshotPairs(ctx context.Context, tenantID, name string) ([]tenantDatabasePair, map[int64]tenantSnapshotLease, error) {
	mvcc, kv, rev, err := s.databaseViewAt(ctx, tenantID, name)
	if err != nil {
		return nil, nil, err
	}
	tctx := tenant.WithTenantID(ctx, tenantID)
	budget, bounded := tenantSnapshotBudget(ctx)
	if mvcc == nil {
		pairs, err := snapshotKVPairs(tctx, kv, tenantID, name, budget, bounded)
		if err != nil {
			return nil, nil, err
		}
		leases, err := s.snapshotLeases(tctx, tenantID, name, pairs)
		if err != nil {
			return nil, nil, err
		}
		return pairs, leases, nil
	}
	if bounded && budget <= 0 {
		return nil, nil, &RangeResultTooLargeError{Limit: budget}
	}
	kvs, err := snapshotMVCCPages(tctx, mvcc, rev, budget, bounded)
	if err != nil {
		return nil, nil, err
	}
	pairs := make([]tenantDatabasePair, 0, len(kvs))
	for _, kv := range kvs {
		pairs = append(pairs, tenantDatabasePair{Key: kv.Key, Value: kv.Value, Lease: kv.LeaseID})
	}
	leases, err := s.snapshotLeases(tctx, tenantID, name, pairs)
	if err != nil {
		return nil, nil, err
	}
	sort.Slice(pairs, func(i, j int) bool { return bytes.Compare(pairs[i].Key, pairs[j].Key) < 0 })
	return pairs, leases, nil
}

// leaseGone reports whether a TimeToLive answer (l, err) says the lease no
// longer exists: not found, expired, or no time left.
func leaseGone(l *Lease, err error) bool {
	if err == nil {
		return l == nil || l.RemainingTTL <= 0
	}
	var notFound *lease.NotFoundError
	var missing *LeaseNotFoundError
	var expired *lease.ExpiredError
	var ended *LeaseExpiredError
	return errors.As(err, &notFound) || errors.As(err, &missing) || errors.As(err, &expired) || errors.As(err, &ended)
}

// tenantSnapshotKeyEnd is the exclusive upper bound of the key range an
// MVCC snapshot reads: MaxClientKeyLength+1 bytes of 0xff, which sorts after
// every key the store can hold (no stored key, namespace prefix included,
// is longer than MaxClientKeyLength). A nil end would read one key, and a
// shorter bound would leave a long key beginning with 0xff behind on a
// dedicated shard, whose namespace prefix is empty. Inside a namespace the
// view prefixes it, and it still sorts before the next namespace.
var tenantSnapshotKeyEnd = bytes.Repeat([]byte{0xff}, protocol.MaxClientKeyLength+1)

// snapshotLeases returns the granted and remaining TTL of every lease a
// pair of the snapshot is attached to, or nil when none is. A lease gone
// since the snapshot was read fails it with TenantDatabaseChangedError: its
// keys are gone, and the snapshot no longer matches the store.
func (s *TenantTransferStore) snapshotLeases(ctx context.Context, tenantID, name string, pairs []tenantDatabasePair) (map[int64]tenantSnapshotLease, error) {
	var leases map[int64]tenantSnapshotLease
	for _, p := range pairs {
		if p.Lease == 0 {
			continue
		}
		if leases == nil {
			leases = map[int64]tenantSnapshotLease{}
		}
		leases[p.Lease] = tenantSnapshotLease{}
	}
	if len(leases) == 0 {
		return nil, nil
	}
	view, err := s.leaseView(tenantID, name)
	if err != nil {
		return nil, fmt.Errorf("lease view of exported database %s/%s: %w", tenantID, name, err)
	}
	for id := range leases {
		l, err := view.TimeToLive(ctx, id)
		if leaseGone(l, err) {
			return nil, &TenantDatabaseChangedError{TenantID: tenantID, Database: name}
		}
		if err != nil {
			// Any other refusal is returned as is: on a follower the
			// remaining TTL is the leader's to answer
			// (*LeaseTTLNotLeaderError), and the transports forward the
			// request there.
			return nil, err
		}
		// A lease service that reports no granted TTL granted the advisory
		// one; neither is ever below the time left.
		leases[id] = tenantSnapshotLease{Granted: max(l.GrantedTTL, l.TTL, l.RemainingTTL), Remaining: l.RemainingTTL}
	}
	return leases, nil
}

// KVSnapshotReader is a KV-only view that reads every key under prefix,
// with its value and the lease it is attached to (KeyValue.LeaseID), from
// one point-in-time read of its store, keys relative to its namespace. A
// view wrapper forwards it to its inner view (SnapshotKVPairsOf), and
// answers TenantDatabaseSnapshotUnsupportedError when that view cannot, so
// the tenant export never seals per-key reads.
type KVSnapshotReader interface {
	SnapshotPairs(ctx context.Context, prefix string, limit SnapshotLimit) ([]*KeyValue, error)
}

// SnapshotLimit bounds a KVSnapshotReader's read: it is refused with
// *RangeResultTooLargeError once the keys and values read pass MaxBytes
// (0 = unbounded), the store stopping there rather than collecting the
// rest. Uncharged is the number of leading bytes of each key the store
// holds that the caller does not count: a namespaced view adds its prefix,
// so the bound is charged on keys as the caller sees them.
type SnapshotLimit struct {
	MaxBytes  int64
	Uncharged int
}

// TenantDatabaseSnapshotUnsupportedError refuses the export of a database
// whose view can read it neither at one MVCC revision nor from one backend
// snapshot: a listing followed by a read per key could seal values that
// never coexisted, and lose the leases their keys are attached to.
type TenantDatabaseSnapshotUnsupportedError struct {
	TenantID string
	Database string
}

// SnapshotKVPairsOf reads view's point-in-time snapshot under prefix
// (KVSnapshotReader), or refuses with TenantDatabaseSnapshotUnsupportedError
// when view cannot read one.
func SnapshotKVPairsOf(ctx context.Context, view KVServicer, prefix string, limit SnapshotLimit) ([]*KeyValue, error) {
	reader, ok := kvSnapshotReaderOf(view)
	if !ok {
		return nil, &TenantDatabaseSnapshotUnsupportedError{}
	}
	return reader.SnapshotPairs(ctx, prefix, limit)
}

// kvServiceSnapshot adapts *KVService's unexported point-in-time read to
// KVSnapshotReader, so the method stays off the sdk/go public surface.
type kvServiceSnapshot struct{ kv *KVService }

func (k kvServiceSnapshot) SnapshotPairs(ctx context.Context, prefix string, limit SnapshotLimit) ([]*KeyValue, error) {
	return k.kv.snapshotPairs(ctx, prefix, limit)
}

// kvSnapshotReaderOf returns view's point-in-time reader: *KVService's
// own, or the KVSnapshotReader a view wrapper implements.
func kvSnapshotReaderOf(view KVServicer) (KVSnapshotReader, bool) {
	if kv, ok := view.(*KVService); ok && kv != nil {
		return kvServiceSnapshot{kv: kv}, true
	}
	reader, ok := view.(KVSnapshotReader)
	return reader, ok
}

func (e *TenantDatabaseSnapshotUnsupportedError) Error() string {
	return "service: tenant " + e.TenantID + " database " + e.Database + " cannot be read at one point in time on this node, so it cannot be exported"
}

// snapshotKVPairs reads every key of a KV-only view from one backend
// snapshot (KVSnapshotReader), sorted, with the lease each key is attached
// to. A view that cannot read one refuses the export
// (TenantDatabaseSnapshotUnsupportedError).
func snapshotKVPairs(ctx context.Context, view KVServicer, tenantID, name string, budget int64, bounded bool) ([]tenantDatabasePair, error) {
	reader, ok := kvSnapshotReaderOf(view)
	if !ok {
		return nil, &TenantDatabaseSnapshotUnsupportedError{TenantID: tenantID, Database: name}
	}
	// The store enforces what is left of the transfer cap while it reads,
	// so a database far larger than the bundle is refused before it is held.
	var limit SnapshotLimit
	if bounded {
		if budget <= 0 {
			return nil, &RangeResultTooLargeError{Limit: budget}
		}
		limit.MaxBytes = budget
	}
	kvs, err := reader.SnapshotPairs(ctx, "", limit)
	var unsupported *TenantDatabaseSnapshotUnsupportedError
	if errors.As(err, &unsupported) {
		return nil, &TenantDatabaseSnapshotUnsupportedError{TenantID: tenantID, Database: name}
	}
	if err != nil {
		return nil, fmt.Errorf("snapshot of tenant %s database %s: %w", tenantID, name, err)
	}
	sort.Slice(kvs, func(i, j int) bool { return bytes.Compare(kvs[i].Key, kvs[j].Key) < 0 })
	pairs := make([]tenantDatabasePair, 0, len(kvs))
	var read int64
	for _, kv := range kvs {
		// The read is refused at the first pair that crosses what is left
		// of the transfer cap.
		if read += int64(len(kv.Key) + len(kv.Value)); bounded && read > budget {
			return nil, &RangeResultTooLargeError{Limit: budget, Read: read}
		}
		pairs = append(pairs, tenantDatabasePair{Key: kv.Key, Value: kv.Value, Lease: kv.LeaseID})
	}
	return pairs, nil
}

// tenantSnapshotPageKeys is how many keys one page of a snapshot's MVCC
// read holds: the most a read past the byte budget can collect before the
// budget refuses it.
const tenantSnapshotPageKeys = 256

// snapshotMVCCPages reads the database through mvcc at revision rev, page
// by page (WithPage) in key order, so a bounded read holds no more than one
// page past budget whatever the store does with WithMaxResultBytes. Each
// page asks for what is left of the bound, which the shard enforces while
// it loads the page's values. A store that does
// not page answers the whole range at once, and the budget is checked
// over it.
// mvccRanger is the read snapshotMVCCPages pages through: an MVCC view's
// Range.
type mvccRanger interface {
	Range(ctx context.Context, start, end []byte, opts ...RangeOption) ([]*KeyValue, int64, int64, error)
}

func snapshotMVCCPages(ctx context.Context, mvcc mvccRanger, rev, budget int64, bounded bool) ([]*KeyValue, error) {
	var out []*KeyValue
	var read int64
	start := []byte(nil)
	for {
		opts := []RangeOption{
			WithRevision(rev),
			// The store visits an unsorted range by key length, then by
			// key bytes, so the key past an unsorted page is no
			// lexicographic bound: a longer key below it would be left
			// unread. Sorted by key, every key below the continuation is
			// in this page or an earlier one.
			WithSort(SortAscend, SortByKey),
			// The count is discarded: uncounted, the store reads each page
			// only as far as its continuation key, not the rest of the
			// database, so an export's scan work is linear in its keys.
			WithPage(RangePage{Limit: tenantSnapshotPageKeys, Uncounted: true}),
		}
		if bounded {
			if budget-read <= 0 {
				// WithMaxResultBytes(0) is no bound at all; with nothing
				// left, any further key crosses the cap.
				return nil, &RangeResultTooLargeError{Limit: budget, Read: read}
			}
			opts = append(opts, WithMaxResultBytes(budget-read))
		}
		kvs, _, _, err := mvcc.Range(ctx, start, tenantSnapshotKeyEnd, opts...)
		if err != nil {
			return nil, err
		}
		var next []byte
		if len(kvs) == tenantSnapshotPageKeys+1 {
			// One key past the page, without its value, says more follow:
			// the next page starts at it.
			next = kvs[tenantSnapshotPageKeys].Key
			kvs = kvs[:tenantSnapshotPageKeys]
		}
		for _, kv := range kvs {
			read += int64(len(kv.Key) + len(kv.Value))
			if bounded && read > budget {
				return nil, &RangeResultTooLargeError{Limit: budget, Read: read}
			}
		}
		out = append(out, kvs...)
		if next == nil {
			return out, nil
		}
		start = next
	}
}

// tenantSnapshotBudgetKey carries the bytes an export has left under its
// transfer cap into SnapshotTenantDatabase; see withTenantSnapshotBudget.
type tenantSnapshotBudgetKey struct{}

// withTenantSnapshotBudget bounds the key and value bytes a database
// snapshot read under ctx may collect to budget. A read that would cross
// it fails with a *RangeResultTooLargeError before the database is held
// whole.
func withTenantSnapshotBudget(ctx context.Context, budget int64) context.Context {
	return context.WithValue(ctx, tenantSnapshotBudgetKey{}, budget)
}

// tenantSnapshotBudget returns the byte budget withTenantSnapshotBudget
// set on ctx, and whether one was set.
func tenantSnapshotBudget(ctx context.Context) (int64, bool) {
	budget, ok := ctx.Value(tenantSnapshotBudgetKey{}).(int64)
	return budget, ok
}

// dropDatabase drops one of the tenant's databases (tctx carries the
// tenant) through the provisioner when one is installed.
func (s *TenantTransferStore) dropDatabase(tctx context.Context, name string) error {
	if p := s.provisioner(); p != nil {
		return p.DropForTenant(tctx, name)
	}
	return s.dbs.DropForTenant(tctx, name)
}

// DropProvisioningDatabase drops a database an import created under a
// tenant it never activated, for the tenant reconcile that undoes an import
// the node stopped in the middle of (tenant.ProvisioningDatabaseDropper).
//
// The leases the interrupted restore granted are revoked first, as an
// ordinary rollback does: on a shared store their ownership records live
// outside the database's namespace, so a retried import of the same names
// would otherwise inherit them. A revoke that fails leaves the database for
// the next pass rather than dropping it with its leases live. Each
// destructive step first re-takes the pass's cleanup claim
// (tenant.CheckProvisioningFence) and stops once it is lost.
func (s *TenantTransferStore) DropProvisioningDatabase(ctx context.Context, tenantID, name string) error {
	tctx := tenant.WithTenantID(ctx, tenantID)
	fence := func(step string) error {
		if err := tenant.CheckProvisioningFence(tctx); err != nil {
			return fmt.Errorf("%s of database %s of tenant %s: %w", step, name, tenantID, err)
		}
		return nil
	}
	// A database already fenced for its drop is a drop an earlier pass (or
	// the import's own rollback) began after revoking its leases: both
	// fence a database only once its revoke succeeded. The registry no
	// longer resolves the lease view of a fenced database, so the revoke is
	// not repeated and the drop is resumed.
	implicit, err := s.unownedImplicit(ctx, tenantID, name)
	if err != nil {
		return err
	}
	if implicit {
		// An implicit database has no record, and no incarnation of its
		// own: its lease revokes and key deletes carry the import's
		// incarnation record instead, so one that applies after the
		// import's tenant was replaced is refused by the state machine.
		return s.clearImplicitImport(tctx, tenantID, name, fence)
	}
	if !s.dropFenced(tenantID, name) {
		if err := fence("revoke leases"); err != nil {
			return err
		}
		if err := s.revokeUnlessPlacementFenced(tctx, tenantID, name); err != nil {
			return err
		}
	}
	if err := fence("drop"); err != nil {
		return err
	}
	return s.dropDatabase(tctx, name)
}

// dropFenced reports whether tenantID's catalog record of name is fenced
// for a drop (*database.DroppingError). Any other answer, a failed lookup
// included, reports false: the caller then revokes as for an unfenced
// database, which never skips a revoke.
func (s *TenantTransferStore) dropFenced(tenantID, name string) bool {
	_, err := s.dbs.GetOwned(name, tenantID)
	var dropping *database.DroppingError
	return errors.As(err, &dropping)
}

// revokeUnlessPlacementFenced revokes (tenantID, name)'s leases
// (revokeDatabaseLeases), unless the database's replicated placement is
// already marked dropping: a Raft-isolated database's drop marks its
// placement before the catalog record is fenced, so dropFenced still
// reports false while the lease view refuses it (*database.DroppingError).
// That marker, like the catalog fence, is set only by a drop begun after
// its leases were revoked, so the drop is resumed rather than left failing
// on every pass.
func (s *TenantTransferStore) revokeUnlessPlacementFenced(tctx context.Context, tenantID, name string) error {
	err := s.revokeDatabaseLeases(tctx, tenantID, name)
	var dropping *database.DroppingError
	if errors.As(err, &dropping) {
		return nil
	}
	return err
}

// provisioningFenceEvery is how many keys deletePairs deletes between two
// checks of a reconcile pass's cleanup claim (tenant.CheckProvisioningFence).
const provisioningFenceEvery = 256

// ProvisioningImplicitDatabases names the implicit databases of tenantID
// (implicitDatabases) that hold content, for the tenant reconcile: an
// import restoring only those owns no catalog record, and the content is
// what marks the unactivated tenant as an import
// (tenant.ProvisioningDatabaseDropper). A node with no data-plane views
// installed cannot tell, so it refuses (TenantTransferViewsNotInstalledError)
// and the reconcile retries the tenant once they are: reporting none would
// let the record be undone, and its id released, over content and leases
// an import left.
func (s *TenantTransferStore) ProvisioningImplicitDatabases(ctx context.Context, tenantID string) ([]string, error) {
	if s.views.Load() == nil {
		return nil, &TenantTransferViewsNotInstalledError{}
	}
	info, err := s.tenants.GetTenant(ctx, tenantID)
	if err != nil {
		return nil, fmt.Errorf("service: read tenant %s for its implicit databases: %w", tenantID, err)
	}
	if info.IsolationType == tenant.IsolationRaft {
		// As in ListTenantDatabases: every database of a raft-isolated
		// tenant is its own placed shard in the catalog, and no shard is
		// placed under an implicit name, so there is none to probe.
		return nil, nil
	}
	var names []string
	implicit, err := s.implicitDatabases(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	for _, name := range implicit {
		populated, err := s.implicitPopulated(ctx, tenantID, name)
		if err != nil {
			return nil, err
		}
		if populated {
			names = append(names, name)
		}
	}
	return names, nil
}

// DropImportedDatabases drops the named databases of tenantID: the ones a
// failed import created, after revoking the leases they hold. The
// tenant's other databases are never touched.
func (s *TenantTransferStore) DropImportedDatabases(ctx context.Context, tenantID string, names []string) error {
	tctx := tenant.WithTenantID(ctx, tenantID)
	var errs []error
	for _, name := range names {
		// The leases the restore granted outlive the database's keys and
		// namespace on a shared store; revoke them first. A database whose
		// revoke failed is not dropped: it is left unfenced, its leases
		// listable, for the provisioning reconcile, which resumes a fenced
		// drop without revoking again (DropProvisioningDatabase).
		// One already fenced was fenced by an earlier rollback after its
		// revoke succeeded.
		if !s.dropFenced(tenantID, name) {
			if err := s.revokeUnlessPlacementFenced(tctx, tenantID, name); err != nil {
				errs = append(errs, err)
				continue
			}
		}
		implicit, err := s.unownedImplicit(ctx, tenantID, name)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if implicit {
			// An implicit database has no record to drop: the keys an
			// earlier restore wrote into it are deleted. The tenant is the
			// import's own, so the database held nothing before it. The
			// deletes are bound to the import's incarnation record as the
			// provisioning cleanup's are (clearImplicitImport).
			if err := s.clearImplicitImport(tctx, tenantID, name, func(string) error { return nil }); err != nil {
				errs = append(errs, err)
			}
			continue
		}
		if err := s.dropDatabase(tctx, name); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// clearImplicit deletes every key of tenantID's implicit database name.
// tenantImportIncarnationKey is the record, inside an implicit database's
// own namespace (and so in the same Raft group as its keys and lease
// attachments), naming the import that wrote into it: a random value
// markImportIncarnation writes before the import's first key. An implicit
// database has no catalog record and so no incarnation of its own (its
// views carry no drop-fence guard), and a tenant created again under the
// same id has an implicit database of the same name: only this record
// tells the two apart where a write applies. The internal prefix keeps it
// out of the database's user-facing listings.
const tenantImportIncarnationKey = InternalKeyPrefixSystem + "tenantimport/incarnation"

// markImportIncarnation writes a fresh import incarnation into (tenantID,
// name)'s implicit database (tenantImportIncarnationKey).
func (s *TenantTransferStore) markImportIncarnation(tctx context.Context, tenantID, name string) error {
	_, kv, err := s.databaseView(tctx, tenantID, name)
	if err != nil {
		return err
	}
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return fmt.Errorf("service: import incarnation of database %s of tenant %s: %w", name, tenantID, err)
	}
	if err := kv.Put(tctx, tenantImportIncarnationKey, []byte(hex.EncodeToString(raw[:]))); err != nil {
		return fmt.Errorf("service: record the import incarnation of database %s of tenant %s: %w", name, tenantID, err)
	}
	s.markedMu.Lock()
	defer s.markedMu.Unlock()
	if s.marked == nil {
		s.marked = make(map[string][]string)
	}
	if !slices.Contains(s.marked[tenantID], name) {
		s.marked[tenantID] = append(s.marked[tenantID], name)
	}
	return nil
}

// withoutImportIncarnation returns pairs without an import incarnation
// record: one an export carried is its source's, and the destination's
// import writes its own.
func withoutImportIncarnation(pairs []tenantDatabasePair) []tenantDatabasePair {
	out := pairs[:0:0]
	for _, p := range pairs {
		if string(p.Key) != tenantImportIncarnationKey {
			out = append(out, p)
		}
	}
	return out
}

// importIncarnationMissingError refuses the cleanup of an implicit
// database that holds content but no import incarnation record: no write
// of the cleanup can be bound to the import that left the content, so the
// database, and the tenant id, are kept.
type importIncarnationMissingError struct {
	tenantID, name string
}

func (e *importIncarnationMissingError) Error() string {
	return "service: implicit database " + e.name + " of tenant " + e.tenantID + " holds content but no import incarnation record; its cleanup is refused"
}

// importIncarnationScope reads (tenantID, name)'s import incarnation
// record and returns tctx carrying the write guard "the record still holds
// it" (WriteGuard: checked by the state machine where each write applies,
// on every replica), the record's value, and whether it is present.
func (s *TenantTransferStore) importIncarnationScope(tctx context.Context, tenantID, name string) (context.Context, []byte, bool, error) {
	_, kv, err := s.databaseView(tctx, tenantID, name)
	if err != nil {
		return nil, nil, false, err
	}
	token, err := kv.Get(tctx, tenantImportIncarnationKey)
	if isKeyNotFound(err) {
		return tctx, nil, false, nil
	}
	if err != nil {
		return nil, nil, false, fmt.Errorf("service: read the import incarnation of database %s of tenant %s: %w", name, tenantID, err)
	}
	guard, err := NewWriteGuard(Compare{
		Key:    []byte(tenant.ComposeNamespace(tenantID, viewDatabase(name)) + tenantImportIncarnationKey),
		Target: CompareValue,
		Result: CompareEqual,
		Value:  token,
	})
	if err != nil {
		return nil, nil, false, err
	}
	return WithWriteGuard(tctx, guard), token, true, nil
}

// clearImplicitImport is the provisioning cleanup of an implicit database
// an interrupted import wrote into: its leases are revoked and its keys
// deleted under the import's incarnation (importIncarnationScope), the
// claim re-taken (fence) before the revoke, and deletePairs re-takes it as
// it deletes. The record itself is removed last, by a compare-and-delete
// on the same value, once every revoke and delete has returned without
// error: from then on a revoke or delete of this cleanup still in flight
// names a record that is gone and is refused, so the tenant id can be
// released. A step that fails leaves the record, and the id unreleased.
// A database with content and no record is refused
// (importIncarnationMissingError); one with neither has nothing to clear.
func (s *TenantTransferStore) clearImplicitImport(tctx context.Context, tenantID, name string, fence func(step string) error) error {
	if s.views.Load() == nil {
		// No authoritative lease inventory or record: refused, and the
		// tenant id kept for a later pass.
		return &TenantTransferViewsNotInstalledError{}
	}
	if err := fence("revoke leases"); err != nil {
		return err
	}
	gctx, token, present, err := s.importIncarnationScope(tctx, tenantID, name)
	if err != nil {
		return err
	}
	if !present {
		populated, err := s.implicitPopulated(tctx, tenantID, name)
		if err != nil {
			return err
		}
		if populated {
			return &importIncarnationMissingError{tenantID: tenantID, name: name}
		}
		return nil
	}
	if err := s.revokeDatabaseLeases(gctx, tenantID, name); err != nil {
		return err
	}
	_, kv, err := s.databaseView(gctx, tenantID, name)
	if err != nil {
		return err
	}
	keys, err := kv.ListAll(gctx, "")
	if err != nil {
		return err
	}
	keys = slices.DeleteFunc(keys, func(k string) bool { return k == tenantImportIncarnationKey })
	if err := s.deletePairs(gctx, tenantID, name, keys); err != nil {
		return err
	}
	if err := fence("release the import incarnation"); err != nil {
		return err
	}
	if _, err := kv.CompareAndDelete(gctx, tenantImportIncarnationKey, token); err != nil {
		return fmt.Errorf("service: remove the import incarnation of database %s of tenant %s: %w", name, tenantID, err)
	}
	return nil
}

// tenantDatabaseSnapshotVersion is the format version of a tenant
// database snapshot.
const tenantDatabaseSnapshotVersion = 5

// tenantDatabaseSnapshotConfig is the part of a database's configuration
// a snapshot carries. Node-local placement (data directory, owner node,
// shard) is the importing node's to choose.
type tenantDatabaseSnapshotConfig struct {
	Backend      database.BackendType    `json:"backend,omitempty"`
	Protocol     database.ProtocolConfig `json:"protocol"`
	Mode         database.DatabaseMode   `json:"mode,omitempty"`
	StorageCodec string                  `json:"storage_codec,omitempty"`
	// DedicatedWAL keeps the database's Raft log in a WAL under the
	// tenant's own key; an import refuses a destination that cannot.
	DedicatedWAL bool `json:"dedicated_wal,omitempty"`
	// Replicas and SQL are the database's replication factor and SQL
	// settings; the destination's create validates both before the
	// imported tenant is activated.
	Replicas int                 `json:"replicas,omitempty"`
	SQL      *database.SQLConfig `json:"sql,omitempty"`
	// ImplicitDefault marks the tenant's default database, which has no
	// catalog record: an import writes its keys without creating it.
	ImplicitDefault bool `json:"implicit_default,omitempty"`
	// Leases maps each lease a key is attached to (by its source id) to
	// its TTLs at the export.
	Leases map[int64]tenantSnapshotLease `json:"leases,omitempty"`
}

// tenantSnapshotLease is a lease's TTLs, in seconds, at the export: the
// TTL it was granted (and is renewed to) and the time it had left.
type tenantSnapshotLease struct {
	Granted   int64 `json:"granted"`
	Remaining int64 `json:"remaining"`
}

// tenantDatabasePair is one key of a database snapshot and the source
// lease it is attached to (0: none).
type tenantDatabasePair struct {
	Key   []byte
	Value []byte
	Lease int64
}

// encodeTenantDatabaseSnapshot frames a snapshot: version byte, the
// length-prefixed JSON configuration, the pair count, then each key and
// value length-prefixed.
func encodeTenantDatabaseSnapshot(cfg tenantDatabaseSnapshotConfig, pairs []tenantDatabasePair) ([]byte, error) {
	header, err := json.Marshal(cfg)
	if err != nil {
		return nil, err
	}
	if err := lenPrefixedFits("snapshot configuration", header); err != nil {
		return nil, err
	}
	for _, pair := range pairs {
		if err := lenPrefixedFits("key", pair.Key); err != nil {
			return nil, err
		}
		if err := lenPrefixedFits("value of a key", pair.Value); err != nil {
			return nil, err
		}
	}
	var buf bytes.Buffer
	buf.WriteByte(tenantDatabaseSnapshotVersion)
	writeLenPrefixed(&buf, header)
	var n [8]byte
	binary.BigEndian.PutUint64(n[:], uint64(len(pairs)))
	buf.Write(n[:])
	for _, pair := range pairs {
		writeLenPrefixed(&buf, pair.Key)
		writeLenPrefixed(&buf, pair.Value)
		binary.BigEndian.PutUint64(n[:], uint64(pair.Lease))
		buf.Write(n[:])
	}
	return buf.Bytes(), nil
}

// TenantDatabaseChangedError refuses a snapshot of a database that
// changed while it was read: a key it listed was gone when read. The
// export is retried, never completed with the key skipped.
type TenantDatabaseChangedError struct {
	TenantID string
	Database string
}

func (e *TenantDatabaseChangedError) Error() string {
	return "service: tenant " + e.TenantID + " database " + e.Database + " changed while it was exported; retry the export"
}

// TenantDatabaseSnapshotError refuses a tenant database snapshot that
// does not decode.
type TenantDatabaseSnapshotError struct {
	Reason string
}

func (e *TenantDatabaseSnapshotError) Error() string {
	return "service: tenant database snapshot: " + e.Reason
}

func decodeTenantDatabaseSnapshot(data []byte) (tenantDatabaseSnapshotConfig, []tenantDatabasePair, error) {
	var cfg tenantDatabaseSnapshotConfig
	if len(data) < 1 || data[0] != tenantDatabaseSnapshotVersion {
		return cfg, nil, &TenantDatabaseSnapshotError{Reason: "unknown format version"}
	}
	rest := data[1:]
	next := func() ([]byte, bool) {
		if len(rest) < 4 {
			return nil, false
		}
		n := uint64(binary.BigEndian.Uint32(rest))
		if uint64(len(rest)-4) < n {
			return nil, false
		}
		end := 4 + int(n)
		field := rest[4:end]
		rest = rest[end:]
		return field, true
	}
	header, ok := next()
	if !ok {
		return cfg, nil, &TenantDatabaseSnapshotError{Reason: "truncated configuration"}
	}
	if err := json.Unmarshal(header, &cfg); err != nil {
		return cfg, nil, &TenantDatabaseSnapshotError{Reason: "configuration does not decode"}
	}
	if len(rest) < 8 {
		return cfg, nil, &TenantDatabaseSnapshotError{Reason: "truncated pair count"}
	}
	count := binary.BigEndian.Uint64(rest)
	rest = rest[8:]
	// Every pair takes at least two 4-byte length prefixes and its lease.
	if count > uint64(len(rest))/16 {
		return cfg, nil, &TenantDatabaseSnapshotError{Reason: "pair count exceeds the snapshot"}
	}
	pairs := make([]tenantDatabasePair, 0, count)
	for i := uint64(0); i < count; i++ {
		k, ok := next()
		if !ok {
			return cfg, nil, &TenantDatabaseSnapshotError{Reason: "truncated key"}
		}
		v, ok := next()
		if !ok {
			return cfg, nil, &TenantDatabaseSnapshotError{Reason: "truncated value"}
		}
		if len(rest) < 8 {
			return cfg, nil, &TenantDatabaseSnapshotError{Reason: "truncated lease"}
		}
		leaseID := int64(binary.BigEndian.Uint64(rest))
		rest = rest[8:]
		if l, ok := cfg.Leases[leaseID]; leaseID != 0 && (!ok || l.Remaining <= 0 || l.Granted < l.Remaining) {
			return cfg, nil, &TenantDatabaseSnapshotError{Reason: "a key names a lease the snapshot does not carry"}
		}
		pairs = append(pairs, tenantDatabasePair{Key: append([]byte(nil), k...), Value: append([]byte(nil), v...), Lease: leaseID})
	}
	if len(rest) != 0 {
		return cfg, nil, &TenantDatabaseSnapshotError{Reason: "trailing bytes"}
	}
	return cfg, pairs, nil
}

// tenantTransfer is the store a BackupService exports from and imports
// into on behalf of a transport (SetTenantTransferStore).
type tenantTransfer struct {
	mu  sync.RWMutex
	src TenantDatabaseSource
	dst TenantImportTarget
}

// TenantTransferServicer is the tenant export/import surface the wire
// transports serve. *BackupService implements it over the store
// SetTenantTransferStore installs; a transport whose BackupServicer does
// not implement it refuses both verbs as unimplemented.
type TenantTransferServicer interface {
	// ExportTenantBundle seals every database of opts.TenantID into a
	// signed bundle. TenantName and Isolation default to the tenant's own.
	ExportTenantBundle(ctx context.Context, opts ExportTenantOptions) (*TenantExportResult, error)
	// ImportTenantBundle verifies a bundle and creates its tenant, with
	// its databases, on opts.Isolation.
	ImportTenantBundle(ctx context.Context, opts ImportTenantOptions) (*TenantImportResult, error)
}

var _ TenantTransferServicer = (*BackupService)(nil)

// tenantDescriber is a TenantDatabaseSource that also knows a tenant's
// name and isolation rung (TenantTransferStore).
type tenantDescriber interface {
	DescribeTenant(ctx context.Context, tenantID string) (string, tenant.IsolationType, error)
}

// SetTenantTransferStore installs the source ExportTenantBundle reads and
// the target ImportTenantBundle writes. A nil svc, a svc that is not a
// *BackupService, or a nil src or dst leaves it unchanged.
func SetTenantTransferStore(svc BackupServicer, src TenantDatabaseSource, dst TenantImportTarget) {
	bs, ok := svc.(*BackupService)
	if !ok || bs == nil || src == nil || dst == nil {
		return
	}
	bs.transfer.mu.Lock()
	bs.transfer.src, bs.transfer.dst = src, dst
	bs.transfer.mu.Unlock()
}

// TenantTransferNotConfiguredError refuses a tenant export or import on
// a node with no tenant service or database manager to serve it.
type TenantTransferNotConfiguredError struct{}

func (e *TenantTransferNotConfiguredError) Error() string {
	return "service: tenant export and import are not configured on this node"
}

// ExportTenantBundle implements TenantTransferServicer.
func (s *BackupService) ExportTenantBundle(ctx context.Context, opts ExportTenantOptions) (*TenantExportResult, error) {
	s.transfer.mu.RLock()
	src := s.transfer.src
	s.transfer.mu.RUnlock()
	if src == nil {
		return nil, &TenantTransferNotConfiguredError{}
	}
	if d, ok := src.(tenantDescriber); ok && opts.TenantID != "" && (opts.TenantName == "" || opts.Isolation == "") {
		name, isolation, err := d.DescribeTenant(ctx, opts.TenantID)
		if err != nil {
			return nil, &TenantExportError{TenantID: opts.TenantID, Err: err}
		}
		if opts.TenantName == "" {
			opts.TenantName = name
		}
		if opts.Isolation == "" {
			opts.Isolation = isolation
		}
	}
	return s.ExportTenant(ctx, src, opts)
}

// ImportTenantBundle implements TenantTransferServicer.
func (s *BackupService) ImportTenantBundle(ctx context.Context, opts ImportTenantOptions) (*TenantImportResult, error) {
	s.transfer.mu.RLock()
	dst := s.transfer.dst
	s.transfer.mu.RUnlock()
	if dst == nil {
		return nil, &TenantTransferNotConfiguredError{}
	}
	return s.ImportTenant(ctx, dst, opts)
}

// Chunked tenant transfers move a tenant bundle larger than one wire
// message. An export transfer holds a sealed bundle the caller reads in
// pieces; an import transfer stages the pieces the caller appends, and
// its commit runs the whole-bundle import, which verifies the entire
// bundle before the tenant is published. Transfers live in memory on the
// node that began them.
const (
	// TenantTransferChunkBytes is the largest piece a transfer reads or
	// appends at once, well inside every transport's message cap.
	TenantTransferChunkBytes = 1 << 20
	// TenantTransferMaxOpen is the most transfers open on a node at once.
	TenantTransferMaxOpen = 8
	// TenantTransferIdleTimeout is how long a transfer may sit unused
	// before it is released.
	TenantTransferIdleTimeout = 15 * time.Minute
	// TenantTransferMaxBundleBytes is the largest bundle an import
	// transfer stages.
	TenantTransferMaxBundleBytes = 1 << 30
)

const (
	// TenantImportTimeout bounds an import's create, restore and
	// activation together; the caller's sooner deadline still applies.
	TenantImportTimeout = 30 * time.Minute
	// TenantImportUndoTimeout bounds the cleanup of an import whose tenant
	// failed to activate after its restore.
	TenantImportUndoTimeout = 2 * time.Minute
	// tenantTransferSweepInterval is how often idle transfers are swept
	// while any is open: one is dropped within this long after its
	// TenantTransferIdleTimeout passes.
	tenantTransferSweepInterval = time.Minute
)

// TenantTransferSessionServicer is the chunked tenant transfer surface
// the wire transports serve for bundles larger than one message.
// *BackupService implements it.
type TenantTransferSessionServicer interface {
	// BeginTenantExport seals the tenant's bundle. A bundle of at most
	// TenantTransferChunkBytes comes back inline and opens no transfer;
	// a larger one opens a transfer ReadTenantExport reads.
	BeginTenantExport(ctx context.Context, opts ExportTenantOptions) (*TenantExportBegin, error)
	// ReadTenantExport returns up to TenantTransferChunkBytes of the
	// bundle from offset. The read that reaches the end releases the
	// transfer.
	ReadTenantExport(ctx context.Context, transferID string, offset uint64) (*TenantExportChunk, error)
	// BeginTenantImport opens an import transfer for opts, whose Bundle
	// must be empty.
	BeginTenantImport(ctx context.Context, opts ImportTenantOptions) (string, error)
	// AppendTenantImport stages chunk seq (0, 1, ...). A replay of the
	// last chunk with the same bytes is a no-op.
	AppendTenantImport(ctx context.Context, transferID string, seq uint64, chunk []byte) error
	// CommitTenantImport releases the transfer and imports the staged
	// bundle.
	CommitTenantImport(ctx context.Context, transferID string) (*TenantImportResult, error)
	// AbortTenantImport releases a transfer without importing anything.
	AbortTenantImport(ctx context.Context, transferID string) error
}

var _ TenantTransferSessionServicer = (*BackupService)(nil)

// TenantExportBegin is what BeginTenantExport returns: either the whole
// bundle inline (TransferID empty) or a transfer to read it from.
type TenantExportBegin struct {
	BundleID   string
	Databases  []string // sorted
	TransferID string
	// Size is the bundle's length in bytes.
	Size uint64
	// Bundle is the whole bundle when it fits one chunk; empty when a
	// transfer was opened.
	Bundle []byte
}

// TenantExportChunk is one piece of an export transfer.
type TenantExportChunk struct {
	Data []byte
	// EOF reports that Data ends the bundle; the transfer is released.
	EOF bool
}

// TenantTransferNotFoundError refuses a transfer ID that is unknown,
// expired, finished, of the other kind, or begun by another identity.
type TenantTransferNotFoundError struct{ TransferID string }

func (e *TenantTransferNotFoundError) Error() string {
	return fmt.Sprintf("service: tenant transfer %q not found", e.TransferID)
}

// TenantTransferSequenceError refuses an append out of sequence, or a
// replay whose bytes differ from the chunk it repeats.
type TenantTransferSequenceError struct {
	TransferID string
	Want, Got  uint64
}

func (e *TenantTransferSequenceError) Error() string {
	return fmt.Sprintf("service: tenant transfer %q: chunk %d out of sequence, next is %d", e.TransferID, e.Got, e.Want)
}

// TenantTransferChunkError refuses an empty chunk or one larger than
// TenantTransferChunkBytes.
type TenantTransferChunkError struct{ Size int }

func (e *TenantTransferChunkError) Error() string {
	return fmt.Sprintf("service: tenant transfer chunk of %d bytes, want 1 to %d", e.Size, TenantTransferChunkBytes)
}

// TenantTransferTooLargeError refuses an append that takes the staged
// bundle over the size cap, and the transfer is released; or an export
// whose bundle would exceed it, refused before it is finished.
type TenantTransferTooLargeError struct{ Max int64 }

func (e *TenantTransferTooLargeError) Error() string {
	return fmt.Sprintf("service: tenant bundle exceeds %d bytes", e.Max)
}

// TenantTransferLimitError refuses a transfer when TenantTransferMaxOpen
// are already open on the node.
type TenantTransferLimitError struct{ Max int }

func (e *TenantTransferLimitError) Error() string {
	return fmt.Sprintf("service: %d tenant transfers already open on this node", e.Max)
}

// TenantTransferOffsetError refuses a read past the bundle's end.
type TenantTransferOffsetError struct{ Offset, Size uint64 }

func (e *TenantTransferOffsetError) Error() string {
	return fmt.Sprintf("service: tenant transfer offset %d is past the bundle's %d bytes", e.Offset, e.Size)
}

// TenantTransferInlineBundleError refuses BeginTenantImport with a
// bundle inline: the bundle travels by AppendTenantImport.
type TenantTransferInlineBundleError struct{}

func (e *TenantTransferInlineBundleError) Error() string {
	return "service: an import transfer takes its bundle by append, not inline"
}

// tenantTransferSession is one open transfer.
type tenantTransferSession struct {
	owner    string
	export   bool
	lastUsed time.Time
	// export: the sealed bundle. import: the bytes staged so far.
	data []byte
	// import only.
	opts    ImportTenantOptions
	nextSeq uint64
	last    []byte
}

// tenantTransferSessions is the node's open transfers.
type tenantTransferSessions struct {
	mu   sync.Mutex
	open map[string]*tenantTransferSession
	// building counts the exports being built: each holds a slot from
	// before its first read until its bundle is answered inline or
	// registered, so concurrent builds are bounded by TenantTransferMaxOpen.
	building int
	// expiry sweeps idle transfers on its own while any is open
	// (armExpiryLocked), so an abandoned transfer's buffer is released
	// without another transfer arriving to sweep it.
	expiry *time.Timer
}

func (s *BackupService) transferClock() time.Time {
	if s.transferNow != nil {
		return s.transferNow()
	}
	return time.Now()
}

func (s *BackupService) transferCap() int64 {
	if s.transferMaxBytes > 0 {
		return s.transferMaxBytes
	}
	return TenantTransferMaxBundleBytes
}

// transferOwner names the identity a transfer belongs to; a context
// with no identity (an embedded caller) owns as the empty name.
func transferOwner(ctx context.Context) string {
	id := auth.IdentityFromContext(ctx)
	if id == nil {
		return ""
	}
	return id.TenantID + "\x00" + id.Subject
}

// sweepLocked releases every transfer idle past the timeout.
func (s *BackupService) sweepLocked(now time.Time) {
	for id, t := range s.sessions.open {
		if now.Sub(t.lastUsed) > TenantTransferIdleTimeout {
			delete(s.sessions.open, id)
		}
	}
}

// openLocked registers t under a fresh ID bound to node (transferNode),
// or refuses at the limit.
func (s *BackupService) openLocked(t *tenantTransferSession, node string) (string, error) {
	s.sweepLocked(t.lastUsed)
	if len(s.sessions.open)+s.sessions.building >= TenantTransferMaxOpen {
		return "", &TenantTransferLimitError{Max: TenantTransferMaxOpen}
	}
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("service: tenant transfer id: %w", err)
	}
	id := hex.EncodeToString(raw[:])
	if node != "" {
		id += "." + base64.RawURLEncoding.EncodeToString([]byte(node))
	}
	if s.sessions.open == nil {
		s.sessions.open = make(map[string]*tenantTransferSession)
	}
	s.sessions.open[id] = t
	s.armExpiryLocked()
	return id, nil
}

// armExpiryLocked schedules the idle sweep while any transfer is open; the
// sweep re-arms itself until none is.
func (s *BackupService) armExpiryLocked() {
	if s.sessions.expiry != nil || len(s.sessions.open) == 0 {
		return
	}
	every := tenantTransferSweepInterval
	if s.transferSweepEvery > 0 {
		every = s.transferSweepEvery
	}
	s.sessions.expiry = time.AfterFunc(every, s.expireIdleTransfers)
}

// expireIdleTransfers drops every transfer idle past
// TenantTransferIdleTimeout, then re-arms while any remains open.
func (s *BackupService) expireIdleTransfers() {
	s.sessions.mu.Lock()
	defer s.sessions.mu.Unlock()
	s.sessions.expiry = nil
	s.sweepLocked(s.transferClock())
	s.armExpiryLocked()
}

// lookupLocked returns the caller's live transfer of the given kind.
func (s *BackupService) lookupLocked(ctx context.Context, id string, export bool, now time.Time) (*tenantTransferSession, error) {
	s.sweepLocked(now)
	t, ok := s.sessions.open[id]
	if !ok || t.export != export || t.owner != transferOwner(ctx) {
		return nil, &TenantTransferNotFoundError{TransferID: id}
	}
	t.lastUsed = now
	return t, nil
}

// BeginTenantExport implements TenantTransferSessionServicer.
// reserveTenantExport takes a transfer slot for an export about to be
// built, or refuses one when TenantTransferMaxOpen are open or building.
func (s *BackupService) reserveTenantExport() error {
	s.sessions.mu.Lock()
	defer s.sessions.mu.Unlock()
	s.sweepLocked(s.transferClock())
	if len(s.sessions.open)+s.sessions.building >= TenantTransferMaxOpen {
		return &TenantTransferLimitError{Max: TenantTransferMaxOpen}
	}
	s.sessions.building++
	return nil
}

func (s *BackupService) BeginTenantExport(ctx context.Context, opts ExportTenantOptions) (*TenantExportBegin, error) {
	// The slot is taken before anything is read: a node at its limit
	// refuses the export before building it.
	if err := s.reserveTenantExport(); err != nil {
		return nil, err
	}
	reserved := true
	defer func() {
		if reserved {
			s.sessions.mu.Lock()
			s.sessions.building--
			s.sessions.mu.Unlock()
		}
	}()
	res, err := s.ExportTenantBundle(ctx, opts)
	if err != nil {
		return nil, err
	}
	out := &TenantExportBegin{BundleID: res.BundleID, Databases: res.Databases, Size: uint64(len(res.Bundle))}
	if len(res.Bundle) <= TenantTransferChunkBytes {
		out.Bundle = res.Bundle
		return out, nil
	}
	node := s.transferNode()
	s.sessions.mu.Lock()
	defer s.sessions.mu.Unlock()
	// The build's slot becomes the transfer's.
	s.sessions.building--
	reserved = false
	id, err := s.openLocked(&tenantTransferSession{owner: transferOwner(ctx), export: true, lastUsed: s.transferClock(), data: res.Bundle}, node)
	if err != nil {
		return nil, err
	}
	out.TransferID = id
	return out, nil
}

// ReadTenantExport implements TenantTransferSessionServicer.
func (s *BackupService) ReadTenantExport(ctx context.Context, transferID string, offset uint64) (*TenantExportChunk, error) {
	if err := s.routeTransfer(transferID); err != nil {
		return nil, err
	}
	s.sessions.mu.Lock()
	defer s.sessions.mu.Unlock()
	t, err := s.lookupLocked(ctx, transferID, true, s.transferClock())
	if err != nil {
		return nil, err
	}
	size := uint64(len(t.data))
	if offset > size {
		return nil, &TenantTransferOffsetError{Offset: offset, Size: size}
	}
	end := min(offset+TenantTransferChunkBytes, size)
	chunk := &TenantExportChunk{Data: append([]byte(nil), t.data[offset:end]...), EOF: end == size}
	if chunk.EOF {
		delete(s.sessions.open, transferID)
	}
	return chunk, nil
}

// BeginTenantImport implements TenantTransferSessionServicer.
func (s *BackupService) BeginTenantImport(ctx context.Context, opts ImportTenantOptions) (string, error) {
	if len(opts.Bundle) != 0 {
		return "", &TenantTransferInlineBundleError{}
	}
	if !validImportIsolation(opts.Isolation) {
		return "", &TenantImportIsolationError{Isolation: opts.Isolation}
	}
	s.transfer.mu.RLock()
	dst := s.transfer.dst
	s.transfer.mu.RUnlock()
	if dst == nil {
		return "", &TenantTransferNotConfiguredError{}
	}
	node := s.transferNode()
	s.sessions.mu.Lock()
	defer s.sessions.mu.Unlock()
	return s.openLocked(&tenantTransferSession{owner: transferOwner(ctx), lastUsed: s.transferClock(), opts: opts}, node)
}

// AppendTenantImport implements TenantTransferSessionServicer.
func (s *BackupService) AppendTenantImport(ctx context.Context, transferID string, seq uint64, chunk []byte) error {
	if len(chunk) == 0 || len(chunk) > TenantTransferChunkBytes {
		return &TenantTransferChunkError{Size: len(chunk)}
	}
	if err := s.routeTransfer(transferID); err != nil {
		return err
	}
	s.sessions.mu.Lock()
	defer s.sessions.mu.Unlock()
	t, err := s.lookupLocked(ctx, transferID, false, s.transferClock())
	if err != nil {
		return err
	}
	if t.nextSeq > 0 && seq == t.nextSeq-1 {
		if bytes.Equal(chunk, t.last) {
			return nil
		}
		return &TenantTransferSequenceError{TransferID: transferID, Want: t.nextSeq, Got: seq}
	}
	if seq != t.nextSeq {
		return &TenantTransferSequenceError{TransferID: transferID, Want: t.nextSeq, Got: seq}
	}
	if maxBytes := s.transferCap(); int64(len(t.data))+int64(len(chunk)) > maxBytes {
		delete(s.sessions.open, transferID)
		return &TenantTransferTooLargeError{Max: maxBytes}
	}
	t.data = append(t.data, chunk...)
	t.last = append(t.last[:0], chunk...)
	t.nextSeq++
	return nil
}

// CommitTenantImport implements TenantTransferSessionServicer.
func (s *BackupService) CommitTenantImport(ctx context.Context, transferID string) (*TenantImportResult, error) {
	if err := s.routeTransfer(transferID); err != nil {
		return nil, err
	}
	s.sessions.mu.Lock()
	t, err := s.lookupLocked(ctx, transferID, false, s.transferClock())
	if err == nil {
		delete(s.sessions.open, transferID)
	}
	s.sessions.mu.Unlock()
	if err != nil {
		return nil, err
	}
	opts := t.opts
	opts.Bundle = t.data
	return s.ImportTenantBundle(ctx, opts)
}

// AbortTenantImport implements TenantTransferSessionServicer. It
// releases an export transfer too.
func (s *BackupService) AbortTenantImport(ctx context.Context, transferID string) error {
	if err := s.routeTransfer(transferID); err != nil {
		return err
	}
	s.sessions.mu.Lock()
	defer s.sessions.mu.Unlock()
	now := s.transferClock()
	s.sweepLocked(now)
	t, ok := s.sessions.open[transferID]
	if !ok || t.owner != transferOwner(ctx) {
		return &TenantTransferNotFoundError{TransferID: transferID}
	}
	delete(s.sessions.open, transferID)
	return nil
}

// openTenantTransfers counts the live transfers (tests).
// transferNode returns the identity this node is known by in the cluster
// (database.Manager.LocalNode, its Raft address), which binds the
// transfers it opens to it; "" on a standalone node, whose transfer IDs
// are unbound.
func (s *BackupService) transferNode() string {
	s.transfer.mu.RLock()
	src := s.transfer.src
	s.transfer.mu.RUnlock()
	if n, ok := src.(interface{ transferNode() string }); ok {
		return n.transferNode()
	}
	return ""
}

// transferNode returns the database manager's cluster identity.
func (s *TenantTransferStore) transferNode() string {
	if n, ok := s.dbs.(interface{ LocalNode() string }); ok {
		return n.LocalNode()
	}
	return ""
}

// transferIDNode returns the node a transfer ID is bound to, or "" for an
// unbound or malformed ID.
func transferIDNode(id string) string {
	_, enc, ok := strings.Cut(id, ".")
	if !ok {
		return ""
	}
	node, err := base64.RawURLEncoding.DecodeString(enc)
	if err != nil {
		return ""
	}
	return string(node)
}

// routeTransfer refuses a transfer ID bound to another node with the
// refusal of a database held on one node (placement.NotAReplicaError,
// LocalBinding), whose one replica is the transfer's owner: each
// transport's replica forwarding sends the call there, so a transfer an
// export forwarded to another replica opened is read through the endpoint
// the client began it on. An ID bound to this node, or unbound, is looked
// up here.
func (s *BackupService) routeTransfer(id string) error {
	owner := transferIDNode(id)
	if owner == "" {
		return nil
	}
	local := s.transferNode()
	if local == "" || owner == local {
		return nil
	}
	return &placement.NotAReplicaError{NodeID: local, Replicas: []placement.Replica{{NodeID: owner, RaftAddr: owner}}}
}

func (s *BackupService) openTenantTransfers() int {
	s.sessions.mu.Lock()
	defer s.sessions.mu.Unlock()
	s.sweepLocked(s.transferClock())
	return len(s.sessions.open)
}

// stagedTenantImport returns a copy of an import transfer's staged bytes
// (tests).
func (s *BackupService) stagedTenantImport(transferID string) []byte {
	s.sessions.mu.Lock()
	defer s.sessions.mu.Unlock()
	t, ok := s.sessions.open[transferID]
	if !ok {
		return nil
	}
	return append([]byte(nil), t.data...)
}

// Tenant export and import (SPEC row tenant-export-import).
//
// ExportTenant writes every database a tenant owns into ONE bundle, sealed
// with the same envelope the shard backup uses (prepareEnvelope,
// encryptShard, sealManifest): a fresh per-bundle DEK wrapped under a KEK a
// keywrap.Provider names, each database's snapshot encrypted under that DEK
// with AAD binding it to the bundle, the tenant and the database name, and
// a manifest naming each database and the SHA-256 digest of its stored
// bytes, sealed under the DEK. The manifest's AEAD tag is bound (through
// its AAD) to every header field of the bundle, including the wrapped DEK,
// and the manifest's digests cover every database payload, so no byte of
// an encoded bundle can change without ImportTenant refusing it. The
// exporting deployment then signs the manifest, AAD included, with its
// hybrid ML-DSA-65 + Ed25519 key (tenant_bundle_signing.go), and
// ImportTenant accepts only a bundle whose signer is in the importing
// deployment's trust set. A bundle is never plaintext and there is no
// option for one: a tenant's data leaves only under a key the caller names
// (DS-11434: a tenant backup stays under the tenant key, never plaintext).
//
// ImportTenant verifies the whole bundle -- framing, format version, DEK
// unwrap, manifest, the exact database set, and every database's digest
// and AEAD tag -- BEFORE it creates the tenant or writes any database, so
// a tampered or truncated bundle writes nothing.

// tenantBundleFormatVersion is the encoded bundle's format version.
const tenantBundleFormatVersion uint32 = 1

// tenantBundleMagic opens every encoded tenant bundle.
const tenantBundleMagic = "QRDB-TENANT-BUNDLE"

// TenantDatabaseSource reads a tenant's databases for ExportTenant.
type TenantDatabaseSource interface {
	// ListTenantDatabases returns the names of every database tenantID owns.
	ListTenantDatabases(ctx context.Context, tenantID string) ([]string, error)
	// SnapshotTenantDatabase returns a point-in-time snapshot of one of
	// tenantID's databases.
	SnapshotTenantDatabase(ctx context.Context, tenantID, database string) ([]byte, error)
}

// TenantImportTarget writes an imported tenant for ImportTenant.
type TenantImportTarget interface {
	// CreateImportedTenant creates the tenant on the given isolation rung
	// with its first admin, named by firstAdmin exactly as a tenant create
	// names it (OnboardTenantRequest; its ID, Name and IsolationType are
	// the import's), and runs restore while the tenant is still
	// provisioning: the tenant becomes active only once restore returns
	// nil. When restore fails, the create is undone (never deleted, which
	// would retire the tenant ID) and its error returned. It refuses,
	// before creating anything, a deployment that cannot undo a create.
	// It returns the create's answer; one whose Admin names no username
	// reports no admin. When restore returned nil but the tenant then
	// failed to activate, discard (when not nil) removes what restore
	// wrote before the create is undone: a tenant with databases left
	// cannot be undone, and would hold its ID.
	CreateImportedTenant(ctx context.Context, tenantID, name string, isolation tenant.IsolationType, firstAdmin *OnboardTenantRequest, restore, discard func(ctx context.Context) error) (*OnboardTenantResult, error)
	// RestoreTenantDatabase writes one database's snapshot into the
	// tenant being created. A restore that fails undoes what it wrote.
	RestoreTenantDatabase(ctx context.Context, tenantID, database string, data []byte) error
	// DropImportedDatabases drops the named databases, the ones this
	// import's restores created, and no other database of the tenant.
	DropImportedDatabases(ctx context.Context, tenantID string, databases []string) error
}

// ExportTenantOptions selects the tenant and the key a bundle is sealed under.
type ExportTenantOptions struct {
	TenantID   string
	TenantName string
	// Isolation is the tenant's isolation rung on the source deployment,
	// recorded in the manifest for the importer's information.
	Isolation tenant.IsolationType
	// KeyProviderID names the keywrap.Provider that wraps the bundle DEK;
	// defaults to keywrap.SoftwareProviderID.
	KeyProviderID string
	// KeyRef is the KEK reference the provider resolves (the tenant's
	// key). Required: a tenant bundle is never plaintext.
	KeyRef string
}

// TenantExportResult is what ExportTenant returns.
type TenantExportResult struct {
	BundleID  string
	Databases []string // sorted
	// Bundle is the encoded, sealed bundle (DecodeTenantBundle reads it).
	Bundle []byte
}

// ImportTenantOptions selects the bundle and the isolation rung the
// imported tenant is created on.
type ImportTenantOptions struct {
	Bundle []byte
	// Isolation is the rung the tenant is created on: one of
	// tenant.IsolationPrefix, IsolationBarrier, IsolationVolume or
	// IsolationRaft. Required.
	Isolation tenant.IsolationType
	// DecryptionKeyRef overrides the bundle's recorded KeyRef (the key
	// has another name on the importing deployment). The provider is
	// always the one the bundle names.
	DecryptionKeyRef string
	// FirstAdmin names the imported tenant's first admin, with the same
	// input a tenant create takes (OnboardTenantRequest: AdminUsername,
	// one of AdminCSRPEM and AdminCertPEM, AdminChainPEM, TrustAnchorsPEM,
	// the optional SO, BarrierAutoUnseal and VolumePool). Its ID, Name and
	// IsolationType are ignored: the bundle names the tenant and Isolation
	// its rung. Nothing about the admin is read from the bundle.
	FirstAdmin *OnboardTenantRequest
}

// TenantImportResult is what ImportTenant returns.
type TenantImportResult struct {
	BundleID  string
	TenantID  string
	Isolation tenant.IsolationType
	Databases []string // sorted
	// Admin is the imported tenant's first admin, as a tenant create
	// answers it; nil when the target reports none.
	Admin *TenantAdminCredential
	// SO is the tenant's security officer when FirstAdmin named one.
	SO *TenantAdminCredential
}

// tenantBundleDatabase is one manifest entry.
type tenantBundleDatabase struct {
	Name   string `json:"name"`
	Digest string `json:"digest"` // hex SHA-256 of the stored (ciphertext) bytes
}

// tenantBundleManifest is the bundle's sealed manifest.
type tenantBundleManifest struct {
	FormatVersion   uint32                 `json:"format_version"`
	Algorithm       string                 `json:"algorithm"`
	BundleID        string                 `json:"bundle_id"`
	TenantID        string                 `json:"tenant_id"`
	TenantName      string                 `json:"tenant_name"`
	SourceIsolation string                 `json:"source_isolation,omitempty"`
	ProviderID      string                 `json:"provider_id"`
	KeyRef          string                 `json:"key_ref"`
	Databases       []tenantBundleDatabase `json:"databases"` // sorted by Name
}

// tenantBundleEntry is one database payload in an encoded bundle.
type tenantBundleEntry struct {
	Name   string
	Stored []byte // nonce-prepended ciphertext
}

// TenantBundle is a decoded tenant bundle. Nothing in it is trusted until
// ImportTenant has authenticated it.
type TenantBundle struct {
	FormatVersion  uint32
	BundleID       string
	TenantID       string
	ProviderID     string
	KeyRef         string
	WrappedDEK     []byte
	SealedManifest []byte
	// SignerPublicKey is the exporting deployment's hybrid public key and
	// Signature its signature over buildTenantBundleSignedMessage.
	SignerPublicKey []byte
	Signature       []byte
	Databases       []tenantBundleEntry
}

// TenantExportKeyRequiredError refuses an export with no KEK reference.
type TenantExportKeyRequiredError struct{}

func (e *TenantExportKeyRequiredError) Error() string {
	return "service: a tenant export needs a key reference: a tenant bundle is never plaintext"
}

// tenantExportPolicySource is a TenantDatabaseSource that answers
// whether a tenant's export is bound by strict isolation.
// TenantTransferStore implements it.
type tenantExportPolicySource interface {
	TenantExportStrict(ctx context.Context, tenantID string) (bool, error)
}

// tenantExportKeySource is a TenantDatabaseSource that resolves a tenant's
// own key-encryption key: the key-wrap provider and key reference the
// tenant's DEK keyring wraps its current version under. A strict tenant's
// bundle DEK is wrapped through it, never through a provider the caller
// names, so a key file of the tenant's name in another key directory (the
// backup key directory) never seals it. TenantTransferStore implements it.
type tenantExportKeySource interface {
	tenantExportKey(ctx context.Context, tenantID string) (keywrap.Provider, string, error)
}

// tenantKeyEnvelope wraps a fresh bundle DEK under the tenant's own
// key-encryption key, resolved through src. An export whose binding to
// that key cannot be established, or whose requested reference wantRef is
// not the reference the keyring's current version wraps under (the tenant
// ID by default, or the one dek.WithKeyRef configures), is refused.
func tenantKeyEnvelope(ctx context.Context, src tenantExportKeySource, tenantID, wantRef string) (*envelopeSetup, error) {
	provider, keyRef, err := src.tenantExportKey(ctx, tenantID)
	if err != nil || provider == nil || keyRef != wantRef {
		return nil, &TenantExportStrictKeyError{TenantID: tenantID}
	}
	dek := make([]byte, dekLength)
	if _, err := io.ReadFull(rand.Reader, dek); err != nil {
		return nil, &BackupCreateError{Err: err}
	}
	defer secure.Wipe(dek)
	gcm, err := newShardGCM(dek)
	if err != nil {
		return nil, &BackupCreateError{Err: err}
	}
	wrappedDEK, err := provider.Wrap(ctx, keyRef, dek)
	if err != nil {
		return nil, &BackupDecryptionFailedError{Err: err}
	}
	return &envelopeSetup{
		gcm:        gcm,
		providerID: provider.ProviderID(),
		keyRef:     keyRef,
		wrappedDEK: wrappedDEK,
	}, nil
}

// TenantExportStrictKeyError refuses the export of a strict tenant (its
// effective isolation policy is strict) sealed under a key that is not
// the tenant's own: a strict tenant's bundle stays encrypted under the
// tenant's key, never under an operator's (DS-11434). The tenant's own
// key is the key-encryption key its DEK keyring wraps under, referenced
// by the tenant ID. The key reference the caller gave is not repeated.
type TenantExportStrictKeyError struct {
	TenantID string
}

func (e *TenantExportStrictKeyError) Error() string {
	return "service: tenant " + e.TenantID + " is strictly isolated: its export must be sealed under the tenant's own key (key reference " +
		e.TenantID + "), never an operator's"
}

// TenantExportEmptyTenantError refuses an export with no tenant ID.
type TenantExportEmptyTenantError struct{}

func (e *TenantExportEmptyTenantError) Error() string {
	return "service: a tenant export needs a tenant id"
}

// TenantExportError wraps a failure reading the tenant's databases.
type TenantExportError struct {
	TenantID string
	Database string
	Err      error
}

func (e *TenantExportError) Error() string {
	msg := "service: export of tenant " + e.TenantID
	if e.Database != "" {
		msg += " database " + e.Database
	}
	return msg + " failed: " + e.Err.Error()
}

func (e *TenantExportError) Unwrap() error { return e.Err }

// TenantBundleMalformedError refuses a bundle whose framing does not
// decode: truncated, trailing bytes, a bad magic, or a duplicate database.
type TenantBundleMalformedError struct {
	Reason string
}

func (e *TenantBundleMalformedError) Error() string {
	return "service: tenant bundle is malformed: " + e.Reason
}

// TenantBundleVersionError refuses a bundle format this build does not read.
type TenantBundleVersionError struct {
	FormatVersion uint32
}

func (e *TenantBundleVersionError) Error() string {
	return "service: tenant bundle format version " + strconv.FormatUint(uint64(e.FormatVersion), 10) + " is not supported"
}

// TenantBundleTamperedError refuses a bundle that fails authentication: its
// manifest does not open, disagrees with the bundle header, or a database
// is missing, extra, or fails its digest or AEAD tag. "Wrong key" and
// "tampered" are deliberately not told apart beyond this.
type TenantBundleTamperedError struct {
	BundleID string
	Database string
}

func (e *TenantBundleTamperedError) Error() string {
	msg := "service: tenant bundle " + e.BundleID + " failed to authenticate"
	if e.Database != "" {
		msg += " at database " + e.Database
	}
	return msg
}

// TenantImportIsolationError refuses an import onto a rung that does not exist.
type TenantImportIsolationError struct {
	Isolation tenant.IsolationType
}

func (e *TenantImportIsolationError) Error() string {
	return "service: tenant import needs an isolation rung (prefix, barrier, volume or raft), got " + strconv.Quote(string(e.Isolation))
}

// TenantImportError wraps an operational failure writing a verified bundle.
type TenantImportError struct {
	TenantID string
	Database string
	Err      error
}

func (e *TenantImportError) Error() string {
	msg := "service: import of tenant " + e.TenantID
	if e.Database != "" {
		msg += " database " + e.Database
	}
	return msg + " failed: " + e.Err.Error()
}

func (e *TenantImportError) Unwrap() error { return e.Err }

// TenantImportRollbackError reports that undoing a failed import failed
// too, so part of the tenant may remain on the target. ImportTenant joins
// it to the error that made the import fail.
type TenantImportRollbackError struct {
	TenantID string
	Err      error
}

func (e *TenantImportRollbackError) Error() string {
	return "service: undoing the failed import of tenant " + e.TenantID + " failed: " + e.Err.Error()
}

func (e *TenantImportRollbackError) Unwrap() error { return e.Err }

// TenantImportUndoUnavailableError refuses an import onto a target whose
// tenant service cannot undo a create. A failed import is rolled back by
// that undo, which leaves the tenant ID free for a retry; deleting the
// tenant instead would retire the ID, so nothing is created at all.
type TenantImportUndoUnavailableError struct {
	TenantID string
	// Err is why the undo is unavailable, when the service said.
	Err error
}

func (e *TenantImportUndoUnavailableError) Error() string {
	msg := "service: import of tenant " + e.TenantID + " refused: the target's tenant service cannot undo a create, so a failed import could not be rolled back"
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

func (e *TenantImportUndoUnavailableError) Unwrap() error { return e.Err }

// TenantImportRestoreSkippedError reports that the target's onboarding
// activated the tenant without running the import's restore. The create
// was undone.
type TenantImportRestoreSkippedError struct {
	TenantID string
}

func (e *TenantImportRestoreSkippedError) Error() string {
	return "service: import of tenant " + e.TenantID + " refused: the onboarding activated the tenant without restoring its databases"
}

// TenantImportSelfManagedBarrierError refuses, before anything is created,
// an import onto a dedicated rung (barrier, volume, raft) whose barrier
// would be self-managed. Such a barrier is created sealed and
// uninitialised, so the bundle could not be restored into it until the
// tenant admin initialises it with their own unseal material. That needs a
// staged import (create the tenant and return its first-admin credential,
// then restore after the admin initialises the barrier), which is not
// offered: import with barrier auto-unseal instead.
type TenantImportSelfManagedBarrierError struct {
	TenantID  string
	Isolation tenant.IsolationType
}

func (e *TenantImportSelfManagedBarrierError) Error() string {
	return "service: import of tenant " + e.TenantID + " onto " + string(e.Isolation) +
		" isolation refused: a self-managed barrier is sealed until its admin initialises it, which needs a staged import" +
		" (create, initialise the barrier, then restore) that is not supported; import with barrier auto-unseal"
}

// dedicatedIsolation reports whether iso gives a tenant its own barrier.
func dedicatedIsolation(iso tenant.IsolationType) bool {
	switch iso {
	case tenant.IsolationBarrier, tenant.IsolationVolume, tenant.IsolationRaft:
		return true
	}
	return false
}

// validImportIsolation reports whether iso is a rung of the tenant model.
func validImportIsolation(iso tenant.IsolationType) bool {
	switch iso {
	case tenant.IsolationPrefix, tenant.IsolationBarrier, tenant.IsolationVolume, tenant.IsolationRaft:
		return true
	}
	return false
}

// buildTenantManifestAAD binds the sealed manifest to every header field
// of the bundle, the wrapped DEK included.
func buildTenantManifestAAD(b *TenantBundle) []byte {
	var buf bytes.Buffer
	writeLenPrefixed(&buf, []byte("qrdb-tenant-bundle-manifest"))
	var versionBuf [4]byte
	binary.BigEndian.PutUint32(versionBuf[:], b.FormatVersion)
	writeLenPrefixed(&buf, versionBuf[:])
	writeLenPrefixed(&buf, []byte(b.BundleID))
	writeLenPrefixed(&buf, []byte(b.TenantID))
	writeLenPrefixed(&buf, []byte(b.ProviderID))
	writeLenPrefixed(&buf, []byte(b.KeyRef))
	writeLenPrefixed(&buf, b.WrappedDEK)
	return buf.Bytes()
}

// buildTenantDatabaseAAD binds one database payload to its bundle, tenant
// and name.
func buildTenantDatabaseAAD(bundleID, tenantID, database string, formatVersion uint32) []byte {
	var buf bytes.Buffer
	writeLenPrefixed(&buf, []byte("qrdb-tenant-bundle-database"))
	var versionBuf [4]byte
	binary.BigEndian.PutUint32(versionBuf[:], formatVersion)
	writeLenPrefixed(&buf, versionBuf[:])
	writeLenPrefixed(&buf, []byte(bundleID))
	writeLenPrefixed(&buf, []byte(tenantID))
	writeLenPrefixed(&buf, []byte(database))
	return buf.Bytes()
}

// ExportTenant seals every database src lists for opts.TenantID into one
// bundle (see the package comment above for the format).
func (s *BackupService) ExportTenant(ctx context.Context, src TenantDatabaseSource, opts ExportTenantOptions) (*TenantExportResult, error) {
	if opts.TenantID == "" {
		return nil, &TenantExportEmptyTenantError{}
	}
	if opts.KeyRef == "" {
		return nil, &TenantExportKeyRequiredError{}
	}
	// A node without a signing key cannot export at all; this reads no
	// data and uses no key, so it runs before the tenant lookup.
	if s.bundleSigner == nil {
		return nil, &TenantExportSigningKeyRequiredError{}
	}
	// A strict tenant's bundle is sealed under the tenant's own key or not
	// at all, decided before any key is used or any data read. The key is
	// the one the tenant's DEK keyring wraps under, resolved through src;
	// the caller's provider and key directory are never consulted for it.
	strict := false
	if policy, ok := src.(tenantExportPolicySource); ok {
		var err error
		strict, err = policy.TenantExportStrict(ctx, opts.TenantID)
		if err != nil {
			return nil, &TenantExportError{TenantID: opts.TenantID, Err: err}
		}
	}
	var env *envelopeSetup
	if strict {
		keySrc, ok := src.(tenantExportKeySource)
		if !ok {
			return nil, &TenantExportStrictKeyError{TenantID: opts.TenantID}
		}
		sealed, err := tenantKeyEnvelope(ctx, keySrc, opts.TenantID, opts.KeyRef)
		if err != nil {
			return nil, err
		}
		env = sealed
	} else {
		sealed, err := s.prepareEnvelope(ctx, BackupOptions{KeyProviderID: opts.KeyProviderID, KeyRef: opts.KeyRef})
		if err != nil {
			return nil, err
		}
		env = sealed
	}

	names, err := src.ListTenantDatabases(ctx, opts.TenantID)
	if err != nil {
		return nil, &TenantExportError{TenantID: opts.TenantID, Err: err}
	}
	names = append([]string(nil), names...)
	sort.Strings(names)
	for i := 1; i < len(names); i++ {
		if names[i] == names[i-1] {
			return nil, &TenantExportError{TenantID: opts.TenantID, Database: names[i], Err: errors.New("database listed twice")}
		}
	}

	bundle := &TenantBundle{
		FormatVersion: tenantBundleFormatVersion,
		BundleID:      s.idGen(),
		TenantID:      opts.TenantID,
		ProviderID:    env.providerID,
		KeyRef:        env.keyRef,
		WrappedDEK:    env.wrappedDEK,
	}
	manifest := &tenantBundleManifest{
		FormatVersion:   bundle.FormatVersion,
		Algorithm:       manifestAlgorithm,
		BundleID:        bundle.BundleID,
		TenantID:        opts.TenantID,
		TenantName:      opts.TenantName,
		SourceIsolation: string(opts.Isolation),
		ProviderID:      bundle.ProviderID,
		KeyRef:          bundle.KeyRef,
		Databases:       make([]tenantBundleDatabase, 0, len(names)),
	}
	var built int64
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return nil, &TenantExportError{TenantID: opts.TenantID, Err: err}
		}
		data, err := src.SnapshotTenantDatabase(withTenantSnapshotBudget(ctx, s.transferCap()-built), opts.TenantID, name)
		var tooLarge *RangeResultTooLargeError
		if errors.As(err, &tooLarge) {
			return nil, &TenantExportError{TenantID: opts.TenantID, Database: name, Err: &TenantTransferTooLargeError{Max: s.transferCap()}}
		}
		if err != nil {
			return nil, &TenantExportError{TenantID: opts.TenantID, Database: name, Err: err}
		}
		aad := buildTenantDatabaseAAD(bundle.BundleID, opts.TenantID, name, bundle.FormatVersion)
		stored, err := encryptShard(env.gcm, aad, data)
		if err != nil {
			return nil, &TenantExportError{TenantID: opts.TenantID, Database: name, Err: err}
		}
		// The build stops at the transfer cap: a bundle over it is one no
		// client reads, and holding it costs the node its memory.
		if built += int64(len(stored)); built > s.transferCap() {
			return nil, &TenantExportError{TenantID: opts.TenantID, Database: name, Err: &TenantTransferTooLargeError{Max: s.transferCap()}}
		}
		bundle.Databases = append(bundle.Databases, tenantBundleEntry{Name: name, Stored: stored})
		manifest.Databases = append(manifest.Databases, tenantBundleDatabase{Name: name, Digest: shardDigest(stored)})
	}

	plain, err := json.Marshal(manifest)
	if err != nil {
		return nil, &TenantExportError{TenantID: opts.TenantID, Err: err}
	}
	sealed, err := encryptShard(env.gcm, buildTenantManifestAAD(bundle), plain)
	if err != nil {
		return nil, &TenantExportError{TenantID: opts.TenantID, Err: err}
	}
	bundle.SealedManifest = sealed
	bundle.SignerPublicKey = s.bundleSigner.PublicKey()
	sig, err := s.bundleSigner.sign(buildTenantBundleSignedMessage(bundle))
	if err != nil {
		return nil, &TenantExportError{TenantID: opts.TenantID, Err: err}
	}
	bundle.Signature = sig

	encoded, err := EncodeTenantBundle(bundle)
	if err != nil {
		return nil, &TenantExportError{TenantID: opts.TenantID, Err: err}
	}
	if int64(len(encoded)) > s.transferCap() {
		return nil, &TenantExportError{TenantID: opts.TenantID, Err: &TenantTransferTooLargeError{Max: s.transferCap()}}
	}
	return &TenantExportResult{
		BundleID:  bundle.BundleID,
		Databases: names,
		Bundle:    encoded,
	}, nil
}

// ImportTenant authenticates opts.Bundle in full and only then creates the
// tenant on opts.Isolation through dst and writes each database.
func (s *BackupService) ImportTenant(ctx context.Context, dst TenantImportTarget, opts ImportTenantOptions) (*TenantImportResult, error) {
	if !validImportIsolation(opts.Isolation) {
		return nil, &TenantImportIsolationError{Isolation: opts.Isolation}
	}
	bundle, err := DecodeTenantBundle(opts.Bundle)
	if err != nil {
		return nil, err
	}
	manifest, plaintexts, err := s.openTenantBundle(ctx, bundle, opts.DecryptionKeyRef)
	if err != nil {
		return nil, err
	}

	// The tenant's default database is restored last: it has no catalog
	// record to drop, so no restore may fail after it wrote its keys.
	order := make([]string, 0, len(manifest.Databases))
	implicit := false
	for _, db := range manifest.Databases {
		if db.Name == tenant.DefaultDatabase {
			implicit = true
			continue
		}
		order = append(order, db.Name)
	}
	if implicit {
		order = append(order, tenant.DefaultDatabase)
	}
	var restored []string
	restore := func(rctx context.Context) error {
		created := make([]string, 0, len(order))
		undo := func(database string, cause error) error {
			// The rollback runs even when ctx is what failed.
			if rbErr := dst.DropImportedDatabases(context.WithoutCancel(rctx), manifest.TenantID, created); rbErr != nil {
				cause = errors.Join(cause, &TenantImportRollbackError{TenantID: manifest.TenantID, Err: rbErr})
			}
			return &TenantImportError{TenantID: manifest.TenantID, Database: database, Err: cause}
		}
		for _, name := range order {
			if err := rctx.Err(); err != nil {
				return undo("", err)
			}
			if err := dst.RestoreTenantDatabase(rctx, manifest.TenantID, name, plaintexts[name]); err != nil {
				return undo(name, err)
			}
			created = append(created, name)
		}
		restored = created
		return nil
	}
	// A tenant that fails to activate after the restore completed has its
	// restored databases dropped, so its create can be undone.
	discard := func(dctx context.Context) error {
		return dst.DropImportedDatabases(dctx, manifest.TenantID, restored)
	}
	created, err := dst.CreateImportedTenant(ctx, manifest.TenantID, manifest.TenantName, opts.Isolation, opts.FirstAdmin, restore, discard)
	if err != nil {
		var restoreErr *TenantImportError
		if errors.As(err, &restoreErr) {
			return nil, &TenantImportError{TenantID: manifest.TenantID, Database: restoreErr.Database, Err: err}
		}
		return nil, &TenantImportError{TenantID: manifest.TenantID, Err: err}
	}
	names := append([]string(nil), restored...)
	sort.Strings(names)
	result := &TenantImportResult{
		BundleID:  bundle.BundleID,
		TenantID:  manifest.TenantID,
		Isolation: opts.Isolation,
		Databases: names,
	}
	if created != nil && created.Admin.Username != "" {
		admin := created.Admin
		result.Admin = &admin
		result.SO = created.SO
	}
	return result, nil
}

// openTenantBundle unwraps the bundle DEK, authenticates the manifest
// against the header, checks the exact database set, and verifies and
// decrypts every database. Nothing is written.
func (s *BackupService) openTenantBundle(ctx context.Context, b *TenantBundle, keyRefOverride string) (*tenantBundleManifest, map[string][]byte, error) {
	if b.FormatVersion != tenantBundleFormatVersion {
		return nil, nil, &TenantBundleVersionError{FormatVersion: b.FormatVersion}
	}
	// The signer is checked first: a bundle from outside the trust set
	// never reaches the key-wrap provider.
	if err := s.checkTenantBundleSignature(b); err != nil {
		return nil, nil, err
	}
	gcm, err := s.resolveDEK(ctx, &backupEntry{
		info:     BackupInfo{ID: b.BundleID},
		envelope: &BackupEnvelope{FormatVersion: envelopeFormatVersion, ProviderID: b.ProviderID, KeyRef: b.KeyRef, WrappedDEK: b.WrappedDEK},
	}, keyRefOverride)
	if err != nil {
		return nil, nil, err
	}
	tampered := &TenantBundleTamperedError{BundleID: b.BundleID}

	plain, err := decryptShard(gcm, buildTenantManifestAAD(b), b.SealedManifest)
	if err != nil {
		return nil, nil, tampered
	}
	var manifest tenantBundleManifest
	if err := json.Unmarshal(plain, &manifest); err != nil {
		return nil, nil, tampered
	}
	if manifest.FormatVersion != b.FormatVersion || manifest.Algorithm != manifestAlgorithm ||
		manifest.BundleID != b.BundleID || manifest.TenantID != b.TenantID ||
		manifest.ProviderID != b.ProviderID || manifest.KeyRef != b.KeyRef ||
		len(manifest.Databases) != len(b.Databases) {
		return nil, nil, tampered
	}

	plaintexts := make(map[string][]byte, len(b.Databases))
	for i, entry := range b.Databases {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		want := manifest.Databases[i]
		if entry.Name != want.Name || shardDigest(entry.Stored) != want.Digest {
			return nil, nil, &TenantBundleTamperedError{BundleID: b.BundleID, Database: entry.Name}
		}
		pt, err := decryptShard(gcm, buildTenantDatabaseAAD(b.BundleID, b.TenantID, entry.Name, b.FormatVersion), entry.Stored)
		if err != nil {
			return nil, nil, &TenantBundleTamperedError{BundleID: b.BundleID, Database: entry.Name}
		}
		plaintexts[entry.Name] = pt
	}
	return &manifest, plaintexts, nil
}

// EncodeTenantBundle frames b as: magic, then length-prefixed fields
// (format version, bundle ID, tenant ID, provider ID, key ref, wrapped
// DEK, sealed manifest, signer public key, signature, database count) and each database's name and
// stored bytes. The framing is canonical: DecodeTenantBundle refuses
// trailing bytes, so every byte of the encoding is either framing it
// checks or a field the manifest authenticates.
func EncodeTenantBundle(b *TenantBundle) ([]byte, error) {
	if err := checkTenantBundleFields(b); err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	buf.WriteString(tenantBundleMagic)
	var u32 [4]byte
	binary.BigEndian.PutUint32(u32[:], b.FormatVersion)
	writeLenPrefixed(&buf, u32[:])
	writeLenPrefixed(&buf, []byte(b.BundleID))
	writeLenPrefixed(&buf, []byte(b.TenantID))
	writeLenPrefixed(&buf, []byte(b.ProviderID))
	writeLenPrefixed(&buf, []byte(b.KeyRef))
	writeLenPrefixed(&buf, b.WrappedDEK)
	writeLenPrefixed(&buf, b.SealedManifest)
	writeLenPrefixed(&buf, b.SignerPublicKey)
	writeLenPrefixed(&buf, b.Signature)
	binary.BigEndian.PutUint32(u32[:], uint32(len(b.Databases)))
	writeLenPrefixed(&buf, u32[:])
	for _, db := range b.Databases {
		writeLenPrefixed(&buf, []byte(db.Name))
		writeLenPrefixed(&buf, db.Stored)
	}
	return buf.Bytes(), nil
}

// checkTenantBundleFields refuses a bundle with a field, or a database
// count, a 4-byte length prefix cannot frame.
func checkTenantBundleFields(b *TenantBundle) error {
	if uint64(len(b.Databases)) > maxLenPrefixedField {
		return &LenPrefixedFieldTooLargeError{Field: "database count", Size: uint64(len(b.Databases))}
	}
	fields := []struct {
		name string
		data []byte
	}{
		{"bundle id", []byte(b.BundleID)},
		{"tenant id", []byte(b.TenantID)},
		{"provider id", []byte(b.ProviderID)},
		{"key ref", []byte(b.KeyRef)},
		{"wrapped key", b.WrappedDEK},
		{"manifest", b.SealedManifest},
		{"signer public key", b.SignerPublicKey},
		{"signature", b.Signature},
	}
	for _, f := range fields {
		if err := lenPrefixedFits(f.name, f.data); err != nil {
			return err
		}
	}
	for _, db := range b.Databases {
		if err := lenPrefixedFits("database name", []byte(db.Name)); err != nil {
			return err
		}
		if err := lenPrefixedFits("database "+db.Name, db.Stored); err != nil {
			return err
		}
	}
	return nil
}

// tenantBundleReader reads EncodeTenantBundle's framing.
type tenantBundleReader struct {
	data []byte
	err  error
}

func (r *tenantBundleReader) field(what string) []byte {
	if r.err != nil {
		return nil
	}
	if len(r.data) < 4 {
		r.err = &TenantBundleMalformedError{Reason: "truncated before " + what}
		return nil
	}
	n := uint64(binary.BigEndian.Uint32(r.data[:4]))
	if n > uint64(len(r.data)-4) {
		r.err = &TenantBundleMalformedError{Reason: "truncated in " + what}
		return nil
	}
	// n fits the remaining length, so the end is an int without overflow.
	end := 4 + int(n)
	out := r.data[4:end]
	r.data = r.data[end:]
	return out
}

func (r *tenantBundleReader) uint32Field(what string) uint32 {
	f := r.field(what)
	if r.err != nil {
		return 0
	}
	if len(f) != 4 {
		r.err = &TenantBundleMalformedError{Reason: what + " is not 4 bytes"}
		return 0
	}
	return binary.BigEndian.Uint32(f)
}

// DecodeTenantBundle parses an encoded bundle's framing. It authenticates
// nothing: ImportTenant does that before trusting any field.
func DecodeTenantBundle(data []byte) (*TenantBundle, error) {
	if !bytes.HasPrefix(data, []byte(tenantBundleMagic)) {
		return nil, &TenantBundleMalformedError{Reason: "not a tenant bundle"}
	}
	r := &tenantBundleReader{data: data[len(tenantBundleMagic):]}
	b := &TenantBundle{}
	b.FormatVersion = r.uint32Field("format version")
	b.BundleID = string(r.field("bundle id"))
	b.TenantID = string(r.field("tenant id"))
	b.ProviderID = string(r.field("provider id"))
	b.KeyRef = string(r.field("key ref"))
	b.WrappedDEK = r.field("wrapped key")
	b.SealedManifest = r.field("manifest")
	b.SignerPublicKey = r.field("signer public key")
	b.Signature = r.field("signature")
	count := r.uint32Field("database count")
	if r.err != nil {
		return nil, r.err
	}
	// Each database takes at least two 4-byte length prefixes.
	if uint64(count) > uint64(len(r.data))/8 {
		return nil, &TenantBundleMalformedError{Reason: "database count exceeds the bundle"}
	}
	// Nothing is sized from the count: it is unverified, and an entry costs
	// far more in memory than its eight framing bytes. The table grows with
	// the entries actually read.
	seen := make(map[string]struct{})
	for i := uint32(0); i < count; i++ {
		name := string(r.field("database name"))
		stored := r.field("database " + name)
		if r.err != nil {
			return nil, r.err
		}
		if _, dup := seen[name]; dup {
			return nil, &TenantBundleMalformedError{Reason: "database " + strconv.Quote(name) + " appears twice"}
		}
		seen[name] = struct{}{}
		b.Databases = append(b.Databases, tenantBundleEntry{Name: name, Stored: stored})
	}
	if len(r.data) != 0 {
		return nil, &TenantBundleMalformedError{Reason: strconv.Itoa(len(r.data)) + " trailing bytes"}
	}
	return b, nil
}

// A tenant bundle is signed by the exporting deployment with a hybrid
// key: ML-DSA-65 (FIPS 204) and Ed25519 over the same message. Import
// accepts a bundle only when its signer's public key is in the importing
// deployment's trust set and BOTH signatures verify, so the bundle stays
// authentic while either scheme holds.
//
// The signed message is the manifest AAD (every header field, the wrapped
// DEK included), the sealed manifest, and the signer's public key. The
// manifest carries each database's digest, so the signature covers every
// byte of the bundle the manifest authenticates.

const (
	// tenantBundleSignatureContext is the ML-DSA context string and the
	// domain label of the signed message.
	tenantBundleSignatureContext = "qrdb-tenant-bundle-signature-v1"

	tenantBundleMLDSASeedSize = mldsa.PrivateKeySize
	// TenantBundleSigningKeySize is the size of an encoded signing key:
	// the ML-DSA-65 seed followed by the Ed25519 seed.
	TenantBundleSigningKeySize = tenantBundleMLDSASeedSize + ed25519.SeedSize
)

// tenantBundleMLDSAPublicKeySize is the size of an ML-DSA-65 public key.
var tenantBundleMLDSAPublicKeySize = len(mustTenantBundleMLDSAPublicKeySize())

func mustTenantBundleMLDSAPublicKeySize() []byte {
	sk, err := mldsa.NewPrivateKey(mldsa.MLDSA65(), make([]byte, tenantBundleMLDSASeedSize))
	if err != nil {
		panic("service: ML-DSA-65 unavailable: " + err.Error())
	}
	return sk.PublicKey().Bytes()
}

// TenantBundleSigner is the exporting deployment's tenant bundle signing
// key. It never leaves the deployment's configuration: bundles carry only
// its public key.
type TenantBundleSigner struct {
	pq  *mldsa.PrivateKey
	ed  ed25519.PrivateKey
	pub []byte
}

// GenerateTenantBundleSigner returns a new signing key from crypto/rand.
func GenerateTenantBundleSigner() (*TenantBundleSigner, error) {
	seed := make([]byte, TenantBundleSigningKeySize)
	if _, err := rand.Read(seed); err != nil {
		return nil, err
	}
	return ParseTenantBundleSigner(seed)
}

// ParseTenantBundleSigner decodes a signing key MarshalSigningKey encoded.
func ParseTenantBundleSigner(encoded []byte) (*TenantBundleSigner, error) {
	if len(encoded) != TenantBundleSigningKeySize {
		return nil, &TenantBundleKeyError{Reason: "a signing key is not " + strconv.Itoa(TenantBundleSigningKeySize) + " bytes"}
	}
	pq, err := mldsa.NewPrivateKey(mldsa.MLDSA65(), encoded[:tenantBundleMLDSASeedSize])
	if err != nil {
		return nil, &TenantBundleKeyError{Reason: "the ML-DSA-65 half of the signing key is refused"}
	}
	ed := ed25519.NewKeyFromSeed(encoded[tenantBundleMLDSASeedSize:])
	edPub, ok := ed.Public().(ed25519.PublicKey)
	if !ok {
		return nil, &TenantBundleKeyError{Reason: "the Ed25519 half of the signing key has no Ed25519 public key"}
	}
	pub := append(pq.PublicKey().Bytes(), edPub...)
	return &TenantBundleSigner{pq: pq, ed: ed, pub: pub}, nil
}

// MarshalSigningKey encodes the signing key for the deployment's key
// file. The bytes are secret.
func (s *TenantBundleSigner) MarshalSigningKey() []byte {
	return append(append([]byte(nil), s.pq.Bytes()...), s.ed.Seed()...)
}

// PublicKey returns the hybrid public key an importing deployment puts in
// its trust set: the ML-DSA-65 public key followed by the Ed25519 one.
func (s *TenantBundleSigner) PublicKey() []byte {
	return append([]byte(nil), s.pub...)
}

// sign returns the hybrid signature over msg: ML-DSA-65, then Ed25519.
func (s *TenantBundleSigner) sign(msg []byte) ([]byte, error) {
	pq, err := s.pq.SignDeterministic(msg, &mldsa.Options{Context: tenantBundleSignatureContext})
	if err != nil {
		return nil, err
	}
	return append(pq, ed25519.Sign(s.ed, msg)...), nil
}

// ParseTenantBundlePublicKey checks that pub is a hybrid public key
// PublicKey returns.
func ParseTenantBundlePublicKey(pub []byte) error {
	if len(pub) != tenantBundleMLDSAPublicKeySize+ed25519.PublicKeySize {
		return &TenantBundleKeyError{Reason: "a trusted public key is not " + strconv.Itoa(tenantBundleMLDSAPublicKeySize+ed25519.PublicKeySize) + " bytes"}
	}
	if _, err := mldsa.NewPublicKey(mldsa.MLDSA65(), pub[:tenantBundleMLDSAPublicKeySize]); err != nil {
		return &TenantBundleKeyError{Reason: "the ML-DSA-65 half of a trusted public key is refused"}
	}
	return nil
}

// verifyTenantBundleSignature reports whether sig is pub's hybrid
// signature over msg. Both halves must verify.
func verifyTenantBundleSignature(pub, msg, sig []byte) bool {
	if ParseTenantBundlePublicKey(pub) != nil {
		return false
	}
	pq, err := mldsa.NewPublicKey(mldsa.MLDSA65(), pub[:tenantBundleMLDSAPublicKeySize])
	if err != nil || len(sig) <= ed25519.SignatureSize {
		return false
	}
	split := len(sig) - ed25519.SignatureSize
	if mldsa.Verify(pq, msg, sig[:split], &mldsa.Options{Context: tenantBundleSignatureContext}) != nil {
		return false
	}
	return ed25519.Verify(ed25519.PublicKey(pub[tenantBundleMLDSAPublicKeySize:]), msg, sig[split:])
}

// buildTenantBundleSignedMessage is the message a bundle's signature
// covers.
func buildTenantBundleSignedMessage(b *TenantBundle) []byte {
	var buf bytes.Buffer
	writeLenPrefixed(&buf, []byte(tenantBundleSignatureContext))
	writeLenPrefixed(&buf, buildTenantManifestAAD(b))
	writeLenPrefixed(&buf, b.SealedManifest)
	writeLenPrefixed(&buf, b.SignerPublicKey)
	return buf.Bytes()
}

// WithTenantBundleSigning configures tenant bundle signing: signer signs
// every bundle ExportTenant writes (nil refuses export), and ImportTenant
// accepts only bundles signed by a key in trusted (empty refuses every
// import).
func WithTenantBundleSigning(signer *TenantBundleSigner, trusted [][]byte) BackupServiceOption {
	return func(s *BackupService) {
		s.bundleSigner = signer
		s.bundleTrust = make([][]byte, 0, len(trusted))
		for _, pub := range trusted {
			s.bundleTrust = append(s.bundleTrust, append([]byte(nil), pub...))
		}
	}
}

// LoadTenantBundleSigning reads the signing key and the trusted public
// keys from files inside keyDir, confined via *os.Root like every other
// backup key reference: each name is a bare file name, never a path. An
// empty signingKey leaves export unconfigured; no trust names leaves the
// trust set empty.
func LoadTenantBundleSigning(keyDir, signingKey string, trust []string) (*TenantBundleSigner, [][]byte, error) {
	if signingKey == "" && len(trust) == 0 {
		return nil, nil, nil
	}
	if keyDir == "" {
		return nil, nil, &BackupKeyDirNotConfiguredError{}
	}
	root, err := os.OpenRoot(keyDir)
	if err != nil {
		return nil, nil, &TenantBundleKeyError{Reason: "the key directory cannot be opened", Err: err}
	}
	defer func() { _ = root.Close() }()
	read := func(name string) ([]byte, error) {
		if name == "" || strings.ContainsAny(name, `/\`) || name == "." || name == ".." {
			return nil, &TenantBundleKeyError{Reason: "key file " + strconv.Quote(name) + " is not a bare file name"}
		}
		data, err := root.ReadFile(name)
		if err != nil {
			return nil, &TenantBundleKeyError{Reason: "key file " + strconv.Quote(name) + " cannot be read", Err: err}
		}
		return data, nil
	}
	var signer *TenantBundleSigner
	if signingKey != "" {
		data, err := read(signingKey)
		if err != nil {
			return nil, nil, err
		}
		if signer, err = ParseTenantBundleSigner(data); err != nil {
			return nil, nil, err
		}
	}
	trusted := make([][]byte, 0, len(trust))
	for _, name := range trust {
		pub, err := read(name)
		if err != nil {
			return nil, nil, err
		}
		if err := ParseTenantBundlePublicKey(pub); err != nil {
			return nil, nil, err
		}
		trusted = append(trusted, pub)
	}
	return signer, trusted, nil
}

// checkTenantBundleSignature refuses b unless its signer is trusted and
// its signature verifies.
func (s *BackupService) checkTenantBundleSignature(b *TenantBundle) error {
	if len(b.Signature) == 0 || len(b.SignerPublicKey) == 0 {
		return &TenantBundleSignatureError{BundleID: b.BundleID, Reason: TenantBundleUnsigned}
	}
	trusted := false
	for _, pub := range s.bundleTrust {
		if bytes.Equal(pub, b.SignerPublicKey) {
			trusted = true
			break
		}
	}
	if !trusted {
		return &TenantBundleSignatureError{BundleID: b.BundleID, Reason: TenantBundleUntrustedSigner}
	}
	if !verifyTenantBundleSignature(b.SignerPublicKey, buildTenantBundleSignedMessage(b), b.Signature) {
		return &TenantBundleSignatureError{BundleID: b.BundleID, Reason: TenantBundleBadSignature}
	}
	return nil
}

// Reasons a TenantBundleSignatureError gives.
const (
	TenantBundleUnsigned        = "the bundle is not signed"
	TenantBundleUntrustedSigner = "the bundle's signer is not in the trust set"
	TenantBundleBadSignature    = "the bundle's signature does not verify"
)

// TenantBundleSignatureError refuses an import whose bundle is unsigned,
// signed by a key outside the trust set, or carries a signature that does
// not verify. Nothing is written.
type TenantBundleSignatureError struct {
	BundleID string
	Reason   string
}

func (e *TenantBundleSignatureError) Error() string {
	return "service: tenant bundle " + e.BundleID + " refused: " + e.Reason
}

// TenantExportSigningKeyRequiredError refuses an export on a deployment
// with no tenant bundle signing key configured.
type TenantExportSigningKeyRequiredError struct{}

func (e *TenantExportSigningKeyRequiredError) Error() string {
	return "service: tenant export requires a tenant bundle signing key in the server configuration"
}

// TenantBundleKeyError reports a tenant bundle signing key or trusted
// public key that cannot be loaded. It never carries key bytes.
type TenantBundleKeyError struct {
	Reason string
	Err    error
}

func (e *TenantBundleKeyError) Error() string {
	msg := "service: tenant bundle key: " + e.Reason
	if e.Err != nil {
		var pathErr *os.PathError
		if errors.As(e.Err, &pathErr) {
			return msg + ": " + pathErr.Err.Error()
		}
		return msg + ": " + e.Err.Error()
	}
	return msg
}

func (e *TenantBundleKeyError) Unwrap() error { return e.Err }
