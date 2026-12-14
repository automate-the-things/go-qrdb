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
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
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
	// (tenantKeyringKEK). A store without it refuses every strict tenant's
	// export: the binding to the tenant's key cannot be established.
	kek func(ctx context.Context, tenantID string) (keywrap.Provider, string, error)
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
func (s *TenantTransferStore) databaseView(tenantID, name string) (MVCCKVServicer, KVServicer, error) {
	box := s.views.Load()
	if box == nil || box.views == nil {
		return nil, nil, &TenantTransferViewsNotInstalledError{}
	}
	name = viewDatabase(name)
	view, err := box.views.MVCCService(tenantID, name)
	var notMVCC *MVCCBackendRequiredError
	switch {
	case err == nil && view != nil:
		return view, view, nil
	case err != nil && !errors.As(err, &notMVCC):
		return nil, nil, err
	}
	kv, err := box.views.KVService(tenantID, name)
	if err != nil {
		return nil, nil, err
	}
	if kv == nil {
		return nil, nil, &TenantTransferViewsNotInstalledError{}
	}
	return nil, kv, nil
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

// tenantKeyringKEK resolves a tenant's own key-encryption key from its DEK
// keyring: status reports the keyring, and the current version's provider
// ID is looked up in registry, the key-wrap registry the keyring itself
// wraps through (the one confined to the DEK key directory). A keyring
// with no live current version names no key, and the export is refused.
func tenantKeyringKEK(status func(ctx context.Context, tenantID string) (*dek.Status, error), registry keywrap.Registry) func(ctx context.Context, tenantID string) (keywrap.Provider, string, error) {
	return func(ctx context.Context, tenantID string) (keywrap.Provider, string, error) {
		st, err := status(ctx, tenantID)
		if err != nil {
			return nil, "", err
		}
		for _, v := range st.Versions {
			if v.Version != st.Current || v.RetiredAt != nil || v.ProviderID == "" || v.KeyRef == "" {
				continue
			}
			provider, err := keywrap.Lookup(registry, v.ProviderID)
			if err != nil {
				return nil, "", err
			}
			return provider, v.KeyRef, nil
		}
		return nil, "", &TenantExportStrictKeyError{TenantID: tenantID}
	}
}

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
	// A raft-isolated tenant has no default database: every database is
	// its own shard, and none is placed under the default's empty name.
	if info.IsolationType == tenant.IsolationRaft {
		return names, nil
	}
	for _, name := range names {
		if name == tenant.DefaultDatabase {
			return names, nil
		}
	}
	// The tenant's default database has no catalog record: a client that
	// names no database writes it. It is listed when it holds a key or any
	// engine content (engineContent), so an export never drops it whole:
	// one holding engine content is then refused by SnapshotTenantDatabase.
	_, kv, err := s.databaseView(tenantID, tenant.DefaultDatabase)
	if err != nil {
		return nil, err
	}
	keys, err := kv.ListAll(tenant.WithTenantID(ctx, tenantID), "")
	if err != nil {
		return nil, err
	}
	if len(keys) > 0 {
		return append(names, tenant.DefaultDatabase), nil
	}
	box := s.views.Load()
	if box == nil {
		return nil, &TenantTransferViewsNotInstalledError{}
	}
	content, err := engineContent(ctx, box.views, tenantID, tenant.DefaultDatabase)
	if err != nil {
		return nil, err
	}
	if content != "" {
		names = append(names, tenant.DefaultDatabase)
	}
	return names, nil
}

// SnapshotTenantDatabase reads one of tenantID's databases whole.
func (s *TenantTransferStore) SnapshotTenantDatabase(ctx context.Context, tenantID, name string) ([]byte, error) {
	db, err := s.dbs.GetOwned(name, tenantID)
	var missing *database.NotFoundError
	implicit := err != nil && name == tenant.DefaultDatabase && errors.As(err, &missing)
	if err != nil && !implicit {
		return nil, err
	}
	// A remote database's data lives on another server, reached through a
	// connection the bundle does not carry: the destination could not
	// create it.
	if !implicit && db.Config().Mode == database.ModeRemote {
		return nil, &TenantDatabaseRemoteError{TenantID: tenantID, Database: name}
	}
	if err := s.refuseEngineContent(ctx, tenantID, name); err != nil {
		return nil, err
	}
	pairs, leases, err := s.snapshotPairs(ctx, tenantID, name)
	if err != nil {
		return nil, err
	}
	if implicit {
		return encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{ImplicitDefault: true, Leases: leases}, pairs)
	}
	cfg := db.Config()
	return encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{
		Backend:      cfg.Backend,
		Protocol:     cfg.Protocol,
		Mode:         cfg.Mode,
		StorageCodec: cfg.StorageCodec,
		DedicatedWAL: cfg.DedicatedWAL,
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
			resp, err := logs.ListLogs(tctx, &ListLogsRequest{TenantID: tenantID, Database: name})
			if err != nil && !engineNotServed(err) {
				return "", err
			}
			if err == nil && resp != nil {
				for _, id := range resp.Logs {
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
func (s *TenantTransferStore) CreateImportedTenant(ctx context.Context, tenantID, name string, isolation tenant.IsolationType, firstAdmin *OnboardTenantRequest, restore func(ctx context.Context) error) (*OnboardTenantResult, error) {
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
	req := *firstAdmin
	req.ID, req.Name, req.IsolationType = tenantID, name, isolation
	ran := false
	req.beforeActivate = func(context.Context, *tenant.TenantInfo) error {
		ran = true
		if restore == nil {
			return nil
		}
		// The restore is bounded by the import's own context, not by the
		// onboarding's budget: a large tenant takes longer than a create.
		return restore(ctx)
	}
	created, err := onboarding.OnboardTenant(ctx, &req)
	if err != nil {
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
	return created, nil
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
	if s.views.Load() == nil {
		return &TenantTransferViewsNotInstalledError{}
	}
	tctx := tenant.WithTenantID(ctx, tenantID)
	if cfg.ImplicitDefault {
		if name != tenant.DefaultDatabase {
			return &TenantDatabaseSnapshotError{Reason: "only the default database is implicit"}
		}
		info, err := s.tenants.GetTenant(ctx, tenantID)
		if err != nil {
			return err
		}
		if info.IsolationType == tenant.IsolationRaft {
			return &TenantDatabaseDefaultUnsupportedError{TenantID: tenantID, Isolation: info.IsolationType}
		}
		written, err := s.restorePairs(tctx, tenantID, name, cfg, pairs)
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
	mvcc, kv, err := s.databaseView(tenantID, name)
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
	_, kv, err := s.databaseView(tenantID, name)
	if err != nil {
		return err
	}
	var errs []error
	for _, key := range keys {
		if err := kv.Delete(tctx, key); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// grantSnapshotLeases grants, on the destination, one lease per lease the
// snapshot carries, for the TTL it had left at the export, and returns
// the source lease id -> granted id map. A destination with no MVCC view
// cannot attach a lease, and a leased key written without one would
// never expire, so it is refused.
func (s *TenantTransferStore) grantSnapshotLeases(ctx context.Context, tenantID, name string, mvcc MVCCKVServicer, leases map[int64]int64) (map[int64]int64, error) {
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
	for src, ttl := range leases {
		l, err := view.Grant(ctx, ttl)
		if err != nil {
			return nil, err
		}
		granted[src] = l.ID
	}
	return granted, nil
}

// snapshotPairs returns every key of (tenantID, name), sorted, read
// through the database's data-plane view (keys relative to its
// namespace), and the remaining TTL of every lease a key is attached to.
//
// Through an MVCC view the whole database is read at one pinned
// revision, so a concurrent multi-key write is either wholly in the
// snapshot or wholly out of it; a revision compacted under the read
// fails the export. A KV-only view (no MVCC state machine) has no
// revision to pin: a key listed and then gone fails the export with
// TenantDatabaseChangedError rather than being skipped.
//
// The internal records (time-series indexes, collection documents) are
// the database's data too, so nothing is filtered.
func (s *TenantTransferStore) snapshotPairs(ctx context.Context, tenantID, name string) ([]tenantDatabasePair, map[int64]int64, error) {
	mvcc, kv, err := s.databaseView(tenantID, name)
	if err != nil {
		return nil, nil, err
	}
	tctx := tenant.WithTenantID(ctx, tenantID)
	if mvcc == nil {
		pairs, err := snapshotKVPairs(tctx, kv, tenantID, name)
		return pairs, nil, err
	}
	rev, err := mvcc.CurrentRevision(tctx)
	if err != nil {
		return nil, nil, err
	}
	kvs, _, _, err := mvcc.Range(tctx, nil, []byte{tenantSnapshotKeyBound}, WithRevision(rev))
	if err != nil {
		return nil, nil, err
	}
	// The range's upper bound must be finite inside a namespace; a key
	// at or past it would be silently left behind.
	if beyond, err := mvcc.ListAll(tctx, string([]byte{tenantSnapshotKeyBound})); err != nil {
		return nil, nil, err
	} else if len(beyond) > 0 {
		return nil, nil, &TenantDatabaseSnapshotError{Reason: "a key begins with byte 0xff, past the snapshot's key range"}
	}
	pairs := make([]tenantDatabasePair, 0, len(kvs))
	var leases map[int64]int64
	for _, kv := range kvs {
		pairs = append(pairs, tenantDatabasePair{Key: kv.Key, Value: kv.Value, Lease: kv.LeaseID})
		if kv.LeaseID == 0 {
			continue
		}
		if leases == nil {
			leases = map[int64]int64{}
		}
		leases[kv.LeaseID] = 0
	}
	if len(leases) > 0 {
		view, err := s.leaseView(tenantID, name)
		if err != nil {
			return nil, nil, err
		}
		for id := range leases {
			l, err := view.TimeToLive(tctx, id)
			if err != nil || l == nil || l.RemainingTTL <= 0 {
				// The lease expired after the pinned revision: its keys
				// are gone, and the snapshot no longer matches the store.
				return nil, nil, &TenantDatabaseChangedError{TenantID: tenantID, Database: name}
			}
			leases[id] = l.RemainingTTL
		}
	}
	sort.Slice(pairs, func(i, j int) bool { return bytes.Compare(pairs[i].Key, pairs[j].Key) < 0 })
	return pairs, leases, nil
}

// tenantSnapshotKeyBound is the exclusive upper bound of the key range an
// MVCC snapshot reads.
const tenantSnapshotKeyBound = 0xff

// snapshotKVPairs reads every key of a KV-only view.
func snapshotKVPairs(ctx context.Context, view KVServicer, tenantID, name string) ([]tenantDatabasePair, error) {
	keys, err := view.ListAll(ctx, "")
	if err != nil {
		return nil, err
	}
	sort.Strings(keys)
	pairs := make([]tenantDatabasePair, 0, len(keys))
	for _, key := range keys {
		value, err := view.Get(ctx, key)
		if err != nil {
			var missing *KeyNotFoundError
			if errors.As(err, &missing) {
				return nil, &TenantDatabaseChangedError{TenantID: tenantID, Database: name}
			}
			return nil, err
		}
		pairs = append(pairs, tenantDatabasePair{Key: []byte(key), Value: value})
	}
	return pairs, nil
}

// dropDatabase drops one of the tenant's databases (tctx carries the
// tenant) through the provisioner when one is installed.
func (s *TenantTransferStore) dropDatabase(tctx context.Context, name string) error {
	if p := s.provisioner(); p != nil {
		return p.DropForTenant(tctx, name)
	}
	return s.dbs.DropForTenant(tctx, name)
}

// DropImportedDatabases drops the named databases of tenantID: the ones a
// failed import created. The tenant's other databases are never touched.
func (s *TenantTransferStore) DropImportedDatabases(ctx context.Context, tenantID string, names []string) error {
	tctx := tenant.WithTenantID(ctx, tenantID)
	var errs []error
	for _, name := range names {
		if name == tenant.DefaultDatabase {
			// The default database has no record to drop; its restore is
			// the last, and one that failed removed its own keys.
			continue
		}
		if err := s.dropDatabase(tctx, name); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// tenantDatabaseSnapshotVersion is the format version of a tenant
// database snapshot.
const tenantDatabaseSnapshotVersion = 4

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
	// ImplicitDefault marks the tenant's default database, which has no
	// catalog record: an import writes its keys without creating it.
	ImplicitDefault bool `json:"implicit_default,omitempty"`
	// Leases maps each lease a key is attached to (by its source id) to
	// the TTL in seconds it had left at the export.
	Leases map[int64]int64 `json:"leases,omitempty"`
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
		if ttl, ok := cfg.Leases[leaseID]; leaseID != 0 && (!ok || ttl <= 0) {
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
// bundle over the size cap; the transfer is released.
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

// openLocked registers t under a fresh ID, or refuses at the limit.
func (s *BackupService) openLocked(t *tenantTransferSession) (string, error) {
	s.sweepLocked(t.lastUsed)
	if len(s.sessions.open) >= TenantTransferMaxOpen {
		return "", &TenantTransferLimitError{Max: TenantTransferMaxOpen}
	}
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("service: tenant transfer id: %w", err)
	}
	id := hex.EncodeToString(raw[:])
	if s.sessions.open == nil {
		s.sessions.open = make(map[string]*tenantTransferSession)
	}
	s.sessions.open[id] = t
	return id, nil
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
func (s *BackupService) BeginTenantExport(ctx context.Context, opts ExportTenantOptions) (*TenantExportBegin, error) {
	res, err := s.ExportTenantBundle(ctx, opts)
	if err != nil {
		return nil, err
	}
	out := &TenantExportBegin{BundleID: res.BundleID, Databases: res.Databases, Size: uint64(len(res.Bundle))}
	if len(res.Bundle) <= TenantTransferChunkBytes {
		out.Bundle = res.Bundle
		return out, nil
	}
	s.sessions.mu.Lock()
	defer s.sessions.mu.Unlock()
	id, err := s.openLocked(&tenantTransferSession{owner: transferOwner(ctx), export: true, lastUsed: s.transferClock(), data: res.Bundle})
	if err != nil {
		return nil, err
	}
	out.TransferID = id
	return out, nil
}

// ReadTenantExport implements TenantTransferSessionServicer.
func (s *BackupService) ReadTenantExport(ctx context.Context, transferID string, offset uint64) (*TenantExportChunk, error) {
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
	s.sessions.mu.Lock()
	defer s.sessions.mu.Unlock()
	return s.openLocked(&tenantTransferSession{owner: transferOwner(ctx), lastUsed: s.transferClock(), opts: opts})
}

// AppendTenantImport implements TenantTransferSessionServicer.
func (s *BackupService) AppendTenantImport(ctx context.Context, transferID string, seq uint64, chunk []byte) error {
	if len(chunk) == 0 || len(chunk) > TenantTransferChunkBytes {
		return &TenantTransferChunkError{Size: len(chunk)}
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
