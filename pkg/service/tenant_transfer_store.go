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

package service

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/lock"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

const (
	// tenantImportTimeout bounds one import: the create, the restore of
	// every database and the activation. The onboarding's own budget is
	// sized for a create alone.
	tenantImportTimeout = 30 * time.Minute

	// tenantSnapshotPageKeys is how many keys one read of a snapshot
	// returns. Each read also counts the keys after its page, so a small
	// page costs more than it saves.
	tenantSnapshotPageKeys = 4096

	// tenantDatabaseSnapshotVersion is the version byte a database
	// snapshot begins with.
	tenantDatabaseSnapshotVersion = 1

	// leaseOwnerPrefix is where a database's lease view records which
	// database a lease belongs to. The key names the lease's id on the
	// source; the destination's view writes its own with each grant.
	leaseOwnerPrefix = InternalKeyPrefixSystem + "lease-owner/"

	// rowLockPrefix is where a database's SQL sessions record the row locks
	// they hold or wait for. It duplicates rowlock.Prefix, whose package
	// imports this one; TestTenantTransferStore_RowLockPrefix holds the
	// two equal.
	rowLockPrefix = InternalKeyPrefixSystem + "rowlock/"

	// importStampHolder marks a provision stamp as an import's.
	importStampHolder = "import"
)

// tenantSnapshotKeyEnd is past every key a client can write.
var tenantSnapshotKeyEnd = bytes.Repeat([]byte{0xff}, protocol.MaxClientKeyLength+1)

// tenantTransferTenants is the part of the tenant service a transfer reads.
type tenantTransferTenants interface {
	GetTenant(ctx context.Context, tenantID string) (*tenant.TenantInfo, error)
	// ProvisionCleanupRefused reports the provision fence of an id: a held
	// one is *tenant.ProvisionCleanupRefusedError.
	ProvisionCleanupRefused(ctx context.Context, tenantID string) error
}

// tenantTransferDatabases is the part of the database manager a transfer
// uses.
type tenantTransferDatabases interface {
	TenantDatabases(ctx context.Context, tenantID string) ([]string, error)
	GetOwned(name, tenantID string) (*database.Database, error)
	CreateForTenant(ctx context.Context, cfg database.DatabaseConfig) (*database.Database, error)
}

// tenantCatalogStamper stamps the store that holds a tenant's catalog
// records (database.KVCatalog).
type tenantCatalogStamper interface {
	StampProvision(ctx context.Context, tenantID string, stamp kvstore.Guard) error
}

// tenantTransferViews are the node's data-plane views of a (tenant,
// database) scope; Registry has every method.
type tenantTransferViews interface {
	KVService(tenantID, db string) (KVServicer, error)
	MVCCService(tenantID, db string) (MVCCKVServicer, error)
	LeaseService(tenantID, db string) (LeaseServicer, error)
	IndexService(tenantID, db string) (IndexServicer, error)
	TimeSeriesService(tenantID, db string) (TimeSeriesServicer, error)
	VectorService(tenantID, db string) (VectorServicer, error)
}

// TenantTransferStore is the node behind a tenant export and import: it
// hands out one tenant as a set of database snapshots (TenantDatabaseSource),
// and takes such a set in as a new tenant that is served only when all of it
// is there (TenantImportTarget).
//
// None of its methods checks a permission: the caller authorises the access
// to the tenant first.
//
// An import that fails after its tenant was recorded removes nothing. The
// tenant stays provisioning, and its record, its databases, their leases,
// the first admin and the provision fence stay where they are.
type TenantTransferStore struct {
	// Tenants is the tenant service the node's tenants are recorded in.
	Tenants tenantTransferTenants

	// Databases is the node's database manager.
	Databases tenantTransferDatabases

	// Catalog is the database catalog the manager records in, and
	// CatalogStore the store that catalog keeps the records of a tenant
	// without a home of its own in.
	Catalog      tenantCatalogStamper
	CatalogStore kvstore.AtomicKVStore

	// Onboarding is the node's tenant onboarding service. An import runs
	// its steps under a provision fence and a longer bound.
	Onboarding *TenantOnboardingService

	// Views are the node's data-plane views. Each view of a recorded
	// database carries that database's drop-fence guard on every write.
	Views tenantTransferViews

	// System is the raw KV of the system data group, which also serves the
	// default database of a tenant on a shared store.
	System ReclaimKV

	// Home returns the raw KV of the data group an isolated tenant's home
	// is in, or nil for a tenant without one. A nil Home means that the
	// node keeps no tenant homes.
	Home func(ctx context.Context, tenantID string) (ReclaimKV, error)

	// ExportKey returns the key a tenant's own keys are wrapped under, and
	// the reference it is addressed by. Every tenant's export is sealed under
	// it, except that of a system-managed tenant that is not strict. A nil
	// ExportKey, or one that cannot answer, refuses the export.
	ExportKey func(ctx context.Context, tenantID string) (keywrap.Provider, string, error)

	// Logs is the node's verifiable log service; nil when it serves none.
	Logs LogService
}

var (
	_ TenantDatabaseSource     = (*TenantTransferStore)(nil)
	_ TenantImportTarget       = (*TenantTransferStore)(nil)
	_ tenantExportPolicySource = (*TenantTransferStore)(nil)
	_ tenantExportKeySource    = (*TenantTransferStore)(nil)
)

// TenantDatabaseEngineContentError refuses the export of a database that
// holds content a snapshot does not carry.
type TenantDatabaseEngineContentError struct {
	TenantID string
	Database string
	// Content names what the database holds, such as "secondary indexes".
	Content string
}

func (e *TenantDatabaseEngineContentError) Error() string {
	return "service: tenant " + e.TenantID + " database " + e.Database + " holds " + e.Content +
		", which a tenant export does not carry"
}

// TenantDatabaseRemoteError refuses the export of a database whose data is
// on another server.
type TenantDatabaseRemoteError struct {
	TenantID string
	Database string
}

func (e *TenantDatabaseRemoteError) Error() string {
	return "service: tenant " + e.TenantID + " database " + e.Database +
		" is a remote database: its data is not on this server, so it cannot be exported"
}

// TenantDatabaseChangedError reports a database that changed while it was
// exported in a way one snapshot cannot show. The export can be run again.
type TenantDatabaseChangedError struct {
	TenantID string
	Database string
}

func (e *TenantDatabaseChangedError) Error() string {
	return "service: tenant " + e.TenantID + " database " + e.Database + " changed while it was exported; run the export again"
}

// TenantExportStrict reports whether the tenant's export is sealed only under
// the tenant's own key, which tenantExportKey returns. It is for every tenant,
// strict or not, except one: a system-managed tenant that is not strict has no
// key of its own that a bundle can rest on, and its request names the key. A
// policy that cannot be read is an error, never a "no".
//
// A sealed tenant is refused with tenant.ErrTenantSealed.
//
// The caller authorises the access to the tenant first.
func (s *TenantTransferStore) TenantExportStrict(ctx context.Context, tenantID string) (bool, error) {
	info, err := s.Tenants.GetTenant(ctx, tenantID)
	if err != nil {
		return false, err
	}
	if err := s.refuseSealedTenant(info); err != nil {
		return false, err
	}
	if !behindOwnBarrier(info.EffectiveIsolationType()) || !info.BarrierAutoUnseal {
		return true, nil
	}
	reader, ok := s.Tenants.(tenant.ClusterIsolationPolicyReader)
	if !ok {
		return false, &CapabilityUnsupportedError{Message: "service: the isolation policy of tenant " + tenantID + " cannot be read on this node"}
	}
	floor, err := reader.ClusterIsolationPolicy(ctx)
	if err != nil {
		return false, err
	}
	return tenant.EffectiveIsolationPolicy(floor, info.IsolationPolicy) == tenant.ClusterIsolationPolicyStrict, nil
}

// refuseSealedTenant returns tenant.ErrTenantSealed for a tenant whose barrier
// is sealed. The node's views refuse a sealed tenant before they look at the
// database, so the answer does not depend on which databases the tenant has: a
// sealed tenant without one is not taken for an empty tenant. Any other reason
// a view cannot be had is returned, since it leaves the seal unknown.
func (s *TenantTransferStore) refuseSealedTenant(info *tenant.TenantInfo) error {
	if !behindOwnBarrier(info.EffectiveIsolationType()) {
		return nil
	}
	_, err := s.Views.KVService(info.ID, viewDatabase(tenant.DefaultDatabase))
	if _, missing := errors.AsType[*DatabaseNotFoundError](err); missing {
		return nil
	}
	if sealed, ok := errors.AsType[*BarrierSealedError](err); ok && sealed.Database == "" {
		return tenant.ErrTenantSealed
	}
	if errors.Is(err, seal.ErrSealed) || errors.Is(err, seal.ErrTenantSealed) {
		return tenant.ErrTenantSealed
	}
	return err
}

// sealedDuringExport returns tenant.ErrTenantSealed in place of err, the
// failure of a read, when the tenant was sealed while it was read.
func (s *TenantTransferStore) sealedDuringExport(ctx context.Context, tenantID string, err error) error {
	info, lookupErr := s.Tenants.GetTenant(ctx, tenantID)
	if lookupErr == nil && errors.Is(s.refuseSealedTenant(info), tenant.ErrTenantSealed) {
		return tenant.ErrTenantSealed
	}
	return err
}

// tenantExportKey returns the tenant's own key, which its export is sealed
// under.
//
// The caller authorises the access to the tenant first.
func (s *TenantTransferStore) tenantExportKey(ctx context.Context, tenantID string) (keywrap.Provider, string, error) {
	if s.ExportKey == nil {
		return nil, "", &TenantExportStrictKeyError{TenantID: tenantID}
	}
	return s.ExportKey(ctx, tenantID)
}

// ListTenantDatabases names the tenant's databases: the ones its catalog
// records, and its default database when that holds content without a record.
// A sealed tenant is refused with tenant.ErrTenantSealed.
//
// The caller authorises the access to the tenant first.
func (s *TenantTransferStore) ListTenantDatabases(ctx context.Context, tenantID string) ([]string, error) {
	info, err := s.Tenants.GetTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	if err := s.refuseSealedTenant(info); err != nil {
		return nil, err
	}
	names, err := s.Databases.TenantDatabases(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	// Every database of a tenant on dedicated groups has a record.
	if slices.Contains(names, tenant.DefaultDatabase) || info.EffectiveIsolationType() == tenant.IsolationRaft {
		return names, nil
	}
	held, err := s.defaultDatabaseHeld(ctx, tenantID)
	if err != nil {
		return nil, s.sealedDuringExport(ctx, tenantID, err)
	}
	if !held {
		return names, nil
	}
	return append(slices.Clone(names), tenant.DefaultDatabase), nil
}

// defaultDatabaseHeld reports whether the tenant's default database, which
// has no record, holds anything.
func (s *TenantTransferStore) defaultDatabaseHeld(ctx context.Context, tenantID string) (bool, error) {
	kv, err := s.Views.KVService(tenantID, viewDatabase(tenant.DefaultDatabase))
	if err != nil {
		return false, err
	}
	keys, err := kv.ListAll(tenant.WithTenantID(ctx, tenantID), "")
	if err != nil || len(keys) > 0 {
		return len(keys) > 0, err
	}
	content, err := s.engineContent(ctx, tenantID, tenant.DefaultDatabase)
	return content != "", err
}

// SnapshotTenantDatabase returns the database's configuration, its keys and
// values, and the leases they are attached to. The keys and values are those
// of one revision: a write during the read is in the snapshot whole or not at
// all.
//
// A remote database, one under a barrier of its own, one in object storage,
// one with a held lock, and one that holds secondary indexes, time series,
// vectors or verifiable logs are refused. A tenant that is sealed, before the
// read or during it, is refused with tenant.ErrTenantSealed.
//
// The caller authorises the access to the tenant first.
func (s *TenantTransferStore) SnapshotTenantDatabase(ctx context.Context, tenantID, name string) ([]byte, error) {
	data, err := s.snapshotDatabase(ctx, tenantID, name)
	if err != nil {
		return nil, s.sealedDuringExport(ctx, tenantID, err)
	}
	return data, nil
}

func (s *TenantTransferStore) snapshotDatabase(ctx context.Context, tenantID, name string) ([]byte, error) {
	cfg, incarnation, err := s.exportedDatabase(tenantID, name)
	if err != nil {
		return nil, err
	}
	if err := s.refuseEngineContent(ctx, tenantID, name); err != nil {
		return nil, err
	}
	pairs, err := s.snapshotPairs(ctx, tenantID, name)
	if err != nil {
		return nil, err
	}
	if err := refuseHeldLocks(tenantID, name, pairs); err != nil {
		return nil, err
	}
	if cfg.Leases, err = s.snapshotLeases(ctx, tenantID, name, pairs); err != nil {
		return nil, err
	}
	// The other engines keep no revision the pairs could be read at:
	// content written to one during the read is refused like content that
	// was there before it.
	if err := s.refuseEngineContent(ctx, tenantID, name); err != nil {
		return nil, err
	}
	if _, now, err := s.exportedDatabase(tenantID, name); err != nil {
		return nil, err
	} else if now != incarnation {
		return nil, &TenantDatabaseChangedError{TenantID: tenantID, Database: name}
	}
	return encodeTenantDatabaseSnapshot(cfg, pairs)
}

// exportedDatabase returns the configuration a snapshot of the database
// records, and the incarnation it was read from.
func (s *TenantTransferStore) exportedDatabase(tenantID, name string) (tenantDatabaseSnapshotConfig, string, error) {
	db, err := s.Databases.GetOwned(name, tenantID)
	if err != nil {
		if _, missing := errors.AsType[*database.NotFoundError](err); missing && name == tenant.DefaultDatabase {
			return tenantDatabaseSnapshotConfig{Unrecorded: true}, "", nil
		}
		return tenantDatabaseSnapshotConfig{}, "", err
	}
	cfg := db.Config()
	switch {
	case cfg.Mode == database.ModeRemote:
		return tenantDatabaseSnapshotConfig{}, "", &TenantDatabaseRemoteError{TenantID: tenantID, Database: name}
	case db.BarrierEnabled() || (cfg.Barrier != nil && cfg.Barrier.Enabled):
		// Its content is sealed under keys a snapshot does not carry: an
		// import would write it unsealed.
		return tenantDatabaseSnapshotConfig{}, "", unsupportedDatabase(tenantID, name, "is sealed under a barrier of its own, which a tenant export does not carry")
	case cfg.Backend == database.BackendObjstore:
		return tenantDatabaseSnapshotConfig{}, "", unsupportedDatabase(tenantID, name, "is kept in object storage, which a tenant export does not carry")
	}
	return tenantDatabaseSnapshotConfig{
		Backend:      cfg.Backend,
		Protocol:     cfg.Protocol,
		Mode:         cfg.Mode,
		StorageCodec: cfg.StorageCodec,
		DedicatedWAL: cfg.DedicatedWAL,
		Replicas:     cfg.Replicas,
		SQL:          cfg.SQL,
	}, db.Incarnation(), nil
}

func unsupportedDatabase(tenantID, name, reason string) error {
	return &CapabilityUnsupportedError{Message: "service: tenant " + tenantID + " database " + name + " " + reason}
}

// behindOwnBarrier reports whether a tenant on the rung keeps its data under
// a barrier of its own.
func behindOwnBarrier(iso tenant.IsolationType) bool {
	return iso == tenant.IsolationBarrier || iso == tenant.IsolationVolume || iso == tenant.IsolationRaft
}

// viewDatabase is the name a database's views are resolved by: the default
// database is the unnamed one.
func viewDatabase(name string) string {
	if name == tenant.DefaultDatabase {
		return ""
	}
	return name
}

// refuseEngineContent refuses a database that holds what a snapshot does not
// carry.
func (s *TenantTransferStore) refuseEngineContent(ctx context.Context, tenantID, name string) error {
	content, err := s.engineContent(ctx, tenantID, name)
	if err != nil {
		return err
	}
	if content != "" {
		return &TenantDatabaseEngineContentError{TenantID: tenantID, Database: name, Content: content}
	}
	return nil
}

// engineContent names the first kind of content the database holds outside
// its keys and leases, or "". An engine the node does not serve holds none;
// one that cannot be read is an error.
func (s *TenantTransferStore) engineContent(ctx context.Context, tenantID, name string) (string, error) {
	tctx := tenant.WithTenantID(ctx, tenantID)
	for _, engine := range []struct {
		content string
		held    func() (bool, error)
	}{
		{"secondary indexes", func() (bool, error) {
			svc, err := s.Views.IndexService(tenantID, viewDatabase(name))
			if err != nil {
				return false, err
			}
			names, err := svc.ListIndexes(tctx)
			return len(names) > 0, err
		}},
		{"time series", func() (bool, error) {
			svc, err := s.Views.TimeSeriesService(tenantID, viewDatabase(name))
			if err != nil {
				return false, err
			}
			metrics, err := svc.ListMetricsWithConsistency(tctx, "", 1, consistency.ReadOptions{})
			return len(metrics) > 0, err
		}},
		{"vectors", func() (bool, error) {
			svc, err := s.Views.VectorService(tenantID, viewDatabase(name))
			if err != nil {
				return false, err
			}
			resp, err := svc.ListNamespaces(tctx, &ListNamespacesRequest{Limit: 1})
			return resp != nil && (len(resp.Namespaces) > 0 || resp.TotalCount > 0), err
		}},
		{"verifiable logs", func() (bool, error) { return s.holdsLogs(tctx, tenantID, name) }},
	} {
		held, err := engine.held()
		if err != nil && !engineNotServed(err) {
			return "", err
		}
		if err == nil && held {
			return engine.content, nil
		}
	}
	return "", nil
}

// holdsLogs reports whether the database holds a verifiable log other than
// the tenant's audit log, which stays with the source.
func (s *TenantTransferStore) holdsLogs(ctx context.Context, tenantID, name string) (bool, error) {
	if s.Logs == nil {
		return false, nil
	}
	resp, err := s.Logs.ListLogs(ctx, &ListLogsRequest{TenantID: tenantID, Database: name})
	if _, dedicated := errors.AsType[*DedicatedTenantAuditNotSupportedError](err); dedicated {
		return false, nil
	}
	if err != nil || resp == nil {
		return false, err
	}
	return slices.ContainsFunc(resp.Logs, func(id vlog.LogID) bool {
		return id.Database != vlog.AuditDatabase || id.Log != vlog.AuditLog
	}), nil
}

// engineNotServed reports an engine the database's store does not have, which
// therefore holds nothing.
func engineNotServed(err error) bool {
	var unsupported *CapabilityUnsupportedError
	var unconfigured *SubsystemNotConfiguredError
	var notMVCC *MVCCBackendRequiredError
	var notCompiled *timeseries.NotCompiledError
	return errors.As(err, &unsupported) || errors.As(err, &unconfigured) || errors.As(err, &notMVCC) || errors.As(err, &notCompiled)
}

// snapshotPairs reads every key of the database at one revision. A database
// without revisions cannot be read at one point in time and is refused with
// the view's own error.
func (s *TenantTransferStore) snapshotPairs(ctx context.Context, tenantID, name string) ([]tenantDatabasePair, error) {
	mvcc, err := s.Views.MVCCService(tenantID, viewDatabase(name))
	if err != nil {
		return nil, err
	}
	tctx := tenant.WithTenantID(ctx, tenantID)
	rev, err := mvcc.CurrentRevision(tctx)
	if err != nil {
		return nil, err
	}
	if rev <= 0 {
		// Nothing was ever written, and a read at revision zero is a read
		// at the latest one.
		return nil, nil
	}
	var pairs []tenantDatabasePair
	for start := []byte(nil); ; {
		// Sorted by key: the store visits an unsorted range by key length
		// first, so the key after an unsorted page bounds nothing.
		kvs, _, _, err := mvcc.Range(tctx, start, tenantSnapshotKeyEnd,
			WithRevision(rev),
			WithSort(SortAscend, SortByKey),
			WithPage(RangePage{Limit: tenantSnapshotPageKeys}))
		if err != nil {
			return nil, err
		}
		// One key past the page says that more follow, and where.
		var next []byte
		if len(kvs) > tenantSnapshotPageKeys {
			next = kvs[tenantSnapshotPageKeys].Key
			kvs = kvs[:tenantSnapshotPageKeys]
		}
		for _, kv := range kvs {
			if !storeBound(string(kv.Key)) {
				pairs = append(pairs, tenantDatabasePair{Key: kv.Key, Value: kv.Value, Lease: kv.LeaseID})
			}
		}
		if next == nil {
			return pairs, nil
		}
		start = next
	}
}

// storeBound reports a record that describes the store it is in and not the
// database's content: a drop fence, a provision stamp, the owner of a lease by
// its id there, or a row lock. The destination writes its own. A row lock
// belongs to a running transaction of a session on the source: carried over, it
// would block the row for a lease's full time with nobody to release it.
func storeBound(key string) bool {
	return strings.HasPrefix(key, DropFencePrefix) ||
		strings.HasPrefix(key, provisionStampPrefix) ||
		strings.HasPrefix(key, leaseOwnerPrefix) ||
		strings.HasPrefix(key, rowLockPrefix)
}

// refuseHeldLocks refuses a database with a lock record. The record names a
// session on the source, so nobody could release it on the destination.
func refuseHeldLocks(tenantID, name string, pairs []tenantDatabasePair) error {
	prefix := lock.RecordKey("")
	for _, pair := range pairs {
		if held, ok := strings.CutPrefix(string(pair.Key), prefix); ok {
			return unsupportedDatabase(tenantID, name, "holds lock "+strconv.Quote(held)+", which a tenant export does not carry; release it first")
		}
	}
	return nil
}

// snapshotLeases reads the time to live of every lease a pair is attached
// to. A lease that ended after the pairs were read took its keys with it.
func (s *TenantTransferStore) snapshotLeases(ctx context.Context, tenantID, name string, pairs []tenantDatabasePair) (map[int64]tenantSnapshotLease, error) {
	leases := map[int64]tenantSnapshotLease{}
	for _, pair := range pairs {
		if pair.Lease != 0 {
			leases[pair.Lease] = tenantSnapshotLease{}
		}
	}
	if len(leases) == 0 {
		return nil, nil
	}
	view, err := s.Views.LeaseService(tenantID, viewDatabase(name))
	if err != nil {
		return nil, err
	}
	tctx := tenant.WithTenantID(ctx, tenantID)
	for id := range leases {
		l, err := view.TimeToLive(tctx, id)
		if leaseEnded(l, err) {
			return nil, &TenantDatabaseChangedError{TenantID: tenantID, Database: name}
		}
		if err != nil {
			return nil, err
		}
		leases[id] = tenantSnapshotLease{TTL: max(l.GrantedTTL, l.TTL, l.RemainingTTL)}
	}
	return leases, nil
}

// leaseEnded reports a lease that no longer exists or has no time left.
func leaseEnded(l *Lease, err error) bool {
	if err == nil {
		return l == nil || l.RemainingTTL <= 0
	}
	var notFound *lease.NotFoundError
	var missing *LeaseNotFoundError
	var expired *lease.ExpiredError
	var ended *LeaseExpiredError
	return errors.As(err, &notFound) || errors.As(err, &missing) || errors.As(err, &expired) || errors.As(err, &ended)
}

// importRun is one running import, carried on the context its restore runs
// under.
type importRun struct {
	tenantID  string
	isolation tenant.IsolationType
	// stamp is what the stores the import writes hold while it is theirs.
	stamp []byte
}

type importRunKey struct{}

// CreateImportedTenant creates the tenant under a provision fence, binds its
// first admin, and runs restore before the tenant is activated.
//
// The order is: read the provision stamps, establish that the id is free,
// replace exactly the stamps that were read, establish that the tenant's
// catalog is empty, create the tenant with its fence, and replace the stamps
// again under the fence. Of two imports of one id, the one that creates the
// tenant therefore finishes: the other finds the id taken, or finds a stamp
// it did not read, or is refused by the fence. That one gets
// *tenant.ProvisionFenceHeldError, *tenant.ProvisionSupersededError or
// tenant.ErrTenantAlreadyExists, and is not tried again.
//
// A store that cannot compare inside a write refuses the import before
// anything is written (*tenant.ProvisionFenceUnavailableError), and so does a
// catalog that already holds a database of the tenant
// (*tenant.ImportTargetNotEmptyError).
//
// The caller authorises the import first.
func (s *TenantTransferStore) CreateImportedTenant(ctx context.Context, tenantID, name string, isolation tenant.IsolationType, firstAdmin *OnboardTenantRequest, restore func(ctx context.Context) error) (*OnboardTenantResult, error) {
	onboarding, err := s.importOnboarding()
	if err != nil {
		return nil, err
	}
	if tenantID == "" {
		return nil, &TenantOnboardingFieldError{Field: "id"}
	}
	if firstAdmin == nil || firstAdmin.AdminUsername == "" {
		return nil, &TenantOnboardingFieldError{Field: "admin_username"}
	}
	if behindOwnBarrier(isolation) && !firstAdmin.BarrierAutoUnseal {
		// Such a barrier is created sealed and waits for its administrator:
		// nothing can be restored behind it.
		return nil, &CapabilityUnsupportedError{Message: "service: an import of tenant " + tenantID + " onto isolation " + string(isolation) +
			" needs a system-managed barrier (barrier_auto_unseal)"}
	}
	if err := s.stampBeforeCreate(ctx, tenantID); err != nil {
		return nil, err
	}

	recorded, restoring := false, false
	req := *firstAdmin
	req.ID, req.Name, req.IsolationType = tenantID, name, isolation
	req.beforeActivate = func(hctx context.Context, _ *tenant.TenantInfo) error {
		recorded = true
		run := &importRun{tenantID: tenantID, isolation: isolation, stamp: newImportStamp()}
		if err := s.stampUnderFence(hctx, run); err != nil {
			return err
		}
		restoring = true
		return restore(context.WithValue(hctx, importRunKey{}, run))
	}
	created, err := onboarding.OnboardTenant(ctx, &req)
	switch {
	case err == nil:
		return created, nil
	case restoring:
		// The caller knows which database its restore stopped at.
		return nil, err
	case recorded:
		return nil, &TenantImportIncompleteError{TenantID: tenantID, Err: err}
	}
	return nil, s.beforeRestore(ctx, tenantID, err)
}

// beforeRestore tells a create that left its tenant's record behind, which is
// an incomplete import, from one that recorded nothing. Another import's
// tenant is never this one's.
func (s *TenantTransferStore) beforeRestore(ctx context.Context, tenantID string, cause error) error {
	var held *tenant.ProvisionFenceHeldError
	if errors.As(cause, &held) || errors.Is(cause, tenant.ErrTenantAlreadyExists) {
		return cause
	}
	// The create may have spent the request's budget.
	lctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), tenantOnboardingSettleTimeout)
	defer cancel()
	switch _, err := s.Tenants.GetTenant(lctx, tenantID); {
	case err == nil:
		return &TenantImportIncompleteError{TenantID: tenantID, Err: cause}
	case errors.Is(err, tenant.ErrTenantNotFound):
		return cause
	default:
		return &TenantImportIncompleteError{TenantID: tenantID, Err: errors.Join(cause, err)}
	}
}

// importOnboarding is the node's onboarding service with two differences:
// its create takes a provision fence, and its bound leaves time to restore.
func (s *TenantTransferStore) importOnboarding() (*TenantOnboardingService, error) {
	o := s.Onboarding
	if o == nil || o.tenants == nil {
		return nil, &TenantOnboardingNotConfiguredError{}
	}
	fenced := &TenantOnboardingService{
		tenants:     &fencedTenants{tenantOnboardingTenants: o.tenants, fences: s.Tenants},
		users:       o.users,
		roles:       o.roles,
		certs:       o.certs,
		anchors:     o.anchors,
		pending:     o.pending,
		trustDomain: o.trustDomain,
		logger:      o.logger,
		homes:       o.homes,
		audit:       o.audit,
		auditPolicy: o.auditPolicy,
		timeout:     tenantImportTimeout,
		barrierPins: o.barrierPins,
		pendingSign: o.pendingSign,
		clientTrust: o.clientTrust,
		pendingSOs:  o.pendingSOs,
		strictSoD:   o.strictSoD,
		policies:    o.policies,
	}
	if pins := o.SOPINs(); pins != nil {
		fenced.AttachSOPINs(pins)
	}
	return fenced, nil
}

// fencedTenants creates every tenant with a provision fence, and answers for
// the fence so that a failed create undoes nothing.
type fencedTenants struct {
	tenantOnboardingTenants
	fences tenantTransferTenants
}

func (t *fencedTenants) CreateTenant(ctx context.Context, id, name string, isolation tenant.IsolationType, opts ...tenant.CreateTenantOption) (*tenant.TenantInfo, error) {
	return t.tenantOnboardingTenants.CreateTenant(ctx, id, name, isolation, append(slices.Clone(opts), tenant.WithProvisionFence())...)
}

func (t *fencedTenants) ProvisionCleanupRefused(ctx context.Context, tenantID string) error {
	return t.fences.ProvisionCleanupRefused(ctx, tenantID)
}

// newImportStamp mints a stamp no other import has written.
func newImportStamp() []byte {
	return []byte(`{"holder":"` + importStampHolder + `","claim":"` + rand.Text() + `"}`)
}

// stampRecord is one store's provision stamp of a tenant, as it was read.
type stampRecord struct {
	store interface {
		PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error)
		CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error)
	}
	read    func(ctx context.Context) ([]byte, error)
	current []byte
}

// systemStamps reads the tenant's stamps in the stores that exist before the
// tenant does. It refuses a store that cannot compare inside a write.
func (s *TenantTransferStore) systemStamps(ctx context.Context, tenantID string) ([]stampRecord, error) {
	enforcer, ok := s.System.(guardEnforcer)
	if !ok || !enforcer.GuardsEnforced() || s.CatalogStore == nil || !kvstore.HasGuardedBatch(s.CatalogStore) {
		return nil, &tenant.ProvisionFenceUnavailableError{TenantID: tenantID}
	}
	key := ProvisionStampKey(tenantID)
	records := []stampRecord{
		{store: s.System, read: func(ctx context.Context) ([]byte, error) {
			value, _, err := readMarker(ctx, s.System, key)
			return value, err
		}},
		{store: s.CatalogStore, read: func(ctx context.Context) ([]byte, error) {
			return s.CatalogStore.Get(ctx, key)
		}},
	}
	for i := range records {
		var err error
		if records[i].current, err = records[i].read(ctx); err != nil {
			return nil, err
		}
	}
	return records, nil
}

// replaceStamps writes stamp over exactly the bytes that were read. A store
// that holds anything else by now belongs to another holder.
func replaceStamps(ctx context.Context, tenantID string, records []stampRecord, stamp []byte) error {
	key := ProvisionStampKey(tenantID)
	for _, r := range records {
		var replaced bool
		var err error
		if r.current == nil {
			replaced, err = r.store.PutIfAbsent(ctx, key, stamp)
		} else {
			replaced, err = r.store.CompareAndSwap(ctx, key, r.current, stamp)
		}
		if err != nil {
			return err
		}
		if replaced {
			continue
		}
		// The catalog's store and the system group can be one store, where
		// the first of the two writes was enough.
		now, err := r.read(ctx)
		if err != nil {
			return err
		}
		if !bytes.Equal(now, stamp) {
			return &tenant.ProvisionSupersededError{TenantID: tenantID}
		}
	}
	return nil
}

// stampBeforeCreate stamps the stores an import of the id writes first, and
// refuses an id that is taken or whose catalog holds a database. The id is
// looked up after the stamps are read: whoever created the tenant in between
// has replaced them, so the swap from the bytes read here fails.
func (s *TenantTransferStore) stampBeforeCreate(ctx context.Context, tenantID string) error {
	records, err := s.systemStamps(ctx, tenantID)
	if err != nil {
		return err
	}
	if err := s.refuseTakenID(ctx, tenantID); err != nil {
		return err
	}
	if err := replaceStamps(ctx, tenantID, records, newImportStamp()); err != nil {
		return err
	}
	return s.refuseHeldCatalog(ctx, tenantID)
}

func (s *TenantTransferStore) refuseTakenID(ctx context.Context, tenantID string) error {
	if err := s.Tenants.ProvisionCleanupRefused(ctx, tenantID); err != nil {
		if _, fenced := errors.AsType[*tenant.ProvisionCleanupRefusedError](err); fenced {
			return &tenant.ProvisionFenceHeldError{TenantID: tenantID}
		}
		return err
	}
	switch _, err := s.Tenants.GetTenant(ctx, tenantID); {
	case err == nil:
		return tenant.ErrTenantAlreadyExists
	case errors.Is(err, tenant.ErrTenantNotFound):
		return nil
	default:
		return err
	}
}

func (s *TenantTransferStore) refuseHeldCatalog(ctx context.Context, tenantID string) error {
	names, err := s.Databases.TenantDatabases(ctx, tenantID)
	if err != nil {
		return err
	}
	if len(names) > 0 {
		return &tenant.ImportTargetNotEmptyError{TenantID: tenantID, Databases: names}
	}
	return nil
}

// stampUnderFence stamps every store of the tenant for the import that holds
// its fence. It replaces the stamp of another import, which the fence has
// refused or will refuse, and never that of another kind of holder, which
// took the fence over. The tenant's home exists only now, so its stores are
// stamped and its catalog listed here for the first time.
func (s *TenantTransferStore) stampUnderFence(ctx context.Context, run *importRun) error {
	records, err := s.systemStamps(ctx, run.tenantID)
	if err != nil {
		return err
	}
	for _, r := range records {
		var stamped struct {
			Holder string `json:"holder"`
		}
		if json.Unmarshal(r.current, &stamped) != nil || stamped.Holder != importStampHolder {
			return &tenant.ProvisionSupersededError{TenantID: run.tenantID}
		}
	}
	if err := replaceStamps(ctx, run.tenantID, records, run.stamp); err != nil {
		return err
	}
	if err := s.Catalog.StampProvision(ctx, run.tenantID, run.catalogGuard()); err != nil {
		return err
	}
	if s.Home != nil {
		home, err := s.Home(ctx, run.tenantID)
		if err != nil {
			return err
		}
		if home != nil {
			if err := NewProvisionStampService(home).Stamp(ctx, run.tenantID, run.stamp); err != nil {
				return err
			}
		}
	}
	return s.refuseHeldCatalog(ctx, run.tenantID)
}

func (r *importRun) catalogGuard() kvstore.Guard {
	return kvstore.Guard{Key: ProvisionStampKey(r.tenantID), Value: r.stamp}
}

// RestoreTenantDatabase creates the database from its snapshot and writes the
// snapshot's leases, keys and values into it. It runs only inside the restore
// of a CreateImportedTenant, on that restore's context. The create compares
// the import's stamp, and each write the database's drop fence. A restore
// that fails leaves what it wrote.
//
// A lease is granted anew with the time to live it was granted on the source.
//
// The caller authorises the import first.
func (s *TenantTransferStore) RestoreTenantDatabase(ctx context.Context, tenantID, name string, data []byte) error {
	run, _ := ctx.Value(importRunKey{}).(*importRun)
	if run == nil || run.tenantID != tenantID {
		return &CapabilityUnsupportedError{Message: "service: a database of tenant " + tenantID + " is restored only while the tenant is imported"}
	}
	cfg, pairs, err := decodeTenantDatabaseSnapshot(data)
	if err != nil {
		return err
	}
	if err := refuseHeldLocks(tenantID, name, pairs); err != nil {
		return err
	}
	tctx := tenant.WithTenantID(ctx, tenantID)
	if cfg.Unrecorded {
		if tctx, err = run.unrecordedContext(tctx, name); err != nil {
			return err
		}
		return s.restorePairs(tctx, tenantID, name, cfg.Leases, pairs)
	}
	db, err := s.Databases.CreateForTenant(database.WithCatalogGuard(tctx, run.catalogGuard()), database.DatabaseConfig{
		Name:         name,
		Backend:      cfg.Backend,
		Protocol:     cfg.Protocol,
		Mode:         cfg.Mode,
		StorageCodec: cfg.StorageCodec,
		DedicatedWAL: cfg.DedicatedWAL,
		Replicas:     cfg.Replicas,
		SQL:          cfg.SQL,
	})
	if err != nil {
		return err
	}
	if cfg.DedicatedWAL && !db.Config().DedicatedWAL {
		// The create clears a setting its backend does not have. The
		// source kept this log under the tenant's own key.
		return unsupportedDatabase(tenantID, name, "keeps its log under the tenant's own key, which isolation "+string(run.isolation)+" does not offer")
	}
	return s.restorePairs(tctx, tenantID, name, cfg.Leases, pairs)
}

// unrecordedContext guards the writes into a default database that has no
// catalog record, and so no drop fence, on the import's stamp. The stamp is
// in the system group, so a tenant whose default database another group
// serves is refused.
func (r *importRun) unrecordedContext(ctx context.Context, name string) (context.Context, error) {
	if name != tenant.DefaultDatabase {
		return nil, &TenantBundleMalformedError{Reason: "database " + strconv.Quote(name) + " has no catalog record"}
	}
	if r.isolation == tenant.IsolationVolume || r.isolation == tenant.IsolationRaft {
		return nil, unsupportedDatabase(r.tenantID, name, "has no catalog record, and isolation "+string(r.isolation)+" does not restore one")
	}
	guard, err := ProvisionStampGuard(r.tenantID, r.stamp)
	if err != nil {
		return nil, err
	}
	return WithWriteGuard(ctx, guard), nil
}

// restorePairs grants the snapshot's leases and writes its pairs through the
// database's own views. It stops at the first refusal.
func (s *TenantTransferStore) restorePairs(tctx context.Context, tenantID, name string, leases map[int64]tenantSnapshotLease, pairs []tenantDatabasePair) error {
	if len(pairs) == 0 {
		return nil
	}
	kv, err := s.Views.KVService(tenantID, viewDatabase(name))
	if err != nil {
		return err
	}
	if g, ok := kv.(guardEnforcer); ok && !g.GuardsEnforced() {
		return &tenant.ProvisionFenceUnavailableError{TenantID: tenantID}
	}
	mvcc, err := s.Views.MVCCService(tenantID, viewDatabase(name))
	if err != nil {
		return err
	}
	granted := make(map[int64]int64, len(leases))
	if len(leases) > 0 {
		view, err := s.Views.LeaseService(tenantID, viewDatabase(name))
		if err != nil {
			return err
		}
		for source, l := range leases {
			g, err := view.Grant(tctx, l.TTL)
			if err != nil {
				return err
			}
			granted[source] = g.ID
		}
	}
	for _, pair := range pairs {
		if pair.Lease == 0 {
			err = mvcc.Put(tctx, string(pair.Key), pair.Value)
		} else {
			_, err = mvcc.PutWithLease(tctx, string(pair.Key), pair.Value, granted[pair.Lease])
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// tenantDatabaseSnapshotConfig is what a snapshot records of its database
// beside the pairs. Where the source kept the database's files is not part of
// it: the destination places its own.
type tenantDatabaseSnapshotConfig struct {
	Backend      database.BackendType    `json:"backend,omitempty"`
	Protocol     database.ProtocolConfig `json:"protocol"`
	Mode         database.DatabaseMode   `json:"mode,omitempty"`
	StorageCodec string                  `json:"storage_codec,omitempty"`
	DedicatedWAL bool                    `json:"dedicated_wal,omitempty"`
	Replicas     int                     `json:"replicas,omitempty"`
	SQL          *database.SQLConfig     `json:"sql,omitempty"`

	// Unrecorded marks a default database without a catalog record: an
	// import writes its keys and creates no record.
	Unrecorded bool `json:"unrecorded,omitempty"`

	// Leases has every lease a pair is attached to, by its id on the
	// source.
	Leases map[int64]tenantSnapshotLease `json:"leases,omitempty"`
}

// tenantSnapshotLease is a lease as it was granted, in seconds.
type tenantSnapshotLease struct {
	TTL int64 `json:"ttl"`
}

// tenantDatabasePair is one key of a snapshot, its value, and the id of the
// lease it is attached to; zero for none.
type tenantDatabasePair struct {
	Key   []byte
	Value []byte
	Lease int64
}

// encodeTenantDatabaseSnapshot writes a snapshot: the version byte, the
// length-prefixed configuration as JSON, the number of pairs, and for each
// pair its length-prefixed key, its length-prefixed value and its lease id.
// Numbers are big-endian.
func encodeTenantDatabaseSnapshot(cfg tenantDatabaseSnapshotConfig, pairs []tenantDatabasePair) ([]byte, error) {
	header, err := json.Marshal(cfg)
	if err != nil {
		return nil, err
	}
	if err := lenPrefixedFits("snapshot configuration", header); err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	buf.WriteByte(tenantDatabaseSnapshotVersion)
	writeLenPrefixed(&buf, header)
	buf.Write(binary.BigEndian.AppendUint64(nil, uint64(len(pairs))))
	for _, pair := range pairs {
		if err := lenPrefixedFits("key", pair.Key); err != nil {
			return nil, err
		}
		if err := lenPrefixedFits("value of a key", pair.Value); err != nil {
			return nil, err
		}
		writeLenPrefixed(&buf, pair.Key)
		writeLenPrefixed(&buf, pair.Value)
		buf.Write(binary.BigEndian.AppendUint64(nil, uint64(pair.Lease)))
	}
	return buf.Bytes(), nil
}

// decodeTenantDatabaseSnapshot reads what encodeTenantDatabaseSnapshot wrote
// and refuses everything else.
func decodeTenantDatabaseSnapshot(data []byte) (tenantDatabaseSnapshotConfig, []tenantDatabasePair, error) {
	refuse := func(reason string) (tenantDatabaseSnapshotConfig, []tenantDatabasePair, error) {
		return tenantDatabaseSnapshotConfig{}, nil, &TenantBundleMalformedError{Reason: "database snapshot: " + reason}
	}
	if len(data) == 0 || data[0] != tenantDatabaseSnapshotVersion {
		return refuse("unknown version")
	}
	rest := data[1:]
	field := func() ([]byte, bool) {
		if len(rest) < 4 {
			return nil, false
		}
		n := uint64(binary.BigEndian.Uint32(rest))
		if uint64(len(rest)-4) < n {
			return nil, false
		}
		value := rest[4 : 4+n]
		rest = rest[4+n:]
		return value, true
	}
	number := func() (uint64, bool) {
		if len(rest) < 8 {
			return 0, false
		}
		n := binary.BigEndian.Uint64(rest)
		rest = rest[8:]
		return n, true
	}
	header, ok := field()
	if !ok {
		return refuse("truncated configuration")
	}
	var cfg tenantDatabaseSnapshotConfig
	if err := json.Unmarshal(header, &cfg); err != nil {
		return refuse("the configuration does not decode")
	}
	count, ok := number()
	// A pair takes two lengths of four bytes and a lease id of eight.
	if !ok || count > uint64(len(rest))/16 {
		return refuse("truncated pairs")
	}
	pairs := make([]tenantDatabasePair, 0, count)
	for range count {
		key, keyOK := field()
		value, valueOK := field()
		id, idOK := number()
		if !keyOK || !valueOK || !idOK {
			return refuse("truncated pairs")
		}
		pair := tenantDatabasePair{Key: key, Value: value, Lease: int64(id)}
		if pair.Lease != 0 && cfg.Leases[pair.Lease].TTL <= 0 {
			return refuse("a key names a lease that is not carried")
		}
		pairs = append(pairs, pair)
	}
	if len(rest) != 0 {
		return refuse("trailing bytes")
	}
	return cfg, pairs, nil
}
