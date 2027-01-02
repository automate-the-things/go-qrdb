// Copyright (c) 2026 Jeremy Hahn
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

package database

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// CreateForTenant creates a new database scoped to the tenant from the context.
// It sets cfg.TenantID from the context and delegates to Create. Equivalent
// to CreateForTenantWithCredentials with an empty seal.Credentials -- barrier
// initialization with an empty secret only succeeds when cfg.Barrier is nil
// or not enabled.
func (m *Manager) CreateForTenant(ctx context.Context, cfg DatabaseConfig) (*Database, error) {
	return m.CreateForTenantWithCredentials(ctx, cfg, seal.Credentials{})
}

// CreateForTenantWithCredentials creates a new database scoped to the tenant
// from the context, using creds to initialize a barrier when cfg.Barrier is
// enabled. It sets cfg.TenantID from the context and delegates to
// CreateWithCredentials.
func (m *Manager) CreateForTenantWithCredentials(ctx context.Context, cfg DatabaseConfig, creds seal.Credentials) (*Database, error) {
	tenantID := tenant.FromContext(ctx)
	if tenantid.IsSystem(tenantID) {
		return nil, &TenantIDRequiredError{Operation: "CreateForTenant"}
	}
	cfg.TenantID = tenantID
	return m.CreateWithCredentials(ctx, cfg, creds)
}

// GetForTenant returns a database by name when the context's tenant owns it
// (GetOwned). A database of another tenant is answered with NotFoundError,
// exactly as a missing one is; the system tenant is held to the same rule.
func (m *Manager) GetForTenant(ctx context.Context, name string) (*Database, error) {
	return m.GetOwned(name, tenant.FromContext(ctx))
}

// GetForTenantIgnoringFence returns a database by name after verifying
// tenant ownership (OwnedBy), WITHOUT refusing when the database's local drop
// fence is set -- unlike GetForTenant, which refuses a dropping database.
//
// A caller resolving THIS information -- Backend/Replicas/DedicatedWAL, the
// bookkeeping DropForTenant needs to release the tenant's quota once its drop
// succeeds -- is the drop resuming its own claim after a restart, not an
// ordinary operation the fence exists to refuse (go-qrdb#482 round 3, finding
// 9). Returns NotFoundError when this node has no local record for name at
// all: that absence is itself meaningful to DropForTenant (finding 6). Also
// NotFoundError -- never a distinguishable access-denied type -- when the
// record belongs to a different tenant (SEC-8(b)). The system tenant is held
// to the same rule as any other.
func (m *Manager) GetForTenantIgnoringFence(ctx context.Context, name string) (*Database, error) {
	return m.GetOwnedIgnoringFence(name, tenant.FromContext(ctx))
}

// ListForTenant returns the databases the catalog records for the tenant
// from the context (OwnedBy), the system tenant included, sorted by name.
//
// The catalog is the authority, not this node's open map: a database
// created through another node is opened here, a local entry whose record
// is gone (dropped through another node) or was replaced by a new
// incarnation is released, and a fence set or rolled back through another
// node is applied to the local entry. A database that did not open, or whose
// entry could not be brought in line with its record, is logged and left out
// rather than listed as it was; the rest of the tenant's databases are
// returned.
func (m *Manager) ListForTenant(ctx context.Context) ([]DatabaseInfo, error) {
	cat, err := m.catalog("list databases")
	if err != nil {
		return nil, err
	}
	infos, _, err := m.followTenant(ctx, cat, tenant.FromContext(ctx))
	if err != nil {
		return nil, err
	}
	sortInfos(infos)
	return infos, nil
}

// followTenant brings this node's entries for tenantID's databases in line
// with the tenant's catalog records, as ListForTenant describes, and returns
// what it found, unsorted: every record another node holds as the catalog
// records it, and every other record as the entry it opened here. A record
// that did not open, an entry that was not reconciled and a record that names
// no valid database of the tenant are logged and skipped; their errors are
// joined into failed, for the catalog pass to retry. err is the catalog read's
// own failure, when nothing could be followed.
func (m *Manager) followTenant(ctx context.Context, cat Catalog, tenantID string) (infos []DatabaseInfo, failed, err error) {
	readAt := m.settingsClock.Load()
	metas, lerr := cat.ListTenant(ctx, tenantID)
	if lerr != nil {
		return nil, nil, lerr
	}

	var failures []error
	recorded := make(map[string]DatabaseMeta, len(metas))
	// refused names the records validateRecordMeta turned down. An entry this
	// node holds under such a name is left exactly as it is: a refused
	// record opens nothing and releases nothing, so it is not taken for the
	// entry's record having gone.
	refused := make(map[string]bool)
	// unreconciled names the entries that could not be brought in line with
	// their records. They may hold settings the catalog has since replaced,
	// so they are left out of infos like every entry skipped here. An
	// obsolete one (StaleDatabaseError) is not among them: openRecord
	// refuses it, or opens its successor once it is released.
	unreconciled := make(map[string]bool)
	valid := metas[:0:0]
	for _, meta := range metas {
		if verr := validateRecordMeta(keyFor(tenantID, meta.Name), meta); verr != nil {
			m.logger.Warn("database catalog record refused: it names no valid database of the tenant",
				slog.String("tenant", tenantID), slog.String("error", verr.Error()))
			failures = append(failures, verr)
			refused[meta.Name] = true
			continue
		}
		recorded[meta.Name] = meta
		valid = append(valid, meta)
	}
	metas = valid
	m.databases.Range(func(key, value any) bool {
		k, _ := key.(dbKey)
		db := value.(*Database) //nolint:errcheck // type assertion on a value this container only ever holds
		if !OwnedBy(k.tenant, tenantID) {
			return true
		}
		meta, ok := recorded[k.name]
		if !ok && refused[k.name] {
			return true
		}
		if _, rerr := m.reconcile(ctx, cat, k, db, meta, ok, readAt); rerr != nil {
			var stale *StaleDatabaseError
			if !errors.As(rerr, &stale) {
				unreconciled[k.name] = true
			}
			m.logger.Warn("database entry not brought in line with its catalog record; an obsolete one is refused until it is released",
				slog.String("tenant", k.tenant), slog.String("name", k.name),
				slog.String("error", rerr.Error()))
			failures = append(failures, rerr)
		}
		return true
	})

	infos = make([]DatabaseInfo, 0, len(metas))
	for _, meta := range metas {
		key := keyFor(tenantID, meta.Name)
		// Another node holds it: it is listed as the catalog records it,
		// and nothing is opened here.
		if _, held := m.ownerRefusal(key, meta); held {
			info := remoteInfo(meta)
			info.Binding = m.describeBinding(meta)
			infos = append(infos, info)
			continue
		}
		if unreconciled[meta.Name] {
			continue
		}
		db, oerr := m.openRecord(ctx, key, meta)
		if oerr != nil {
			m.logger.Warn("database recorded in the catalog did not open",
				slog.String("tenant", tenantID),
				slog.String("name", meta.Name),
				slog.String("error", oerr.Error()))
			var notFound *NotFoundError
			if !errors.As(oerr, &notFound) {
				// Not found: a drop that held the name removed the record
				// meanwhile, and there was nothing to open.
				failures = append(failures, oerr)
			}
			continue
		}
		infos = append(infos, db.Info())
	}
	return infos, errors.Join(failures...), nil
}

// reconcile brings db, the entry this node holds open for key, in line with
// meta, its catalog record as just read (recorded false: there is none). A
// record that is gone or names another incarnation releases db; one that is
// dropping fences it; one no longer dropping clears a fence db still holds.
// A record of db's incarnation also carries the protocol and SQL settings a
// settings update through any node last wrote, and db takes them, so every
// consumer reading the reconciled entry sees them. meta may be older than an
// update made on this node since it was read, so settings that differ from
// db's are taken from a record read again, never from meta. readAt is the
// settings clock loaded before meta was read: a record that a settings update
// on this node, or another reader, overtook is read again rather than put back
// over the newer settings (settleRecord). A record that cannot be read again
// is the error returned, with db's settings as they were; the drop fence of
// the record that was read last is set all the same.
// It reports whether db was handed to release, so a caller resolving the name
// goes back through Open. A release that had to keep the obsolete entry is
// returned as a StaleDatabaseError: the entry is marked obsolete, and Open
// refuses it rather than serve it, until a later release removes it.
func (m *Manager) reconcile(ctx context.Context, cat Catalog, key dbKey, db *Database, meta DatabaseMeta, recorded bool, readAt uint64) (bool, error) {
	current := recorded && meta.Incarnation == db.Incarnation()
	var etcdChanged bool
	var err error
	if current && !db.hasSettings(meta.Protocol, meta.SQL) {
		readAt = m.settingsClock.Load()
		last := meta
		if meta, current, err = readCurrent(ctx, cat, key, db); err != nil {
			fenceAsRead(db, last)
			return false, err
		}
	}
	if current {
		if meta, current, etcdChanged, err = m.settleRecord(ctx, cat, key, db, meta, readAt); err != nil {
			fenceAsRead(db, meta)
			return false, err
		}
	}
	if !current {
		db.obsolete.Store(true)
		return true, m.release(ctx, cat, key, db)
	}
	db.obsolete.Store(false)
	switch {
	case meta.Dropping:
		db.SetDropping(true)
	case db.Dropping():
		m.clearDropFence(ctx, cat, key, db)
	}
	if etcdChanged && !meta.Dropping {
		// Another node updated the etcd setting: this node's listener
		// follows the record it now applies. Last, because the wait for it
		// may use up ctx.
		m.observeEtcd(ctx, key.tenant, key.name)
	}
	return false, nil
}

// fenceAsRead sets db's drop fence when last, the last record of its
// incarnation that could be read, is dropping. It never clears one: that takes
// a record known to be current (clearDropFence).
func fenceAsRead(db *Database, last DatabaseMeta) {
	if last.Dropping {
		db.SetDropping(true)
	}
}

// settleWarnEvery is how many times settleRecord reads a record again between
// two warnings that it is still being overtaken.
const settleWarnEvery = 16

// settleRecord makes db's protocol and SQL settings those of meta, a catalog
// record of db's incarnation whose read or write began at readAt on the
// settings clock. When db was settled with another record since, meta may be
// the older of the two: the record is read again, with no lock held, until one
// read overlaps no other settlement that disagrees with it. A read that begins
// after a settlement is at least as new as the record settled, because the
// catalog's reads are linearizable. Every further read means another change
// was settled meanwhile, so ctx is the only bound; a warning is logged at
// every settleWarnEvery reads.
//
// It returns the record db was settled with and whether db's etcd setting
// changed. current is false, and db is left as it was, when a second read
// finds the record gone or of another incarnation. With an error, settled is
// the last record that was read, and db is left as it was.
func (m *Manager) settleRecord(ctx context.Context, cat Catalog, key dbKey, db *Database, meta DatabaseMeta, readAt uint64) (settled DatabaseMeta, current, etcdChanged bool, err error) {
	for reads := 1; ; reads++ {
		changed, stale := db.settleSettings(&m.settingsClock, readAt, meta.Protocol, meta.SQL)
		if !stale {
			return meta, true, changed, nil
		}
		if err := ctx.Err(); err != nil {
			return meta, false, false, &CatalogReadError{Key: CatalogKey(key.tenant, key.name), Err: err}
		}
		if reads%settleWarnEvery == 0 {
			m.logger.Warn("database settings keep changing while their catalog record is read; reading it again",
				slog.String("tenant", key.tenant), slog.String("name", key.name),
				slog.Int("reads", reads))
		}
		readAt = m.settingsClock.Load()
		next, current, err := readCurrent(ctx, cat, key, db)
		if err != nil || !current {
			return meta, false, false, err
		}
		meta = next
	}
}

// readCurrent reads db's catalog record. current is false when there is none
// any more, or it is of another incarnation. A record that names another
// tenant or database says nothing about db, neither its settings nor that it
// is gone: *InvalidCatalogRecordError.
func readCurrent(ctx context.Context, cat Catalog, key dbKey, db *Database) (meta DatabaseMeta, current bool, err error) {
	meta, err = cat.Get(ctx, key.tenant, key.name)
	var notFound *NotFoundError
	if errors.As(err, &notFound) {
		return DatabaseMeta{}, false, nil
	}
	if err != nil {
		return DatabaseMeta{}, false, err
	}
	if err := validateRecordMeta(key, meta); err != nil {
		return DatabaseMeta{}, false, err
	}
	return meta, meta.Incarnation == db.Incarnation(), nil
}

// release forgets a local entry whose catalog record is gone or was
// replaced: it closes the backend, removes the barrier and this node's
// directory for the database, and drops the entry from the open map. The
// record itself is not touched; the node that removed or replaced it owns
// that.
//
// The listing that found the entry stale is a snapshot, and a create on this
// node can finish after it was taken: that database is in the open map with a
// live record the snapshot does not hold. So release decides on the record as
// it is now, read under the claim a create holds from its catalog insert to
// its map store (inFlight), and keeps an entry whose record still carries its
// incarnation, and clears the obsolete mark reconcile set on it. A record that
// cannot be read, or a name another operation holds, keeps the entry too: the
// release is destructive, and the next resolve or list retries it. Either is
// returned as a StaleDatabaseError, and the entry stays marked obsolete, so it
// is refused rather than served in the meantime.
func (m *Manager) release(ctx context.Context, cat Catalog, key dbKey, db *Database) error {
	unclaim, claimed := m.tryClaim(key)
	if !claimed {
		return &StaleDatabaseError{Name: key.name, TenantID: key.tenant}
	}
	defer unclaim()
	_, current, err := readCurrent(ctx, cat, key, db)
	switch {
	case current:
		db.obsolete.Store(false)
		return nil
	case err != nil:
		m.logger.Warn("database not released: its catalog record could not be read",
			slog.String("tenant", key.tenant), slog.String("name", key.name),
			slog.String("error", err.Error()))
		return &StaleDatabaseError{Name: key.name, TenantID: key.tenant, Err: err}
	}
	if !m.databases.CompareAndDelete(key, db) {
		return nil
	}
	m.observeEtcd(ctx, key.tenant, key.name)
	if db.Status() == StatusOpen || db.Status() == StatusSealed {
		if err := db.Close(); err != nil {
			m.logger.Warn("released database did not close",
				slog.String("name", key.name), slog.String("error", err.Error()))
		}
	}
	if db.BarrierEnabled() && m.barrierMgr != nil {
		_ = m.barrierMgr.RemoveBarrier(key.name, key.tenant)
	}
	// The database's directory names its prefix in the node's bucket, so it
	// is read before the directory goes.
	prefix, prefixErr := nodeBucketPrefix(db)
	if err := os.RemoveAll(m.dbDir(key.tenant, key.name)); err != nil {
		m.logger.Warn("released database directory was not removed",
			slog.String("name", key.name), slog.String("error", err.Error()))
	}
	m.logger.Info("database released: its catalog record is gone",
		slog.String("tenant", key.tenant), slog.String("name", key.name))
	m.logObjectsKeptOnRelease(key, db, prefix, prefixErr)
	return nil
}

// logObjectsKeptOnRelease records the provider namespace an object-storage
// database owned when release forgets it. release never reclaims or
// releases that namespace (ruling 1888, QR-9c (a)): a record can be gone
// because a drop finished, and also because the catalog was restored to an
// earlier state, and a wrongly deleted database cannot be recovered while an
// orphan can be cleaned up later. The line names the namespace -- provider,
// tenant, database and incarnation -- and never a setting, credential or
// key. A database in the node's own bucket has the provider "node", the one
// the node's storage.objstore section names, and the line adds prefix, what
// nodeBucketPrefix read before the directory went; prefixErr, when set, is
// logged in its place. A database that keeps nothing in object storage gets
// no line.
func (m *Manager) logObjectsKeptOnRelease(key dbKey, db *Database, prefix string, prefixErr error) {
	cfg := db.Config()
	if cfg.Backend != BackendObjstore {
		return
	}
	provider := nodeBucketProvider
	if ownsObjectStorage(cfg) {
		provider = cfg.Objstore.Provider
	}
	attrs := []any{
		slog.String("provider", provider),
		slog.String("tenant", key.tenant), slog.String("name", key.name),
		slog.String("incarnation", db.Incarnation()),
	}
	if prefixErr != nil {
		m.logger.Warn("released database's bucket prefix could not be read: release deletes no object, and any it left are not named",
			append(attrs, slog.String("error", prefixErr.Error()))...)
		return
	}
	if prefix != "" {
		attrs = append(attrs, slog.String("prefix", prefix))
	}
	m.logger.Warn("released database's provider objects kept: release deletes no object", attrs...)
}

// nodeBucketProvider is the provider a release line names for a database in
// the node's own bucket. The ObjstoreOpener holds the node's provider
// settings; the Manager does not.
const nodeBucketProvider = "node"

// nodeBucketInstanceFile and nodeBucketPrefixStart are where the node's
// ObjstoreOpener (lifecycle.DatabaseObjstoreOpener, which imports this
// package) keeps a store: the file in the database's data directory holding
// its instance id, nodeBucketInstanceLen lowercase hex characters, and the
// start of the bucket prefix the id completes.
const (
	nodeBucketInstanceFile = "QRDB-OBJSTORE-INSTANCE"
	nodeBucketPrefixStart  = "db-"
	nodeBucketInstanceLen  = 32
)

// errNodeBucketInstanceMalformed is returned for an instance file that does
// not hold one instance id. The content is not repeated.
var errNodeBucketInstanceMalformed = errors.New("the " + nodeBucketInstanceFile + " file does not hold an instance id")

// nodeBucketPrefix returns the prefix db's objects sit under in the node's
// bucket, and "" for a database that keeps none there.
func nodeBucketPrefix(db *Database) (string, error) {
	cfg := db.Config()
	if cfg.Backend != BackendObjstore || cfg.Objstore != nil {
		return "", nil
	}
	raw, err := os.ReadFile(filepath.Join(db.DataDir(), nodeBucketInstanceFile))
	if err != nil {
		return "", err
	}
	instance := string(raw)
	if len(instance) != nodeBucketInstanceLen || strings.Trim(instance, "0123456789abcdef") != "" {
		return "", errNodeBucketInstanceMalformed
	}
	return nodeBucketPrefixStart + instance, nil
}

// clearDropFence clears the drop fence of a local entry whose listed record
// carries none: a drop through another node fenced it here, then rolled its
// fence back. A drop on this node holds the dropping claim from before it
// sets the fence until after it settles it, so the claim is taken for the
// clear and an active local drop's fence is kept. The record is re-read under
// the claim because the listing is a snapshot: a local drop that failed
// without rolling its fence back may have committed the fence since.
func (m *Manager) clearDropFence(ctx context.Context, cat Catalog, key dbKey, db *Database) {
	if _, dropping := m.dropping.LoadOrStore(key, struct{}{}); dropping {
		return
	}
	defer m.dropping.Delete(key)
	meta, current, err := readCurrent(ctx, cat, key, db)
	if err != nil || !current || meta.Dropping {
		return
	}
	db.SetDropping(false)
}

// DropForTenant drops a database after verifying tenant ownership (OwnedBy).
// A database of another tenant is answered with NotFoundError, exactly as a
// missing one is; the system tenant is held to the same rule.
//
// Ownership is checked without the drop fence (GetOwnedIgnoringFence): every
// other *ForTenant accessor refuses a dropping database, which is what a read
// or a config update should get, but DropForTenant must still let the OWNING
// tenant retry a drop that a restart (Open restores the fence from the catalog record)
// or a failed reclamation left fenced (go-qrdb#482).
func (m *Manager) DropForTenant(ctx context.Context, name string) error {
	if err := CheckDroppable(name); err != nil {
		return err
	}
	db, err := m.GetOwnedIgnoringFence(name, tenant.FromContext(ctx))
	if err != nil {
		return err
	}

	return m.drop(ctx, keyFor(db.TenantID(), name), db)
}

// UpdateProtocolForTenant is UpdateProtocol after verifying tenant ownership:
// it sets MySQL and PostgreSQL and ignores protocol.Etcd.
func (m *Manager) UpdateProtocolForTenant(ctx context.Context, name string, protocol ProtocolConfig) error {
	db, err := m.GetOwned(name, tenant.FromContext(ctx))
	if err != nil {
		return err
	}
	return m.updateProtocol(ctx, db, protocol)
}

// UpdateEtcdForTenant updates etcd config after verifying tenant ownership.
func (m *Manager) UpdateEtcdForTenant(ctx context.Context, name string, etcd *EtcdConfig) error {
	db, err := m.GetOwned(name, tenant.FromContext(ctx))
	if err != nil {
		return err
	}
	return m.updateEtcdWithin(ctx, db, etcd)
}

// UpdateRaftForTenant updates Raft config after verifying tenant ownership.
func (m *Manager) UpdateRaftForTenant(ctx context.Context, name string, raft *DatabaseRaftConfig) error {
	db, err := m.GetOwned(name, tenant.FromContext(ctx))
	if err != nil {
		return err
	}
	return m.updateRaft(db, raft)
}

// UpdateBarrierForTenant updates barrier config after verifying tenant ownership.
func (m *Manager) UpdateBarrierForTenant(ctx context.Context, name string, barrier *DatabaseBarrierConfig) error {
	db, err := m.GetOwned(name, tenant.FromContext(ctx))
	if err != nil {
		return err
	}
	return m.updateBarrier(db, barrier)
}

// UpdateConnectionForTenant updates connection config after verifying tenant ownership.
func (m *Manager) UpdateConnectionForTenant(ctx context.Context, name string, conn *DatabaseConnectionConfig) error {
	db, err := m.GetOwned(name, tenant.FromContext(ctx))
	if err != nil {
		return err
	}
	return m.updateConnection(db, conn)
}

// UpdateSQLForTenant updates the SQL settings after verifying tenant
// ownership.
func (m *Manager) UpdateSQLForTenant(ctx context.Context, name string, sqlCfg *SQLConfig) error {
	db, err := m.GetOwned(name, tenant.FromContext(ctx))
	if err != nil {
		return err
	}
	return m.updateSQL(ctx, db, sqlCfg)
}

// CompactionOwnerForTenant returns the tenant that owns the named database
// when the context's tenant may set its scheduled-compaction policy: its own
// databases only (OwnedBy), the system tenant included -- a policy compacts
// that database's history and no one compacts another tenant's. Another
// tenant's database is answered as missing, the caller's own dropping one as
// dropping (GetOwned). The policy itself is not the catalog's: it is a
// replicated record in the database's own store (pkg/compaction).
func (m *Manager) CompactionOwnerForTenant(ctx context.Context, name string) (string, error) {
	db, err := m.GetOwned(name, tenant.FromContext(ctx))
	if err != nil {
		return "", err
	}
	return tenantid.Normalize(db.TenantID()), nil
}

// Compile-time interface check: the tenant teardown's refusal reads this
// catalog, and a drift in its signature must fail here rather than at the
// wiring site.
var _ tenant.DatabaseLister = (*Manager)(nil)

// TenantDatabases returns the names of the databases owned by tenantID,
// sorted.
//
// It is the catalog behind tenant.TenantService's bottom-up refusal, which is
// why it takes the tenant as an ARGUMENT rather than reading it from the
// context the way ListForTenant does: the caller is a tenant teardown acting
// ON a tenant, not a request acting AS one, and binding a synthetic tenant
// context just to read it back would be the kind of round trip that hides a
// mismatch.
//
// It reads the replicated catalog, so every node gives the same answer
// whichever node created the databases; a catalog it cannot read is an
// error, never an empty list, so the refusal fails closed.
//
// An unknown tenant owns no databases, which is not an error. The system
// tenant is answered like any other (OwnedBy): its databases are those
// recorded with no owner or with the system owner, matching GetForTenant's
// view.
func (m *Manager) TenantDatabases(ctx context.Context, tenantID string) ([]string, error) {
	metas, err := m.TenantRecords(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(metas))
	for _, meta := range metas {
		names = append(names, meta.Name)
	}
	return names, nil
}

// TenantRecords returns tenantID's databases as the replicated catalog
// records them, sorted by name, whether or not this node has opened them: a
// database created through another node is listed before anything here
// opens it. It opens nothing; a caller that needs a database looks it up
// (GetOwned), which opens it on demand.
func (m *Manager) TenantRecords(ctx context.Context, tenantID string) ([]DatabaseMeta, error) {
	cat, err := m.catalog("list tenant databases")
	if err != nil {
		return nil, err
	}
	metas, err := cat.ListTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	sort.Slice(metas, func(i, j int) bool { return metas[i].Name < metas[j].Name })
	return metas, nil
}
