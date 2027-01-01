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
	"io/fs"
	"log/slog"
	"os"
	"path"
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
// node is applied to the local entry.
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
		if _, rerr := m.reconcile(ctx, cat, k, db, meta, ok); rerr != nil {
			m.logger.Warn("database entry not brought in line with its catalog record; the next access tries again",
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
// db's are taken from a record adoptRecord reads again, never from meta.
// A record that cannot be read again is the error returned, with db's settings
// as they were; a drop fence in meta is set even then. The etcd listener
// follows an adopted setting last, once db is in line with the record.
// It reports whether db was handed to release, so a caller resolving the name
// goes back through Open. A release that had to keep the obsolete entry is
// returned as a StaleDatabaseError: the entry is marked obsolete, and Open
// refuses it rather than serve it, until a later release removes it.
func (m *Manager) reconcile(ctx context.Context, cat Catalog, key dbKey, db *Database, meta DatabaseMeta, recorded bool) (bool, error) {
	etcdChanged := false
	if recorded && meta.Incarnation == db.Incarnation() && !db.hasSettings(meta.Protocol, meta.SQL) {
		dropping := meta.Dropping
		var err error
		if meta, recorded, etcdChanged, err = m.adoptRecord(ctx, cat, key, db, meta); err != nil {
			// The record read first fences db whatever its settings are.
			if dropping {
				db.SetDropping(true)
			}
			return false, err
		}
	}
	if !recorded || meta.Incarnation != db.Incarnation() {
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
		// follows the record db now applies.
		m.observeEtcd(key.tenant, key.name, meta.Protocol.Etcd)
	}
	return false, nil
}

// adoptRecord makes db's protocol and SQL settings those of its catalog
// record, and returns the record it read last (recorded false: there is none
// any more) for reconcile to go on with, and whether db's etcd setting
// changed, for the caller to tell the listener. meta is the record the caller
// read. A record of another incarnation changes nothing, and one that names
// another database is refused, as one read first is.
//
// The order is what keeps an older record from undoing an update made on this
// node: db's configuration is loaded first, then the record is read, and it
// is adopted only over that same configuration. An update that has ended by
// the load has written the record this reads; one that starts later replaces
// the configuration, and the record is read again, until ctx ends. While an
// update is in progress its setting may not be recorded yet, so nothing is
// adopted and meta is returned as it came: the update adopts the record
// itself when it ends (Manager.updateSettings). No lock is held across the
// catalog read.
func (m *Manager) adoptRecord(ctx context.Context, cat Catalog, key dbKey, db *Database, meta DatabaseMeta) (_ DatabaseMeta, recorded, etcdChanged bool, _ error) {
	for {
		old := db.config.Load()
		if db.settingsUpdates.Load() != 0 {
			return meta, true, false, nil
		}
		read, err := cat.Get(ctx, key.tenant, key.name)
		var notFound *NotFoundError
		if errors.As(err, &notFound) {
			return DatabaseMeta{}, false, false, nil
		}
		if err != nil {
			return DatabaseMeta{}, false, false, err
		}
		if err := validateRecordMeta(key, read); err != nil {
			return DatabaseMeta{}, false, false, err
		}
		if read.Incarnation != db.Incarnation() {
			return read, true, false, nil
		}
		adopted, changed := db.adoptSettings(old, read.Protocol, read.SQL)
		if adopted {
			return read, true, changed, nil
		}
		if err := ctx.Err(); err != nil {
			return DatabaseMeta{}, false, false, err
		}
	}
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
	meta, err := cat.Get(ctx, key.tenant, key.name)
	var notFound *NotFoundError
	switch {
	case err == nil && meta.Incarnation == db.Incarnation():
		db.obsolete.Store(false)
		return nil
	case err != nil && !errors.As(err, &notFound):
		m.logger.Warn("database not released: its catalog record could not be read",
			slog.String("tenant", key.tenant), slog.String("name", key.name),
			slog.String("error", err.Error()))
		return &StaleDatabaseError{Name: key.name, TenantID: key.tenant, Err: err}
	}
	if !m.databases.CompareAndDelete(key, db) {
		return nil
	}
	m.observeEtcd(key.tenant, key.name, nil)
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
	kept, err := removeDirKeepingBuckets(m.dbDir(key.tenant, key.name))
	if err != nil {
		m.logger.Warn("released database directory was not removed",
			slog.String("name", key.name), slog.String("error", err.Error()))
	}
	if kept {
		m.logger.Warn("released database directory kept in part: an object-storage bucket is inside it",
			slog.String("tenant", key.tenant), slog.String("name", key.name))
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

// errNodeBucketInstanceMissing is returned for a data directory without an
// instance file.
var errNodeBucketInstanceMissing = errors.New("the " + nodeBucketInstanceFile + " file is missing")

// bucketFormatMarker is the object at the root of every bucket an
// object-storage engine of this node opened (pkg/storage/objstore, which this
// package does not import). The local provider keeps an object as a file of
// its name, so a directory holding it is a bucket root.
const bucketFormatMarker = "qrdb-objstore-format"

// removeDirKeepingBuckets removes dir and everything below it except the
// bucket roots of the local provider, each with its commit-journal sibling
// and the directories leading to it, and reports whether it kept one. The
// Manager does not know where the node's bucket is, so a bucket is
// recognized by its format marker. A dir that is itself a bucket root loses
// the database's store and barrier metadata directories only. A symbolic link
// is removed, never followed.
func removeDirKeepingBuckets(dir string) (bool, error) {
	fi, err := os.Lstat(dir)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return false, nil
	case err != nil:
		return false, err
	case !fi.IsDir():
		return false, os.Remove(dir)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return false, err
	}
	defer func() { _ = root.Close() }()
	kept, isBucket, err := removeTreeKeepingBuckets(root, ".")
	if isBucket {
		// No object of a bucket is below these two names.
		for _, sub := range []string{dataSubDir, barrierMetaSubDir} {
			subKept, _, serr := removeTreeKeepingBuckets(root, sub)
			if serr == nil && !subKept {
				serr = root.Remove(sub)
			}
			if !errors.Is(serr, fs.ErrNotExist) {
				err = errors.Join(err, serr)
			}
		}
	}
	if kept || err != nil {
		return kept, err
	}
	return false, os.Remove(dir)
}

// removeTreeKeepingBuckets empties the directory name of root as
// removeDirKeepingBuckets describes. It reports whether anything was kept,
// and whether name is itself a bucket root, which loses only a database's
// instance file, never an object, so that no later store there opens the old
// prefix. A directory that cannot be read may hold a bucket: it stays, as does
// its commit-journal sibling, with the error.
func removeTreeKeepingBuckets(root *os.Root, name string) (kept, isBucket bool, err error) {
	entries, err := fs.ReadDir(root.FS(), name)
	if err != nil {
		return false, false, err
	}
	journals := map[string]bool{}
	for _, e := range entries {
		if e.Name() == bucketFormatMarker && e.Type().IsRegular() {
			err := root.Remove(path.Join(name, nodeBucketInstanceFile))
			if errors.Is(err, fs.ErrNotExist) {
				err = nil
			}
			return true, true, err
		}
	}
	var failed error
	// The entries are sorted: a bucket root comes before its journal.
	for _, e := range entries {
		child := path.Join(name, e.Name())
		if journals[e.Name()] {
			continue
		}
		if e.IsDir() {
			childKept, bucket, err := removeTreeKeepingBuckets(root, child)
			// A directory that could not be read may be a bucket too.
			if bucket || err != nil {
				journals[e.Name()+objstoreJournalSuffix] = true
			}
			kept = kept || childKept
			failed = errors.Join(failed, err)
			if childKept || err != nil {
				continue
			}
		}
		if err := root.Remove(child); err != nil && !errors.Is(err, fs.ErrNotExist) {
			failed = errors.Join(failed, err)
		}
	}
	return kept, false, failed
}

// nodeBucketPrefix returns the prefix db's objects sit under in the node's
// bucket, and "" for a database that keeps none there.
func nodeBucketPrefix(db *Database) (string, error) {
	cfg := db.Config()
	if cfg.Backend != BackendObjstore || cfg.Objstore != nil {
		return "", nil
	}
	dir, err := os.OpenRoot(db.DataDir())
	if err != nil {
		return "", err
	}
	defer func() { _ = dir.Close() }()
	// The release holds the claim on the name: a special file must not block
	// the read, nor a large one be read whole.
	raw, kind, err := readOwnerEntry(dir, db.DataDir(), nodeBucketInstanceFile, nodeBucketInstanceLen)
	switch {
	case err != nil:
		return "", err
	case kind == ownerEntryMissing:
		return "", errNodeBucketInstanceMissing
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
	meta, err := cat.Get(ctx, key.tenant, key.name)
	if err != nil || meta.Incarnation != db.Incarnation() || meta.Dropping {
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
	return m.updateProtocol(db, protocol)
}

// UpdateEtcdForTenant updates etcd config after verifying tenant ownership.
func (m *Manager) UpdateEtcdForTenant(ctx context.Context, name string, etcd *EtcdConfig) error {
	db, err := m.GetOwned(name, tenant.FromContext(ctx))
	if err != nil {
		return err
	}
	return m.updateEtcd(db, etcd)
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
	return m.updateSQL(db, sqlCfg)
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
