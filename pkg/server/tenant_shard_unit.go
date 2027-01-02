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

package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"time"

	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

var (
	// errTenantShardRestoreUnsupported reports a tenant host whose snapshot
	// provider cannot import a shard online.
	errTenantShardRestoreUnsupported = errors.New("tenant host shard cannot be restored online")

	// errTenantShardSnapshotEmpty reports a snapshot stream of no bytes: no
	// shard exports one, so it is a lost part and never an empty tenant.
	errTenantShardSnapshotEmpty = errors.New("tenant host shard snapshot is empty")

	// errHomeCatalogRecordUnnamed reports a catalog record whose key names no
	// database.
	errHomeCatalogRecordUnnamed = errors.New("catalog record names no database")

	// errTenantHomeStoreMissing reports a tenant whose home store was
	// resolved to none: its unit would lack a part without saying so.
	errTenantHomeStoreMissing = errors.New("tenant has no home store")

	// errTenantCreateUnsupported refuses a restore onto a new tenant on a node
	// that cannot create one, take it back, or tell whether its ID is free.
	errTenantCreateUnsupported = errors.New("node cannot create a tenant for a restore")

	// errTenantUnitSharedStore refuses to create a tenant host for a tenant
	// whose databases were captured from the node's shared store.
	errTenantUnitSharedStore = errors.New("tenant's databases live in the shared store, not on a tenant host")

	// errTenantRecordGone reports a catalog record that was removed as soon
	// as the restore had written it.
	errTenantRecordGone = errors.New("catalog holds no record after it was written")

	// errTenantRecordNotWritten refuses to remove a catalog record the restore
	// did not write.
	errTenantRecordNotWritten = errors.New("restore wrote no catalog record")
)

// TenantShardUnit is a standalone backup unit backed by an isolated
// tenant's own Host: its export is the tenant host shard's snapshot stream
// and its import stops the shard, loads the stream and starts the shard
// again with the inputs the Host was built with.
//
// It checks no permission: whoever calls it authorizes the access to the
// tenant's data first. It can neither revert an import nor tell whether the
// shard is empty, so it implements neither service.StandaloneShardRevert nor
// service.StandaloneShardEmpty, and a restore takes the shard as not empty.
type TenantShardUnit struct {
	reg      *TenantHostRegistry
	tenantID string
}

var _ service.StandaloneShardUnit = (*TenantShardUnit)(nil)

// NewTenantShardUnit returns the shard unit of tenantID's Host in reg. The
// tenant is resolved by each export and import, so one that is unknown,
// sealed, fenced or being moved is refused there. The caller authorizes the
// access first.
func NewTenantShardUnit(reg *TenantHostRegistry, tenantID string) *TenantShardUnit {
	return &TenantShardUnit{reg: reg, tenantID: tenantID}
}

// ExportSnapshot returns the snapshot stream of the tenant's shard. The
// caller holds the tenant's writes off for the call and authorizes the access
// first; the stream then carries every write acknowledged before it.
func (u *TenantShardUnit) ExportSnapshot(ctx context.Context) ([]byte, error) {
	th, err := u.reg.host(ctx, u.tenantID)
	if err != nil {
		return nil, err
	}
	data, err := service.NewHostShardSnapshotProvider(th.adapter, service.WithFencedSnapshot()).SnapshotShard(ctx, tenantHostShardID)
	if err != nil {
		return nil, &TenantHostError{TenantID: u.tenantID, Op: "snapshot", Err: err}
	}
	if len(data) == 0 {
		return nil, &TenantHostError{TenantID: u.tenantID, Op: "snapshot", Err: errTenantShardSnapshotEmpty}
	}
	return data, nil
}

// ImportSnapshot replaces the tenant's shard with the snapshot stream data.
// The shard is down for the call and serves again when it returns; a stream
// that does not load leaves it serving the state it had. When the shard could
// not be started again the error wraps *service.OnlineRestoreRollbackError, or
// a *service.ShardSnapshotError of Op "restart".
//
// The caller authorizes the access first, holds the tenant's writes off and
// runs one import of a tenant at a time.
func (u *TenantShardUnit) ImportSnapshot(ctx context.Context, data []byte) error {
	if len(data) == 0 {
		return &TenantHostError{TenantID: u.tenantID, Op: "restore", Err: errTenantShardSnapshotEmpty}
	}
	th, err := u.reg.host(ctx, u.tenantID)
	if err != nil {
		return err
	}
	// A stopped shard is not on the list a whole-node seal pauses, so the
	// import is held against the pause like a Host build: its restart would
	// otherwise put a serving shard on a sealed node.
	done, err := u.reg.startGate.Load().beginStart()
	if err != nil {
		return &TenantHostError{TenantID: u.tenantID, Op: "restore", Err: err}
	}
	defer done()
	restarter, err := u.reg.shardRestarter(th)
	if err != nil {
		return err
	}
	p := service.NewHostShardSnapshotProvider(th.adapter, service.WithTenantHost(), service.WithShardRestarter(restarter))
	online, ok := p.(service.OnlineShardRestorer)
	if !ok {
		return &TenantHostError{TenantID: u.tenantID, Op: "restore", Err: errTenantShardRestoreUnsupported}
	}
	if err := online.RestoreShardOnline(ctx, tenantHostShardID, data); err != nil {
		return &TenantHostError{TenantID: u.tenantID, Op: "restore", Err: err}
	}
	return nil
}

// host returns the tenant's Host, building it when it is not running yet. It
// refuses whatever Services refuses.
func (r *TenantHostRegistry) host(ctx context.Context, tenantID string) (*tenantHost, error) {
	if _, err := r.Services(ctx, tenantID); err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	th, ok := r.hosts[tenantID]
	if !ok {
		// Closed since Services returned it.
		return nil, &TenantHostError{TenantID: tenantID, Op: "resolve", Err: ErrTenantHostUnavailable}
	}
	return th, nil
}

// tenantShardRestarter stops and starts a tenant Host's shard around a
// snapshot import, with the inputs newTenantHost started it with.
type tenantShardRestarter struct {
	th       *tenantHost
	members  map[uint64]string
	createFn sm.CreateFunc
	shardCfg quicraftconfig.Config
}

var _ service.ShardRestarter = (*tenantShardRestarter)(nil)

// shardRestarter resolves everything a restart of th's shard needs, so that
// nothing but the start itself can fail once the shard is stopped.
func (r *TenantHostRegistry) shardRestarter(th *tenantHost) (*tenantShardRestarter, error) {
	tb, err := r.barrierReg.GetTenant(th.tenantID)
	if err != nil {
		return nil, &TenantHostError{TenantID: th.tenantID, Op: "barrier-lookup", Err: err}
	}
	if tb.IsSealed() {
		return nil, &TenantHostError{TenantID: th.tenantID, Op: "restore", Err: seal.ErrSealed}
	}
	hostCfg, shardCfg := buildTenantRaftConfigs(th.dataRoot, r.raftCfg)
	return &tenantShardRestarter{
		th:       th,
		members:  map[uint64]string{1: hostCfg.RaftAddress},
		createFn: newDataPlaneCreateFunc(tb, th.lessor, th.hub),
		shardCfg: shardCfg,
	}, nil
}

// StopForRestore implements service.ShardRestarter.
func (r *tenantShardRestarter) StopForRestore(shardID uint64) error {
	if err := r.th.host.StopShard(shardID); err != nil {
		return &TenantHostError{TenantID: r.th.tenantID, Op: "stop-shard", Err: err}
	}
	return nil
}

// RestartAfterRestore implements service.ShardRestarter. The wait for the
// shard to serve has a budget of its own.
func (r *tenantShardRestarter) RestartAfterRestore(ctx context.Context, shardID uint64) error {
	if err := r.th.host.StartShard(r.members, false, r.createFn, r.shardCfg); err != nil {
		return &TenantHostError{TenantID: r.th.tenantID, Op: "start-shard", Err: err}
	}
	if err := WaitForShardServing(ctx, r.th.host, shardID); err != nil {
		return &TenantHostError{TenantID: r.th.tenantID, Op: "await-leader", Err: err}
	}
	return nil
}

// HomeCatalogKey is the key of a tenant database's catalog record in the
// tenant's home store, the key database.KVCatalog writes it under.
func HomeCatalogKey(tenantID, name string) []byte {
	return []byte(database.CatalogKey(tenantID, name))
}

// scanHomeCatalog calls fn with the database name and the value of each
// catalog record of tenantID in home; value is valid only during the call. A
// store that cannot be read, or a record that names no database, fails the
// scan: skipping it would hide a database.
func scanHomeCatalog(home storage.Reader, tenantID string, onlyKeys bool, fn func(name string, value []byte) error) (err error) {
	prefix := HomeCatalogKey(tenantID, "")
	it := home.NewIterator(&storage.IteratorOptions{
		LowerBound: prefix,
		UpperBound: storage.PrefixEnd(prefix),
		OnlyKeys:   onlyKeys,
	})
	defer func() {
		if cerr := it.Close(); cerr != nil && err == nil {
			err = &TenantHostError{TenantID: tenantID, Op: "read-catalog", Err: cerr}
		}
	}()
	for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
		name := string(it.Key()[len(prefix):])
		if name == "" {
			return &TenantHostError{TenantID: tenantID, Op: "read-catalog", Err: errHomeCatalogRecordUnnamed}
		}
		if err := fn(name, it.Value()); err != nil {
			return &TenantHostError{TenantID: tenantID, Op: "read-catalog", Err: fmt.Errorf("database %q: %w", name, err)}
		}
	}
	if err := it.Error(); err != nil {
		return &TenantHostError{TenantID: tenantID, Op: "read-catalog", Err: err}
	}
	return nil
}

// homeCatalogDatabases lists a tenant's databases, sorted, from the catalog
// records in its home store. The default database has no record and is always
// listed. The caller authorizes the access first.
func homeCatalogDatabases(home storage.Reader, tenantID string) ([]string, error) {
	out := []string{tenant.DefaultDatabase}
	err := scanHomeCatalog(home, tenantID, true, func(name string, _ []byte) error {
		if name != tenant.DefaultDatabase {
			out = append(out, name)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(out)
	return out, nil
}

// homeCatalogDedicated lists, sorted, the databases of a tenant that keep
// their data in a store of their own, which the tenant's shard does not hold.
// A record that does not decode fails the listing. The caller authorizes the
// access first.
func homeCatalogDedicated(home storage.Reader, tenantID string) ([]string, error) {
	var out []string
	err := scanHomeCatalog(home, tenantID, false, func(name string, value []byte) error {
		var meta database.DatabaseMeta
		if err := json.Unmarshal(value, &meta); err != nil {
			return err
		}
		cfg := database.DatabaseConfig{Backend: meta.Backend, DataDir: meta.DataDir, Barrier: meta.Barrier}
		if servesFromNodeLocalStore(&cfg) {
			out = append(out, name)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(out)
	return out, nil
}

// openEach returns a function that opens each database it is given of
// tenantID with open, and stops at the first that does not open. The caller
// authorizes the access first.
func openEach(tenantID string, open func(ctx context.Context, tenantID, name string) error) func(ctx context.Context, databases []string) error {
	return func(ctx context.Context, databases []string) error {
		for _, db := range databases {
			if db == tenant.DefaultDatabase {
				// The default database has no catalog record: every tenant
				// has it, and the node serves it unopened.
				continue
			}
			if err := open(ctx, tenantID, db); err != nil {
				return &TenantHostError{TenantID: tenantID, Op: "open-database", Err: fmt.Errorf("database %q: %w", db, err)}
			}
		}
		return nil
	}
}

// TenantUnitHooks supply the parts of an isolated tenant's backup unit that
// live outside its tenant host, and create and discard a tenant for a
// restore. No hook checks a permission: the caller of TenantShardSources
// authorizes the access first.
type TenantUnitHooks struct {
	// Home returns the tenant's home store (its barrier backend), the
	// unit's first part. Nil leaves the unit with its shard part only.
	Home func(ctx context.Context, tenantID string) (storage.Storage, error)
	// Databases lists the tenant's databases, the unit's inventory. Nil
	// leaves the unit without one.
	Databases func(ctx context.Context, tenantID string) ([]string, error)
	// Create makes a tenant the target does not hold yet for a restore: its
	// envelope key, its volume and barrier, and its tenant host. The unit
	// carries the backed-up catalog record (service.BackupUnit.Record), whose
	// posture the created tenant takes. A Create that fails leaves nothing of
	// the tenant behind; Discard is not called for it. Nil refuses a restore
	// that needs a new tenant.
	Create func(ctx context.Context, u service.BackupUnit) error
	// Discard removes a tenant Create made with all it holds, beside its
	// catalog record. It is required with Create.
	Discard func(ctx context.Context, tenantID string) error
	// Records is the tenant catalog: a capture reads the tenant's record from
	// it as the unit's catalog part and a restore puts it back, so a restored
	// tenant is a tenant the target serves. It is required with Create. Nil
	// leaves the units of existing tenants without a catalog part.
	Records TenantCatalogRecords
	// BootImported, during a full boot restore, reports whether tenantID was
	// absent from the node when the restore began: its catalog record, if the
	// catalog holds one now, is the one the restore's own system phase
	// imported (the catalog lives in the system store). Nil outside a boot
	// restore, so an online restore refuses any record it meets.
	BootImported func(tenantID string) bool
}

// TenantCatalogRecords reads, restores and takes back tenants' catalog
// records. The tenant services provide it.
type TenantCatalogRecords interface {
	// TenantRecord returns tenantID's stored record, or nil when the catalog
	// holds none.
	TenantRecord(ctx context.Context, tenantID string) ([]byte, error)
	// RestoreTenantRecord writes record as tenantID's record; a catalog that
	// already holds one keeps it, and the call returns nil.
	RestoreTenantRecord(ctx context.Context, tenantID string, record []byte) error
	// RemoveTenantRecord removes tenantID's record while it is still record.
	// A different one stays, and the call is refused.
	RemoveTenantRecord(ctx context.Context, tenantID string, record []byte) error
}

var _ TenantCatalogRecords = (*tenant.TenantService)(nil)

// tenantDiscardTimeout bounds the removal of each tenant a failed
// TenantShardSources created.
const tenantDiscardTimeout = time.Minute

// TenantShardSources returns the backup unit sources of volume-isolated
// tenants, whose databases live on their own tenant host: the home store from
// hooks.Home and the host's shard. There is one per tenant in existing and,
// for each tenant unit in create whose tenant is not in existing, one of the
// tenant hooks.Create makes for the restore. Only the latter is marked
// Created, and it carries hooks.Discard so that a failed restore removes it.
//
// A create of an ID the target already holds is refused with
// *service.RestoreTargetNotEmptyError before anything is provisioned. A call
// that fails removes every tenant it created, also when ctx is cancelled; the
// error names one that could not be removed.
//
// It checks no permission: the caller authorizes the access to every tenant
// it names, and the creation of the new ones, first.
func TenantShardSources(ctx context.Context, reg *TenantHostRegistry, existing []string, create []service.BackupUnit, hooks TenantUnitHooks) (srcs []service.StandaloneUnitSource, err error) {
	var made []string
	defer func() {
		if err == nil {
			return
		}
		srcs = nil
		for _, id := range slices.Backward(made) {
			err = errors.Join(err, discardTenant(ctx, id, hooks.Discard))
		}
	}()

	have := make(map[string]bool, len(existing)+len(create))
	for _, id := range existing {
		if have[id] {
			continue
		}
		have[id] = true
		src, err := tenantShardSource(ctx, reg, id, hooks)
		if err != nil {
			return nil, err
		}
		srcs = append(srcs, src)
	}
	for _, u := range create {
		id := u.TenantID
		if u.Kind != service.BackupUnitTenant || have[id] {
			continue
		}
		have[id] = true
		if err := tenantIDUnclaimed(ctx, u, hooks); err != nil {
			return nil, err
		}
		if err := hooks.Create(ctx, u); err != nil {
			return nil, &TenantHostError{TenantID: id, Op: "create", Err: err}
		}
		made = append(made, id)
		src, err := tenantShardSource(ctx, reg, id, hooks)
		if err != nil {
			return nil, err
		}
		src.Created = true
		src.Discard = func(ctx context.Context) error { return hooks.Discard(ctx, id) }
		srcs = append(srcs, src)
	}
	return srcs, nil
}

// discardTenant removes a tenant created for a restore that failed, also when
// ctx is cancelled.
func discardTenant(ctx context.Context, tenantID string, discard func(ctx context.Context, tenantID string) error) error {
	dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), tenantDiscardTimeout)
	defer cancel()
	if err := discard(dctx, tenantID); err != nil {
		return &TenantHostError{TenantID: tenantID, Op: "discard", Err: err}
	}
	return nil
}

// tenantShardSource returns the unit source of one tenant the node holds.
func tenantShardSource(ctx context.Context, reg *TenantHostRegistry, tenantID string, hooks TenantUnitHooks) (service.StandaloneUnitSource, error) {
	src := service.StandaloneUnitSource{
		Unit:  service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: tenantID},
		Shard: NewTenantShardUnit(reg, tenantID),
	}
	if hooks.Home != nil {
		home, err := hooks.Home(ctx, tenantID)
		if err == nil && home == nil {
			err = errTenantHomeStoreMissing
		}
		if err != nil {
			return service.StandaloneUnitSource{}, &TenantHostError{TenantID: tenantID, Op: "home-store", Err: err}
		}
		src.Store = home
	}
	if hooks.Databases != nil {
		dbs, err := hooks.Databases(ctx, tenantID)
		if err != nil {
			return service.StandaloneUnitSource{}, &TenantHostError{TenantID: tenantID, Op: "list-databases", Err: err}
		}
		src.Unit.Databases = dbs
	}
	if hooks.Records != nil {
		src.Catalog = &tenantUnitCatalog{
			records:      hooks.Records,
			tenantID:     tenantID,
			bootImported: hooks.BootImported != nil && hooks.BootImported(tenantID),
		}
	}
	return src, nil
}

// tenantIDUnclaimed refuses to create the tenant of u when the target already
// holds a catalog record under its ID (*service.RestoreTargetNotEmptyError),
// when it cannot tell, or when the hooks could not take the tenant back. A
// tenant whose databases live in the node's shared store has no tenant host,
// so it is not created here.
func tenantIDUnclaimed(ctx context.Context, u service.BackupUnit, hooks TenantUnitHooks) error {
	refuse := func(err error) error {
		return &TenantHostError{TenantID: u.TenantID, Op: "create", Err: err}
	}
	switch {
	case u.TenantID == "":
		return refuse(tenant.ErrEmptyTenantID)
	case hooks.Create == nil || hooks.Discard == nil || hooks.Records == nil:
		return refuse(errTenantCreateUnsupported)
	case u.SharedStore:
		return refuse(errTenantUnitSharedStore)
	}
	held, err := hooks.Records.TenantRecord(ctx, u.TenantID)
	if err != nil {
		return &TenantHostError{TenantID: u.TenantID, Op: "catalog", Err: err}
	}
	// A full boot restore imports the system unit first, and the tenant
	// catalog with it: the record of a tenant absent when the restore began,
	// identical to the one its unit carries, is the restore's own.
	imported := hooks.BootImported != nil && hooks.BootImported(u.TenantID) && bytes.Equal(held, u.Record)
	if held != nil && !imported {
		return &service.RestoreTargetNotEmptyError{Unit: u.Name()}
	}
	return nil
}

// tenantUnitCatalog is one tenant unit's view of the tenant catalog. It
// belongs to one capture or restore and is not safe for concurrent use. It
// checks no permission: the caller authorizes the access to the unit first.
type tenantUnitCatalog struct {
	records  TenantCatalogRecords
	tenantID string
	// bootImported tells that a record the catalog holds may be the one this
	// boot restore's system phase imported.
	bootImported bool
	// written is the record this catalog last tried to write, nil before.
	written []byte
}

var (
	_ service.StandaloneUnitCatalog        = (*tenantUnitCatalog)(nil)
	_ service.StandaloneUnitCatalogCreator = (*tenantUnitCatalog)(nil)
	_ service.StandaloneUnitCatalogRemover = (*tenantUnitCatalog)(nil)
)

// ReadRecord implements service.StandaloneUnitCatalog.
func (c *tenantUnitCatalog) ReadRecord(ctx context.Context) ([]byte, error) {
	record, err := c.records.TenantRecord(ctx, c.tenantID)
	if err != nil {
		return nil, &TenantHostError{TenantID: c.tenantID, Op: "read-record", Err: err}
	}
	return record, nil
}

// RestoreRecord implements service.StandaloneUnitCatalog.
func (c *tenantUnitCatalog) RestoreRecord(ctx context.Context, record []byte) error {
	// Kept before the write: one that fails may have been committed.
	c.written = bytes.Clone(record)
	if err := c.records.RestoreTenantRecord(ctx, c.tenantID, record); err != nil {
		return &TenantHostError{TenantID: c.tenantID, Op: "restore-record", Err: err}
	}
	return nil
}

// CreateRecord implements service.StandaloneUnitCatalogCreator. A record the
// catalog already holds is service.ErrUnitRecordHeld, one with the same bytes
// too, unless this boot restore's system phase brought it back. The catalog
// keeps a record that another create commits after that check, without an
// error, so the record is read back.
func (c *tenantUnitCatalog) CreateRecord(ctx context.Context, record []byte) error {
	held, err := c.ReadRecord(ctx)
	if err != nil {
		return err
	}
	if held != nil {
		if c.bootImported && bytes.Equal(held, record) {
			return nil
		}
		return service.ErrUnitRecordHeld
	}
	if err := c.RestoreRecord(ctx, record); err != nil {
		return err
	}
	held, err = c.ReadRecord(ctx)
	switch {
	case err != nil:
		return err
	case held == nil:
		return &TenantHostError{TenantID: c.tenantID, Op: "create-record", Err: errTenantRecordGone}
	case !bytes.Equal(held, record):
		return service.ErrUnitRecordHeld
	}
	return nil
}

// RemoveRecord implements service.StandaloneUnitCatalogRemover. It removes the
// record CreateRecord or RestoreRecord wrote and no other: one that another
// write has replaced stays, and the call is refused.
func (c *tenantUnitCatalog) RemoveRecord(ctx context.Context) error {
	if c.written == nil {
		return &TenantHostError{TenantID: c.tenantID, Op: "remove-record", Err: errTenantRecordNotWritten}
	}
	if err := c.records.RemoveTenantRecord(ctx, c.tenantID, c.written); err != nil {
		return &TenantHostError{TenantID: c.tenantID, Op: "remove-record", Err: err}
	}
	return nil
}
