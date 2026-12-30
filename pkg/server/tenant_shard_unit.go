package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/store"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// ErrTenantShardRestoreUnsupported reports a tenant host whose snapshot
// provider cannot import a shard online.
var ErrTenantShardRestoreUnsupported = errors.New("tenant host shard cannot be restored online")

// TenantShardUnit is a standalone backup unit backed by an isolated
// tenant's own Host: its export is the tenant host shard's snapshot stream
// and its import stops the shard, loads the stream and starts the shard
// again with the inputs the Host was built with.
type TenantShardUnit struct {
	reg      *TenantHostRegistry
	tenantID string

	// beforeSnapshot, when set (tests), runs in a pinned export before
	// its snapshot is requested.
	beforeSnapshot func()
}

var (
	_ service.StandaloneShardUnit      = (*TenantShardUnit)(nil)
	_ service.StandaloneShardDatabases = (*TenantShardUnit)(nil)
)

// errEmptyDatabasePrefix refuses a database read with an empty prefix,
// which would read the whole shard.
var errEmptyDatabasePrefix = errors.New("empty database key prefix")

var errTenantShardNotStarted = errors.New("tenant host shard state machine not started")

// errTenantShardNoPinnedSnapshot: a pin taken for a database selection was
// asked for the whole shard's snapshot.
var errTenantShardNoPinnedSnapshot = errors.New("tenant host shard pin holds no snapshot")

// NewTenantShardUnit returns the shard unit of tenantID's Host in reg. The
// Host is resolved (and built when not yet started) through reg on each
// call.
func NewTenantShardUnit(reg *TenantHostRegistry, tenantID string) *TenantShardUnit {
	return &TenantShardUnit{reg: reg, tenantID: tenantID}
}

// selectLeaseRecords keeps recs' records outside the lease table and, of the
// lease table's, the bindings of keys selects accepts and the leases they
// name (lease.SelectRecords).
func selectLeaseRecords(recs []store.StoredRecord, selects func(key []byte) bool) []store.StoredRecord {
	var table []lease.Record
	out := recs[:0]
	for _, r := range recs {
		if lease.IsTableKey(r.Key) {
			table = append(table, lease.Record{Key: r.Key, Value: r.Value})
			continue
		}
		out = append(out, r)
	}
	for _, r := range lease.SelectRecords(table, selects) {
		out = append(out, store.StoredRecord{Key: r.Key, Value: r.Value})
	}
	return out
}

// isFloorKey reports whether stored is a compaction floor record's key.
func isFloorKey(stored []byte) bool {
	_, err := mvcc.DecodeCompactionFloorKey(stored)
	return err == nil
}

// selectFloorRecords keeps recs' records that are no compaction floor and,
// of the floors, those covering prefixes, as mvcc.SelectionFloors selects
// them from a store: a floor under a selected prefix as it is, and a floor
// over one as a floor of that prefix.
func selectFloorRecords(recs []store.StoredRecord, prefixes [][]byte) ([]store.StoredRecord, error) {
	floors := make(map[string]int64)
	raise := func(prefix []byte, rev int64) {
		if rev > floors[string(prefix)] {
			floors[string(prefix)] = rev
		}
	}
	out := recs[:0]
	for _, r := range recs {
		prefix, err := mvcc.DecodeCompactionFloorKey(r.Key)
		if err != nil {
			out = append(out, r)
			continue
		}
		rev, err := mvcc.DecodeRevision(r.Value)
		if err != nil {
			return nil, err
		}
		for _, sel := range prefixes {
			switch {
			case bytes.HasPrefix(prefix, sel):
				raise(prefix, rev)
			case bytes.HasPrefix(sel, prefix):
				raise(sel, rev)
			}
		}
	}
	keys := make([]string, 0, len(floors))
	for p := range floors {
		keys = append(keys, p)
	}
	sort.Strings(keys)
	for _, p := range keys {
		out = append(out, store.StoredRecord{Key: mvcc.CompactionFloorKey([]byte(p)), Value: mvcc.EncodeRevision(floors[p])})
	}
	return out, nil
}

// floorPrefix is service.StandaloneShardFloors for a part over an MVCC
// store: the prefix a compaction floor record covers.
func floorPrefix(stored []byte) ([]byte, bool) {
	prefix, err := mvcc.DecodeCompactionFloorKey(stored)
	return prefix, err == nil
}

// FloorPrefix implements service.StandaloneShardFloors.
func (u *TenantShardUnit) FloorPrefix(stored []byte) ([]byte, bool) {
	return floorPrefix(stored)
}

// PinExport pins the tenant shard's state for a capture: its stored
// records are pinned and, when snapshot is set, the shard snapshot is
// taken and PinExport returns once that snapshot is exported. Both are
// taken inside the capture's write fence, so they hold the same state; the
// pin's ExportSnapshot and ReadPrefixes return it after the fence is
// released. The wait is on this export's own snapshot: another snapshot
// the shard prepares meanwhile (an automatic one) does not end it, so the
// fence never admits a write the export could still take.
func (u *TenantShardUnit) PinExport(ctx context.Context, snapshot bool) (service.StandaloneShardPin, error) {
	th, err := u.reg.host(ctx, u.tenantID)
	if err != nil {
		return nil, err
	}
	m := th.machine.Load()
	if m == nil {
		return nil, &TenantHostError{TenantID: u.tenantID, Op: "pin", Err: errTenantShardNotStarted}
	}
	records, err := m.PinStoredRecords(ctx)
	if err != nil {
		return nil, &TenantHostError{TenantID: u.tenantID, Op: "pin", Err: err}
	}
	pin := &tenantShardPin{TenantShardUnit: u, records: records}
	if !snapshot {
		return pin, nil
	}
	exportCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	pin.cancel, pin.done = cancel, make(chan struct{})
	go func() {
		defer close(pin.done)
		if u.beforeSnapshot != nil {
			u.beforeSnapshot()
		}
		pin.snapshot, pin.err = service.NewHostShardSnapshotProvider(th.adapter, service.WithFencedSnapshot()).SnapshotShard(exportCtx, tenantHostShardID)
	}()
	select {
	case <-pin.done:
	case <-ctx.Done():
		_ = pin.Close()
		return nil, ctx.Err()
	}
	return pin, nil
}

// tenantShardPin is a TenantShardUnit's state pinned by PinExport.
type tenantShardPin struct {
	*TenantShardUnit
	records *store.StoredRecordsPin

	// cancel and done are the pinned snapshot's export, nil when none was
	// requested; snapshot and err are its result once done is closed.
	cancel   context.CancelFunc
	done     chan struct{}
	snapshot []byte
	err      error
}

// ExportSnapshot returns the snapshot pinned with the records.
func (p *tenantShardPin) ExportSnapshot(ctx context.Context) ([]byte, error) {
	if p.done == nil {
		return nil, &TenantHostError{TenantID: p.tenantID, Op: "snapshot", Err: errTenantShardNoPinnedSnapshot}
	}
	select {
	case <-p.done:
		return p.snapshot, p.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// ReadPrefixes reads the pinned records.
func (p *tenantShardPin) ReadPrefixes(ctx context.Context, prefixes [][]byte) ([]service.ShardKeyValue, error) {
	return p.readPrefixes(ctx, prefixes, p.records.Records)
}

// Close releases the pinned records and ends the snapshot's export.
func (p *tenantShardPin) Close() error {
	p.records.Close()
	if p.cancel != nil {
		p.cancel()
		<-p.done
	}
	return nil
}

// ExportSnapshot returns the tenant host shard's snapshot stream.
func (u *TenantShardUnit) ExportSnapshot(ctx context.Context) ([]byte, error) {
	th, err := u.reg.host(ctx, u.tenantID)
	if err != nil {
		return nil, err
	}
	return service.NewHostShardSnapshotProvider(th.adapter, service.WithFencedSnapshot()).SnapshotShard(ctx, tenantHostShardID)
}

// ImportSnapshot loads data into the tenant host shard: stop, import,
// restart. A failed import restarts the shard on its prior state.
func (u *TenantShardUnit) ImportSnapshot(ctx context.Context, data []byte) error {
	th, err := u.reg.host(ctx, u.tenantID)
	if err != nil {
		return err
	}
	p := service.NewHostShardSnapshotProvider(th.adapter, service.WithTenantHost(), service.WithShardRestarter(tenantShardRestarter{th: th}))
	online, ok := p.(service.OnlineShardRestorer)
	if !ok {
		return &TenantHostError{TenantID: u.tenantID, Op: "restore", Err: ErrTenantShardRestoreUnsupported}
	}
	return online.RestoreShardOnline(ctx, tenantHostShardID, data)
}

// ReadPrefixes returns every record of the tenant's host shard whose
// logical key sits under any of prefixes, as the shard stores it: a
// database-selective capture's shard part. Records are read from the
// shard's state machine, so a database's KV revisions, time-series points
// and retention, and secondary index entries and definitions all travel,
// and its write fence (held by the capture) does not apply.
func (u *TenantShardUnit) ReadPrefixes(ctx context.Context, prefixes [][]byte) ([]service.ShardKeyValue, error) {
	for _, p := range prefixes {
		if len(p) == 0 {
			return nil, &TenantHostError{TenantID: u.tenantID, Op: "read databases", Err: errEmptyDatabasePrefix}
		}
	}
	m, err := u.machine(ctx, "read databases")
	if err != nil {
		return nil, err
	}
	return u.readPrefixes(ctx, prefixes, m.StoredRecords)
}

// readPrefixes is ReadPrefixes over the records read returns.
func (u *TenantShardUnit) readPrefixes(ctx context.Context, prefixes [][]byte, read func(context.Context, func([]byte) bool) ([]store.StoredRecord, error)) ([]service.ShardKeyValue, error) {
	for _, p := range prefixes {
		if len(p) == 0 {
			return nil, &TenantHostError{TenantID: u.tenantID, Op: "read databases", Err: errEmptyDatabasePrefix}
		}
	}
	recs, err := read(ctx, func(stored []byte) bool {
		if lease.IsTableKey(stored) || isFloorKey(stored) {
			return true
		}
		key, ok := mvcc.StoredSelectionKey(stored)
		return ok && hasPrefix(key, prefixes)
	})
	if err != nil {
		return nil, &TenantHostError{TenantID: u.tenantID, Op: "read databases", Err: err}
	}
	// The lease table names no database: only the bindings of the
	// selected keys and the leases they name travel with them.
	recs = selectLeaseRecords(recs, func(key []byte) bool { return hasPrefix(key, prefixes) })
	// Nor does a compaction floor: the floors covering the selected
	// prefixes travel, so a restore refuses a read below them as the
	// source does.
	recs, err = selectFloorRecords(recs, prefixes)
	if err != nil {
		return nil, &TenantHostError{TenantID: u.tenantID, Op: "read databases", Err: err}
	}
	out := make([]service.ShardKeyValue, len(recs))
	for i, r := range recs {
		out[i] = service.ShardKeyValue{Key: r.Key, Value: r.Value}
	}
	return out, nil
}

// WriteKeys writes records ReadPrefixes returned into the tenant's host
// shard as stored, raising the shard's revision counter over them and
// reloading its index definitions: a database-selective restore. The tenant
// host is the single replica of its shard and the restore holds its write
// fence, so the records are written beneath the running state machine as a
// snapshot recovery writes them.
func (u *TenantShardUnit) WriteKeys(ctx context.Context, kvs []service.ShardKeyValue) error {
	m, err := u.machine(ctx, "restore databases")
	if err != nil {
		return err
	}
	recs := make([]store.StoredRecord, len(kvs))
	for i, kv := range kvs {
		recs[i] = store.StoredRecord{Key: kv.Key, Value: kv.Value}
	}
	if err := m.ImportStoredRecords(ctx, recs); err != nil {
		return &TenantHostError{TenantID: u.tenantID, Op: "restore databases", Err: err}
	}
	return nil
}

// SelectionKey implements service.StandaloneShardKeys: the records
// ReadPrefixes returns carry their keys as the shard stores them.
func (u *TenantShardUnit) SelectionKey(stored []byte) ([]byte, bool) {
	return mvcc.StoredSelectionKey(stored)
}

// RenamesLeaseOwners implements service.StandaloneShardLeaseOwners: the
// import WriteKeys runs (store.MVCCStateMachine.ImportStoredRecords) gives
// each lease ownership record its lease's new id.
func (u *TenantShardUnit) RenamesLeaseOwners() bool { return true }

// machine returns the tenant shard's running state machine.
func (u *TenantShardUnit) machine(ctx context.Context, op string) (*store.MVCCStateMachine, error) {
	th, err := u.reg.host(ctx, u.tenantID)
	if err != nil {
		return nil, err
	}
	m := th.machine.Load()
	if m == nil {
		return nil, &TenantHostError{TenantID: u.tenantID, Op: op, Err: errTenantShardNotStarted}
	}
	return m, nil
}

// host resolves tenantID's started Host, building it when needed.
func (r *TenantHostRegistry) host(ctx context.Context, tenantID string) (*tenantHost, error) {
	if _, err := r.Services(ctx, tenantID); err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	th, ok := r.hosts[tenantID]
	if !ok {
		return nil, &TenantHostError{TenantID: tenantID, Op: "resolve", Err: ErrTenantHostUnavailable}
	}
	return th, nil
}

// tenantShardRestarter stops and restarts a tenant host's shard around a
// snapshot import, with the members, state machine and shard config the
// Host was started with.
type tenantShardRestarter struct {
	th *tenantHost
}

func (r tenantShardRestarter) StopForRestore(shardID uint64) error {
	return r.th.host.StopShard(shardID)
}

func (r tenantShardRestarter) RestartAfterRestore(ctx context.Context, shardID uint64) error {
	if err := r.th.host.StartShard(r.th.members, false, r.th.createFn, r.th.shardCfg); err != nil {
		return &TenantHostError{TenantID: r.th.tenantID, Op: "start-shard", Err: err}
	}
	if err := WaitForShardServing(ctx, r.th.host, shardID); err != nil {
		return &TenantHostError{TenantID: r.th.tenantID, Op: "await-leader", Err: err}
	}
	return nil
}

// TenantShardSources returns the two-part unit sources of an isolated
// tenant set (its home store from hooks.Home and its tenant host's shard):
// one per tenant in existing, and, for each tenant unit in create whose
// tenant is not in existing, the tenant hooks.Create makes for the restore.
// A created tenant's source is marked Created, which makes it the only kind
// of tenant unit a restore may import into (service.StandaloneUnitSource),
// and carries hooks.Discard so a failed import removes it again.
func TenantShardSources(ctx context.Context, reg *TenantHostRegistry, existing []string, create []service.BackupUnit, hooks TenantUnitHooks) ([]service.StandaloneUnitSource, error) {
	have := make(map[string]bool, len(existing))
	out := make([]service.StandaloneUnitSource, 0, len(existing)+len(create))
	source := func(id string, created, shared bool) (service.StandaloneUnitSource, error) {
		src := service.StandaloneUnitSource{
			Unit:    service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: id, SharedStore: shared},
			Shard:   NewTenantShardUnit(reg, id),
			Created: created,
		}
		if hooks.PrefixTenant != nil && hooks.PrefixTenant(id) {
			// No home store, tenant host or barrier: the unit is the
			// tenant's records in the shared store and its catalog
			// record, carried whole (no Databases, so a database
			// selection of it is refused rather than partial).
			if hooks.SharedStore == nil {
				return src, &TenantHostError{TenantID: id, Op: "shared store", Err: ErrTenantHostUnavailable}
			}
			src.Unit.SharedStore = true
			src.Shard = sharedStorePart{store: hooks.SharedStore, tenantID: id, watermark: hooks.SharedWatermark, written: new([][]byte), catalog: true}
			if hooks.Records != nil {
				src.Catalog = tenantUnitCatalog{records: hooks.Records, tenantID: id}
			}
			return src, nil
		}
		if shared {
			src.Shard = sharedStorePart{store: hooks.SharedStore, tenantID: id, watermark: hooks.SharedWatermark, written: new([][]byte)}
		}
		if hooks.Home != nil {
			home, err := hooks.Home(ctx, id)
			if err != nil {
				return src, &TenantHostError{TenantID: id, Op: "home store", Err: err}
			}
			src.Store = home
		}
		if hooks.Databases != nil {
			dbs, err := hooks.Databases(ctx, id)
			if err != nil && errors.Is(err, ErrTenantBackupInProgress) && src.Store != nil {
				// A capture lists its units again under its own write
				// fence, which the node's database service is not
				// admitted through: the tenant's catalog records are read
				// from its home store directly, which the fence holds
				// still.
				dbs, err = homeCatalogDatabases(src.Store, id)
			}
			if err != nil {
				return src, &TenantHostError{TenantID: id, Op: "list databases", Err: err}
			}
			src.Unit.Databases = dbs
			src.DatabasePrefix = TenantDatabasePrefix(id)
			src.DatabaseKeys = func(db string) [][]byte { return [][]byte{HomeCatalogKey(id, db)} }
			if hooks.Open != nil {
				src.OpenDatabases = openEach(id, hooks.Open)
			}
		}
		if hooks.Records != nil {
			src.Catalog = tenantUnitCatalog{records: hooks.Records, tenantID: id}
		}
		if created && hooks.Discard != nil {
			src.Discard = func(ctx context.Context) error { return hooks.Discard(ctx, id) }
		}
		return src, nil
	}
	for _, id := range existing {
		if have[id] {
			continue
		}
		have[id] = true
		// A tenant's databases live on its own tenant host only when it is
		// volume-isolated; a barrier-isolated tenant's live in the shared
		// system store under its namespace prefixes.
		shared := false
		if hooks.SharedStore != nil && (hooks.PrefixTenant == nil || !hooks.PrefixTenant(id)) {
			volume, err := reg.HostsTenant(ctx, id)
			if err != nil {
				return nil, &TenantHostError{TenantID: id, Op: "isolation", Err: err}
			}
			shared = !volume
		}
		src, err := source(id, false, shared)
		if err != nil {
			return nil, err
		}
		out = append(out, src)
	}
	for _, u := range create {
		if u.Kind != service.BackupUnitTenant || have[u.TenantID] {
			continue
		}
		if hooks.Create == nil {
			return nil, &TenantHostError{TenantID: u.TenantID, Op: "create", Err: ErrTenantHostUnavailable}
		}
		// A tenant without a barrier here may still be live: a prefix
		// tenant holds a catalog record and data in the shared store
		// under its namespace, but no barrier of its own. Provisioning
		// one under its id would let the import write into that tenant.
		if err := tenantIDUnclaimed(ctx, u, hooks); err != nil {
			return nil, err
		}
		if err := hooks.Create(ctx, u); err != nil {
			return nil, &TenantHostError{TenantID: u.TenantID, Op: "create", Err: err}
		}
		have[u.TenantID] = true
		// The tenant is not on the target yet: its unit's database part
		// goes where the backup recorded it was captured from.
		src, err := source(u.TenantID, true, u.SharedStore && hooks.SharedStore != nil)
		if err != nil {
			if hooks.Discard != nil {
				_ = hooks.Discard(ctx, u.TenantID)
			}
			return nil, err
		}
		out = append(out, src)
	}
	return out, nil
}

// tenantIDUnclaimed refuses a restore that would create tenant u.TenantID
// when the target already holds that id: a record of it in the tenant
// catalog, or data under its namespace in the shared store (a prefix
// tenant has both and no barrier). Either is a RestoreTargetNotEmptyError,
// returned before anything is provisioned.
func tenantIDUnclaimed(ctx context.Context, u service.BackupUnit, hooks TenantUnitHooks) error {
	refuse := &service.RestoreTargetNotEmptyError{Unit: u.Name()}
	if hooks.Records != nil {
		rec, err := hooks.Records.TenantRecord(ctx, u.TenantID)
		if err != nil {
			return &TenantHostError{TenantID: u.TenantID, Op: "catalog", Err: err}
		}
		// A full boot restore imports the system unit first, and the
		// tenant catalog with it: the record of a tenant absent when the
		// restore began, identical to the one its unit carries, is the
		// restore's own, not a tenant already on the target.
		imported := hooks.BootImported != nil && hooks.BootImported(u.TenantID) &&
			len(u.Record) > 0 && bytes.Equal(rec, u.Record)
		if rec != nil && !imported {
			return refuse
		}
	}
	if hooks.SharedStore == nil {
		return nil
	}
	// Stored keys encode their logical key (MVCC data, metadata and
	// revision-index records), so the namespace is checked through
	// mvcc.StoredSelectionKey, a prefix tenant's database catalog records
	// with it, not by seeking to the literal prefix.
	held, err := sharedStorePart{store: hooks.SharedStore, tenantID: u.TenantID, catalog: true}.holdsRecord(ctx)
	if err != nil {
		return &TenantHostError{TenantID: u.TenantID, Op: "shared store", Err: err}
	}
	if held {
		return refuse
	}
	return nil
}

// TenantUnitHooks supply the parts of an isolated tenant's backup unit that
// live outside its tenant host, and create and discard a tenant for a
// restore.
type TenantUnitHooks struct {
	// Home returns the tenant's home store (its barrier backend), the
	// unit's first part. Nil leaves the unit with its shard part only.
	Home func(ctx context.Context, tenantID string) (storage.Storage, error)
	// Databases lists the tenant's databases: the unit's inventory a
	// database selection is checked against. Nil leaves the unit whole
	// only, so a request naming databases of it is refused.
	Databases func(ctx context.Context, tenantID string) ([]string, error)
	// Create makes a tenant the target does not hold yet for a restore:
	// its envelope key, its volume and barrier, and its tenant host. The
	// unit carries the backed-up catalog record (BackupUnit.Record), whose
	// posture the created tenant takes.
	Create func(ctx context.Context, u service.BackupUnit) error
	// Discard removes a tenant Create made, so a unit whose parts do not
	// all restore leaves nothing of that tenant behind.
	Discard func(ctx context.Context, tenantID string) error
	// Records is the tenant catalog: a capture writes the tenant's record
	// as the unit's catalog part and a restore puts it back, so a restored
	// tenant is a tenant the target serves. Nil leaves the unit without it.
	Records TenantCatalogRecords
	// Open opens a database of the tenant from its catalog record once a
	// database-selective restore has written it back (the record sits in
	// the tenant's home store at its HomeCatalogKey). Nil leaves a restored
	// database to the node's next catalog load.
	Open func(ctx context.Context, tenantID, name string) error
	// SharedStore is the node's system store, the raw storage beneath its
	// MVCC engine. A barrier-isolated tenant's databases live there under
	// the tenant's namespace prefixes (TenantStorePrefixes), so its unit's
	// database part reads and writes them there; only a volume-isolated
	// tenant's unit takes its tenant host's shard. Nil gives every tenant
	// unit its tenant host's shard part.
	SharedStore storage.Storage
	// SharedWatermark keeps the revision counter of the engine over
	// SharedStore ahead of the records a restore writes into it, and has
	// the running engine take the counter and index definitions up.
	SharedWatermark *service.StandaloneStoreWatermark
	// BootImported, during a full boot restore, reports whether tenantID
	// was absent from the node when the restore began: its catalog record,
	// if the catalog holds one now, is the one the restore's own system
	// phase imported (the catalog lives in the system store). Nil outside
	// a boot restore, so an online restore refuses any record it meets.
	BootImported func(tenantID string) bool
	// PrefixTenant reports whether tenantID is a prefix tenant: it has no
	// barrier, home store or tenant host, so its unit is its records in
	// SharedStore (its namespaces and its databases' catalog records) and
	// its catalog record, captured and restored whole. Nil treats every
	// tenant as isolated.
	PrefixTenant func(tenantID string) bool
}

// HomeCatalogKey is the key a tenant database's catalog record is stored
// under in the tenant's home store as a tenant unit's Store reads it: the
// catalog's key beneath the tenant.HomeName keyspace of the barrier.
func HomeCatalogKey(tenantID, name string) []byte {
	return []byte(tenant.HomeName + "/" + database.CatalogKey(tenantID, name))
}

// homeCatalogDatabases lists a tenant's databases from the catalog records
// in its home store (HomeCatalogKey), with tenant.DefaultDatabase, sorted:
// the list SystemDatabaseLister answers through the database service.
func homeCatalogDatabases(home storage.Reader, tenantID string) ([]string, error) {
	prefix := HomeCatalogKey(tenantID, "")
	upper := append(append([]byte(nil), prefix...), 0xff)
	it := home.NewIterator(&storage.IteratorOptions{LowerBound: prefix, UpperBound: upper})
	defer func() { _ = it.Close() }()
	seen := map[string]bool{tenant.DefaultDatabase: true}
	out := []string{tenant.DefaultDatabase}
	for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
		name := string(it.Key()[len(prefix):])
		if name == "" || seen[name] {
			continue
		}
		seen[name] = true
		out = append(out, name)
	}
	if err := it.Error(); err != nil {
		return nil, err
	}
	sort.Strings(out)
	return out, nil
}

// homeCatalogDedicated lists, sorted, the tenant's databases whose catalog
// records in its home store (HomeCatalogKey) say they are served from their
// own node-local store: the list DedicatedDatabaseLister answers through the
// database service, read without the home admission a backup's write fence
// refuses.
func homeCatalogDedicated(home storage.Reader, tenantID string) ([]string, error) {
	prefix := HomeCatalogKey(tenantID, "")
	upper := append(append([]byte(nil), prefix...), 0xff)
	it := home.NewIterator(&storage.IteratorOptions{LowerBound: prefix, UpperBound: upper})
	defer func() { _ = it.Close() }()
	var out []string
	for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
		var meta database.DatabaseMeta
		if err := json.Unmarshal(it.Value(), &meta); err != nil {
			return nil, fmt.Errorf("server: tenant %s catalog record %q: %w", tenantID, it.Key(), err)
		}
		name := meta.Name
		if name == "" {
			name = string(it.Key()[len(prefix):])
		}
		cfg := database.DatabaseConfig{Backend: meta.Backend, DataDir: meta.DataDir, Barrier: meta.Barrier}
		if servesFromNodeLocalStore(&cfg) {
			out = append(out, name)
		}
	}
	if err := it.Error(); err != nil {
		return nil, err
	}
	sort.Strings(out)
	return out, nil
}

// openEach returns a StandaloneUnitSource.OpenDatabases that opens each
// restored database of tenantID through open.
func openEach(tenantID string, open func(ctx context.Context, tenantID, name string) error) func(ctx context.Context, databases []string) error {
	return func(ctx context.Context, databases []string) error {
		for _, db := range databases {
			if db == tenant.DefaultDatabase {
				// The default database has no catalog record: every
				// tenant has it, and the node serves it unopened.
				continue
			}
			if err := open(ctx, tenantID, db); err != nil {
				return fmt.Errorf("database %s: %w", db, err)
			}
		}
		return nil
	}
}

// TenantCatalogRecords reads and recreates tenants' catalog records (their
// TenantInfo). tenant.TenantServicer implementations provide it.
type TenantCatalogRecords interface {
	// TenantRecord returns tenantID's stored record, or nil when the
	// catalog holds none.
	TenantRecord(ctx context.Context, tenantID string) ([]byte, error)
	// RestoreTenantRecord writes record as tenantID's record; a catalog
	// that already holds one keeps it.
	RestoreTenantRecord(ctx context.Context, tenantID string, record []byte) error
}

// The standalone composition hands its tenant service to AttachCatalog by a
// type assertion: keep the service a TenantCatalogRecords.
var _ TenantCatalogRecords = (*tenant.TenantService)(nil)

// tenantUnitCatalog is one tenant unit's view of the tenant catalog.
type tenantUnitCatalog struct {
	records  TenantCatalogRecords
	tenantID string
}

func (c tenantUnitCatalog) ReadRecord(ctx context.Context) ([]byte, error) {
	return c.records.TenantRecord(ctx, c.tenantID)
}

func (c tenantUnitCatalog) RestoreRecord(ctx context.Context, record []byte) error {
	return c.records.RestoreTenantRecord(ctx, c.tenantID, record)
}

// CreateRecord writes the record of a tenant the restore created and
// reads it back: the catalog keeps a record it already holds, so a
// different one is another create's of the same id, which committed after
// the restore's claim check (service.ErrUnitRecordHeld). A boot restore's
// system unit brings back exactly the unit's record, which passes.
func (c tenantUnitCatalog) CreateRecord(ctx context.Context, record []byte) error {
	if err := c.records.RestoreTenantRecord(ctx, c.tenantID, record); err != nil {
		return err
	}
	held, err := c.records.TenantRecord(ctx, c.tenantID)
	if err != nil {
		return err
	}
	if !bytes.Equal(held, record) {
		return service.ErrUnitRecordHeld
	}
	return nil
}

// TenantCatalogRecordRemover is a tenant catalog that removes a tenant's
// record while it is still record: a restore that created the tenant and then
// failed takes back the record it wrote, never another writer's.
type TenantCatalogRecordRemover interface {
	RemoveTenantRecord(ctx context.Context, tenantID string, record []byte) error
}

// RemoveRecord removes the unit's tenant record from the catalog while it is
// still record.
func (c tenantUnitCatalog) RemoveRecord(ctx context.Context, record []byte) error {
	rm, ok := c.records.(TenantCatalogRecordRemover)
	if !ok {
		return fmt.Errorf("tenant %s: the tenant catalog cannot remove a record", c.tenantID)
	}
	return rm.RemoveTenantRecord(ctx, c.tenantID, record)
}

// TenantDatabasePrefix returns the key prefixes a tenant's database sits
// under, in the tenant's home store and on its tenant host shard alike.
func TenantDatabasePrefix(tenantID string) func(database string) [][]byte {
	return func(database string) [][]byte {
		return DatabaseSelectionPrefixes(tenant.ComposeNamespace(tenantID, database))
	}
}
