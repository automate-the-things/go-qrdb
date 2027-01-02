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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"

	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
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

	// errTenantShardPinNeedsSnapshot refuses a pin without the shard's
	// snapshot: it would hold nothing of the tenant.
	errTenantShardPinNeedsSnapshot = errors.New("tenant host shard can be pinned only with its snapshot")

	// errTenantShardPinReadOnly refuses an import through a pin, which would
	// replace the live shard.
	errTenantShardPinReadOnly = errors.New("a pinned tenant host shard cannot be written")

	// errTenantShardPinClosed reports a read of a pin after its Close.
	errTenantShardPinClosed = errors.New("tenant host shard pin is closed")

	// errHomeCatalogRecordUnnamed reports a catalog record whose key names no
	// database.
	errHomeCatalogRecordUnnamed = errors.New("catalog record names no database")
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

var (
	_ service.StandaloneShardUnit   = (*TenantShardUnit)(nil)
	_ service.StandaloneShardPinner = (*TenantShardUnit)(nil)
	_ service.StandaloneShardPin    = (*tenantShardPin)(nil)
)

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

// PinExport fixes the tenant's shard at the state it has now: the pin's
// export holds every write acknowledged before the call and none committed
// after it returns. It returns once the snapshot it requested itself is
// exported; one the shard was already preparing may be older than the
// caller's write fence and is never taken for it. It stops when ctx ends. A
// pin without the snapshot is refused, since it would hold nothing.
//
// The caller holds the tenant's writes off for the call and authorizes the
// access first, and closes the pin.
func (u *TenantShardUnit) PinExport(ctx context.Context, snapshot bool) (service.StandaloneShardPin, error) {
	if !snapshot {
		return nil, &TenantHostError{TenantID: u.tenantID, Op: "pin", Err: errTenantShardPinNeedsSnapshot}
	}
	data, err := u.ExportSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	return &tenantShardPin{tenantID: u.tenantID, snapshot: data}, nil
}

// FloorPrefix returns the key prefix the compaction floor record stored
// covers, and false for the key of any other record. The empty prefix covers
// every key of the shard.
func (u *TenantShardUnit) FloorPrefix(stored []byte) ([]byte, bool) {
	return floorPrefix(stored)
}

// floorPrefix is FloorPrefix for the stored keys of any MVCC store.
func floorPrefix(stored []byte) ([]byte, bool) {
	prefix, err := mvcc.DecodeCompactionFloorKey(stored)
	return prefix, err == nil
}

// isFloorKey reports whether stored is a compaction floor record's key.
func isFloorKey(stored []byte) bool {
	_, ok := floorPrefix(stored)
	return ok
}

// tenantShardPin is a tenant shard's state as PinExport fixed it. Whoever
// holds the pin was authorized to take it.
type tenantShardPin struct {
	tenantID string

	mu sync.Mutex
	// snapshot is the pinned snapshot stream, nil once the pin is closed.
	snapshot []byte
}

// ExportSnapshot returns the pinned snapshot stream.
func (p *tenantShardPin) ExportSnapshot(ctx context.Context) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, &TenantHostError{TenantID: p.tenantID, Op: "snapshot", Err: err}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.snapshot == nil {
		return nil, &TenantHostError{TenantID: p.tenantID, Op: "snapshot", Err: errTenantShardPinClosed}
	}
	return p.snapshot, nil
}

// ImportSnapshot refuses: a pin is read only.
func (p *tenantShardPin) ImportSnapshot(context.Context, []byte) error {
	return &TenantHostError{TenantID: p.tenantID, Op: "restore", Err: errTenantShardPinReadOnly}
}

// Close releases the pinned snapshot. A second Close does nothing.
func (p *tenantShardPin) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.snapshot = nil
	return nil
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
