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
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

var (
	// errNoSystemStore refuses a backup or restore of a node whose system
	// store, or the fence over its writes, is not attached.
	errNoSystemStore = errors.New("the node's system store and its write fence are not attached")
	// errNoTenantCatalog refuses a backup or restore of a node whose tenants
	// are not known: it could leave one out.
	errNoTenantCatalog = errors.New("the node's tenant catalog is not attached")
	// errTenantsUnfenced refuses the cut of a node that holds an isolated
	// tenant but no registry that could hold that tenant's writes.
	errTenantsUnfenced = errors.New("the node holds an isolated tenant whose writes cannot be held")
)

// BackupFencer holds a store's writes for a backup cut: Fence waits for the
// write in flight and holds every later one until release runs.
// backend.LocalBackend is one.
type BackupFencer interface {
	Fence(ctx context.Context) (release func(), err error)
}

// TenantCatalogInventory lists every tenant the node's catalog records. It
// must name a tenant whose record it cannot read, or fail: a backup trusts it
// to know that it leaves no tenant out.
type TenantCatalogInventory interface {
	RecordedTenantIDs(ctx context.Context) ([]string, error)
}

var _ TenantCatalogInventory = (*tenant.TenantService)(nil)

// StandaloneUnits is a standalone node's backup units, each attached once the
// boot has built it. The sources are resolved per backup and restore, so a
// store attached after the backup service was built is still captured. It
// holds the system unit only, and refuses every backup and restore of a node
// that has another tenant.
type StandaloneUnits struct {
	// cut is held for as long as Fence's release is not called, and while
	// AttachSystem or AttachTenants swaps a store: the stores a cut reads are
	// the ones its fence holds.
	cut chan struct{}

	mu        sync.RWMutex
	system    storage.Storage
	fencer    BackupFencer
	barriers  *seal.BarrierRegistry
	hosts     *TenantHostRegistry
	inventory TenantCatalogInventory
	// databases is the system unit's database list until listDatabases, the
	// live one, is attached.
	databases     []string
	listDatabases func(ctx context.Context, tenantID string) ([]string, error)

	// serial is shared by every provider built over these units, so a
	// capture and a restore never interleave whichever provider runs them.
	serial sync.Mutex
}

// NewStandaloneUnits returns the units of a standalone node whose system
// unit holds databases until AttachDatabases supplies the live list.
func NewStandaloneUnits(databases []string) *StandaloneUnits {
	return &StandaloneUnits{cut: make(chan struct{}, 1), databases: slices.Clone(databases)}
}

// AttachSystem attaches the system store and the fence that holds its writes
// for a backup cut. A data-plane recycle attaches the rebuilt store. It waits
// for a cut in progress, so the holder of Fence must not call it. Without a
// fencer every backup and restore is refused.
func (u *StandaloneUnits) AttachSystem(stg storage.Storage, fencer BackupFencer) {
	u.cut <- struct{}{}
	defer func() { <-u.cut }()
	u.mu.Lock()
	defer u.mu.Unlock()
	u.system, u.fencer = stg, fencer
}

// AttachTenants attaches the registry of the node's isolated tenants and the
// one that admits their writes, which Fence holds beside the system store's.
// hosts is nil on a node that serves no volume tenant; Fence then refuses once
// barriers holds a tenant. Like AttachSystem, it waits for a cut in progress.
func (u *StandaloneUnits) AttachTenants(barriers *seal.BarrierRegistry, hosts *TenantHostRegistry) {
	u.cut <- struct{}{}
	defer func() { <-u.cut }()
	u.mu.Lock()
	defer u.mu.Unlock()
	u.barriers, u.hosts = barriers, hosts
}

// AttachDatabases attaches the live database list (SystemDatabaseLister).
func (u *StandaloneUnits) AttachDatabases(list func(ctx context.Context, tenantID string) ([]string, error)) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.listDatabases = list
}

// AttachCatalog attaches the node's tenant catalog. Until then every backup
// and restore is refused.
func (u *StandaloneUnits) AttachCatalog(inventory TenantCatalogInventory) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.inventory = inventory
}

// SystemDatabaseLister lists a tenant's databases from the database service,
// sorted: the default database and every database the catalog records.
func SystemDatabaseLister(dbs service.DatabaseServicer) func(ctx context.Context, tenantID string) ([]string, error) {
	return func(ctx context.Context, tenantID string) ([]string, error) {
		infos, err := dbs.ListForTenant(tenant.WithTenantID(ctx, tenantID))
		if err != nil {
			return nil, fmt.Errorf("list the databases of tenant %s: %w", tenantID, err)
		}
		names := []string{tenant.DefaultDatabase}
		for _, info := range infos {
			names = append(names, info.Name)
		}
		slices.Sort(names)
		return slices.Compact(names), nil
	}
}

// Fence holds every tenant's writes and the system store's until release is
// called, which may be more than once. No other store is attached meanwhile.
// It holds the tenants first, so a tenant write in flight that needs the
// system store can finish. When it fails, or ctx ends first, it holds nothing.
// Before any system store is attached it holds the tenants alone. It checks no
// permission: the caller must be authorised for the whole node.
func (u *StandaloneUnits) Fence(ctx context.Context) (release func(), err error) {
	select {
	case u.cut <- struct{}{}:
	case <-ctx.Done():
		return nil, fmt.Errorf("wait for the backup cut in progress: %w", ctx.Err())
	}
	held := []func(){func() { <-u.cut }}
	releaseAll := sync.OnceFunc(func() {
		for _, r := range slices.Backward(held) {
			r()
		}
	})
	defer func() {
		if err != nil {
			releaseAll()
		}
	}()

	u.mu.RLock()
	system, fencer, barriers, hosts := u.system, u.fencer, u.barriers, u.hosts
	u.mu.RUnlock()
	if fencer == nil && (system != nil || hosts == nil) {
		return nil, errNoSystemStore
	}
	releaseTenants, err := hosts.fenceWrites(ctx)
	if err != nil {
		return nil, fmt.Errorf("fence the tenants: %w", err)
	}
	held = append(held, releaseTenants)
	if fencer != nil {
		releaseSystem, err := fencer.Fence(ctx)
		if err != nil {
			return nil, fmt.Errorf("fence the system store: %w", err)
		}
		held = append(held, releaseSystem)
	}
	// Last, under the system store's fence: no tenant is created after it.
	if hosts == nil && barriers != nil && len(barriers.ListTenants()) > 0 {
		return nil, errTenantsUnfenced
	}
	return releaseAll, nil
}

// Sources is the node's unit sources: the system unit. It refuses, so that no
// backup leaves data out, a node whose system store or tenant catalog is not
// attached, whose catalog cannot be read, or that holds another tenant; and a
// restore that would create one (create). It checks no permission: the caller
// must be authorised for the whole node. It writes nothing, so it may run
// under Fence.
func (u *StandaloneUnits) Sources(ctx context.Context, create []service.BackupUnit) ([]service.StandaloneUnitSource, error) {
	u.mu.RLock()
	system, fencer, inventory := u.system, u.fencer, u.inventory
	databases, list := slices.Clone(u.databases), u.listDatabases
	u.mu.RUnlock()

	if system == nil || fencer == nil {
		return nil, errNoSystemStore
	}
	if inventory == nil {
		return nil, errNoTenantCatalog
	}
	ids, err := inventory.RecordedTenantIDs(ctx)
	if err != nil {
		return nil, fmt.Errorf("list the node's tenants: %w", err)
	}
	for _, unit := range create {
		if unit.Kind == service.BackupUnitTenant {
			ids = append(ids, unit.TenantID)
		}
	}
	for _, id := range ids {
		if id != tenantid.System {
			return nil, &TenantHostError{TenantID: id, Op: "catalog", Err: ErrTenantHostUnavailable}
		}
	}
	if list != nil {
		if databases, err = list(ctx, tenantid.System); err != nil {
			return nil, err
		}
	}
	// DatabasePrefix is left out: the store's keys are the MVCC engine's, so
	// a database's logical key prefix matches none of them, and a selection
	// by it would capture nothing without a word. Without it the provider
	// refuses the selection.
	return []service.StandaloneUnitSource{{
		Unit:  service.BackupUnit{Kind: service.BackupUnitSystem, Databases: databases},
		Store: system,
	}}, nil
}

// Provider is the backup service's view of the units. auditPath is the audit
// trail file, empty when the node has none. Like Sources, it checks no
// permission.
func (u *StandaloneUnits) Provider(auditPath string) *service.LocalUnitProvider {
	return service.NewLocalUnitProvider(service.BackupFenceFunc(u.Fence), u.Sources, auditPath).WithSerial(&u.serial)
}
