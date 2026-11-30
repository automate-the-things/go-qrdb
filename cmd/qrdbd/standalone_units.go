package main

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// backupFencer is the standalone data plane's write fence
// (backend.LocalBackend.Fence).
type backupFencer interface {
	Fence(ctx context.Context) (func(), error)
}

// standaloneUnits is a standalone node's backup unit provider, composed in
// the order the boot builds its parts: the system unit once the raft-free
// data plane exists, the tenant units once the barrier registry and the
// tenant host registry do. A part not attached yet has no units.
type standaloneUnits struct {
	mu        sync.RWMutex
	system    storage.Storage
	fencer    backupFencer
	databases []string
	// listDatabases, once attached, is the system unit's live database
	// list; until then the unit holds the databases it was built with.
	listDatabases func(ctx context.Context, tenantID string) ([]string, error)
	barriers      *seal.BarrierRegistry
	hosts         *server.TenantHostRegistry
	// restoring holds the tenants a boot restore brings back: absent from
	// the node when the restore began, so each is a tenant the restore
	// creates (and discards on failure) even when the restored system
	// unit's catalog has re-registered its barrier since.
	restoring map[string]bool
}

func newStandaloneUnits(databases []string) *standaloneUnits {
	return &standaloneUnits{databases: append([]string(nil), databases...)}
}

// attachSystem attaches the system unit: the data plane's store and fence.
func (u *standaloneUnits) attachSystem(stg storage.Storage, fencer backupFencer) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.system, u.fencer = stg, fencer
}

// attachDatabases attaches the system unit's live database list.
func (u *standaloneUnits) attachDatabases(list func(ctx context.Context, tenantID string) ([]string, error)) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.listDatabases = list
}

// systemDatabaseLister lists the system tenant's databases from dbs; the
// default database is always one of them.
func systemDatabaseLister(dbs service.DatabaseServicer) func(ctx context.Context, tenantID string) ([]string, error) {
	return func(ctx context.Context, tenantID string) ([]string, error) {
		infos, err := dbs.ListForTenant(tenant.WithTenantID(ctx, tenantID))
		if err != nil {
			return nil, err
		}
		seen := map[string]bool{tenant.DefaultDatabase: true}
		out := []string{tenant.DefaultDatabase}
		for _, info := range infos {
			if !seen[info.Name] {
				seen[info.Name] = true
				out = append(out, info.Name)
			}
		}
		sort.Strings(out)
		return out, nil
	}
}

// attachTenants attaches the isolated tenants' units.
func (u *standaloneUnits) attachTenants(barriers *seal.BarrierRegistry, hosts *server.TenantHostRegistry) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.barriers, u.hosts = barriers, hosts
}

// beginBootRestore records the tenants the node holds before a boot
// restore imports anything; every other tenant is one the restore creates.
func (u *standaloneUnits) beginBootRestore(present []string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.restoring = map[string]bool{}
	for _, id := range present {
		u.restoring[id] = false
	}
}

// endBootRestore ends the boot restore's view of created tenants.
func (u *standaloneUnits) endBootRestore() {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.restoring = nil
}

// fence holds every writer of the node's units for one backup or restore:
// first the tenant writers (each tenant's home-store operations and its own
// Raft host's proposals, refused and drained), then the system LocalBackend's
// apply token. The tenant fence goes first so a tenant write already in
// flight can finish a system write it makes before the system fence holds.
func (u *standaloneUnits) fence(ctx context.Context) (func(), error) {
	u.mu.RLock()
	f, hosts := u.fencer, u.hosts
	u.mu.RUnlock()
	releaseTenants, err := hosts.FenceWrites(ctx)
	if err != nil {
		return nil, err
	}
	if f == nil {
		return releaseTenants, nil
	}
	releaseSystem, err := f.Fence(ctx)
	if err != nil {
		releaseTenants()
		return nil, err
	}
	return func() {
		releaseSystem()
		releaseTenants()
	}, nil
}

// systemDatabasePrefix returns every prefix a system database's keys sit
// under in the system store.
func systemDatabasePrefix(db string) [][]byte {
	ps := service.NamespacedKeyPrefixes(tenant.ComposeNamespace(tenantid.System, db))
	out := make([][]byte, 0, len(ps))
	for _, p := range ps {
		out = append(out, []byte(p))
	}
	return out
}

func (u *standaloneUnits) sources(ctx context.Context, create []service.BackupUnit) ([]service.StandaloneUnitSource, error) {
	u.mu.RLock()
	system, barriers, hosts := u.system, u.barriers, u.hosts
	databases, list := u.databases, u.listDatabases
	var preexisting map[string]bool
	if u.restoring != nil {
		preexisting = make(map[string]bool, len(u.restoring))
		for id := range u.restoring {
			preexisting[id] = true
		}
	}
	u.mu.RUnlock()

	var out []service.StandaloneUnitSource
	if system != nil {
		if list != nil {
			listed, err := list(ctx, tenantid.System)
			if err != nil {
				return nil, err
			}
			databases = listed
		}
		out = append(out, service.StandaloneUnitSource{
			Unit:           service.BackupUnit{Kind: service.BackupUnitSystem, Databases: databases},
			Store:          system,
			DatabasePrefix: systemDatabasePrefix,
		})
	}
	if barriers == nil {
		return out, nil
	}
	var existing []string
	for _, id := range barriers.ListTenants() {
		if id == tenantid.System {
			continue
		}
		if preexisting != nil && !preexisting[id] {
			// Registered by the restored system unit's catalog during
			// this boot restore: the restore creates it.
			continue
		}
		existing = append(existing, id)
	}
	sort.Strings(existing)
	hooks := server.StandaloneTenantHooks(barriers, hosts)
	hooks.Databases = list
	register := hooks.Create
	hooks.Create = func(ctx context.Context, id string) error {
		if _, err := barriers.GetTenant(id); err == nil {
			return nil
		}
		return register(ctx, id)
	}
	tenants, err := server.TenantShardSources(ctx, hosts, existing, create, hooks)
	if err != nil {
		return nil, err
	}
	return append(out, tenants...), nil
}

// provider returns the unit provider over this composition; auditPath is
// the node's compliance trail file.
func (u *standaloneUnits) provider(auditPath string) *service.LocalUnitProvider {
	return service.NewLocalUnitProvider(service.BackupFenceFunc(u.fence), u.sources, auditPath)
}

// complianceAuditPath is the node's compliance trail file below dataDir.
func complianceAuditPath(dataDir string) string {
	return filepath.Join(dataDir, complianceAuditFile)
}

// bootRestoreStoreDirs are the --data-dir entries a node's data units live
// in: the standalone system store of each local backend
// (lifecycle.NewLocalStorage) and the tenant data roots under the node's
// data dir (database binding roots). A tenant on a volume-pool root outside
// the data dir is registered in the system store's catalog, so the system
// store's presence covers it.
var bootRestoreStoreDirs = []string{"pebble", "file", "objstore", "tenants"}

// checkBootRestoreTarget is the boot restore's emptiness preflight over
// every data unit, run before the audit phase imports anything: the units'
// own CheckRestoreTargets need the stores open, which they are only after
// unseal, so without it a non-empty data unit would be refused only after
// the trail was written. A data dir holding a system store or a tenant data
// root refuses with service.RestoreTargetNotEmptyError naming the path.
func checkBootRestoreTarget(dataDir string) error {
	for _, name := range bootRestoreStoreDirs {
		p := filepath.Join(dataDir, name)
		entries, err := os.ReadDir(p)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return &DataDirError{Path: p, Err: err}
		}
		if len(entries) > 0 {
			return &service.RestoreTargetNotEmptyError{Unit: p}
		}
	}
	return nil
}

// bootRestoreAudit is a standalone boot restore's first phase: the
// boot-wide emptiness preflight over every data unit, then the compliance
// trail's import, so a refused target leaves the trail untouched.
func bootRestoreAudit(ctx context.Context, f *startFlags, units *standaloneUnits, policy audit.FailurePolicy) error {
	if err := checkBootRestoreTarget(f.dataDir); err != nil {
		return err
	}
	return restoreStandaloneFromBackup(ctx, f, units.provider(complianceAuditPath(f.dataDir)),
		service.RestorePartAudit, nil, policy)
}
