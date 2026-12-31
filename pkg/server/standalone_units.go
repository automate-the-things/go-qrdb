package server

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/store"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

// BackupFencer holds a store's writes for a backup cut: Fence drains the
// in-flight writes and refuses new ones until the returned release runs.
// backend.LocalBackend is one.
type BackupFencer interface {
	Fence(ctx context.Context) (func(), error)
}

// StandaloneUnits is a standalone node's backup units: the system store and
// every tenant's home store, each attached once the boot has built it. Both
// qrdbd and the embedded SDK node compose their backup service over its
// Provider, so a standalone backup captures the same units either way. The
// sources are resolved per backup and restore, so a unit attached after the
// backup service was built is still captured.
type StandaloneUnits struct {
	mu        sync.RWMutex
	system    storage.Storage
	fencer    BackupFencer
	databases []string
	// listDatabases, once attached, is the system unit's live database
	// list; until then the unit holds the databases it was built with.
	listDatabases func(ctx context.Context, tenantID string) ([]string, error)
	// listDedicated, once attached, lists a tenant's databases served from
	// their own dedicated local store: no unit carries those stores, so a
	// capture or restore covering one is refused by name.
	listDedicated func(ctx context.Context, tenantID string) ([]string, error)
	// listVectors, once attached, lists a tenant's namespaces in the
	// node's vector store; a whole unit carries them through vectors.
	listVectors func(ctx context.Context, tenantID string) ([]string, error)
	// vectors, once attached, carries each whole unit's tenant namespaces
	// in the node's vector store as the unit's vector part.
	vectors service.TenantVectorPorter
	// openDatabase, once attached, opens a database a database-selective
	// restore wrote back, from its restored catalog record.
	openDatabase func(ctx context.Context, tenantID, name string) error
	barriers     *seal.BarrierRegistry
	hosts        *TenantHostRegistry
	// records is the tenant catalog each tenant unit carries its record
	// from and restores it into; nil until AttachCatalog.
	records TenantCatalogRecords
	// isolation, when the catalog provides it, tells a strict-isolation
	// tenant apart: its unit is held under its own barrier key (DS-11434).
	isolation TenantIsolationLookup
	// inventory, when the catalog provides it, is the durable tenant list
	// a full backup covers (TenantCatalogInventory).
	inventory TenantCatalogInventory
	// restoring holds the tenants a boot restore brings back: absent from
	// the node when the restore began, so each is a tenant the restore
	// creates (and discards on failure) even when the restored system
	// unit's catalog has re-registered its barrier since.
	restoring map[string]bool
	// stagedVectors is the system unit's vector part a boot restore
	// authenticated before the node's vector store existed; it goes in
	// when the store is attached (ImportStagedVectors).
	stagedVectors []byte
	// serial is shared by every provider built over these units, so a
	// capture and a restore never interleave whichever provider runs them.
	serial sync.Mutex
}

// NewStandaloneUnits returns the units of a standalone node whose system
// unit holds databases until AttachDatabases supplies the live list.
func NewStandaloneUnits(databases []string) *StandaloneUnits {
	return &StandaloneUnits{databases: append([]string(nil), databases...)}
}

// AttachSystem attaches the system store and the fence that holds its
// writes for a backup cut. A data-plane recycle attaches the rebuilt store.
func (u *StandaloneUnits) AttachSystem(stg storage.Storage, fencer BackupFencer) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.system, u.fencer = stg, fencer
}

// AttachDatabases attaches the live database list of every unit.
func (u *StandaloneUnits) AttachDatabases(list func(ctx context.Context, tenantID string) ([]string, error)) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.listDatabases = list
}

// SystemDatabaseLister lists a tenant's databases from the database
// service: the default database and every database the catalog records.
func SystemDatabaseLister(dbs service.DatabaseServicer) func(ctx context.Context, tenantID string) ([]string, error) {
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

// AttachDedicated attaches the lister of each tenant's databases on
// dedicated local stores (DedicatedDatabaseLister); the system and tenant
// units refuse a capture or restore whose selection covers one.
func (u *StandaloneUnits) AttachDedicated(list func(ctx context.Context, tenantID string) ([]string, error)) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.listDedicated = list
}

// AttachVectors attaches the lister of each tenant's namespaces in the
// node's vector store (VectorNamespaceLister): the units do not carry
// that store, so a capture of a whole unit holding one is refused.
func (u *StandaloneUnits) AttachVectors(list func(ctx context.Context, tenantID string) ([]string, error)) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.listVectors = list
}

// AttachVectorPorter carries each whole unit's tenant namespaces in the
// node's vector store in its backup, under the unit's envelope key, and
// back in (indexes rebuilt) on a whole-unit restore. Without it a whole
// unit whose tenant holds a vector namespace is refused.
func (u *StandaloneUnits) AttachVectorPorter(p service.TenantVectorPorter) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.vectors = p
}

// tenantVectorPart binds a TenantVectorPorter to one unit's tenant.
type tenantVectorPart struct {
	porter   service.TenantVectorPorter
	tenantID string
}

func (t tenantVectorPart) Export(ctx context.Context) ([]byte, error) {
	return t.porter.ExportTenantVectors(ctx, t.tenantID)
}

func (t tenantVectorPart) Import(ctx context.Context, data []byte) (func(context.Context) error, error) {
	return t.porter.ImportTenantVectors(ctx, t.tenantID, data)
}

// TenantVectors implements service.StandaloneTenantVectorPart.
func (t tenantVectorPart) TenantVectors() (service.TenantVectorPorter, string) {
	return t.porter, t.tenantID
}

// vectorPart is the unit's vector part for tenantID, or nil with no porter.
func vectorPart(p service.TenantVectorPorter, tenantID string) service.StandaloneVectorPart {
	if p == nil {
		return nil
	}
	return tenantVectorPart{porter: p, tenantID: tenantID}
}

// VectorNamespaceLister lists a tenant's namespaces in the node's vector
// store through svc, for AttachVectors. A nil svc lists none.
func VectorNamespaceLister(svc service.VectorService) func(ctx context.Context, tenantID string) ([]string, error) {
	return func(ctx context.Context, tenantID string) ([]string, error) {
		if svc == nil {
			return nil, nil
		}
		resp, err := svc.ListNamespaces(tenant.WithTenantID(ctx, tenantID), &service.ListNamespacesRequest{Limit: 1})
		if err != nil {
			return nil, err
		}
		names := make([]string, 0, len(resp.Namespaces))
		for _, ns := range resp.Namespaces {
			names = append(names, ns.Namespace)
		}
		return names, nil
	}
}

// DedicatedDatabaseLister lists a tenant's databases served from their own
// dedicated local store (barrier enabled, non-raft backend, data directory
// set: the databases resolveDedicatedDatabaseBarrier serves), sorted. It
// lists through the database service, which leaves out a database that
// does not open: a node with the database manager at hand lists from the
// durable catalog instead (CatalogDedicatedDatabaseLister).
func DedicatedDatabaseLister(dbs service.DatabaseServicer) func(ctx context.Context, tenantID string) ([]string, error) {
	return func(ctx context.Context, tenantID string) ([]string, error) {
		infos, err := dbs.ListForTenant(tenant.WithTenantID(ctx, tenantID))
		if err != nil {
			return nil, err
		}
		var out []string
		for _, info := range infos {
			cfg := database.DatabaseConfig{Backend: info.Backend, DataDir: info.DataDir, Barrier: info.Barrier}
			if servesFromNodeLocalStore(&cfg) {
				out = append(out, info.Name)
			}
		}
		sort.Strings(out)
		return out, nil
	}
}

// DatabaseCatalogRecords is the durable database catalog
// (database.Manager.TenantRecords): every record of a tenant's databases,
// whether or not the database opens on this node.
type DatabaseCatalogRecords interface {
	TenantRecords(ctx context.Context, tenantID string) ([]database.DatabaseMeta, error)
}

// CatalogDedicatedDatabaseLister lists, sorted, tenantID's databases served
// from their own dedicated local store, from the durable catalog: a database
// whose store cannot be opened is listed from its record all the same, so a
// capture or restore covering it is refused by name rather than run without
// it. A catalog that cannot be read fails the listing.
func CatalogDedicatedDatabaseLister(records DatabaseCatalogRecords) func(ctx context.Context, tenantID string) ([]string, error) {
	return func(ctx context.Context, tenantID string) ([]string, error) {
		metas, err := records.TenantRecords(tenant.WithTenantID(ctx, tenantID), tenantID)
		if err != nil {
			return nil, err
		}
		var out []string
		for i := range metas {
			cfg := database.DatabaseConfig{Backend: metas[i].Backend, DataDir: metas[i].DataDir, Barrier: metas[i].Barrier}
			if servesFromNodeLocalStore(&cfg) {
				out = append(out, metas[i].Name)
			}
		}
		sort.Strings(out)
		return out, nil
	}
}

// AttachOpener attaches what opens a database a database-selective restore
// wrote back (ManagerDatabaseOpener), so the node serves it at once.
func (u *StandaloneUnits) AttachOpener(open func(ctx context.Context, tenantID, name string) error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.openDatabase = open
}

// ManagerDatabaseOpener is the opener AttachOpener takes over the node's
// database manager: it opens a database from its catalog record, so the
// node's resolvers serve a database a restore has just written back.
func ManagerDatabaseOpener(m *database.Manager) func(ctx context.Context, tenantID, name string) error {
	return func(ctx context.Context, tenantID, name string) error {
		_, err := m.Open(ctx, tenantID, name)
		return err
	}
}

// AttachTenants attaches the tenant barriers and the tenant home hosts, so
// every tenant is a unit.
func (u *StandaloneUnits) AttachTenants(barriers *seal.BarrierRegistry, hosts *TenantHostRegistry) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.barriers, u.hosts = barriers, hosts
}

// AttachCatalog attaches the tenant catalog: from then on a tenant unit
// captures its tenant's record and a restore of it puts the record back, so
// a tenant restored onto a node that did not hold it is a tenant the node
// serves, not only a home store (#1777).
func (u *StandaloneUnits) AttachCatalog(records TenantCatalogRecords) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.records = records
	u.isolation, _ = records.(TenantIsolationLookup)
	u.inventory, _ = records.(TenantCatalogInventory)
}

// TenantCatalogInventory lists the durable tenant catalog: the inventory a
// full backup covers. A prefix tenant has no barrier, and an isolated
// tenant whose pool did not open this boot has no registered barrier, so
// the barrier registry alone is not the node's tenant set (#1777).
type TenantCatalogInventory interface {
	ListTenants(ctx context.Context) ([]tenant.TenantInfo, error)
}

// The standalone tenant service is the catalog AttachCatalog takes; it must
// stay a TenantCatalogInventory, or a full backup would miss tenants.
var _ TenantCatalogInventory = (*tenant.TenantService)(nil)

// tenantInventory is the node's tenant set for Sources: every registered
// barrier tenant and every tenant in the durable catalog except those a
// boot restore brings back (absent from preexisting), with the prefix
// tenants among them, and the namespace prefixes of all of them, which
// the system unit leaves to their units. A catalogued isolated tenant
// whose barrier is not registered, or whose store this node refuses, is
// an error: a backup without its data would not be a full one.
func tenantInventory(ctx context.Context, barriers *seal.BarrierRegistry, inventory TenantCatalogInventory, preexisting map[string]bool, create []service.BackupUnit, scope *unitScope) (inv tenantInventoryResult, err error) {
	inv.prefix = map[string]bool{}
	seen := map[string]bool{}
	owned := map[string]bool{}
	// Every tenant's prefixes stay out of the system unit, in scope or not:
	// ownership is read from the barrier registry and the catalog alone.
	// They are the prefixes the tenant's unit captures (ownPrefixes): its
	// namespaces and the ownership records of its leases, which sit
	// outside them. A lease-owner record left in the system unit would be
	// restored by the system phase, and the tenant phase would then find
	// its own target occupied.
	own := func(id string) {
		if !owned[id] {
			owned[id] = true
			inv.exclude = append(inv.exclude, TenantStorePrefixes(id)...)
			inv.exclude = append(inv.exclude, []byte(leaseOwnerKeyPrefix+id+"/"))
		}
	}
	for _, id := range barriers.ListTenants() {
		if id == tenantid.System {
			continue
		}
		own(id)
		if preexisting != nil && !preexisting[id] {
			// Registered by the restored system unit's catalog during
			// this boot restore: the restore creates it.
			continue
		}
		seen[id] = true
		if scope.tenant(id) {
			inv.existing = append(inv.existing, id)
		}
	}
	if inventory != nil {
		infos, lerr := inventory.ListTenants(ctx)
		if lerr != nil {
			return tenantInventoryResult{}, &TenantHostError{TenantID: tenantid.System, Op: "list tenants", Err: lerr}
		}
		for i := range infos {
			info := &infos[i]
			if info.ID == "" || info.ID == tenantid.System {
				continue
			}
			isPrefix := info.EffectiveIsolationType() == tenant.IsolationPrefix
			own(info.ID)
			if isPrefix {
				inv.prefix[info.ID] = true
				inv.exclude = append(inv.exclude, PrefixTenantCatalogPrefix(info.ID))
			}
			if seen[info.ID] || (preexisting != nil && !preexisting[info.ID]) {
				continue
			}
			seen[info.ID] = true
			if !scope.tenant(info.ID) {
				// Out of the call's scope: its state blocks nothing the
				// call does.
				continue
			}
			var refusal error
			switch {
			case info.Refusal != nil:
				refusal = &TenantHostError{TenantID: info.ID, Op: "catalog", Err: info.Refusal}
			case !isPrefix:
				// Isolated, catalogued, and no barrier registered: its
				// pool or barrier did not come up on this boot.
				refusal = &TenantHostError{TenantID: info.ID, Op: "barrier", Err: ErrTenantHostUnavailable}
			}
			if refusal != nil {
				if scope.listingOnly() {
					// A listing names it; the capture or restore that
					// selects it resolves it and fails closed.
					inv.unresolved = append(inv.unresolved, info.ID)
					continue
				}
				return tenantInventoryResult{}, refusal
			}
			inv.existing = append(inv.existing, info.ID)
		}
	}
	// A tenant a restore creates takes the isolation its backed-up record
	// names: a prefix tenant gets no barrier.
	for _, c := range create {
		if c.Kind != service.BackupUnitTenant || seen[c.TenantID] {
			continue
		}
		var info tenant.TenantInfo
		if json.Unmarshal(c.Record, &info) == nil && info.ID == c.TenantID && info.EffectiveIsolationType() == tenant.IsolationPrefix {
			inv.prefix[c.TenantID] = true
		}
	}
	sort.Strings(inv.existing)
	sort.Strings(inv.unresolved)
	return inv, nil
}

// tenantInventoryResult is tenantInventory's answer: existing, the tenants
// in scope the node holds; unresolved, those a listing names that cannot be
// resolved; prefix, the prefix-isolated tenants; exclude, every tenant's
// prefixes in the system store.
type tenantInventoryResult struct {
	existing   []string
	unresolved []string
	prefix     map[string]bool
	exclude    [][]byte
}

// unitScopeKey carries, in a provider call's context, the units the call
// works on, so Sources resolves those units and no others: a sealed or
// degraded tenant outside the call's scope blocks nothing it does, and one
// inside it fails the call closed.
type unitScopeKey struct{}

// unitScope is the units one provider call works on. A nil *unitScope (no
// scope in the context) is the whole node: every unit is resolved, and any
// that cannot be fails the call.
type unitScope struct {
	// listing is a Units call: every unit is named, and a tenant unit that
	// cannot be resolved is named alone, with nothing resolved for it.
	listing bool
	system  bool
	tenants map[string]bool
}

// withUnitScope returns ctx carrying scope.
func withUnitScope(ctx context.Context, scope *unitScope) context.Context {
	return context.WithValue(ctx, unitScopeKey{}, scope)
}

// unitScopeFrom returns the scope ctx carries, or nil (the whole node).
func unitScopeFrom(ctx context.Context) *unitScope {
	scope, _ := ctx.Value(unitScopeKey{}).(*unitScope)
	return scope
}

// scopeOfUnits is the scope of a call on units; nil units is the whole node.
func scopeOfUnits(units []service.BackupUnit) *unitScope {
	if units == nil {
		return nil
	}
	scope := &unitScope{tenants: make(map[string]bool, len(units))}
	for _, u := range units {
		switch u.Kind {
		case service.BackupUnitSystem:
			scope.system = true
		case service.BackupUnitTenant:
			scope.tenants[u.TenantID] = true
		}
	}
	return scope
}

// listingOnly reports a Units call's scope.
func (s *unitScope) listingOnly() bool { return s != nil && s.listing }

// whole reports a scope that resolves every unit: the whole node or a
// listing.
func (s *unitScope) whole() bool { return s == nil || s.listing }

// systemUnit reports whether the system unit is in scope.
func (s *unitScope) systemUnit() bool { return s.whole() || s.system }

// tenant reports whether tenant id's unit is in scope.
func (s *unitScope) tenant(id string) bool { return s.whole() || s.tenants[id] }

// ScopedUnitProvider is the provider StandaloneUnits.Provider returns: each
// call carries the units it works on to Sources (unitScope), so a capture
// or restore resolves only the units it selects.
type ScopedUnitProvider struct {
	*service.LocalUnitProvider
}

// Units lists every unit the node holds, naming a tenant unit that cannot
// be resolved without failing the listing: a capture or restore that
// selects it fails closed.
func (p *ScopedUnitProvider) Units(ctx context.Context) ([]service.BackupUnit, error) {
	return p.LocalUnitProvider.Units(withUnitScope(ctx, &unitScope{listing: true}))
}

// Capture captures units (nil: the whole node), resolving only those.
func (p *ScopedUnitProvider) Capture(ctx context.Context, units []service.BackupUnit) (*service.StandaloneCapture, error) {
	return p.LocalUnitProvider.Capture(withUnitScope(ctx, scopeOfUnits(units)), units)
}

// RestoreUnit restores unit, resolving only it.
func (p *ScopedUnitProvider) RestoreUnit(ctx context.Context, unit service.BackupUnit, data []byte) error {
	return p.LocalUnitProvider.RestoreUnit(withUnitScope(ctx, scopeOfUnits([]service.BackupUnit{unit})), unit, data)
}

// CheckRestoreTargets checks units' targets, resolving only those units.
func (p *ScopedUnitProvider) CheckRestoreTargets(ctx context.Context, units []service.BackupUnit, audit bool) error {
	scope := scopeOfUnits(units)
	if scope == nil {
		scope = &unitScope{tenants: map[string]bool{}}
	}
	return p.LocalUnitProvider.CheckRestoreTargets(withUnitScope(ctx, scope), units, audit)
}

// TenantIsolationLookup resolves a tenant's effective isolation policy:
// the tenant's own policy over the cluster floor. The standalone tenant
// service implements it; AttachCatalog picks it up from the catalog.
type TenantIsolationLookup interface {
	GetTenant(ctx context.Context, tenantID string) (*tenant.TenantInfo, error)
	ClusterIsolationPolicy(ctx context.Context) (tenant.ClusterIsolationPolicy, error)
}

// The standalone composition's tenant service must stay a
// TenantIsolationLookup, or no tenant would be told apart as strict.
var _ TenantIsolationLookup = (*tenant.TenantService)(nil)

// TenantKey returns a strict-isolation tenant's backup unit key: its tenant
// barrier, which wraps and unwraps a unit DEK so the operator's keywrap key
// never holds it (DS-11434). A tenant that is not strict, or one this node
// has no record of, has no key (nil). A strict tenant whose barrier is
// absent or sealed is a *service.BackupTenantKeyUnavailableError: the tenant
// unseals it first.
func (u *StandaloneUnits) TenantKey(ctx context.Context, tenantID string) (*service.TenantUnitKey, error) {
	u.mu.RLock()
	iso, barriers := u.isolation, u.barriers
	u.mu.RUnlock()
	if iso == nil {
		return nil, nil
	}
	info, err := iso.GetTenant(ctx, tenantID)
	if errors.Is(err, tenant.ErrTenantNotFound) || (err == nil && info == nil) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	floor, err := iso.ClusterIsolationPolicy(ctx)
	if err != nil {
		return nil, err
	}
	strict := tenant.EffectiveIsolationPolicy(floor, info.IsolationPolicy) == tenant.ClusterIsolationPolicyStrict
	if !strict {
		// A tenant whose own key material seals its barrier (self-managed)
		// is held under that barrier too, and carries its keyring (ruling
		// 1888). A system-managed one, or one this node holds no barrier
		// for, keeps the operator's key.
		if barriers == nil {
			return nil, nil
		}
		tb, err := barriers.Tenant(tenantID)
		if err != nil {
			return nil, nil
		}
		if tb.Status().Strategy == seal.StrategyNone {
			// The none strategy holds no key material of the tenant's
			// own: the unit keeps the operator's key, as a system-managed
			// one does. Only a strict tenant requires its own key, and
			// that is refused below.
			return nil, nil
		}
		if tb.Status().Strategy == seal.StrategySystemBarrier {
			// A system-managed tenant whose holders hold recovery keys has
			// key material of its own: its unit is held under its barrier
			// and carries the root key sealed under the recovery domain
			// (plan 1777 F18, option (b)).
			// Only a lookup that succeeds and finds none takes the
			// operator's key: a failed one never silently drops the
			// tenant's own key material from its unit.
			has, herr := tb.Barrier().HasRecoveryKeys(ctx)
			if herr != nil {
				return nil, &service.BackupTenantKeyUnavailableError{TenantID: tenantID, Err: herr}
			}
			if !has {
				return nil, nil
			}
		}
	}
	if barriers == nil {
		return nil, &service.BackupTenantKeyUnavailableError{TenantID: tenantID, Err: errors.New("no tenant barrier registry")}
	}
	tb, err := barriers.Tenant(tenantID)
	if err != nil {
		return nil, &service.BackupTenantKeyUnavailableError{TenantID: tenantID, Err: err}
	}
	if tb.IsSealed() {
		return nil, &service.BackupTenantKeyUnavailableError{TenantID: tenantID, Err: errors.New("the tenant's barrier is sealed")}
	}
	if tb.Status().Strategy == seal.StrategyNone {
		// The none strategy's Encrypt keeps its input readable after the
		// epoch header: a unit key wrapped by it would sit in the clear in
		// the operator-decrypted manifest.
		return nil, &service.BackupTenantKeyUnavailableError{TenantID: tenantID, Err: errors.New("the tenant's barrier uses the none strategy, which holds no key of the tenant's own")}
	}
	b := tb.Barrier()
	key := &service.TenantUnitKey{
		KeyID:  tenantID + "/" + string(tb.Status().Strategy),
		Wrap:   b.Encrypt,
		Unwrap: b.Decrypt,
	}
	// Only a blob sealed by the tenant's own key material travels: a
	// system-managed barrier's blob is sealed under the node's system
	// barrier, which the operator unseals, so that blob never travels. A
	// system-managed barrier with recovery keys carries its recovery
	// keyring instead (the root key under the recovery domain only); one
	// without carries no keyring.
	if tb.Status().Strategy != seal.StrategySystemBarrier {
		if key.Keyring, err = b.ExportSealedBlob(ctx); err != nil {
			return nil, &service.BackupTenantKeyUnavailableError{TenantID: tenantID, Err: err}
		}
	} else if has, err := b.HasRecoveryKeys(ctx); err != nil {
		return nil, &service.BackupTenantKeyUnavailableError{TenantID: tenantID, Err: err}
	} else if has {
		if key.Keyring, err = b.ExportRecoveryKeyring(ctx); err != nil {
			return nil, &service.BackupTenantKeyUnavailableError{TenantID: tenantID, Err: err}
		}
	}
	return key, nil
}

// ErrTenantKeyringSealed is the cause of the refusal of a restore that
// brought a self-managed tenant's carried keyring onto a node holding no
// barrier for it: the keyring imported, but only the tenant's own
// credential unseals the barrier, and the restore carries none.
var ErrTenantKeyringSealed = errors.New("the tenant's carried keyring is imported sealed: only the credential it was sealed under unseals it, and a restore takes none")

// ImportTenantKeyring implements service.StandaloneTenantKeyrings (ruling
// 1888). On a node holding no barrier for unit's tenant, the tenant's id
// unclaimed, it registers the barrier self-managed at a fresh pool
// assignment and imports the unit's keyring still sealed
// (StandaloneTenantHooks.Create). The barrier stays sealed: how the
// tenant's credential reaches a restore is not decided (docs/plans/1777.md,
// step 3), so the registration is discarded and the restore refused before
// any import.
func (u *StandaloneUnits) ImportTenantKeyring(ctx context.Context, unit service.BackupUnit) error {
	u.mu.RLock()
	barriers, hosts, records, system := u.barriers, u.hosts, u.records, u.system
	boot := u.restoring != nil
	preexisting := u.restoring[unit.TenantID]
	u.mu.RUnlock()
	if barriers == nil || len(unit.Keyring) == 0 || unit.Kind != service.BackupUnitTenant {
		return nil
	}
	if _, err := barriers.GetTenant(unit.TenantID); err == nil {
		// The node holds the tenant's barrier: its key opens the unit, or
		// the restore refuses as for any unit it holds.
		return nil
	}
	hooks := StandaloneTenantHooks(barriers, hosts)
	hooks.Records = records
	hooks.SharedStore = system
	if boot && !preexisting && records != nil {
		// A boot restore's system phase imported the tenant catalog: the
		// record of a tenant absent when the restore began is the
		// backup's own, and names the posture the barrier takes.
		rec, err := records.TenantRecord(ctx, unit.TenantID)
		if err != nil {
			return &TenantHostError{TenantID: unit.TenantID, Op: "catalog", Err: err}
		}
		unit.Record = rec
		hooks.BootImported = func(string) bool { return true }
	}
	if err := tenantIDUnclaimed(ctx, unit, hooks); err != nil {
		return err
	}
	if err := hooks.Create(ctx, unit); err != nil {
		return &TenantHostError{TenantID: unit.TenantID, Op: "create", Err: err}
	}
	return errors.Join(&service.BackupTenantKeyUnavailableError{TenantID: unit.TenantID, Err: ErrTenantKeyringSealed},
		hooks.Discard(ctx, unit.TenantID))
}

// ClaimCheck refuses, with *service.RestoreTargetNotEmptyError, a tenant
// unit a restore would create whose id the node already claims: a
// registered barrier, a catalog record (other than the one a boot
// restore's own system phase imported) or records in the shared store
// under the tenant's namespace. A restore's preflight runs it for every
// unit it would create, so a collision on the second unit refuses the
// restore before the first is imported.
func (u *StandaloneUnits) ClaimCheck(ctx context.Context, unit service.BackupUnit) error {
	u.mu.RLock()
	system, barriers, records := u.system, u.barriers, u.records
	var preexisting map[string]bool
	if u.restoring != nil {
		preexisting = make(map[string]bool, len(u.restoring))
		for id := range u.restoring {
			preexisting[id] = true
		}
	}
	u.mu.RUnlock()
	hooks := TenantUnitHooks{Records: records}
	if system != nil {
		hooks.SharedStore = system
	}
	if preexisting != nil {
		hooks.BootImported = func(id string) bool { return !preexisting[id] }
	}
	if barriers != nil {
		if _, err := barriers.GetTenant(unit.TenantID); err == nil && (preexisting == nil || preexisting[unit.TenantID]) {
			return &service.RestoreTargetNotEmptyError{Unit: unit.Name()}
		}
	}
	return tenantIDUnclaimed(ctx, unit, hooks)
}

// BeginBootRestore records the tenants present when a boot restore begins;
// every other tenant the restore meets is one it creates.
func (u *StandaloneUnits) BeginBootRestore(present []string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.restoring = map[string]bool{}
	for _, id := range present {
		u.restoring[id] = false
	}
}

// EndBootRestore ends the boot restore BeginBootRestore began.
func (u *StandaloneUnits) EndBootRestore() {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.restoring = nil
	u.stagedVectors = nil
}

// systemVectorPart is the system unit's vector part: the porter's, or,
// during a boot restore that runs before the node's vector store exists,
// one that stages the authenticated part for ImportStagedVectors.
func (u *StandaloneUnits) systemVectorPart(porter service.TenantVectorPorter, boot bool) service.StandaloneVectorPart {
	if porter != nil || !boot {
		return vectorPart(porter, tenantid.System)
	}
	return stagedVectorPart{units: u}
}

// stagedVectorPart holds a boot restore's system vector part until the
// node's vector store is attached.
type stagedVectorPart struct{ units *StandaloneUnits }

func (s stagedVectorPart) Export(context.Context) ([]byte, error) {
	return nil, errors.New("the node's vector store is not attached yet")
}

func (s stagedVectorPart) Import(_ context.Context, data []byte) (func(context.Context) error, error) {
	s.units.mu.Lock()
	s.units.stagedVectors = bytes.Clone(data)
	s.units.mu.Unlock()
	return func(context.Context) error {
		s.units.mu.Lock()
		s.units.stagedVectors = nil
		s.units.mu.Unlock()
		return nil
	}, nil
}

// ImportStagedVectors puts the system unit's vector namespaces a boot
// restore staged into the node's vector store, now attached
// (AttachVectorPorter). A boot restore whose system unit holds vectors on
// a node with no vector store fails here, before the tenant phase.
func (u *StandaloneUnits) ImportStagedVectors(ctx context.Context) error {
	u.mu.Lock()
	data, porter := u.stagedVectors, u.vectors
	u.mu.Unlock()
	if len(data) == 0 {
		return nil
	}
	if porter == nil {
		return &service.BackupRestoreError{Err: errors.New("unit system: the backup holds vector namespaces and the node has no vector store")}
	}
	if _, err := vectorPart(porter, tenantid.System).Import(ctx, data); err != nil {
		return &service.BackupRestoreError{Err: fmt.Errorf("unit system: vector store: %w", err)}
	}
	u.mu.Lock()
	u.stagedVectors = nil
	u.mu.Unlock()
	return nil
}

// Fence holds every tenant writer, then the system store's writers, for a
// backup cut; the release lets them all go.
func (u *StandaloneUnits) Fence(ctx context.Context) (func(), error) {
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

// SystemDatabasePrefix is the logical key prefixes of database db in the
// system unit; they apply to the logical key mvcc.StoredSelectionKey decodes
// from each stored record.
func SystemDatabasePrefix(db string) [][]byte {
	return DatabaseSelectionPrefixes(tenant.ComposeNamespace(tenantid.System, db))
}

// secondaryIndexKeyPrefix is the key prefix of every secondary-index entry
// (pkg/index/pebbleindex: "idx:" + index name + ":" + value + entity).
const secondaryIndexKeyPrefix = "idx:"

// DatabaseSelectionPrefixes returns every key prefix the records of the
// database with namespace ns sit under: its KV keys, its time-series points,
// metric index and retention policies (service.NamespacedKeyPrefixes), and
// its secondary indexes -- the entries and the index catalog records, both
// keyed by the index name, which a database's index service prefixes with
// ns. A backup's database selection keeps exactly these.
func DatabaseSelectionPrefixes(ns string) [][]byte {
	ps := service.NamespacedKeyPrefixes(ns)
	if len(ps) == 0 {
		return nil
	}
	// The database's verifiable logs: the named logs' table keys each log
	// under LogTablePrefix + tenant + "/" + database + "/" (ns), stored
	// as is in a state machine's raw keyspace and, in a barrier tenant's
	// barrier, under BarrierLogKeyspace in lower-case hex -- which keeps
	// every prefix of the key a prefix of its stored form.
	logs := vlog.LogTablePrefix + ns
	ps = append(ps, secondaryIndexKeyPrefix+ns, index.CatalogPrefix+ns,
		logs, service.BarrierLogKeyspace+"/"+hex.EncodeToString([]byte(logs)))
	out := make([][]byte, 0, len(ps))
	for _, p := range ps {
		out = append(out, []byte(p))
	}
	return out
}

// systemWatermark is the system unit's revision bookkeeping: records are
// the MVCC engine's, and a fencer that runs that engine (LocalBackend)
// reloads its counter after an import. A boot restore attaches no fencer:
// the engine is built after the import and reads the counter then.
func systemWatermark(fencer BackupFencer, stg storage.Storage) *service.StandaloneStoreWatermark {
	w := &service.StandaloneStoreWatermark{
		Of:         mvcc.StoredRevision,
		Stage:      mvcc.StageRevisionWatermark,
		Floors:     mvcc.SelectionFloors,
		StageFloor: mvcc.StageCompactionFloor,
	}
	rev, hasRev := fencer.(interface{ ReloadRevision() error })
	idx, hasIdx := fencer.(interface{ ReloadIndexes() error })
	les, hasLes := fencer.(interface{ ReloadLeases() error })
	if !hasRev && !hasIdx && !hasLes && stg == nil {
		return w
	}
	// All run while the restore still holds the write fence: the counter
	// first, then the index set, so the restored index definitions answer
	// queries and enforce uniqueness before any held-back write applies,
	// then the lessor, so a restored key's lease is held (and expires it)
	// before any write the fence held back touches the key.
	w.Reload = func() error {
		// No unit carries the global time-series tag index (its keys hold
		// tag values with no tenant prefix, StandaloneUnits.Sources), so
		// it is rebuilt from the points the import brought back.
		if stg != nil {
			if err := timeseries.RebuildTagIndex(stg); err != nil {
				return err
			}
		}
		if hasRev {
			if err := rev.ReloadRevision(); err != nil {
				return err
			}
		}
		if hasIdx {
			if err := idx.ReloadIndexes(); err != nil {
				return err
			}
		}
		if hasLes {
			return les.ReloadLeases()
		}
		return nil
	}
	return w
}

// Sources is the node's unit sources: the system unit once attached, and
// every tenant unit once the tenants are attached. create names the tenant
// units a restore brings back that the node does not hold. When ctx carries
// a provider call's scope (ScopedUnitProvider), only the units in it are
// resolved.
func (u *StandaloneUnits) Sources(ctx context.Context, create []service.BackupUnit) ([]service.StandaloneUnitSource, error) {
	u.mu.RLock()
	system, barriers, hosts, records := u.system, u.barriers, u.hosts, u.records
	inventory := u.inventory
	fencer := u.fencer
	databases, list, dedicated := u.databases, u.listDatabases, u.listDedicated
	vectors := u.listVectors
	porter := u.vectors
	open := u.openDatabase
	var preexisting map[string]bool
	if u.restoring != nil {
		preexisting = make(map[string]bool, len(u.restoring))
		for id := range u.restoring {
			preexisting[id] = true
		}
	}
	u.mu.RUnlock()

	var out []service.StandaloneUnitSource
	// The call's scope (unitScope): only the units it selects are resolved,
	// so a sealed or degraded tenant outside it blocks nothing; none in the
	// context is the whole node.
	scope := unitScopeFrom(ctx)
	// Every tenant on the node -- each registered barrier tenant and each
	// tenant in the durable catalog -- has a unit of its own, which carries
	// whatever of it sits in the system store (a barrier-isolated tenant's
	// databases, a prefix tenant's databases and their catalog records),
	// so the system unit leaves those prefixes out.
	var inv tenantInventoryResult
	if barriers != nil {
		var err error
		inv, err = tenantInventory(ctx, barriers, inventory, preexisting, create, scope)
		if err != nil {
			return nil, err
		}
	}
	existing, prefix, tenantPrefixes := inv.existing, inv.prefix, inv.exclude
	if scope.listingOnly() {
		// A listing names units: what a capture refuses (dedicated
		// stores, vector namespaces) is resolved by the capture.
		dedicated, vectors = nil, nil
	}
	if system != nil && scope.systemUnit() {
		if list != nil {
			listed, err := list(ctx, tenantid.System)
			if err != nil {
				return nil, err
			}
			databases = listed
		}
		var onDedicated []string
		if dedicated != nil {
			listed, err := dedicated(ctx, tenantid.System)
			if err != nil {
				return nil, err
			}
			onDedicated = listed
		}
		var systemVectors []string
		if vectors != nil {
			listed, err := vectors(ctx, tenantid.System)
			if err != nil {
				return nil, err
			}
			systemVectors = listed
		}
		var openSystem func(ctx context.Context, databases []string) error
		if open != nil {
			openSystem = openEach(tenantid.System, open)
		}
		out = append(out, service.StandaloneUnitSource{
			Unit:           service.BackupUnit{Kind: service.BackupUnitSystem, Databases: databases},
			Dedicated:      onDedicated,
			Vectors:        systemVectors,
			VectorPart:     u.systemVectorPart(porter, preexisting != nil),
			Store:          system,
			DatabasePrefix: SystemDatabasePrefix,
			// A system database's catalog record sits in the system store
			// outside the database's namespace.
			DatabaseKeys: func(db string) [][]byte {
				return [][]byte{[]byte(database.CatalogKey(tenantid.System, db))}
			},
			OpenDatabases: openSystem,
			// The system store is the raw storage beneath the node's MVCC
			// engine: its MVCC records carry the logical key encoded, and
			// the time-series and secondary-index records written beside
			// the engine carry it as is.
			StoreKey: mvcc.StoredSelectionKey,
			// The time-series tag index is global: a strict tenant's points
			// write their tag values under it with no tenant prefix, so the
			// operator-keyed system unit never carries it, and a restore
			// rebuilds it from the points it imports (systemWatermark).
			Exclude: append(append([][]byte(nil), tenantPrefixes...), []byte(timeseries.KeyPrefixTagIndex)),
			// A database restore imports records beneath the running
			// engine: the import's counter covers them, and the engine
			// (when one runs over the store) takes it up.
			Watermark: systemWatermark(fencer, system),
			// The system store holds the node engine's lease table: a
			// database selection carries its keys' leases.
			LeaseTable: true,
			// Its keys' metadata names their leases: a restore maps each to
			// the new id its lease took.
			LeaseRef: mvcc.RebindStoredLease,
			// A lease's ownership record names the lease's id: a
			// database selection carries it and renames it with its lease.
			LeaseOwner: store.RenameStoredLeaseOwner,
		})
	}
	if barriers == nil {
		return out, nil
	}
	hooks := StandaloneTenantHooks(barriers, hosts)
	hooks.PrefixTenant = func(id string) bool { return prefix[id] }
	// A prefix tenant a restore creates is provisioned by nothing but its
	// imported records and catalog record: there is no barrier to discard.
	discard := hooks.Discard
	hooks.Discard = func(ctx context.Context, id string) error {
		if prefix[id] {
			return nil
		}
		return discard(ctx, id)
	}
	hooks.Databases = list
	hooks.Records = records
	hooks.Open = open
	if preexisting != nil {
		hooks.BootImported = func(id string) bool { return !preexisting[id] }
	}
	if system != nil {
		hooks.SharedStore = system
		hooks.SharedWatermark = systemWatermark(fencer, system)
	}
	register := hooks.Create
	hooks.Create = func(ctx context.Context, u service.BackupUnit) error {
		id := u.TenantID
		refuse := &service.RestoreTargetNotEmptyError{Unit: service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: id}.Name()}
		if prefix[id] {
			// A prefix tenant has no barrier to register: the id is
			// unclaimed (tenantIDUnclaimed checked the catalog and the
			// shared store), and the import writes its records.
			if _, err := barriers.GetTenant(id); err == nil {
				return refuse
			}
			return nil
		}
		if _, err := barriers.GetTenant(id); err == nil {
			// Only a boot restore's own system phase registers a tenant
			// the restore then creates (preexisting omits it). Any other
			// registration is a tenant created beside this restore: the
			// restore never takes it over, and never discards its roots.
			if preexisting != nil && !preexisting[id] {
				return nil
			}
			return refuse
		}
		// The registry refuses a second registration of an id: a tenant
		// created between the check above and this call is not ours.
		if err := register(ctx, u); err != nil {
			if errors.Is(err, seal.ErrTenantAlreadyExists) {
				return errors.Join(refuse, err)
			}
			return err
		}
		return nil
	}
	var tenants []service.StandaloneUnitSource
	if scope.listingOnly() {
		// A listing resolves each tenant on its own and names one it
		// cannot resolve: the capture or restore that selects it fails
		// closed on it, and one that does not is not blocked by it.
		for _, id := range existing {
			srcs, err := TenantShardSources(ctx, hosts, []string{id}, nil, hooks)
			if err != nil {
				srcs = []service.StandaloneUnitSource{{Unit: service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: id}}}
			}
			tenants = append(tenants, srcs...)
		}
		for _, id := range inv.unresolved {
			tenants = append(tenants, service.StandaloneUnitSource{Unit: service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: id}})
		}
	} else {
		var err error
		if tenants, err = TenantShardSources(ctx, hosts, existing, create, hooks); err != nil {
			return nil, err
		}
	}
	if dedicated != nil || vectors != nil {
		// Only a tenant present on the node has databases or vectors to
		// list; one the restore creates has none yet.
		present := make(map[string]bool, len(existing))
		for _, id := range existing {
			present[id] = true
		}
		for i := range tenants {
			id := tenants[i].Unit.TenantID
			if tenants[i].Unit.Kind != service.BackupUnitTenant || !present[id] {
				continue
			}
			if vectors != nil {
				names, err := vectors(ctx, id)
				if err != nil {
					return nil, err
				}
				tenants[i].Vectors = names
			}
			if dedicated == nil {
				continue
			}
			listed, err := dedicated(ctx, id)
			if errors.Is(err, ErrTenantBackupInProgress) && tenants[i].Store != nil {
				// A capture re-lists its sources under its own write
				// fence, which refuses the database service's home
				// admission; the home store's catalog is the same list.
				listed, err = homeCatalogDedicated(tenants[i].Store, id)
			}
			if err != nil {
				return nil, err
			}
			tenants[i].Dedicated = listed
		}
	}
	for i := range tenants {
		if tenants[i].Unit.Kind == service.BackupUnitTenant {
			tenants[i].VectorPart = vectorPart(porter, tenants[i].Unit.TenantID)
		}
	}
	return append(out, tenants...), nil
}

// Provider is the node's standalone unit provider over these units, with
// the audit trail file at auditPath (empty when the node keeps no trail
// file).
func (u *StandaloneUnits) Provider(auditPath string) *ScopedUnitProvider {
	return &ScopedUnitProvider{LocalUnitProvider: service.NewLocalUnitProvider(service.BackupFenceFunc(u.Fence), u.Sources, auditPath).WithSerial(&u.serial).WithTenantKeys(u.TenantKey).WithTenantKeyrings(u.ImportTenantKeyring).WithClaimCheck(u.ClaimCheck)}
}
