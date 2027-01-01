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

// Package quota defines per-tenant resource limits and provides a
// Checker interface for enforcing them. A limit that is absent is the
// deployment's default, 0 is none and -1 is unlimited.
package quota

import (
	"maps"
	"strconv"
)

// Quotas holds per-tenant resource limits and current usage counters.
// A limit that is absent (nil) is the deployment's default, 0 is none and -1
// is unlimited. ResolveQuotas puts the default in the place of an absent
// limit, and Limit reads one; nothing else reads a Max* field to hold it.
// Current* fields track actual usage and are persisted alongside the
// tenant metadata so quota enforcement reads a single record.
type Quotas struct {
	// Configured limits.
	MaxDatabases  *int64 `json:"max_databases,omitempty"`
	MaxRaftGroups *int64 `json:"max_raft_groups,omitempty"`
	// MaxReplicasPerGroup caps the replication factor (number of voting
	// replicas) any single dedicated-raft database may request at create time.
	// Evaluated per group; it carries no cumulative usage counter.
	MaxReplicasPerGroup *int64 `json:"max_replicas_per_group,omitempty"`
	// MaxTotalReplicas caps the aggregate number of replicas a tenant may hold
	// across all of its dedicated-raft groups (the capacity/billing lever).
	MaxTotalReplicas *int64 `json:"max_total_replicas,omitempty"`
	MaxCollections   *int64 `json:"max_collections,omitempty"`
	MaxKeys          *int64 `json:"max_keys,omitempty"`
	MaxStorageBytes  *int64 `json:"max_storage_bytes,omitempty"`
	// MaxDatabaseSizeBytes caps the on-disk size of any single database a
	// tenant may create.
	MaxDatabaseSizeBytes *int64 `json:"max_database_size_bytes,omitempty"`
	MaxUsers             *int64 `json:"max_users,omitempty"`
	MaxRoles             *int64 `json:"max_roles,omitempty"`
	MaxCertificates      *int64 `json:"max_certificates,omitempty"`
	MaxBackups           *int64 `json:"max_backups,omitempty"`
	MaxVectorDims        *int64 `json:"max_vector_dims,omitempty"`
	MaxTSMetrics         *int64 `json:"max_ts_metrics,omitempty"`
	// MaxDedicatedWALGroups caps the number of dedicated-raft groups a tenant
	// may run with a per-tenant-KEY WAL (the tenant's Raft log barrier-encrypted
	// under its own barrier instead of the shared system-barrier WAL). It is the
	// capacity lever for the 4d Option C per-tenant WAL feature.
	MaxDedicatedWALGroups *int64 `json:"max_dedicated_wal_groups,omitempty"`
	// MaxSQLiteDatabases caps the number of SQLite databases a tenant may
	// keep in its sqlite-vfs page store (docs/sqlite-vfs/architecture.md, Q5
	// A). It is a soft bound on growth: two concurrent creators can both pass
	// at the limit minus one, and the storage quota is the hard bound.
	MaxSQLiteDatabases *int64 `json:"max_sqlite_databases,omitempty"`

	// SystemBarrierQuota governs whether an ISOLATED tenant may opt to use the
	// shared SYSTEM barrier for its data instead of a dedicated barrier, and how
	// much system-tenant storage it may consume doing so (in bytes). It is the
	// admin's lever for controlling system-tenant disk consumption:
	//   0  -> the "use the system barrier" option is NOT available to the tenant
	//         (the secure/default-deny value, and the default);
	//   -1 -> unlimited;
	//   >0 -> permitted up to this many bytes (checked against
	//         CurrentSystemBarrierBytes).
	SystemBarrierQuota *int64 `json:"system_barrier_quota,omitempty"`

	// Current usage counters (persisted with the tenant record).
	CurrentDatabases          int64 `json:"current_databases,omitempty"`
	CurrentRaftGroups         int64 `json:"current_raft_groups,omitempty"`
	CurrentTotalReplicas      int64 `json:"current_total_replicas,omitempty"`
	CurrentCollections        int64 `json:"current_collections,omitempty"`
	CurrentKeys               int64 `json:"current_keys,omitempty"`
	CurrentStorageBytes       int64 `json:"current_storage_bytes,omitempty"`
	CurrentDatabaseSizeBytes  int64 `json:"current_database_size_bytes,omitempty"`
	CurrentUsers              int64 `json:"current_users,omitempty"`
	CurrentRoles              int64 `json:"current_roles,omitempty"`
	CurrentCertificates       int64 `json:"current_certificates,omitempty"`
	CurrentBackups            int64 `json:"current_backups,omitempty"`
	CurrentVectorDims         int64 `json:"current_vector_dims,omitempty"`
	CurrentTSMetrics          int64 `json:"current_ts_metrics,omitempty"`
	CurrentDedicatedWALGroups int64 `json:"current_dedicated_wal_groups,omitempty"`
	CurrentSQLiteDatabases    int64 `json:"current_sqlite_databases,omitempty"`
	// CurrentSystemBarrierBytes tracks how much system-tenant storage this tenant
	// is consuming via the "use the system barrier" option, checked against
	// SystemBarrierQuota.
	CurrentSystemBarrierBytes int64 `json:"current_system_barrier_bytes,omitempty"`

	// Layers holds the limits of the layers above go-qrdb, by the name of
	// their dimension ("quicbaas.units"). A name that is absent has the
	// deployment's default, and go-qrdb stores a value without judging it.
	Layers map[string]int64 `json:"layers,omitempty"`
	// CurrentLayers holds the use of those limits that is stored on the
	// record, by the same names.
	CurrentLayers map[string]int64 `json:"current_layers,omitempty"`
}

// AllowsSystemBarrier reports whether an isolated tenant may opt to use the
// shared system barrier: its limit is unlimited or above 0. The default is 0,
// which makes the option unavailable.
func (q *Quotas) AllowsSystemBarrier() bool {
	limit := q.systemBarrierLimit()
	return limit == unlimited || limit > 0
}

// SystemBarrierBytesRemaining returns how many more bytes the tenant may consume
// via the system-barrier option: a large sentinel for unlimited (-1), else the
// limit minus current usage (never negative). Zero means either the option is
// unavailable or the quota is exhausted.
func (q *Quotas) SystemBarrierBytesRemaining() int64 {
	limit := q.systemBarrierLimit()
	if limit == unlimited {
		return 1<<62 - 1
	}
	return max(limit-q.CurrentSystemBarrierBytes, 0)
}

// systemBarrierLimit is the limit of system_barrier_bytes: the tenant's own
// value, or the default the dimension was registered with.
func (q *Quotas) systemBarrierLimit() int64 {
	if q.SystemBarrierQuota != nil {
		return *q.SystemBarrierQuota
	}
	return builtinLimits[dimensionSystemBarrierBytes]
}

// ResolveQuotas is the one resolution of a tenant's limits: each limit is the
// tenant's own, else the one of defaults, else the default its dimension was
// registered with. The usage counters are the tenant's own. Either argument
// may be nil and neither is changed; every limit of go-qrdb's own is present in
// the result. A limit of a layer above is in Layers where the tenant or
// defaults has a value for it.
func ResolveQuotas(own, defaults *Quotas) *Quotas {
	var out Quotas
	if own != nil {
		out = *own
	}
	if defaults == nil {
		defaults = &Quotas{}
	}
	for name, field := range limitFields {
		value := builtinLimits[name]
		if v := *field(&out); v != nil {
			value = *v
		} else if v := *field(defaults); v != nil {
			value = *v
		}
		*field(&out) = &value
	}
	if own := out.Layers; len(own)+len(defaults.Layers) > 0 {
		out.Layers = make(map[string]int64, len(own)+len(defaults.Layers))
		maps.Copy(out.Layers, defaults.Layers)
		maps.Copy(out.Layers, own)
	}
	out.CurrentLayers = maps.Clone(out.CurrentLayers)
	return &out
}

// Isolation mode identifiers used by the entitlement layer. These mirror the
// string values of tenant.IsolationType but are owned here so the quota
// package (the lower layer) carries no import dependency on pkg/tenant. Any
// tenant.IsolationType value MUST equal one of these strings.
const (
	// IsolationModePrefix is shared-store logical key-prefix isolation (default).
	IsolationModePrefix = "prefix"
	// IsolationModeBarrier is a per-tenant cryptographic barrier for IAM data.
	IsolationModeBarrier = "barrier"
	// IsolationModeVolume is a dedicated storage volume per database (Phase 2).
	IsolationModeVolume = "volume"
	// IsolationModeRaft is a dedicated Raft group per database (Phase 4).
	IsolationModeRaft = "raft"
)

// Feature identifiers checked by EntitlementChecker.CheckFeature.
const (
	// FeatureDedicatedRaft gates a tenant's ability to provision dedicated
	// Raft-backed databases.
	FeatureDedicatedRaft = "dedicated_raft"
	// FeatureVolumeStorage gates a tenant's ability to provision databases on
	// a dedicated storage volume.
	FeatureVolumeStorage = "volume_storage"
	// FeatureSystemManagedBarrier gates a tenant's ability to opt into the
	// system-managed auto-unseal key-management mode for its dedicated barrier
	// (IsolationBarrier / IsolationVolume). When denied, the tenant must
	// self-manage its barrier keys (the secure default).
	FeatureSystemManagedBarrier = "system_managed_barrier"
	// FeatureDedicatedWAL gates a tenant's ability to provision dedicated-raft
	// databases with a per-tenant-KEY WAL (4d Option C). It is orthogonal to
	// FeatureDedicatedRaft: a tenant may run dedicated-raft groups on the shared
	// system-barrier WAL (the default) without this feature; the feature only
	// permits opting an individual group into its own barrier-encrypted WAL.
	FeatureDedicatedWAL = "dedicated_wal"
	// FeatureSQLiteVFS gates a tenant's ability to create a SQLite database
	// in the sqlite-vfs page store (docs/sqlite-vfs/architecture.md, Q5 A).
	// Opening a database that already exists needs no entitlement.
	FeatureSQLiteVFS = "sqlite-vfs"
)

// Entitlements describes which isolation tiers and dedicated-storage features a
// tenant's plan permits. It is the feature-governance plane, orthogonal to both
// numeric Quotas (how many) and RBAC permissions (who may call). A nil
// Entitlements value means the tenant inherits the configured system defaults.
type Entitlements struct {
	// AllowedIsolationModes lists the isolation modes the tenant may use, e.g.
	// "prefix", "barrier", "volume", "raft". It is a []string (rather than a
	// tenant.IsolationType slice) to avoid an import cycle with pkg/tenant.
	AllowedIsolationModes []string `json:"allowed_isolation_modes,omitempty"`
	// AllowDedicatedRaft permits provisioning dedicated Raft-backed databases.
	AllowDedicatedRaft bool `json:"allow_dedicated_raft,omitempty"`
	// AllowVolumeStorage permits provisioning databases on a dedicated volume.
	AllowVolumeStorage bool `json:"allow_volume_storage,omitempty"`
	// AllowSystemManagedBarrier permits a tenant to opt into the system-managed
	// auto-unseal key-management mode for its dedicated barrier. When false
	// (the secure default), the tenant must self-manage its barrier keys: a
	// request for system-managed auto-unseal is denied with an EntitlementError.
	AllowSystemManagedBarrier bool `json:"allow_system_managed_barrier,omitempty"`
	// AllowDedicatedWAL permits a tenant to opt a dedicated-raft database into a
	// per-tenant-KEY WAL (4d Option C). When false (the secure default), a
	// DedicatedWAL create request is denied with an EntitlementError and the
	// group falls back to the shared system-barrier WAL.
	AllowDedicatedWAL bool `json:"allow_dedicated_wal,omitempty"`

	// AllowedBarrierModes lists the dedicated-barrier sealing strategies an
	// isolated tenant may select for its own barrier (e.g. "none", "passphrase",
	// "shamir", or an xkms-registered hardware strategy id like "tpm2"/"pkcs11").
	// An EMPTY list means the built-in software defaults (none/passphrase/shamir)
	// are permitted and any hardware strategy must be explicitly granted — so
	// hardware modes are fail-closed. A non-empty list is the exact allowed set.
	// It does NOT govern the "use the shared system barrier" option, which is
	// gated by the SystemBarrierQuota (see Quotas).
	AllowedBarrierModes []string `json:"allowed_barrier_modes,omitempty"`

	// AllowedVolumePools lists the named volume pools (pkg/volume's catalog)
	// a "volume" or "raft" tenant may be placed on. The FIRST entry is the
	// tenant's default pool, used when a create or move names none. An
	// EMPTY list entitles no pool: placement is fail-closed, matching
	// AllowedIsolationModes rather than AllowedBarrierModes, because there
	// is no software default pool to fall back to. See decision D1 in
	// docs/volume-pools/architecture.md.
	AllowedVolumePools []string `json:"allowed_volume_pools,omitempty"`

	// AllowReplicatedAudit permits a tenant's audit events to be written to
	// the cluster-wide replicated hash chain (docs/audit/architecture.md
	// #cluster-wide-replicated-trail) instead of being silently dropped by
	// the replicated sink. False (the secure, overhead-avoiding default) is
	// what every tenant gets unless the platform-wide default entitlement or
	// an explicit tenants:set_entitlements grant turns it on; a compliance
	// deployment's hardened reference config sets the platform default to
	// true so every tenant is covered without a per-tenant grant. This
	// governs only the REPLICATED sink: it has no effect on the optional
	// NDJSON export, which is a per-node operator choice, not a tenant
	// entitlement.
	AllowReplicatedAudit bool `json:"allow_replicated_audit,omitempty"`

	// AllowSQLiteVFS permits a tenant to create SQLite databases in the
	// sqlite-vfs page store (FeatureSQLiteVFS). False (the secure default)
	// refuses creation with an EntitlementError; existing databases still
	// open.
	AllowSQLiteVFS bool `json:"allow_sqlite_vfs,omitempty"`

	// Layers holds the entitlements of the layers above go-qrdb, by the name
	// of their dimension ("xkms.hsm_keys"). go-qrdb stores a value without
	// judging it.
	Layers map[string]EntitlementValue `json:"layers,omitempty"`
}

// defaultBarrierModes are the built-in software sealing strategies an isolated
// tenant may select when AllowedBarrierModes is unset. Hardware strategies are
// intentionally excluded (they must be explicitly granted).
var defaultBarrierModes = map[string]struct{}{
	"none":       {},
	"passphrase": {},
	"shamir":     {},
}

// AllowsIsolation reports whether mode is present in AllowedIsolationModes.
func (e *Entitlements) AllowsIsolation(mode string) bool {
	for _, m := range e.AllowedIsolationModes {
		if m == mode {
			return true
		}
	}
	return false
}

// AllowsBarrierMode reports whether an isolated tenant may select the given
// dedicated-barrier sealing strategy. With an empty AllowedBarrierModes the
// built-in software defaults (none/passphrase/shamir) are permitted and all
// other modes (hardware) are denied; with a non-empty list only listed modes
// are permitted.
func (e *Entitlements) AllowsBarrierMode(mode string) bool {
	if len(e.AllowedBarrierModes) == 0 {
		_, ok := defaultBarrierModes[mode]
		return ok
	}
	for _, m := range e.AllowedBarrierModes {
		if m == mode {
			return true
		}
	}
	return false
}

// AllowsVolumePool reports whether a tenant holding these entitlements may
// be placed on the named pool. Fail-closed: an empty AllowedVolumePools
// entitles no pool, including "" and the empty name itself.
func (e *Entitlements) AllowsVolumePool(name string) bool {
	if name == "" {
		return false
	}
	for _, p := range e.AllowedVolumePools {
		if p == name {
			return true
		}
	}
	return false
}

// DefaultVolumePool returns the tenant's default pool -- the first entry of
// AllowedVolumePools -- and false when the tenant is entitled to none.
func (e *Entitlements) DefaultVolumePool() (string, bool) {
	if len(e.AllowedVolumePools) == 0 {
		return "", false
	}
	return e.AllowedVolumePools[0], true
}

// AllowsFeature reports whether the named feature is enabled. Unknown feature
// names return false (fail closed).
func (e *Entitlements) AllowsFeature(feature string) bool {
	switch feature {
	case FeatureDedicatedRaft:
		return e.AllowDedicatedRaft
	case FeatureVolumeStorage:
		return e.AllowVolumeStorage
	case FeatureSystemManagedBarrier:
		return e.AllowSystemManagedBarrier
	case FeatureDedicatedWAL:
		return e.AllowDedicatedWAL
	case FeatureSQLiteVFS:
		return e.AllowSQLiteVFS
	default:
		return false
	}
}

// DefaultEntitlements returns the conservative built-in entitlement defaults
// used when neither the tenant nor the operator configures entitlements: only
// shared prefix isolation is permitted, and dedicated raft/volume tiers are
// denied. Each call returns a fresh value so callers may mutate it safely.
func DefaultEntitlements() *Entitlements {
	return &Entitlements{
		AllowedIsolationModes: []string{IsolationModePrefix},
	}
}

// Resource identifies a quota-limited resource type.
type Resource int

const (
	// ResourceDatabases limits the number of databases a tenant may create.
	ResourceDatabases Resource = iota
	// ResourceRaftGroups limits the number of Raft consensus groups a tenant may use.
	ResourceRaftGroups
	// ResourceReplicasPerGroup caps the replication factor of any single
	// dedicated-raft database. It is evaluated per group against a zero current
	// usage (groups do not accumulate against it; the aggregate budget is
	// ResourceTotalReplicas).
	ResourceReplicasPerGroup
	// ResourceTotalReplicas limits the aggregate number of replicas a tenant may
	// hold across all of its dedicated-raft groups.
	ResourceTotalReplicas
	// ResourceCollections limits the number of collections a tenant may create.
	ResourceCollections
	// ResourceKeys limits the total number of keys a tenant may store.
	ResourceKeys
	// ResourceStorageBytes limits the total storage in bytes a tenant may consume.
	ResourceStorageBytes
	// ResourceDatabaseSizeBytes limits the on-disk size in bytes of any single
	// database a tenant may create.
	ResourceDatabaseSizeBytes
	// ResourceUsers limits the number of users a tenant may create.
	ResourceUsers
	// ResourceRoles limits the number of roles a tenant may create.
	ResourceRoles
	// ResourceCertificates limits the number of certificates a tenant may issue.
	ResourceCertificates
	// ResourceBackups limits the number of backups a tenant may retain.
	ResourceBackups
	// ResourceVectorDims limits the maximum vector dimensionality a tenant may use.
	ResourceVectorDims
	// ResourceTSMetrics limits the number of time-series metrics a tenant may track.
	ResourceTSMetrics
	// ResourceDedicatedWALGroups limits the number of dedicated-raft groups a
	// tenant may run with a per-tenant-KEY WAL (4d Option C).
	ResourceDedicatedWALGroups
	// ResourceSQLiteDatabases limits the number of SQLite databases a tenant
	// may keep in its sqlite-vfs page store (a soft bound, see
	// Quotas.MaxSQLiteDatabases).
	ResourceSQLiteDatabases
)

// resourceNames maps each Resource to its human-readable string name, which is
// also the name of its Dimension.
var resourceNames = map[Resource]string{
	ResourceDatabases:          "databases",
	ResourceRaftGroups:         "raft_groups",
	ResourceReplicasPerGroup:   "replicas_per_group",
	ResourceTotalReplicas:      "total_replicas",
	ResourceCollections:        "collections",
	ResourceKeys:               "keys",
	ResourceStorageBytes:       "storage_bytes",
	ResourceDatabaseSizeBytes:  "database_size_bytes",
	ResourceUsers:              "users",
	ResourceRoles:              "roles",
	ResourceCertificates:       "certificates",
	ResourceBackups:            "backups",
	ResourceVectorDims:         "vector_dims",
	ResourceTSMetrics:          "ts_metrics",
	ResourceDedicatedWALGroups: "dedicated_wal_groups",
	ResourceSQLiteDatabases:    "sqlite_databases",
}

// String returns the string representation of the resource type.
func (r Resource) String() string {
	if name, ok := resourceNames[r]; ok {
		return name
	}
	return "unknown(" + strconv.Itoa(int(r)) + ")"
}

// resourceLimits maps each Resource to the field that holds its limit.
var resourceLimits = map[Resource]func(*Quotas) **int64{
	ResourceDatabases:          func(q *Quotas) **int64 { return &q.MaxDatabases },
	ResourceRaftGroups:         func(q *Quotas) **int64 { return &q.MaxRaftGroups },
	ResourceReplicasPerGroup:   func(q *Quotas) **int64 { return &q.MaxReplicasPerGroup },
	ResourceTotalReplicas:      func(q *Quotas) **int64 { return &q.MaxTotalReplicas },
	ResourceCollections:        func(q *Quotas) **int64 { return &q.MaxCollections },
	ResourceKeys:               func(q *Quotas) **int64 { return &q.MaxKeys },
	ResourceStorageBytes:       func(q *Quotas) **int64 { return &q.MaxStorageBytes },
	ResourceDatabaseSizeBytes:  func(q *Quotas) **int64 { return &q.MaxDatabaseSizeBytes },
	ResourceUsers:              func(q *Quotas) **int64 { return &q.MaxUsers },
	ResourceRoles:              func(q *Quotas) **int64 { return &q.MaxRoles },
	ResourceCertificates:       func(q *Quotas) **int64 { return &q.MaxCertificates },
	ResourceBackups:            func(q *Quotas) **int64 { return &q.MaxBackups },
	ResourceVectorDims:         func(q *Quotas) **int64 { return &q.MaxVectorDims },
	ResourceTSMetrics:          func(q *Quotas) **int64 { return &q.MaxTSMetrics },
	ResourceDedicatedWALGroups: func(q *Quotas) **int64 { return &q.MaxDedicatedWALGroups },
	ResourceSQLiteDatabases:    func(q *Quotas) **int64 { return &q.MaxSQLiteDatabases },
}

// limitFields maps the name of each quota dimension of go-qrdb to the field
// that holds its limit.
var limitFields = func() map[string]func(*Quotas) **int64 {
	fields := map[string]func(*Quotas) **int64{
		dimensionSystemBarrierBytes: func(q *Quotas) **int64 { return &q.SystemBarrierQuota },
	}
	for r, field := range resourceLimits {
		fields[r.String()] = field
	}
	return fields
}()

// builtinLimits maps the name of each quota dimension of go-qrdb to the
// default it is registered with.
var builtinLimits = func() map[string]int64 {
	limits := map[string]int64{}
	for _, d := range builtinDimensions() {
		if d.Kind == DimensionQuota {
			limits[d.Name] = d.Default
		}
	}
	return limits
}()

// resourceCurrentUsage maps each Resource to its current-usage accessor.
var resourceCurrentUsage = map[Resource]func(*Quotas) int64{
	ResourceDatabases:  func(q *Quotas) int64 { return q.CurrentDatabases },
	ResourceRaftGroups: func(q *Quotas) int64 { return q.CurrentRaftGroups },
	// ResourceReplicasPerGroup is a per-group cap with no cumulative usage; its
	// current usage is always zero so a CheckN reduces to "requested <= cap".
	ResourceReplicasPerGroup:   func(q *Quotas) int64 { return 0 },
	ResourceTotalReplicas:      func(q *Quotas) int64 { return q.CurrentTotalReplicas },
	ResourceCollections:        func(q *Quotas) int64 { return q.CurrentCollections },
	ResourceKeys:               func(q *Quotas) int64 { return q.CurrentKeys },
	ResourceStorageBytes:       func(q *Quotas) int64 { return q.CurrentStorageBytes },
	ResourceDatabaseSizeBytes:  func(q *Quotas) int64 { return q.CurrentDatabaseSizeBytes },
	ResourceUsers:              func(q *Quotas) int64 { return q.CurrentUsers },
	ResourceRoles:              func(q *Quotas) int64 { return q.CurrentRoles },
	ResourceCertificates:       func(q *Quotas) int64 { return q.CurrentCertificates },
	ResourceBackups:            func(q *Quotas) int64 { return q.CurrentBackups },
	ResourceVectorDims:         func(q *Quotas) int64 { return q.CurrentVectorDims },
	ResourceTSMetrics:          func(q *Quotas) int64 { return q.CurrentTSMetrics },
	ResourceDedicatedWALGroups: func(q *Quotas) int64 { return q.CurrentDedicatedWALGroups },
	ResourceSQLiteDatabases:    func(q *Quotas) int64 { return q.CurrentSQLiteDatabases },
}

// resourceSetCurrent maps each Resource to a setter that mutates the
// corresponding current-usage field in-place.
var resourceSetCurrent = map[Resource]func(*Quotas, int64){
	ResourceDatabases:  func(q *Quotas, v int64) { q.CurrentDatabases = v },
	ResourceRaftGroups: func(q *Quotas, v int64) { q.CurrentRaftGroups = v },
	// ResourceReplicasPerGroup carries no cumulative usage; the setter is a no-op.
	ResourceReplicasPerGroup:   func(q *Quotas, v int64) {},
	ResourceTotalReplicas:      func(q *Quotas, v int64) { q.CurrentTotalReplicas = v },
	ResourceCollections:        func(q *Quotas, v int64) { q.CurrentCollections = v },
	ResourceKeys:               func(q *Quotas, v int64) { q.CurrentKeys = v },
	ResourceStorageBytes:       func(q *Quotas, v int64) { q.CurrentStorageBytes = v },
	ResourceDatabaseSizeBytes:  func(q *Quotas, v int64) { q.CurrentDatabaseSizeBytes = v },
	ResourceUsers:              func(q *Quotas, v int64) { q.CurrentUsers = v },
	ResourceRoles:              func(q *Quotas, v int64) { q.CurrentRoles = v },
	ResourceCertificates:       func(q *Quotas, v int64) { q.CurrentCertificates = v },
	ResourceBackups:            func(q *Quotas, v int64) { q.CurrentBackups = v },
	ResourceVectorDims:         func(q *Quotas, v int64) { q.CurrentVectorDims = v },
	ResourceTSMetrics:          func(q *Quotas, v int64) { q.CurrentTSMetrics = v },
	ResourceDedicatedWALGroups: func(q *Quotas, v int64) { q.CurrentDedicatedWALGroups = v },
	ResourceSQLiteDatabases:    func(q *Quotas, v int64) { q.CurrentSQLiteDatabases = v },
}

// Limit returns the limit for the given resource: the value q holds, or the
// default the dimension was registered with where q holds none. 0 is none and
// -1 is unlimited. Returns an error if the resource type is not recognized.
func (q *Quotas) Limit(r Resource) (int64, error) {
	fn, ok := resourceLimits[r]
	if !ok {
		return 0, &InvalidResourceError{Resource: r}
	}
	if v := *fn(q); v != nil {
		return *v, nil
	}
	return builtinLimits[r.String()], nil
}

// CurrentUsage returns the tracked current usage for the given resource.
// Returns an error if the resource type is not recognized.
func (q *Quotas) CurrentUsage(r Resource) (int64, error) {
	fn, ok := resourceCurrentUsage[r]
	if !ok {
		return 0, &InvalidResourceError{Resource: r}
	}
	return fn(q), nil
}

// SetCurrentUsage updates the tracked current usage for the given resource
// to the supplied value. Returns an error if the resource type is not
// recognized. Negative values are clamped to zero.
func (q *Quotas) SetCurrentUsage(r Resource, v int64) error {
	fn, ok := resourceSetCurrent[r]
	if !ok {
		return &InvalidResourceError{Resource: r}
	}
	if v < 0 {
		v = 0
	}
	fn(q, v)
	return nil
}
