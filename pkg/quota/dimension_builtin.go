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

package quota

// Names of go-qrdb's dimensions that no Resource and no Feature constant
// spells.
const (
	dimensionSystemBarrierBytes = "system_barrier_bytes"
	dimensionIsolationModes     = "isolation_modes"
	dimensionBarrierModes       = "barrier_modes"
	dimensionVolumePools        = "volume_pools"
	dimensionSQLiteVFS          = "sqlite_vfs"
	dimensionReplicatedAudit    = "replicated_audit"
)

// unitBytes is the unit of the dimensions that hold a size.
const unitBytes = "bytes"

// builtinDimensions returns go-qrdb's own dimensions: a quota for each
// Resource, under the name the quota errors print, the bytes a tenant may keep
// behind the system barrier, and an entitlement for each field of
// Entitlements. The defaults are those of tenant.default_quotas and
// tenant.default_entitlements, where a quota without a limit is -1.
func builtinDimensions() []Dimension {
	quota := func(r Resource, unit string, limit int64) Dimension {
		return Dimension{Name: r.String(), Unit: unit, Kind: DimensionQuota, Default: limit}
	}
	perItem := func(r Resource, unit string, limit int64) Dimension {
		d := quota(r, unit, limit)
		d.PerItem = true
		return d
	}
	return []Dimension{
		quota(ResourceDatabases, "databases", 5),
		quota(ResourceRaftGroups, "Raft groups", unlimited),
		perItem(ResourceReplicasPerGroup, "replicas", 3),
		quota(ResourceTotalReplicas, "replicas", 3),
		quota(ResourceCollections, "collections", unlimited),
		quota(ResourceKeys, "keys", unlimited),
		quota(ResourceStorageBytes, unitBytes, 1<<30),
		perItem(ResourceDatabaseSizeBytes, unitBytes, unlimited),
		quota(ResourceUsers, "users", unlimited),
		quota(ResourceRoles, "roles", unlimited),
		quota(ResourceCertificates, "certificates", unlimited),
		quota(ResourceBackups, "backups", unlimited),
		perItem(ResourceVectorDims, "vector dimensions", unlimited),
		quota(ResourceTSMetrics, "metrics", unlimited),
		quota(ResourceDedicatedWALGroups, "Raft groups", unlimited),
		quota(ResourceSQLiteDatabases, "SQLite databases", unlimited),
		{Name: dimensionSystemBarrierBytes, Unit: unitBytes, Kind: DimensionQuota},

		{
			Name: dimensionIsolationModes, Unit: "isolation modes", Kind: DimensionSet,
			DefaultEntitlement: EntitlementValue{Names: DefaultEntitlements().AllowedIsolationModes},
		},
		{Name: dimensionBarrierModes, Unit: "sealing strategies", Kind: DimensionSet},
		{Name: dimensionVolumePools, Unit: "volume pools", Kind: DimensionSet},
		{Name: FeatureDedicatedRaft, Kind: DimensionSwitch},
		{Name: FeatureVolumeStorage, Kind: DimensionSwitch},
		{Name: FeatureSystemManagedBarrier, Kind: DimensionSwitch},
		{Name: FeatureDedicatedWAL, Kind: DimensionSwitch},
		{Name: dimensionSQLiteVFS, Kind: DimensionSwitch},
		{Name: dimensionReplicatedAudit, Kind: DimensionSwitch},
	}
}
