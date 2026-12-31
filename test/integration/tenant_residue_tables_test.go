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

//go:build integration

package integration_test

// The tables of the residue test (tenant_residue_test.go).

// residueEntry lists the records of one key in a system store.
type residueEntry struct {
	store residueStore
	// key is the whole key or, with a final *, how the key begins. A token
	// stands for each tenant id and name: {prefix}, {barrier}, {volume} and
	// {raft} for a tenant of that isolation type, {isolated} for one of the
	// last three, {pending} for one whose barrier is not set up yet,
	// {deleted} for one that was deleted, {tenant} for any; and {db} for the name of a database.
	key string
	// why is the reason the record stays or, in residueStillToMove, the slice
	// of docs/plans/2727.md or the row that moves it.
	why string
}

// residueAllowed is the closed list of docs/multi-tenancy/architecture.md,
// "What stays in the system tenant, and why", with its reasons. A record on it
// may hold a tenant's id and no name the tenant chose.
var residueAllowed = []residueEntry{
	{systemShard, "__sys:tenants/{tenant}", "every node places, routes, admits or refuses a tenant before it is unsealed"},
	{systemShard, "__sys:tenants-deleted/{tenant}", "the lasting proof that an id is retired outlives the tenant's own store"},
	{systemShard, "__sys:placement/{tenant}/*", "every node starts, stops and purges shards while the tenant is sealed; a database is named by an opaque id"},
	{systemShard, "__sys:volumepool/assign/{tenant}", "the slot is agreed cluster-wide before the tenant has a store"},
	{systemShard, "__sys:cluster/seal/records/tenant/{tenant}", "every serving node learns that the tenant is sealed, also one that cannot reach the tenant's group"},
	{systemShard, "__sys:cert_ca_pub/{tenant}/certificate", "a node verifies a client's chain before it reads anything else about the client"},
	{systemShard, "__sys:cluster/isolation_policy", "cluster-wide, and read on every authorization decision"},
}

// residueOnNode lists what a node keeps in its own store about a tenant it
// serves. It is not in the system tenant, so it is not on the closed list.
var residueOnNode = []residueEntry{
	{sealStore, "__registry:tenant_posture/{tenant}", "at boot the node reads whether to unseal the tenant's barrier"},
}

// The owners of the entries of residueStillToMove.
const (
	moveIdentityIndex = "slice 4 (identity-index-deleted)"
	movePendingAdmin  = "slice 7 (pending-first-admin)"
	moveSOPIN         = "slice 8 (so-pin-in-bootstrap-record)"
	moveRoster        = "slice 9 (roster-in-bootstrap-record)"
	moveEncmig        = "slice 10 (encmig-in-home-store)"
	moveClosed        = "slice 12 (residue-closed)"
	moveSharedStore   = "row #1729 (tenant-isolated-by-default)"
	moveCatalog       = "row #2725 (tenant-home-catalog)"
	moveReplicaKeys   = "row #2726 (per-replica-tenant-keys)"
	moveAuditTrail    = "row #2729 (tenant-audit-home)"
)

// residueStillToMove lists the records that are in a system store and leave it.
// The change that moves a record takes its entry out.
var residueStillToMove = []residueEntry{
	{systemShard, "system/__sys:identity_idx/tenant/*", moveIdentityIndex},
	{systemShard, "system/__sys:identity_idx/by-tenant/{prefix}/*", moveIdentityIndex},
	{systemShard, "system/__sys:identity_idx/fence/{deleted}", moveIdentityIndex},

	{systemShard, "{pending}/__sys:pending-admin", movePendingAdmin},
	{systemShard, "{pending}/__sys:pending-so", movePendingAdmin},

	{systemShard, "__sys:so-pin-commit/{tenant}", moveSOPIN},
	{systemShard, "__sys:so-pin-known-good/{tenant}", moveSOPIN},

	{systemShard, "ceremony/tenants/{prefix}/officers/*", moveRoster},

	{systemShard, "__sys:encmig/{isolated}/{db}", moveEncmig},
	{systemShard, "__sys:encmig/{isolated}/{db}/nodes/*", moveEncmig},
	{systemShard, "__sys:encmig-gen/{isolated}/{db}", moveEncmig},

	{systemShard, "__sys:cluster/barrier/init/tenant/{isolated}", moveClosed},
	{systemShard, "__sys:cluster/barrier/init/tenant/{deleted}", moveClosed},
	{systemShard, "__sys:cluster/barrier/anchor/tenant/{tenant}", moveClosed},
	{systemShard, "{isolated}/__sys:trust-anchor-set", moveClosed},
	{systemShard, "{pending}/__sys:trust-anchor-set", moveClosed},

	// The migration of a tenant's own barrier names no database.
	{systemShard, "__sys:encmig/{isolated}/", moveReplicaKeys},
	{systemShard, "__sys:encmig/{isolated}//nodes/*", moveReplicaKeys},
	{systemShard, "__sys:encmig-gen/{isolated}/", moveReplicaKeys},

	{systemShard, "__sys:placement/{raft}/{db}", moveCatalog},
	{systemShard, "__sys:dbrootclaim/{tenant}/*", moveCatalog},
	{systemShard, "__sys:dbrootclaim-indexed/{tenant}", moveCatalog},
	{systemShard, "__sys:dropfence/{raft}/{db}/", moveCatalog},
	{dataDir, "databases/tenants.d/*", moveCatalog},

	// A tenant with no store of its own.
	{systemShard, "{prefix}/__sys:auth/*", moveSharedStore},
	{systemShard, "{prefix}/__sys:role_idx/*", moveSharedStore},
	{systemShard, "{prefix}/__sys:roles/*", moveSharedStore},
	{systemShard, "{prefix}/__sys:user_idx/*", moveSharedStore},
	{systemShard, "{prefix}/__sys:users/*", moveSharedStore},
	{systemShard, "{prefix}/__sys:trust-anchor-set", moveSharedStore},
	{systemShard, "{prefix}/invites/*", moveSharedStore},
	{systemShard, "{prefix}/invite_subjects/*", moveSharedStore},
	{systemShard, "__sys:cert_ca/{prefix}/*", moveSharedStore},
	{systemShard, "__sys:certs/{prefix}/*", moveSharedStore},
	{systemShard, "__sys:certs/{deleted}/*", moveSharedStore},
	{systemShard, "__sys:cert_delegation_policy/{prefix}/*", moveSharedStore},
	{systemShard, "__sys:dbcatalog/{prefix}/{db}", moveSharedStore},
	{systemShard, "__sys:dbgeneration/{prefix}/{db}", moveSharedStore},
	{systemShard, "__sys:dbrecord/{prefix}/{db}", moveSharedStore},
	{systemShard, "__sys:dbrevision/{prefix}/{db}", moveSharedStore},
	{systemShard, "__sys:encmig/{prefix}/{db}", moveSharedStore},
	{systemShard, "__sys:encmig/{prefix}/{db}/nodes/*", moveSharedStore},
	{systemShard, "__sys:encmig-gen/{prefix}/{db}", moveSharedStore},

	// Databases on the shared data shards.
	{systemShard, "{prefix}/{db}/*", moveSharedStore},
	{systemShard, "{barrier}/{db}/*", moveSharedStore},
	{systemShard, "__sys:collection-work/{prefix}/{db}/*", moveSharedStore},
	{systemShard, "__sys:collection-work/{barrier}/{db}/*", moveSharedStore},
	{systemShard, "__sys:lease-owner/{prefix}/{db}/*", moveSharedStore},
	{systemShard, "__sys:lease-owner/{barrier}/{db}/*", moveSharedStore},
	{systemShard, "__sys:dropfence/{prefix}/{db}/", moveSharedStore},
	{systemShard, "__sys:dropfence/{barrier}/{db}/", moveSharedStore},
	{vectorShard, "{prefix}/{db}/*", moveSharedStore},
	{vectorShard, "{barrier}/{db}/*", moveSharedStore},
	{timeSeriesShard, "{prefix}/{db}/*", moveSharedStore},
	{timeSeriesShard, "{barrier}/{db}/*", moveSharedStore},

	{dataDir, "audit-events.ndjson", moveAuditTrail},
}

// residueFloors is the least number of keys the scan reads in a store of each
// node, well under what the tenants of the scan leave there. The names in the
// vector shard have none: only the node that wrote them lists them.
var residueFloors = map[residueStore]int{
	systemShard:     300,
	sealStore:       5,
	timeSeriesShard: 2,
	dataDir:         20,
}

// residueDataDir is every name at the top of a node's data directory. The scan
// reads the files. It reads the seal store and the shards through the node, and
// under databases, whose stores belong to their tenants, the names alone.
var residueDataDir = []string{
	".qrdb-run-mode",
	".qrdb-run-mode.lock",
	"audit-events.ndjson",
	"audit-events.ndjson.lock",
	"databases",
	"feature-activations.json",
	"nodehost",
	"seal",
	"vector",
	"wal",
}
