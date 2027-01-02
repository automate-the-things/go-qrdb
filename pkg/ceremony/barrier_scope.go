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

package ceremony

import (
	"log/slog"
)

// scopeKind distinguishes system-level, tenant-level, and recovery-level
// barrier scopes.
type scopeKind int

const (
	scopeSystem         scopeKind = iota
	scopeTenant                   // per-tenant barrier
	scopeRecovery                 // recovery key distribution
	scopeDatabase                 // per-database barrier
	scopeTenantRecovery           // a tenant barrier's recovery key distribution
)

// BarrierScope identifies which barrier a ceremony or officer registry entry
// belongs to. System barriers use ScopeSystem; tenant barriers use
// ScopeTenant("<tenantID>"); the system barrier's recovery operations use
// ScopeRecovery, and a tenant barrier's a scope of their own.
type BarrierScope struct {
	kind     scopeKind
	tenantID string // non-empty when kind is scopeTenant, scopeTenantRecovery or scopeDatabase
	database string // non-empty only when kind == scopeDatabase
}

// ScopeSystem is the barrier scope for the system (global) barrier.
var ScopeSystem = BarrierScope{kind: scopeSystem}

// ScopeRecovery is the barrier scope for recovery key distribution.
// Recovery officers may be a different set from the unseal officers.
var ScopeRecovery = BarrierScope{kind: scopeRecovery}

// ScopeTenant returns a barrier scope for the named tenant.
func ScopeTenant(tenantID string) BarrierScope {
	return BarrierScope{kind: scopeTenant, tenantID: tenantID}
}

// tenantRecoveryScope returns the barrier scope of the named tenant
// barrier's recovery holders: the holders of the recovery shares of that
// barrier's root key, kept apart from its unseal holders.
func tenantRecoveryScope(tenantID string) BarrierScope {
	return BarrierScope{kind: scopeTenantRecovery, tenantID: tenantID}
}

// ScopeDatabase returns the barrier scope for database in tenantID.
func ScopeDatabase(tenantID, database string) BarrierScope {
	return BarrierScope{kind: scopeDatabase, tenantID: tenantID, database: database}
}

// StoragePrefix returns the prefix used for this scope's officer registry
// entries in the storage backend.
//   - System:   "ceremony/officers/"
//   - Tenant:   "ceremony/tenants/<id>/officers/"
//   - Database: "ceremony/tenants/<id>/databases/<name>/officers/"
//   - Recovery: "ceremony/recovery/officers/"
func (b BarrierScope) StoragePrefix() string {
	switch b.kind {
	case scopeTenant:
		return "ceremony/tenants/" + b.tenantID + "/officers/"
	case scopeDatabase:
		return "ceremony/tenants/" + b.tenantID + "/databases/" + b.database + "/officers/"
	case scopeTenantRecovery:
		return "ceremony/tenants/" + b.tenantID + "/recovery/officers/"
	case scopeRecovery:
		return "ceremony/recovery/officers/"
	default:
		return "ceremony/officers/"
	}
}

// String returns a human-readable description of the scope for diagnostics.
func (b BarrierScope) String() string {
	switch b.kind {
	case scopeTenant:
		return "tenant:" + b.tenantID
	case scopeDatabase:
		return "database:" + b.tenantID + "/" + b.database
	case scopeTenantRecovery:
		return "tenant-recovery:" + b.tenantID
	case scopeRecovery:
		return "recovery"
	default:
		return "system"
	}
}

// LogValue returns a slog.Value for structured logging.
func (b BarrierScope) LogValue() slog.Value {
	switch b.kind {
	case scopeTenant:
		return slog.GroupValue(
			slog.String("kind", "tenant"),
			slog.String("tenant_id", b.tenantID),
		)
	case scopeDatabase:
		return slog.GroupValue(
			slog.String("kind", "database"),
			slog.String("tenant_id", b.tenantID),
			slog.String("database", b.database),
		)
	case scopeTenantRecovery:
		return slog.GroupValue(
			slog.String("kind", "tenant-recovery"),
			slog.String("tenant_id", b.tenantID),
		)
	case scopeRecovery:
		return slog.StringValue("recovery")
	default:
		return slog.StringValue("system")
	}
}
