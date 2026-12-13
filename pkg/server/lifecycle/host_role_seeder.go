package lifecycle

import (
	"context"
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// HostRoleSeederPrincipal is the fixed principal every reconcile made
// through a BuiltInRoleSeeder is audited under.
const HostRoleSeederPrincipal = "host:builtin-role-seeder"

// HostRoleSeederError is the typed refusal of a BuiltInRoleSeeder call:
// the seeder was obtained before the node finished composition (module
// registration and the tenant service included), the tenant id is empty
// or invalid, or the tenant does not exist (never provisioned, or
// deleted).
type HostRoleSeederError struct {
	TenantID string
	Reason   string
}

func (e *HostRoleSeederError) Error() string {
	return "host built-in role seeder: tenant " + e.TenantID + ": " + e.Reason
}

// tenantLookup is the tenant-existence check a BuiltInRoleSeeder makes
// before it writes; *tenant.TenantService satisfies it. GetTenant returns
// an error matching tenant.ErrTenantNotFound for a tenant with no stored
// record.
type tenantLookup interface {
	GetTenant(ctx context.Context, tenantID string) (*tenant.TenantInfo, error)
}

// BuiltInRoleSeeder creates or reconciles a tenant's built-in role set
// (role.BuiltInRoles) on behalf of the in-process host that composed this
// node (owner ruling 1957). The capability is handed out only at
// composition time, through Node.BuiltInRoleSeeder: it is reachable from
// no network transport, and the caller chooses only WHICH tenant to
// converge, never what to converge it to, so it asks no permission of the
// caller. Remote ReconcileBuiltInRoles keeps its roles:create and
// SO-exclusive checks unchanged.
//
// It writes through the same namespaced, identity-indexed store the
// first-boot seeder (roleSeederAdapter) uses, so atomicity matches
// tenant provisioning. Each call that changes a role is audited under
// HostRoleSeederPrincipal.
type BuiltInRoleSeeder struct {
	shared  kvstore.KVStore
	audit   audit.AuditLogger
	tenants tenantLookup
}

// ReconcileBuiltInRoles seeds every built-in role absent from tenantID and
// re-permissions every stored built-in that drifted from the build's
// definition; custom roles are never read or written. A second call writes
// nothing. An empty tenantID is refused (the system tenant is named
// explicitly), as is an invalid one, a tenant that does not exist (never
// provisioned, or deleted: nothing is written under its namespace), and a
// call on a seeder from a node not yet composed. The reserved system
// tenant id is refused as invalid; the system tenant's built-ins are
// seeded at first boot, not through this seeder.
func (s *BuiltInRoleSeeder) ReconcileBuiltInRoles(ctx context.Context, tenantID string) (*role.ReconcileReport, error) {
	if s == nil || s.shared == nil {
		return nil, &HostRoleSeederError{TenantID: tenantID, Reason: "node not composed: call after the node is built and its modules registered"}
	}
	if tenantID == "" {
		return nil, &HostRoleSeederError{TenantID: tenantID, Reason: "no tenant named"}
	}
	if err := tenant.ValidateTenantID(tenantID); err != nil {
		return nil, &HostRoleSeederError{TenantID: tenantID, Reason: "invalid tenant id: " + err.Error()}
	}
	// ValidateTenantID refuses the reserved system id, so every tenant that
	// reaches here has (or lacks) a stored record. Fail closed: without a
	// tenant service to ask, no tenant is known to exist.
	if s.tenants == nil {
		return nil, &HostRoleSeederError{TenantID: tenantID, Reason: "node not composed: tenant service not bound"}
	}
	if _, err := s.tenants.GetTenant(ctx, tenantID); err != nil {
		if errors.Is(err, tenant.ErrTenantNotFound) {
			return nil, &HostRoleSeederError{TenantID: tenantID, Reason: "tenant does not exist"}
		}
		return nil, err
	}
	ns, err := kvstore.NewNamespacedKVStore(s.shared, tenant.IdentityNamespace(tenantID))
	if err != nil {
		return nil, err
	}
	idx, err := tenant.NewIdentityIndex(ns)
	if err != nil {
		return nil, err
	}
	opts := []role.Option{role.WithIdentityIndex(idx), role.WithAtomicIdentity()}
	if s.audit != nil {
		opts = append(opts, role.WithAuditLogger(s.audit))
	}
	store, err := role.NewStore(ns, opts...)
	if err != nil {
		return nil, err
	}
	// The audit actor is the fixed host principal, set here inside go-qrdb:
	// the host supplies no identity, and holds no permission through it.
	hostCtx := auth.WithIdentity(tenant.WithTenantID(ctx, tenantID), &auth.Identity{Subject: HostRoleSeederPrincipal, TenantID: tenantID})
	return store.ReconcileBuiltInRoles(hostCtx, tenantID)
}

// BuiltInRoleSeeder returns the seeder an in-process host uses to create or
// reconcile a tenant's built-in roles without holding role permissions
// (owner ruling 1957). It is never nil: on a node not yet composed, the
// seeder refuses every call with *HostRoleSeederError.
func (n *Node) BuiltInRoleSeeder() *BuiltInRoleSeeder {
	if n == nil || n.hostRoleSeeder == nil {
		return &BuiltInRoleSeeder{}
	}
	return n.hostRoleSeeder
}
