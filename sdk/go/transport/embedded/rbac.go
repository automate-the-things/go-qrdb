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

package embedded

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// MissingRBACAuthorizerError is returned by the embedded RBACClient when
// it is invoked without an injected authorizer. Wire one up via
// WithRBACAuthorizer to enable authorization checks.
type MissingRBACAuthorizerError struct{}

// Error returns a human-readable description.
func (e *MissingRBACAuthorizerError) Error() string {
	return "embedded: RBAC authorizer is not configured"
}

// MissingRoleServiceForRBACError is returned by RBACClient.ListPermissions
// when the role service is not configured but the call requires resolving
// the identity's role permissions.
type MissingRoleServiceForRBACError struct{}

// Error returns a human-readable description.
func (e *MissingRoleServiceForRBACError) Error() string {
	return "embedded: role service is not configured for RBAC permission resolution"
}

// rbacClient is the embedded implementation of transport.RBACClient. It
// wraps the qrdb auth.Authorizer (typically *rbac.RBACAuthorizer) and
// honours the Phase 0 system-tenant rule transitively — the wrapper
// performs no rule logic itself, all gating lives in the underlying
// authorizer.
type rbacClient struct {
	transport *Transport
}

// Compile-time interface assertion.
var _ transport.RBACClient = (*rbacClient)(nil)

// identityToDomain converts the SDK identity projection to the domain
// auth.Identity. The Roles slice is copied so the caller's slice is
// independent of the authorizer's internal state.
//
// TenantOwner is deliberately not carried back: the identity here is
// whatever the caller handed in, and auth.Identity.TenantOwner is decided
// only by role.IsTenantOwner when an identity is established, never taken
// from a caller.
func identityToDomain(id *transport.Identity) *auth.Identity {
	if id == nil {
		return nil
	}
	roles := make([]string, len(id.Roles))
	copy(roles, id.Roles)
	var meta map[string]string
	if len(id.Metadata) > 0 {
		meta = make(map[string]string, len(id.Metadata))
		for k, v := range id.Metadata {
			meta[k] = v
		}
	}
	return &auth.Identity{
		Subject:  id.Subject,
		TenantID: id.TenantID,
		Roles:    roles,
		Metadata: meta,
	}
}

// validateIdentity runs the structural checks every RBAC operation
// requires. A nil identity, empty Subject, or empty TenantID is rejected
// with InvalidIdentityError.
func validateIdentity(id *transport.Identity) error {
	if id == nil {
		return &transport.InvalidIdentityError{Reason: "identity is nil"}
	}
	if id.Subject == "" {
		return &transport.InvalidIdentityError{Reason: "subject is empty"}
	}
	if id.TenantID == "" {
		return &transport.InvalidIdentityError{Reason: "tenantID is empty"}
	}
	return nil
}

// Authorize delegates to the wrapped auth.Authorizer. It is a policy-
// evaluation PRIMITIVE -- "would THIS identity be allowed to do THAT" --
// not an operation on an ambient caller's own identity: the identity it
// decides about is the explicit identity argument, never one read from
// ctx, so there is no caller to additionally authenticate here. Holding a
// reference to the embedded *Transport at all is already the trust
// boundary, exactly as constructing an auth.Authorizer directly and
// calling Authorize on it would be; validateIdentity below is the
// structural check on the identity ARGUMENT's shape, not an authentication
// of the caller.
func (c *rbacClient) Authorize(ctx context.Context, identity *transport.Identity, resource, action string) error {
	ctx, err := c.transport.admit(ctx, "RBACClient.Authorize")
	if err != nil {
		return err
	}
	if err := validateIdentity(identity); err != nil {
		return err
	}
	if c.transport.rbacAuthz == nil {
		return &MissingRBACAuthorizerError{}
	}
	return c.transport.rbacAuthz.Authorize(ctx, identityToDomain(identity), resource, action)
}

// ListPermissions resolves the identity's effective permissions through
// the role service and projects each one with its scope metadata.
//
// The wrapper does NOT apply the system-tenant rule for filtering — the
// returned set is the union of every role-granted permission, with
// Scope tags that callers can use to filter a UI ("show only what you
// can do here"). The Authorize gate is the canonical admission point;
// this method exists for descriptive UI rendering.
//
// A whole-segment wildcard grant (objstore:*, *:read, *:*) is expanded to
// the registered permissions it matches, each carrying its own declared
// scope, and the result is deduplicated and sorted by name. A wildcard is
// how the authorizer matches a name; it is not a permission and has no scope
// of its own, so it cannot be projected as one. This method used to report
// a wildcard as ScopeSelf — the fail-open default go-qrdb#504 removed — which
// was false for every member of the tenant-only broker data-plane families
// the built-in Admin role grants this way.
func (c *rbacClient) ListPermissions(ctx context.Context, identity *transport.Identity) ([]transport.PermissionInfo, error) {
	ctx, err := c.transport.admit(ctx, "RBACClient.ListPermissions")
	if err != nil {
		return nil, err
	}
	if err := c.transport.authorize(ctx, "RBACClient.ListPermissions"); err != nil {
		return nil, err
	}
	if err := validateIdentity(identity); err != nil {
		return nil, err
	}
	if c.transport.roleSvc == nil {
		return nil, &MissingRoleServiceForRBACError{}
	}
	names, err := role.EffectivePermissions(ctx, c.transport.roleSvc, identity.Roles)
	if err != nil {
		return nil, err
	}
	out := make([]transport.PermissionInfo, len(names))
	for i, p := range names {
		info, err := transport.PermissionInfoFromDomain(p)
		if err != nil {
			return nil, err
		}
		out[i] = info
	}
	return out, nil
}

// ListOwnPermissions returns the authenticated caller's own effective
// permissions through role.ListOwnPermissions, the one implementation every
// transport's handler shares: the identity is the one on ctx, never an
// argument, and its roles resolve in its own tenant. It is IdentityGated --
// an authenticated caller, no permission -- the floor requireIdentity
// enforces here and permission.IdentityGated on every network transport.
func (c *rbacClient) ListOwnPermissions(ctx context.Context) ([]transport.PermissionInfo, error) {
	ctx, err := c.transport.admit(ctx, "RBACClient.ListOwnPermissions")
	if err != nil {
		return nil, err
	}
	if err := c.transport.requireIdentity(ctx); err != nil {
		return nil, err
	}
	if c.transport.roleSvc == nil {
		return nil, &MissingRoleServiceForRBACError{}
	}
	perms, err := role.ListOwnPermissions(ctx, c.transport.roleSvc, c.transport.authMW.StrictSeparation())
	if err != nil {
		return nil, err
	}
	return ownPermissionsToTransport(perms), nil
}

// ownPermissionsToTransport projects role.PermissionInfo onto the SDK type;
// the two share their field set and scope vocabulary.
func ownPermissionsToTransport(perms []role.PermissionInfo) []transport.PermissionInfo {
	out := make([]transport.PermissionInfo, len(perms))
	for i, p := range perms {
		out[i] = transport.PermissionInfo{
			Name:     p.Name,
			Resource: p.Resource,
			Action:   p.Action,
			Scope:    transport.PermissionScope(p.Scope),
		}
	}
	return out
}

// RBACClient returns the embedded RBAC client projection. Implements
// transport.RBACProvider.
func (t *Transport) RBACClient() transport.RBACClient {
	return &rbacClient{transport: t}
}

// WithRBACAuthorizer injects an auth.Authorizer into the embedded
// transport. The authorizer is consumed by RBACClient.Authorize.
func WithRBACAuthorizer(authz auth.Authorizer) Option {
	return func(t *Transport) {
		t.rbacAuthz = authz
	}
}

// WithAuthMiddleware installs the AuthMiddleware this transport's gated
// writes authorize through -- the SAME instance the node's network
// transports enforce with, so a role-assignment write (CreateUser's RoleIDs,
// UpdateUser's RoleIDs, RoleBindings and Attributes) needs roles:assign here
// exactly as it does over REST, gRPC, QUIC or MCP. A nil mw (the default)
// authorizes nothing, matching a network transport with no AuthMiddleware;
// role references are validated either way.
func WithAuthMiddleware(mw *authmw.AuthMiddleware) Option {
	return func(t *Transport) {
		t.authMW = mw
	}
}
