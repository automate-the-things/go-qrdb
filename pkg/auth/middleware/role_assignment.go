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

package middleware

import (
	"context"
	"errors"
	"slices"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/group"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// AuthorizeRoleAssignmentWrite authorizes and validates an UpdateUser write
// that touches RoleIDs, RoleBindings, or Attributes.
//
// Those three fields are how a caller grants or adjusts a principal's
// authority through the generic UpdateUser call rather than through a
// dedicated AssignRole/UnassignRole RPC, so they are gated behind the SAME
// permission.RolesAssign the RBAC model already defines for granting roles
// (owner ruling, go-qrdb#192/#197) — a caller who cannot grant a role
// directly must not reach the same effect by editing a user's RoleIDs,
// RoleBindings, or Attributes. All three fields share one gate rather than
// three, on the owner's explicit instruction.
//
// The target tenant is resolved by READING THE EXISTING RECORD (userSvc.
// GetUser(ctx, userID).TenantID), never trusted from the caller's ambient
// context tenant. UpdateUser itself resolves its target purely by id
// (tenant.OwningTenant against the identity index), so a caller's ambient
// tenant frequently disagrees with the tenant the write will actually land
// in -- most obviously a system-tenant administrator updating a tenant-A
// user, whose ambient tenant is "system" while the record, and every
// RoleIDs entry on it, lives in tenant A. Authorizing against the ambient
// tenant checked the wrong tenant's scope rule and could refuse or admit on
// the wrong basis entirely.
//
// Every entry in roleIDs, and every RoleBinding, is validated against the
// resolved target tenant. A RoleBinding may name only the user's own tenant
// (owner ruling, superseding the cross-tenant part of go-qrdb#192): nobody
// administers another tenant's users or roles, even through an explicit
// binding, so a binding naming any other tenant is refused with
// *user.RoleBindingTenantError -- after the roles:assign check, so a caller
// refused that learns nothing about the binding. The store applies the same
// rule (user.NormalizeRoleBindings); refusing here as well gives every
// transport the typed refusal before any role is resolved.
//
// Authorization and validation are separate steps with separate conditions.
// Authorization is m's: m == nil means the composition enforces no RBAC (auth
// disabled, matching every other AuthMiddleware-gated write) and the
// roles:assign checks are skipped. Validation is not an authorization
// decision and is never skipped: every role reference is checked for
// existence and tenant whenever one is named, with or without m, and
// roleSvc == nil with a reference present is a *role.ServiceRequiredError
// rather than an unvalidated write. An Attributes-only write names no role
// reference and needs no role service.
//
// RoleIDs and RoleBindings each replace the record's set when non-nil, so a
// write that leaves the target tenant's SO role off a holder's new set
// revokes it as surely as one naming it grants it: either is refused unless
// the caller is that tenant's SO (authorizeSORoleChange).
func (m *AuthMiddleware) AuthorizeRoleAssignmentWrite(
	ctx context.Context,
	userSvc user.UserServicer,
	roleSvc role.RoleServicer,
	userID uint64,
	roleIDs []string,
	bindings []user.RoleBinding,
) error {
	if m == nil && len(roleIDs) == 0 && len(bindings) == 0 {
		// An Attributes-only write with no RBAC: nothing to authorize and no
		// role reference to validate.
		return nil
	}
	existing, err := assignee(ctx, userSvc, userID)
	if err != nil {
		return err
	}
	target := tenantid.Normalize(existing.TenantID)

	if err := m.authorizeRolesAssign(ctx, target); err != nil {
		return err
	}
	if _, err := user.NormalizeRoleBindings(existing.ID, target, bindings); err != nil {
		return err
	}
	afterIDs, afterBindings := existing.RoleIDs, existing.RoleBindings
	if roleIDs != nil {
		afterIDs = roleIDs
	}
	if bindings != nil {
		afterBindings = bindings
	}
	if err := m.authorizeSORoleChange(ctx, target, heldRoleIDs(target, existing.RoleIDs, existing.RoleBindings), heldRoleIDs(target, afterIDs, afterBindings)); err != nil {
		return err
	}
	validate := assignValidator(role.ValidateAssignable)
	if assignsToSelf(ctx, existing) {
		validate = role.ValidateSelfAssignable
	}
	return validateRoleAssignment(ctx, roleSvc, m.Authorizer(), validate, target, roleIDs, bindings)
}

// AuthorizeRoleAssignment authorizes and validates AssignRole, adding roleID
// to userID's roles: AuthorizeRoleAssignmentWrite's gate under AssignRole's
// append semantics. The role joins the record's set rather than replacing it,
// so assigning another role to an SO holder revokes nothing; assigning the
// tenant's SO role to an account without it is a grant only the tenant's SO
// may make (authorizeSORoleChange).
func (m *AuthMiddleware) AuthorizeRoleAssignment(
	ctx context.Context,
	userSvc user.UserServicer,
	roleSvc role.RoleServicer,
	userID uint64,
	roleID string,
) error {
	existing, err := assignee(ctx, userSvc, userID)
	if err != nil {
		return err
	}
	target := tenantid.Normalize(existing.TenantID)
	if err := m.authorizeRolesAssign(ctx, target); err != nil {
		return err
	}
	before := heldRoleIDs(target, existing.RoleIDs, existing.RoleBindings)
	if err := m.authorizeSORoleChange(ctx, target, before, append(slices.Clip(before), roleID)); err != nil {
		return err
	}
	validate := assignValidator(role.ValidateAssignable)
	if assignsToSelf(ctx, existing) {
		validate = role.ValidateSelfAssignable
	}
	return validateRoleAssignment(ctx, roleSvc, m.Authorizer(), validate, target, []string{roleID}, nil)
}

// AuthorizeRoleUnassignment authorizes removing roleID from userID's roles:
// the caller needs roles:unassign in the tenant the user belongs to, read
// from the record, and removing that tenant's SO role from its holder is a
// revocation only the tenant's SO may make (authorizeSORoleChange). Removing
// a grant names no role to validate, so there is no validation step.
// AssignRole's twin is AuthorizeRoleAssignment. A nil m authorizes nothing,
// as every AuthMiddleware gate does when no RBAC is configured.
func (m *AuthMiddleware) AuthorizeRoleUnassignment(ctx context.Context, userSvc user.UserServicer, userID uint64, roleID string) error {
	if m == nil {
		return nil
	}
	existing, err := assignee(ctx, userSvc, userID)
	if err != nil {
		return err
	}
	target := tenantid.Normalize(existing.TenantID)
	if err := m.AuthorizeTenant(ctx, target, permission.RolesUnassign); err != nil {
		return err
	}
	if err := m.refuseTenantAgentBuiltInRemoval(ctx, target, roleID); err != nil {
		return err
	}
	// UnassignRole removes the role from RoleIDs alone; a binding naming it
	// still grants it afterwards.
	afterIDs := slices.DeleteFunc(slices.Clone(existing.RoleIDs), func(id string) bool { return id == roleID })
	return m.authorizeSORoleChange(ctx, target, heldRoleIDs(target, existing.RoleIDs, existing.RoleBindings), heldRoleIDs(target, afterIDs, existing.RoleBindings))
}

// ServiceRoleBinding returns the check a bind of a role to the service
// principal principalID runs on the record it changes: what
// AuthorizeRoleAssignment requires of an assignment to an account, in the
// principal's tenant. A service principal that binds a role to itself is
// judged by the self-assignment rule. A nil m authorizes nothing, and the role
// is still validated.
func (m *AuthMiddleware) ServiceRoleBinding(roleSvc role.RoleServicer, principalID string) func(ctx context.Context, tenantID, roleID string, before, after []string) error {
	return func(ctx context.Context, tenantID, roleID string, before, after []string) error {
		target := tenantid.Normalize(tenantID)
		if err := m.authorizeRolesAssign(ctx, target); err != nil {
			return err
		}
		if err := m.authorizeSORoleChange(ctx, target, before, after); err != nil {
			return err
		}
		validate := assignValidator(role.ValidateAssignable)
		if login, ok := auth.ServiceLoginOf(auth.IdentityFromContext(ctx)); ok && login.PrincipalID == principalID {
			validate = role.ValidateSelfAssignable
		}
		return validateRoleAssignment(ctx, roleSvc, m.Authorizer(), validate, target, []string{roleID}, nil)
	}
}

// ServiceRoleUnbinding returns the check an unbind of a role from a service
// principal runs on the record it changes: what AuthorizeRoleUnassignment
// requires of a removal from an account, in the principal's tenant.
func (m *AuthMiddleware) ServiceRoleUnbinding() func(ctx context.Context, tenantID, roleID string, before, after []string) error {
	return func(ctx context.Context, tenantID, roleID string, before, after []string) error {
		if m == nil {
			return nil
		}
		target := tenantid.Normalize(tenantID)
		if err := m.AuthorizeTenant(ctx, target, permission.RolesUnassign); err != nil {
			return err
		}
		if err := m.refuseTenantAgentBuiltInRemoval(ctx, target, roleID); err != nil {
			return err
		}
		return m.authorizeSORoleChange(ctx, target, before, after)
	}
}

// refuseTenantAgentBuiltInRemoval refuses, with
// *role.TenantAgentBuiltInRoleError, the removal of a built-in role of target
// (any role under its canonical id: Admin, SO, Operator, User, Auditor, Owner,
// tenant-agent) by a caller that holds tenant-agent and not Admin in target
// (ruling 1876, item 436), from any account, the tenant's first admin and the
// caller itself included. A caller holding Admin, and a context with no
// principal, are unchanged.
func (m *AuthMiddleware) refuseTenantAgentBuiltInRemoval(ctx context.Context, target, roleID string) error {
	identity := auth.IdentityFromContext(ctx)
	if identity == nil {
		return nil
	}
	builtIn := false
	for _, id := range role.SystemRoleIDs(target) {
		if id == roleID {
			builtIn = true
			break
		}
	}
	if !builtIn {
		return nil
	}
	agent, err := role.HoldsTenantAgentWithoutAdmin(ctx, m.roles, target, callerRoleIDs(identity, target))
	if err != nil {
		return err
	}
	if agent {
		return &role.TenantAgentBuiltInRoleError{RoleID: roleID, TenantID: target, Op: "unassigned"}
	}
	return nil
}

// AuthorizeGroupRoles is the escalation guard for a group's role set: before
// CreateGroup or UpdateGroup gives a group of tenantID the roles roleIDs, the
// caller must be allowed to assign every one of them, exactly as AssignRole
// requires (role.ValidateAssignable, and strict separation's SO rule: only an
// SO may put the SO role on a group). A group carries only roles of its own
// tenant; the group store refuses any other. groupID names the group being
// updated ("" on create, which has no members yet): when the caller is a
// member of it, the roles reach the caller, so they are judged with
// role.ValidateSelfAssignable, the rule direct self-assignment uses. The
// caller is a member when its identity lists the group, or when its current
// user record (userSvc, when non-nil) does: the identity is a snapshot taken
// at authentication and misses a join committed since. A user lookup error
// other than not-found fails the check closed.
func (m *AuthMiddleware) AuthorizeGroupRoles(ctx context.Context, userSvc user.UserServicer, roleSvc role.RoleServicer, tenantID, groupID string, roleIDs []string) error {
	if m == nil || len(roleIDs) == 0 {
		return nil
	}
	target := tenantid.Normalize(tenantID)
	if err := m.authorizeSORoleChange(ctx, target, nil, slices.Clone(roleIDs)); err != nil {
		return err
	}
	validate := assignValidator(role.ValidateAssignable)
	member, err := callerInGroup(ctx, userSvc, target, groupID)
	if err != nil {
		return err
	}
	if member {
		// The caller is a member of the group: a role it puts on the group
		// reaches its own identity, so it is judged as a self-assignment,
		// exactly as AuthorizeGroupMembership judges a self-join.
		validate = role.ValidateSelfAssignable
	}
	return validateRoleAssignment(ctx, roleSvc, m.Authorizer(), validate, target, roleIDs, nil)
}

// callerInGroup reports whether the caller is a member of group groupID of
// tenant target: its identity snapshot lists the group, or its current user
// record (looked up through userSvc when non-nil) does.
func callerInGroup(ctx context.Context, userSvc user.UserServicer, target, groupID string) (bool, error) {
	id := auth.IdentityFromContext(ctx)
	if id == nil || groupID == "" || tenantid.Normalize(id.TenantID) != target {
		return false, nil
	}
	if slices.Contains(id.Groups, groupID) {
		return true, nil
	}
	if userSvc == nil || id.UserID == 0 {
		return false, nil
	}
	u, err := userSvc.GetUser(ctx, id.UserID)
	var notFound *user.UserNotFoundError
	if errors.As(err, &notFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	// A pending join counts: it becomes a membership once promoted.
	return u != nil && tenantid.Normalize(u.TenantID) == target && (slices.Contains(u.GroupIDs, groupID) || slices.Contains(u.PendingGroupIDs, groupID)), nil
}

// AuthorizeGroupMembership is the escalation guard for AddGroupMember: the
// caller needs groups:add_member in the user's tenant, the user must be of
// the group's tenant, and the caller must be allowed to assign every role
// the group carries, exactly as AssignRole requires of each one.
func (m *AuthMiddleware) AuthorizeGroupMembership(
	ctx context.Context,
	userSvc user.UserServicer,
	roleSvc role.RoleServicer,
	userID uint64,
	g *group.Group,
) error {
	if m == nil {
		return nil
	}
	existing, err := assignee(ctx, userSvc, userID)
	if err != nil {
		return err
	}
	target := tenantid.Normalize(existing.TenantID)
	if err := m.AuthorizeTenant(ctx, target, permission.GroupsAddMember); err != nil {
		return err
	}
	if g.TenantID != target {
		return &group.GroupNotFoundError{ID: g.ID}
	}
	before := heldRoleIDs(target, existing.RoleIDs, existing.RoleBindings)
	if err := m.authorizeSORoleChange(ctx, target, before, append(slices.Clip(before), g.RoleIDs...)); err != nil {
		return err
	}
	validate := assignValidator(role.ValidateAssignable)
	if assignsToSelf(ctx, existing) {
		validate = role.ValidateSelfAssignable
	}
	return validateRoleAssignment(ctx, roleSvc, m.Authorizer(), validate, target, g.RoleIDs, nil)
}

// AuthorizeGroupMemberRemoval is the guard for RemoveGroupMember: the caller
// needs groups:remove_member in the user's tenant, and under strict
// separation only an SO may take the SO role away through a group.
func (m *AuthMiddleware) AuthorizeGroupMemberRemoval(ctx context.Context, userSvc user.UserServicer, userID uint64, g *group.Group) error {
	if m == nil {
		return nil
	}
	existing, err := assignee(ctx, userSvc, userID)
	if err != nil {
		return err
	}
	target := tenantid.Normalize(existing.TenantID)
	if err := m.AuthorizeTenant(ctx, target, permission.GroupsRemoveMember); err != nil {
		return err
	}
	held := heldRoleIDs(target, existing.RoleIDs, existing.RoleBindings)
	return m.authorizeSORoleChange(ctx, target, append(slices.Clip(held), g.RoleIDs...), held)
}

// AuthorizeGroupRoleRemoval gates removing roles from group g, either by an
// update that drops them or by deleting the group. Every member loses the
// removed roles, so it is a role unassignment for each member: under strict
// separation only the SO may remove the so role through a group.
func (m *AuthMiddleware) AuthorizeGroupRoleRemoval(ctx context.Context, g *group.Group, removed []string) error {
	if m == nil || g == nil || len(removed) == 0 {
		return nil
	}
	return m.authorizeSORoleChange(ctx, tenantid.Normalize(g.TenantID), slices.Clone(removed), nil)
}

// AuthorizeRoleAssignmentWriteOnCreate authorizes and validates a
// CreateUser request's RoleIDs, applying AuthorizeRoleAssignmentWrite's gate
// to the create path: roles:assign in the tenant the record will be created
// in, and every role reference validated against that tenant.
//
// The target tenant is the EFFECTIVE tenant the new record will be created
// in — tenant.EffectiveTenant over the caller's identity and the request's
// requested tenant — the SAME resolution routingUserService.CreateUser
// performs internally, so this authorizes against the tenant the write will
// actually use rather than a value computed independently that could
// disagree with it.
//
// A request naming no RoleIDs is a no-op: CreateUser carries no
// RoleBindings or Attributes field, so RoleIDs is its only role-assignment
// surface. Authorization and validation follow AuthorizeRoleAssignmentWrite:
// m == nil skips only the authorization. Creating an account that holds the
// tenant's SO role grants it, so only that tenant's SO may name it here
// (authorizeSORoleChange).
func (m *AuthMiddleware) AuthorizeRoleAssignmentWriteOnCreate(
	ctx context.Context,
	roleSvc role.RoleServicer,
	requestedTenantID string,
	roleIDs []string,
) error {
	if len(roleIDs) == 0 {
		return nil
	}
	target, err := tenant.EffectiveTenant(ctx, requestedTenantID, "create user")
	if err != nil {
		return err
	}
	if err := m.authorizeRolesAssign(ctx, target); err != nil {
		return err
	}
	if err := m.authorizeSORoleChange(ctx, target, nil, roleIDs); err != nil {
		return err
	}
	// The account is being created, so it is not the assigner.
	return validateRoleAssignment(ctx, roleSvc, m.Authorizer(), role.ValidateAssignable, target, roleIDs, nil)
}

// SORoleGuard returns the user.UpdateGuard that binds the SO-role rule to the
// write it authorizes. AuthorizeRoleAssignmentWrite, AuthorizeRoleAssignment
// and AuthorizeRoleUnassignment judge the SO transition against the record as
// they read it, which a concurrent write can replace before the update
// commits: an Admin's role replacement checked against a record without the
// SO role would otherwise remove a grant an SO committed in between. The
// guard repeats the judgement inside the user store against the record the
// conditional commit swaps against, so the rule holds for the version written.
// Every UpdateUser that follows one of those gates carries it.
//
// The guard refuses with *auth.SORoleRequiredError or *SORoleUnresolvedError, as
// the gates do. A nil m enforces no RBAC and returns nil.
func (m *AuthMiddleware) SORoleGuard(ctx context.Context) user.UpdateGuard {
	if m == nil {
		return nil
	}
	return func(prior, next *user.User) error {
		target := tenantid.Normalize(prior.TenantID)
		return m.authorizeSORoleChange(ctx, target,
			heldRoleIDs(target, prior.RoleIDs, prior.RoleBindings), heldRoleIDs(target, next.RoleIDs, next.RoleBindings))
	}
}

// authorizeRolesAssign requires roles:assign in target, the tenant the
// user is in or is being created in. A nil m authorizes nothing, as every
// AuthMiddleware gate does when no RBAC is configured.
func (m *AuthMiddleware) authorizeRolesAssign(ctx context.Context, target string) error {
	if m == nil {
		return nil
	}
	return m.AuthorizeTenant(ctx, target, permission.RolesAssign)
}

// authorizeSORoleChange keeps the target tenant's Security Officer role in
// that tenant's SO's hands under strict separation of duties
// (WithStrictSeparation, go-qrdb#1042); under the standard posture it admits
// every write, which roles:assign and roles:unassign then decide. A write
// whose before and after role sets differ on whether the account holds the
// SO role, a grant or a revocation, is admitted only for a caller who is
// itself target's SO. The tenant Admin holds roles:assign and
// roles:unassign and is refused here, as is any other tenant's SO, the
// system tenant's included. A write that leaves SO membership as it was is
// not this gate's to decide. The caller is judged by role.HoldsSystemRole
// over the roles it holds in target, its Roles and its bindings scoped to
// target (callerRoleIDs), as the account's own membership is counted.
//
// Under the same posture no account holds the SO role together with the
// Admin role of its tenant -- the system Admin for a system-tenant account,
// the tenant Admin otherwise (go-qrdb#1128, owner ruling 132). Any write that
// changes the account's roles and leaves it holding both is refused with
// *auth.SORoleConflictError, whoever the caller, and a caller that holds both
// itself is no separate SO (requireSeparateSO).
//
// The refusal is *auth.SORoleRequiredError or *auth.SORoleConflictError (403 /
// PermissionDenied); a role store that cannot say who holds the SO or Admin
// role is *SORoleUnresolvedError (503), never an admission. A nil m
// authorizes nothing, as every AuthMiddleware gate does when no RBAC is
// configured.
func (m *AuthMiddleware) authorizeSORoleChange(ctx context.Context, target string, before, after []string) error {
	if m == nil || !m.strictSeparation || slices.Equal(before, after) {
		return nil
	}
	held, err := m.holdsSO(ctx, target, before)
	if err != nil {
		return err
	}
	holds, err := m.holdsSO(ctx, target, after)
	if err != nil {
		return err
	}
	if holds {
		admin, err := m.holdsAdmin(ctx, target, after)
		if err != nil {
			return err
		}
		if admin {
			return &auth.SORoleConflictError{TenantID: target}
		}
	}
	if held == holds {
		return nil
	}
	return m.requireSeparateSO(ctx, target)
}

// AuthorizeSOExclusive admits an SO-exclusive operation -- roles:create and
// the built-in role reconcile, which share that permission -- under strict
// separation of duties only for a separate SO of the tenant the operation
// acts on (go-qrdb#1128, owner ruling 132). requestedTenantID is the tenant
// the request names, empty for the caller's own, resolved as the role
// service resolves it (tenant.EffectiveTenant); op names the operation in
// that resolution's refusal. The route's own permission check still runs
// first and decides alone under the standard posture, where the Admin
// creates roles and runs the reconcile as before.
//
// The refusals are requireSeparateSO's. A nil m authorizes nothing.
func (m *AuthMiddleware) AuthorizeSOExclusive(ctx context.Context, requestedTenantID, op string) error {
	if m == nil || !m.strictSeparation {
		return nil
	}
	target, err := tenant.EffectiveTenant(ctx, requestedTenantID, op)
	if err != nil {
		return err
	}
	return m.requireSeparateSO(ctx, tenantid.Normalize(target))
}

// requireSeparateSO admits the caller only when it is target's Security
// Officer and does not also hold target's Admin role: an SO-exclusive act
// runs as a separate SO principal. A caller of another tenant, the system
// tenant's included, or one without the SO role is refused with
// *auth.SORoleRequiredError; an SO that is also Admin -- an account left holding
// both from the standard posture -- with *auth.SORoleConflictError.
func (m *AuthMiddleware) requireSeparateSO(ctx context.Context, target string) error {
	identity := auth.IdentityFromContext(ctx)
	if identity == nil || tenantid.Normalize(identity.TenantID) != target {
		return &auth.SORoleRequiredError{}
	}
	callerRoles := callerRoleIDs(identity, target)
	isSO, err := m.holdsSO(ctx, target, callerRoles)
	if err != nil {
		return err
	}
	if !isSO {
		return &auth.SORoleRequiredError{}
	}
	admin, err := m.holdsAdmin(ctx, target, callerRoles)
	if err != nil {
		return err
	}
	if admin {
		return &auth.SORoleConflictError{TenantID: target}
	}
	return nil
}

// holdsSO reports whether roleIDs include tenantID's SO role.
func (m *AuthMiddleware) holdsSO(ctx context.Context, tenantID string, roleIDs []string) (bool, error) {
	ok, err := role.HoldsSystemRole(ctx, m.roles, tenantID, roleIDs, role.RoleNameSO)
	if err != nil {
		return false, &SORoleUnresolvedError{Err: err}
	}
	return ok, nil
}

// holdsAdmin reports whether roleIDs include tenantID's built-in Admin role.
// A role store failure is *SORoleUnresolvedError, as for holdsSO: the
// separation check it feeds cannot be answered without it.
func (m *AuthMiddleware) holdsAdmin(ctx context.Context, tenantID string, roleIDs []string) (bool, error) {
	ok, err := role.HoldsSystemRole(ctx, m.roles, tenantID, roleIDs, role.RoleNameAdmin)
	if err != nil {
		return false, &SORoleUnresolvedError{Err: err}
	}
	return ok, nil
}

// assignee reads the user a role-assignment write lands on. A nil record
// with a nil error is a UserServicer contract violation (GetUser returns a
// typed not-found error instead), but the gate fails closed rather than
// panic on it: it is the not-found the write itself would report.
func assignee(ctx context.Context, userSvc user.UserServicer, userID uint64) (*user.User, error) {
	existing, err := userSvc.GetUser(ctx, userID)
	if err != nil {
		return nil, err
	}
	if existing == nil {
		return nil, &user.UserNotFoundError{ID: userID}
	}
	return existing, nil
}

// heldRoleIDs is every role an account with roleIDs and bindings holds in
// target: its roles and its bindings scoped to target. An account's own
// bindings name only its own tenant (user.NormalizeRoleBindings); a caller's
// may name others, which grant nothing in target.
func heldRoleIDs(target string, roleIDs []string, bindings []user.RoleBinding) []string {
	out := make([]string, 0, len(roleIDs)+len(bindings))
	out = append(out, roleIDs...)
	for _, b := range bindings {
		if tenantid.Normalize(b.TenantID) == target {
			out = append(out, b.RoleID)
		}
	}
	return out
}

// callerRoleIDs is every role the authenticated caller holds in target: its
// roles and, as heldRoleIDs counts them for an account, its bindings scoped
// to target. Authentication carries bindings apart from Roles
// (auth.Identity.RoleBindings), so a caller holding the SO role through a
// binding is an SO here too.
func callerRoleIDs(identity *auth.Identity, target string) []string {
	bindings := make([]user.RoleBinding, len(identity.RoleBindings))
	for i, b := range identity.RoleBindings {
		bindings[i] = user.RoleBinding{RoleID: b.RoleID, TenantID: b.TenantID}
	}
	return heldRoleIDs(target, identity.Roles, bindings)
}

// validateRoleAssignment confirms every role reference exists and may be
// granted in target: each of roleIDs, and each binding's role, which the
// caller has already confined to target. A reference present with
// no roleSvc to check it against is refused with *role.ServiceRequiredError.
// The grant rule (go-qrdb#1278) is validate's: role.ValidateAssignable for a
// holder other than the assigner, role.ValidateSelfAssignable when the
// assigner binds roles to itself (assignsToSelf); a nil authz -- no RBAC --
// skips it.
func validateRoleAssignment(ctx context.Context, roleSvc role.RoleServicer, authz auth.Authorizer, validate assignValidator, target string, roleIDs []string, bindings []user.RoleBinding) error {
	if len(roleIDs) == 0 && len(bindings) == 0 {
		return nil
	}
	if roleSvc == nil {
		return &role.ServiceRequiredError{}
	}
	for _, id := range roleIDs {
		if err := validate(ctx, roleSvc, authz, id, target); err != nil {
			return err
		}
	}
	for _, b := range bindings {
		if err := validate(ctx, roleSvc, authz, b.RoleID, target); err != nil {
			return err
		}
	}
	return nil
}

// assignValidator is role.ValidateAssignable or role.ValidateSelfAssignable.
type assignValidator func(ctx context.Context, svc role.RoleServicer, authz auth.Authorizer, roleID, tenantID string) error

// assignsToSelf reports whether the principal in ctx is the account u, in u's
// own tenant: the identity resolved to it (auth.Identity.BindUser sets the
// UserID of exactly the account it resolved). An identity that resolved to
// no account is not any user record.
func assignsToSelf(ctx context.Context, u *user.User) bool {
	identity := auth.IdentityFromContext(ctx)
	return identity != nil && identity.UserID != 0 && identity.UserID == u.ID &&
		tenantid.Normalize(identity.TenantID) == tenantid.Normalize(u.TenantID)
}

// TouchesRoleAssignment reports whether an UpdateUser write names any of the
// role-assignment-shaped fields (RoleIDs, RoleBindings, or Attributes),
// using the same nil-means-leave-alone convention every field on
// UpdateUserRequest already carries.
func TouchesRoleAssignment(roleIDs []string, bindings []user.RoleBinding, attributes map[string]string) bool {
	return roleIDs != nil || bindings != nil || attributes != nil
}
