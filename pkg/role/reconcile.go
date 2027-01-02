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

package role

import (
	"bytes"
	"context"
	"errors"
	"sort"
	"strconv"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// ---------------------------------------------------------------------------
// Reconciliation report
// ---------------------------------------------------------------------------

// RoleReconcileResult records what reconciliation changed for ONE built-in
// role. A result is only present in a report when the role changed, so a
// report with no results is the idempotent case.
type RoleReconcileResult struct {
	// RoleID is the identifier of the role as persisted: always the
	// built-in's canonical id (SystemRoleID), since reconciliation refuses a
	// record under the name with any other id (BuiltInRoleIDConflictError).
	RoleID string `json:"roleID"`

	// Name is the built-in role's name.
	Name string `json:"name"`

	// Created is true when the role was absent from the tenant and
	// reconciliation seeded it. Added then holds its whole permission set.
	Created bool `json:"created"`

	// Added lists the permissions the build's definition grants that the
	// stored record did not carry. Sorted.
	Added []permission.Permission `json:"added,omitempty"`

	// Removed lists the permissions the stored record carried that the
	// build's definition does not grant. Sorted. A removed permission is
	// either retired (no longer registered at all) or simply no longer placed
	// on this role.
	Removed []permission.Permission `json:"removed,omitempty"`
}

// Changed reports whether this result records any change.
func (r RoleReconcileResult) Changed() bool {
	return r.Created || len(r.Added) > 0 || len(r.Removed) > 0
}

// ReconcileReport is the outcome of ReconcileBuiltInRoles for one tenant.
type ReconcileReport struct {
	// TenantID is the tenant whose built-in roles were reconciled.
	TenantID string `json:"tenantID"`

	// Roles holds one result per built-in role that CHANGED, ordered as
	// BuiltInRoles orders them. An unchanged role contributes nothing, so an
	// empty slice means the tenant was already in agreement with the build.
	Roles []RoleReconcileResult `json:"roles,omitempty"`

	// Failed lists the built-in roles reconciliation refused to converge,
	// ordered as BuiltInRoles orders them. A refusal of one role does not
	// stop the others: they converge and appear in Roles. Whenever Failed is
	// non-empty ReconcileBuiltInRoles also returns an error, so a caller that
	// checks only the error still sees the refusal.
	Failed []RoleReconcileFailure `json:"failed,omitempty"`
}

// RoleReconcileFailure is one built-in role that reconciliation refused to
// converge, with the reason.
type RoleReconcileFailure struct {
	// Name is the built-in role's name.
	Name string `json:"name"`

	// Error is the refusal's message.
	Error string `json:"error"`
}

// Changed reports whether reconciliation wrote anything.
func (r *ReconcileReport) Changed() bool {
	return r != nil && len(r.Roles) > 0
}

// ---------------------------------------------------------------------------
// Retired-permission drift, visible on read
// ---------------------------------------------------------------------------

// RetiredPermissionError reports that a stored role carries permissions the
// build's permission registry no longer defines.
//
// It is a SIGNAL, not a failure: no read path returns it, because a listing
// that failed on drift would hide exactly the roles an operator needs to see
// in order to repair them. It is produced on demand by Role.RetiredPermissionError
// so a consumer can classify the drift with one errors.As instead of
// re-deriving the comparison against the registry itself.
type RetiredPermissionError struct {
	// RoleID is the drifted role's identifier.
	RoleID string

	// Name is the drifted role's name.
	Name string

	// TenantID is the tenant holding the drifted role.
	TenantID string

	// Permissions are the stored permissions the registry no longer defines,
	// sorted.
	Permissions []permission.Permission
}

// Error returns a human-readable description of the retired-permission drift.
func (e *RetiredPermissionError) Error() string {
	msg := "role: " + e.Name + " in tenant " + e.TenantID +
		" carries " + strconv.Itoa(len(e.Permissions)) +
		" permission(s) this build no longer defines"
	for i, p := range e.Permissions {
		if i == 0 {
			msg += ": "
		} else {
			msg += ", "
		}
		msg += string(p)
	}
	return msg
}

// RetiredPermissions returns the members of perms that the global permission
// registry no longer defines, sorted. Whole-segment wildcards (e.g. "keys:*")
// are never retired: the RBAC authorizer expands them against concrete
// checks at authorization time, so there is no registry entry for one to lose.
//
// It reads the registry at CALL time, exactly as BuiltInRoles does, so a
// permission a higher layer contributed after this package's init() counts as
// defined rather than as drift.
func RetiredPermissions(perms []permission.Permission) []permission.Permission {
	retired := permission.Unregistered(perms)
	sortPermissions(retired)
	return retired
}

// RetiredPermissionError returns a *RetiredPermissionError describing this
// role's retired permissions, or nil when the role carries none.
//
// The role must have been read through a store, which is what populates
// RetiredPermissions; calling it on a hand-built value reports no drift.
func (r *Role) RetiredPermissionError() error {
	if r == nil || len(r.RetiredPermissions) == 0 {
		return nil
	}
	return &RetiredPermissionError{
		RoleID:      r.ID,
		Name:        r.Name,
		TenantID:    r.TenantID,
		Permissions: append([]permission.Permission(nil), r.RetiredPermissions...),
	}
}

// ---------------------------------------------------------------------------
// Reconciliation
// ---------------------------------------------------------------------------

// ReconcileBuiltInRoles brings the tenant's STORED built-in roles back into
// agreement with BuiltInRoles — the build's live projection of the permission
// registry — and is the ONE sanctioned writer to a system role's permissions.
//
// UpdateRole refuses to re-permission a system role and DeleteRole refuses to
// remove one, deliberately: an operator must not be able to widen `auditor` or
// re-permission `custodian` by hand. That invariant assumed no caller ever
// needed to rewrite a built-in's grants. The assumption expired the first time
// a permission was renamed: roles are copied out of BuiltInRoles when a tenant
// is provisioned and never touched again, so a tenant created before the rename
// keeps the retired verbs forever and never gains the live ones, and every
// write path that could repair it is closed (go-qrdb#354, go-quicbaas#573).
//
// This method is not a relaxation of that invariant, because its target is not
// arbitrary: it is BuiltInRoles itself — by construction the definition the
// guard exists to protect. The caller chooses only WHICH tenant to converge,
// never what to converge it to.
//
// Semantics:
//
//   - A built-in that is ABSENT from the tenant is seeded from its canonical
//     definition, reported with Created and its whole permission set in Added.
//   - A built-in whose stored permission SET differs from the build's has its
//     stored permissions replaced, reported as Added and Removed.
//   - A built-in already in agreement is left completely alone — no write, no
//     UpdatedAt bump, no audit record. A second call therefore performs zero
//     writes and returns an empty report.
//   - A role whose name is not a built-in name is never read and never
//     written. Custom roles, including ones an operator created to work around
//     the drift this repairs, survive reconciliation untouched.
//   - A role that holds a built-in's NAME under an id other than the
//     built-in's canonical id (SystemRoleID) is not the built-in and is
//     never adopted: nothing is written to it, the refusal
//     (BuiltInRoleIDConflictError) is listed in the report's Failed, the
//     tenant's other built-ins still converge, and the method returns the
//     report together with the joined refusals.
//
// TIMING IS PART OF THE CONTRACT. BuiltInRoles resolves its permission sets
// through the global registry at call time, and modules contribute permissions
// when they register — so a composer must call this AFTER module registration,
// or it will converge every tenant onto a definition missing the modules' own
// verbs and then report success.
func (s *kvRoleStore) ReconcileBuiltInRoles(ctx context.Context, tenantID string) (*ReconcileReport, error) {
	if tenantID == "" {
		tenantID = tenantid.System
	}

	report := &ReconcileReport{TenantID: tenantID}

	// A built-in name held under a non-canonical id is refused for that role
	// alone: the other built-ins still converge, the refusal is carried in
	// report.Failed, and the joined refusals are returned with the report so
	// no caller can read the run as a success.
	var conflicts []error
	for _, canonical := range reconcilableRoles(tenantID) {
		result, err := s.reconcileRole(ctx, tenantID, canonical)
		if err != nil {
			var conflict *BuiltInRoleIDConflictError
			if !errors.As(err, &conflict) {
				return nil, err
			}
			report.Failed = append(report.Failed, RoleReconcileFailure{Name: canonical.Name, Error: err.Error()})
			conflicts = append(conflicts, err)
			continue
		}
		if result != nil {
			report.Roles = append(report.Roles, *result)
		}
	}

	if len(conflicts) > 0 {
		return report, errors.Join(conflicts...)
	}
	return report, nil
}

// reconcilableRoles returns the roles ReconcileBuiltInRoles considers, in
// report order: the five canonical built-ins, then Owner.
//
// Owner is included because it drifts for the same reason — its grant is
// permission.All(), so every permission a build adds or retires changes it —
// and IsSystemRoleName covers it, which means UpdateRole refuses to repair it
// exactly as it refuses the other five. It is NOT created when absent (see
// reconcileRole): Owner is provisioned only under the standard RBAC posture,
// so seeding it into a tenant that does not hold it would hand a strict
// separation-of-duties deployment a superuser role reconciliation was never
// asked to create.
func reconcilableRoles(tenantID string) []*Role {
	roles := BuiltInRoles(tenantID)
	return append(roles, OwnerRole(tenantID))
}

// reconcileRole converges ONE built-in role and returns the result, or nil
// when the stored role already agreed with the build. A role another writer
// changed in between is read and compared again, as UpdateRole does.
func (s *kvRoleStore) reconcileRole(ctx context.Context, tenantID string, canonical *Role) (*RoleReconcileResult, error) {
	for attempt := 1; ; attempt++ {
		result, again, err := s.reconcileRoleOnce(ctx, tenantID, canonical)
		if !again || attempt == roleWriteAttempts {
			return result, err
		}
		if err := s.waitToRetry(ctx, "reconcile"); err != nil {
			return nil, err
		}
	}
}

// reconcileRoleOnce is one attempt of reconcileRole. again reports that the
// attempt lost its write to another writer, and err is then the answer to
// give when no attempt is left.
func (s *kvRoleStore) reconcileRoleOnce(ctx context.Context, tenantID string, canonical *Role) (result *RoleReconcileResult, again bool, err error) {
	stored, base, err := s.loadRoleByName(ctx, tenantID, canonical.Name)
	if err != nil {
		if !isRoleNotFound(err) {
			return nil, false, err
		}
		result, err = s.seedMissingRole(ctx, tenantID, canonical)
		return result, false, err
	}

	// The name is the built-in's, the record may not be. A role created
	// under the name before it was reserved carries another id; adopting it
	// would rewrite its grants to the built-in's and widen whoever holds it.
	// Refuse it, writing nothing.
	if stored.ID != canonical.ID {
		return nil, false, &BuiltInRoleIDConflictError{
			TenantID:    tenantID,
			Name:        canonical.Name,
			StoredID:    stored.ID,
			CanonicalID: canonical.ID,
		}
	}

	added, removed := permissionSetDiff(stored.Permissions, canonical.Permissions)
	if len(added) == 0 && len(removed) == 0 {
		// IDEMPOTENCY. The write is skipped entirely rather than performed
		// with an equal value: a no-op Put would still bump UpdatedAt, emit an
		// audit record, and replicate a Raft entry on every boot of every node.
		return nil, false, nil
	}

	stored.Permissions = append([]permission.Permission(nil), canonical.Permissions...)
	sortPermissions(stored.Permissions)
	stored.UpdatedAt = time.Now().UTC()

	outcome, err := s.putRole(ctx, base, stored, "reconcile")
	switch outcome {
	case putCommitted:
	case putLost, putOvertaken:
		return nil, true, lostRoleWrite(tenantID, "reconcile")
	default:
		return nil, false, err
	}

	s.emitAudit(ctx, "reconcile", "role:"+stored.ID, map[string]any{
		"name":        stored.Name,
		"tenantID":    tenantID,
		"added":       permissionStrings(added),
		"removed":     permissionStrings(removed),
		"permissions": len(stored.Permissions),
	})

	return &RoleReconcileResult{
		RoleID:  stored.ID,
		Name:    stored.Name,
		Added:   added,
		Removed: removed,
	}, false, nil
}

// seedMissingRole creates a built-in that the tenant does not hold, through
// the ordinary CreateRole path so the name index, tenant index and identity
// claim are all written by the code that owns them.
//
// Owner is deliberately not seeded — see reconcilableRoles.
//
// A create collision (RoleNameExistsError or RoleIDExistsError) is treated
// as idempotent success when awaitMatchingRole confirms the now-persisted
// record is this exact canonical definition: ReconcileBuiltInRoles can run
// concurrently with another seeder of the SAME tenant's SAME built-ins --
// another node's own first-boot (pkg/firstboot's registerBuiltInRoles), or
// a second, racing ReconcileBuiltInRoles call -- and the read that found
// the role missing, moments ago, is exactly the window a concurrent
// winner's write can land in. Without this, the ONE caller sanctioned to
// repair a cluster's built-in roles (ReconcileBuiltInRoles's own doc) would
// itself fail non-idempotently under the condition it exists to converge.
func (s *kvRoleStore) seedMissingRole(ctx context.Context, tenantID string, canonical *Role) (*RoleReconcileResult, error) {
	if canonical.Name == RoleNameOwner {
		return nil, nil
	}

	created, err := s.CreateRole(ctx, &CreateRoleRequest{
		ID:          canonical.ID,
		Name:        canonical.Name,
		TenantID:    tenantID,
		Permissions: canonical.Permissions,
	})
	if err != nil {
		var nameExists *RoleNameExistsError
		var idExists *RoleIDExistsError
		if errors.As(err, &nameExists) || errors.As(err, &idExists) {
			if s.awaitMatchingRole(ctx, tenantID, canonical) {
				// A concurrent seeder already created this exact canonical
				// role: nothing for THIS call to report as changed.
				return nil, nil
			}
		}
		return nil, err
	}

	added := append([]permission.Permission(nil), canonical.Permissions...)
	sortPermissions(added)

	return &RoleReconcileResult{
		RoleID:  created.ID,
		Name:    created.Name,
		Created: true,
		Added:   added,
	}, nil
}

// awaitMatchingRole polls, within s.reconcileWindow, for a role named
// want.Name whose persisted id, tenant, name, System flag and permission
// set ALL match want exactly — the same verification pkg/firstboot's
// RoleMatchesSeed performs over a CreateRole collision, needed
// here for the identical reason: a collision proves SOME write already
// claimed the id or the name, not that the write has become visible to
// THIS read yet. A record that resolves but disagrees with want is a
// different thing entirely — a genuine, unexplained conflict — and reports
// false at once rather than waiting out the rest of the window for a match
// that cannot occur.
func (s *kvRoleStore) awaitMatchingRole(ctx context.Context, tenantID string, want *Role) bool {
	deadline := time.Now().Add(s.reconcileWindow)
	for {
		existing, err := s.GetRoleByName(ctx, tenantID, want.Name)
		if err == nil && existing != nil {
			return existing.ID == want.ID &&
				existing.TenantID == want.TenantID &&
				existing.Name == want.Name &&
				existing.System == want.System &&
				permissionSetsEqual(existing.Permissions, want.Permissions)
		}
		if !time.Now().Before(deadline) {
			return false
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(s.reconcilePollInterval):
		}
	}
}

// roleWriteAttempts bounds how often a role write that lost to another writer
// is computed again. Every round has a winner, so this many writers of one
// role at once all succeed.
const roleWriteAttempts = 10

// putOutcome says what became of a role record write.
type putOutcome int

const (
	// putFailed: the write was refused; nothing was written.
	putFailed putOutcome = iota
	// putCommitted: the record is the one written.
	putCommitted
	// putLost: another writer changed the record first; nothing was written.
	putLost
	// putOvertaken: the write's answer was lost and the record is now neither
	// what it was nor what was written. The write may have landed first.
	putOvertaken
	// putUnknown: the write's answer was lost and the record is as it was, or
	// cannot be read. The write may still commit.
	putUnknown
)

// putRole replaces a role's primary record with r, only while the stored
// bytes are still base, the ones r was computed from. It writes for
// UpdateRole and for the reconcile, which UpdateRole cannot serve because its
// system-role guard is precisely what that operation is sanctioned to bypass.
// The name index is the caller's. err is set for every outcome but
// putCommitted.
//
// A store that cannot compare and swap is refused with ErrStoreNotAtomic, as
// CreateRole refuses it: a plain write would undo another writer's change.
func (s *kvRoleStore) putRole(ctx context.Context, base []byte, r *Role, op string) (putOutcome, error) {
	atomicStore, ok := s.store.(kvstore.AtomicKVStore)
	if !ok {
		return putFailed, &StoreError{Op: op, Detail: "put primary", Err: ErrStoreNotAtomic}
	}
	return s.replaceRole(ctx, atomicStore.CompareAndSwap, base, r, op)
}

// swapFunc replaces the value of key with next while it is expected, and
// reports whether it did.
type swapFunc func(ctx context.Context, key string, expected, next []byte) (bool, error)

// replaceRole is putRole with the store's conditional write given as swap.
func (s *kvRoleStore) replaceRole(ctx context.Context, swap swapFunc, base []byte, r *Role, op string) (putOutcome, error) {
	data, err := marshalRole(r)
	if err != nil {
		return putFailed, &StoreError{Op: op, Detail: "marshal", Err: err}
	}
	pk := primaryKey(r.ID)
	swapped, err := swap(ctx, pk, base, data)
	if err == nil {
		if swapped {
			return putCommitted, nil
		}
		return putLost, lostRoleWrite(r.TenantID, op)
	}
	if errors.Is(err, kvstore.ErrNotApplied) {
		return putFailed, &StoreError{Op: op, Detail: "put primary", Err: err}
	}

	// Any other error leaves the outcome open: the swap may have committed and
	// only its answer been lost. A record that is the one written confirms it.
	// One that is still base proves nothing, because the swap can commit after
	// this read. The read outlives ctx, whose end is the likeliest cause of
	// the error.
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackTimeout)
	defer cancel()
	stored, rerr := s.store.Get(rctx, pk)
	if rerr == nil && bytes.Equal(stored, data) {
		return putCommitted, nil
	}
	open := &StoreError{Op: op, Detail: "put primary, outcome unknown", Err: errors.Join(err, textOf(rerr))}
	if rerr != nil || bytes.Equal(stored, base) {
		return putUnknown, open
	}
	return putOvertaken, open
}

// lostRoleWrite is the error of a role write that lost to other writers on
// every attempt: a conflict the caller may retry.
func lostRoleWrite(tenantID, op string) error {
	return &StoreError{
		Op:     op,
		Detail: "the role record kept changing",
		Err:    &tenant.ConcurrentUpdateError{TenantID: tenantID, Attempts: roleWriteAttempts},
	}
}

// waitToRetry pauses before a lost role write is computed again, so that the
// writer it lost to can finish.
func (s *kvRoleStore) waitToRetry(ctx context.Context, op string) error {
	if err := ctx.Err(); err != nil {
		return &StoreError{Op: op, Detail: "waiting to read the role again", Err: err}
	}
	select {
	case <-ctx.Done():
		return &StoreError{Op: op, Detail: "waiting to read the role again", Err: ctx.Err()}
	case <-time.After(s.reconcilePollInterval):
		return nil
	}
}

// ReconcileBuiltInRoles routes to the tenant's own store. The tenant is the
// EFFECTIVE one reconciled from the caller's authenticated identity and the
// requested tenant, so a normal tenant caller can converge only its own
// tenant's built-ins (*tenant.CrossTenantDeniedError otherwise).
func (r *routingRoleService) ReconcileBuiltInRoles(ctx context.Context, tenantID string) (*ReconcileReport, error) {
	eff, err := tenant.EffectiveTenant(ctx, tenantID, "reconcile built-in roles")
	if err != nil {
		return nil, err
	}
	svc, err := r.storeFor(ctx, eff)
	if err != nil {
		return nil, err
	}
	return svc.ReconcileBuiltInRoles(ctx, eff)
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

// permissionSetDiff compares two permission lists as SETS and returns the
// members of want that have are absent from have (added) and the members of
// have that are absent from want (removed), each sorted. Order carries no
// meaning in a grant and a repeated permission grants nothing extra, which is
// the same reading permissionSetsEqual takes.
func permissionSetDiff(have, want []permission.Permission) (added, removed []permission.Permission) {
	haveSet := make(map[permission.Permission]struct{}, len(have))
	for _, p := range have {
		haveSet[p] = struct{}{}
	}
	wantSet := make(map[permission.Permission]struct{}, len(want))
	for _, p := range want {
		wantSet[p] = struct{}{}
	}

	for p := range wantSet {
		if _, ok := haveSet[p]; !ok {
			added = append(added, p)
		}
	}
	for p := range haveSet {
		if _, ok := wantSet[p]; !ok {
			removed = append(removed, p)
		}
	}

	sortPermissions(added)
	sortPermissions(removed)
	return added, removed
}

// sortPermissions orders a permission slice lexically so a report and a
// stored grant are both deterministic.
func sortPermissions(perms []permission.Permission) {
	sort.Slice(perms, func(i, j int) bool { return perms[i] < perms[j] })
}

// permissionStrings renders a permission slice for an audit record.
func permissionStrings(perms []permission.Permission) []string {
	out := make([]string, len(perms))
	for i, p := range perms {
		out[i] = p.String()
	}
	return out
}

// isRoleNotFound reports whether err is the store's not-found answer.
func isRoleNotFound(err error) bool {
	var notFound *RoleNotFoundError
	return errors.As(err, &notFound)
}
