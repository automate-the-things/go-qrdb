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

// Package seedsvc is the seed.Target a qrdb node applies a first-boot seed
// through: tenant onboarding (tenant-first-admin) for each tenant and its
// first Admin, and the node's role, user and database services for the rest.
package seedsvc

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/firstboot/seed"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// Onboarder creates a tenant with its first Admin as one unit
// (service.TenantOnboardingServicer).
type Onboarder interface {
	OnboardTenant(ctx context.Context, req *service.OnboardTenantRequest) (*service.OnboardTenantResult, error)
}

// Tenants reads tenants, with the owner each was created under, and undoes a
// seed's tenant create. Package tenant's services implement it. A rollback
// undoes the create rather than deleting the tenant: an undo leaves the id
// free for the seed's retry once the tenant-undo feature is active, where a
// deletion retires it for good.
type Tenants interface {
	GetTenant(ctx context.Context, tenantID string) (*tenant.TenantInfo, error)
	ListTenants(ctx context.Context) ([]tenant.TenantInfo, error)
	tenant.CreateOwnerReader
	// UndoOwnedCreate undoes the create of a tenant made under owner, and
	// leaves any other tenant of that id as it is, reported as
	// tenant.ErrTenantNotFound. The owner check is part of the undo, so it
	// holds for a tenant created after GetTenantWithOwner answered.
	UndoOwnedCreate(ctx context.Context, tenantID, owner string) error
}

// Roles is the part of role.RoleServicer a seed writes through.
type Roles interface {
	CreateRole(ctx context.Context, req *role.CreateRoleRequest) (*role.Role, error)
	GetRoleByName(ctx context.Context, tenantID, name string) (*role.Role, error)
	DeleteRole(ctx context.Context, id string) error
}

// Users is the part of user.UserServicer a seed writes through.
type Users interface {
	GetUserByUsername(ctx context.Context, tenantID, username string) (*user.User, error)
	UpdateUser(ctx context.Context, req *user.UpdateUserRequest) (*user.User, error)
}

// Databases is the tenant-scoped part of service.DatabaseServicer; the
// tenant is the one on the context (tenant.WithTenantID).
type Databases interface {
	CreateForTenant(ctx context.Context, cfg database.DatabaseConfig) (*database.DatabaseInfo, error)
	GetForTenant(ctx context.Context, name string) (*database.DatabaseInfo, error)
	DropForTenant(ctx context.Context, name string) error
}

// DefaultUserWait bounds how long an assignment waits for a first Admin's
// account, which onboarding may complete just after it answers.
const DefaultUserWait = 30 * time.Second

// createOwnerPrefix begins the owner token of every tenant a seed creates.
const createOwnerPrefix = "firstboot-seed/"

// Target is a seed.Target over a node's services. Every field but UserWait
// is required. Each write within a tenant runs with that tenant on the
// context (tenant.WithTenantID), as the services' tenant checks require.
type Target struct {
	Onboarding Onboarder
	Tenants    Tenants
	Roles      Roles
	Users      Users
	Databases  Databases
	// Digest is the digest of the seed being applied (seed.Seed.Digest). Its
	// tenants are created under it (tenant.WithCreateOwner), which is how a
	// resume or a rollback tells them from another caller's.
	Digest string
	// UserWait bounds the wait for a first Admin's account; zero is
	// DefaultUserWait.
	UserWait time.Duration
}

var (
	_ seed.Target = (*Target)(nil)
	_ seed.Prober = (*Target)(nil)
)

// ConflictError reports an item that exists but not as the seed describes
// it, so the seed cannot be applied over it.
type ConflictError struct {
	Item   seed.Item
	Reason string
}

func (e *ConflictError) Error() string {
	return fmt.Sprintf("firstboot seed: %s exists and differs from the seed: %s", e.Item, e.Reason)
}

// ItemExisted implements seed.ExistedError: the item existed before the
// call, so a rollback never removes it.
func (e *ConflictError) ItemExisted() bool { return true }

// createdElsewhere turns a failed create into a ConflictError when the item
// exists after all: another writer created it first, so it is not the
// seed's. A failed create that left nothing returns err unchanged.
func createdElsewhere(item seed.Item, err error, exists func() (bool, error)) error {
	if ok, xerr := exists(); xerr == nil && ok {
		return &ConflictError{Item: item, Reason: "another writer created it first: " + err.Error()}
	}
	return err
}

// errNoDigest refuses a tenant write by a Target that names no seed.
var errNoDigest = errors.New("firstboot seed: the seedsvc target names no seed digest")

// owner is the token this seed's tenants are created under.
func (t *Target) owner() string { return createOwnerPrefix + t.Digest }

// Exists implements seed.Prober.
func (t *Target) Exists(ctx context.Context, it seed.Item) (bool, error) {
	switch it.Kind {
	case seed.KindTenant:
		_, err := t.Tenants.GetTenant(ctx, it.Tenant)
		if errors.Is(err, tenant.ErrTenantNotFound) {
			return false, nil
		}
		return err == nil, err
	case seed.KindRole:
		_, err := t.Roles.GetRoleByName(tenant.WithTenantID(ctx, it.Tenant), it.Tenant, it.Name)
		if isRoleNotFound(err) {
			return false, nil
		}
		return err == nil, err
	case seed.KindAssignment:
		ctx = tenant.WithTenantID(ctx, it.Tenant)
		u, err := t.Users.GetUserByUsername(ctx, it.Tenant, it.Name)
		if isUserNotFound(err) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		r, err := t.Roles.GetRoleByName(ctx, it.Tenant, it.Role)
		if isRoleNotFound(err) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		return slices.Contains(u.RoleIDs, r.ID), nil
	case seed.KindDatabase:
		_, err := t.Databases.GetForTenant(tenant.WithTenantID(ctx, it.Tenant), it.Name)
		var notFound *database.NotFoundError
		if errors.As(err, &notFound) {
			return false, nil
		}
		return err == nil, err
	}
	return false, fmt.Errorf("firstboot seed: unknown item kind %q", it.Kind)
}

// EnsureTenant implements seed.Target. An existing tenant this seed did not
// create is refused with *ConflictError and left alone. One it created is
// accepted once active; one a crashed run left provisioning is finished by
// onboarding it again under the same owner, which binds its first Admin anew
// and activates it.
func (t *Target) EnsureTenant(ctx context.Context, st seed.Tenant) (bool, []byte, error) {
	if t.Digest == "" {
		return false, nil, errNoDigest
	}
	item := seed.Item{Kind: seed.KindTenant, Tenant: st.ID}
	info, owner, err := t.Tenants.GetTenantWithOwner(ctx, st.ID)
	switch {
	case err == nil && owner != t.owner():
		return false, nil, &ConflictError{Item: item, Reason: "this seed did not create it"}
	case err == nil && info.Status == tenant.StatusActive:
		// A failure from here on is about the seed's own tenant, so it is
		// never a ConflictError: the rollback removes the tenant.
		if _, err := t.Users.GetUserByUsername(tenant.WithTenantID(ctx, st.ID), st.ID, st.FirstAdmin.Username); err != nil {
			return false, nil, fmt.Errorf("firstboot seed: %s: read first admin %q: %w", item, st.FirstAdmin.Username, err)
		}
		return false, nil, nil
	case err == nil && info.Status != tenant.StatusProvisioning:
		return false, nil, fmt.Errorf("firstboot seed: %s is %q, not active", item, info.Status)
	case err != nil && !errors.Is(err, tenant.ErrTenantNotFound):
		return false, nil, err
	}
	req := &service.OnboardTenantRequest{
		CreateOwner:     t.owner(),
		ID:              st.ID,
		Name:            st.DisplayName,
		AdminUsername:   st.FirstAdmin.Username,
		AdminCertPEM:    bytesOrNil(st.FirstAdmin.CertPEM),
		AdminCSRPEM:     bytesOrNil(st.FirstAdmin.CSRPEM),
		AdminChainPEM:   bytesOrNil(st.FirstAdmin.ChainPEM),
		TrustAnchorsPEM: bytesOrNil(st.FirstAdmin.TrustAnchorsPEM),
	}
	res, err := t.Onboarding.OnboardTenant(ctx, req)
	if err != nil {
		return false, nil, createdElsewhere(item, err, func() (bool, error) { return t.foreignTenant(ctx, st.ID) })
	}
	var issued []byte
	if st.FirstAdmin.CSRPEM != "" && res != nil {
		issued = res.Admin.CertPEM
	}
	return true, issued, nil
}

// foreignTenant reports whether id is a tenant this seed did not create.
func (t *Target) foreignTenant(ctx context.Context, id string) (bool, error) {
	_, owner, err := t.Tenants.GetTenantWithOwner(ctx, id)
	if errors.Is(err, tenant.ErrTenantNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return owner != t.owner(), nil
}

// EnsureRole implements seed.Target.
func (t *Target) EnsureRole(ctx context.Context, tenantID string, r seed.Role) (bool, error) {
	ctx = tenant.WithTenantID(ctx, tenantID)
	want := make([]permission.Permission, 0, len(r.Permissions))
	for _, p := range r.Permissions {
		want = append(want, permission.Permission(p))
	}
	got, err := t.Roles.GetRoleByName(ctx, tenantID, r.Name)
	if err == nil {
		if !samePermissions(got.Permissions, want) {
			return false, &ConflictError{Item: seed.Item{Kind: seed.KindRole, Tenant: tenantID, Name: r.Name},
				Reason: "its permissions differ"}
		}
		return false, nil
	}
	if !isRoleNotFound(err) {
		return false, err
	}
	if _, err := t.Roles.CreateRole(ctx, &role.CreateRoleRequest{Name: r.Name, TenantID: tenantID, Permissions: want}); err != nil {
		item := seed.Item{Kind: seed.KindRole, Tenant: tenantID, Name: r.Name}
		return false, createdElsewhere(item, err, func() (bool, error) { return t.Exists(ctx, item) })
	}
	return true, nil
}

// EnsureAssignment implements seed.Target.
func (t *Target) EnsureAssignment(ctx context.Context, tenantID string, a seed.Assignment) (bool, error) {
	ctx = tenant.WithTenantID(ctx, tenantID)
	r, err := t.Roles.GetRoleByName(ctx, tenantID, a.Role)
	if err != nil {
		return false, err
	}
	u, err := t.awaitUser(ctx, tenantID, a.Username)
	if err != nil {
		return false, err
	}
	if slices.Contains(u.RoleIDs, r.ID) {
		return false, nil
	}
	ids := append(slices.Clone(u.RoleIDs), r.ID)
	if _, err := t.Users.UpdateUser(ctx, &user.UpdateUserRequest{ID: u.ID, RoleIDs: ids}); err != nil {
		return false, err
	}
	return true, nil
}

// EnsureDatabase implements seed.Target.
func (t *Target) EnsureDatabase(ctx context.Context, tenantID string, d seed.Database) (bool, error) {
	tctx := tenant.WithTenantID(ctx, tenantID)
	_, err := t.Databases.GetForTenant(tctx, d.Name)
	if err == nil {
		return false, nil
	}
	var notFound *database.NotFoundError
	if !errors.As(err, &notFound) {
		return false, err
	}
	if _, err := t.Databases.CreateForTenant(tctx, database.DatabaseConfig{TenantID: tenantID, Name: d.Name}); err != nil {
		item := seed.Item{Kind: seed.KindDatabase, Tenant: tenantID, Name: d.Name}
		return false, createdElsewhere(item, err, func() (bool, error) { return t.Exists(ctx, item) })
	}
	return true, nil
}

// InitialisedTenants returns every tenant the node serves other than the
// system tenant, so that seed.Apply refuses a seed presented to a cluster
// that was initialised without one.
func (t *Target) InitialisedTenants(ctx context.Context) ([]string, error) {
	infos, err := t.Tenants.ListTenants(ctx)
	if err != nil {
		return nil, err
	}
	var ids []string
	for _, info := range infos {
		if info.ID != tenantid.System {
			ids = append(ids, info.ID)
		}
	}
	return ids, nil
}

// Remove implements seed.Target. It changes only a tenant this seed created:
// every item of any other tenant, the system tenant included, is left as it
// is. The owner is read before anything is removed, and a failed read removes
// nothing. An absent item is removed already.
//
// An absent tenant names no owner, so what is stored under its id cannot be
// told to be the seed's: its role, assignment or database is left alone, and
// the tenant's own item only finishes an undo that already fenced the id,
// which reclaims all of them.
func (t *Target) Remove(ctx context.Context, it seed.Item) error {
	switch it.Kind {
	case seed.KindTenant, seed.KindRole, seed.KindAssignment, seed.KindDatabase:
	default:
		return fmt.Errorf("firstboot seed: unknown item kind %q", it.Kind)
	}
	if t.Digest == "" {
		return errNoDigest
	}
	_, owner, err := t.Tenants.GetTenantWithOwner(ctx, it.Tenant)
	absent := errors.Is(err, tenant.ErrTenantNotFound)
	switch {
	case err != nil && !absent:
		return fmt.Errorf("firstboot seed: %s: read the tenant's owner: %w", it, err)
	case absent && it.Kind != seed.KindTenant:
		return nil
	case !absent && owner != t.owner():
		return nil
	}
	return t.removeOwned(ctx, it)
}

// removeOwned removes an item of a tenant Remove found to be this seed's.
func (t *Target) removeOwned(ctx context.Context, it seed.Item) error {
	switch it.Kind {
	case seed.KindTenant:
		// An absent record is undone too: an earlier undo may have stopped
		// after it removed the record.
		if err := t.Tenants.UndoOwnedCreate(ctx, it.Tenant, t.owner()); err != nil && !errors.Is(err, tenant.ErrTenantNotFound) {
			return err
		}
		return nil
	case seed.KindRole:
		ctx = tenant.WithTenantID(ctx, it.Tenant)
		r, err := t.Roles.GetRoleByName(ctx, it.Tenant, it.Name)
		if isRoleNotFound(err) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := t.Roles.DeleteRole(ctx, r.ID); err != nil && !isRoleNotFound(err) {
			return err
		}
		return nil
	case seed.KindAssignment:
		ctx = tenant.WithTenantID(ctx, it.Tenant)
		u, err := t.Users.GetUserByUsername(ctx, it.Tenant, it.Name)
		if isUserNotFound(err) {
			return nil
		}
		if err != nil {
			return err
		}
		r, err := t.Roles.GetRoleByName(ctx, it.Tenant, it.Role)
		if isRoleNotFound(err) {
			return nil
		}
		if err != nil {
			return err
		}
		if !slices.Contains(u.RoleIDs, r.ID) {
			return nil
		}
		ids := slices.DeleteFunc(slices.Clone(u.RoleIDs), func(id string) bool { return id == r.ID })
		if ids == nil {
			ids = []string{}
		}
		_, err = t.Users.UpdateUser(ctx, &user.UpdateUserRequest{ID: u.ID, RoleIDs: ids})
		return err
	case seed.KindDatabase:
		ctx = tenant.WithTenantID(ctx, it.Tenant)
		// A step that failed may never have created its database; only an
		// existing one is dropped.
		var notFound *database.NotFoundError
		if _, err := t.Databases.GetForTenant(ctx, it.Name); errors.As(err, &notFound) {
			return nil
		} else if err != nil {
			return err
		}
		err := t.Databases.DropForTenant(ctx, it.Name)
		if err != nil && !errors.As(err, &notFound) {
			return err
		}
		return nil
	}
	return fmt.Errorf("firstboot seed: unknown item kind %q", it.Kind)
}

// awaitUser reads the user, waiting out an account onboarding completes
// just after it answers.
func (t *Target) awaitUser(ctx context.Context, tenantID, username string) (*user.User, error) {
	wait := t.UserWait
	if wait <= 0 {
		wait = DefaultUserWait
	}
	deadline := time.Now().Add(wait)
	for {
		u, err := t.Users.GetUserByUsername(ctx, tenantID, username)
		if err == nil {
			return u, nil
		}
		if !isUserNotFound(err) || time.Now().After(deadline) {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func isRoleNotFound(err error) bool {
	var nf *role.RoleNotFoundError
	return errors.As(err, &nf)
}

func isUserNotFound(err error) bool {
	var nf *user.UserNotFoundError
	return errors.As(err, &nf)
}

func samePermissions(a, b []permission.Permission) bool {
	x, y := slices.Clone(a), slices.Clone(b)
	slices.Sort(x)
	slices.Sort(y)
	return slices.Equal(slices.Compact(x), slices.Compact(y))
}

func bytesOrNil(s string) []byte {
	if s == "" {
		return nil
	}
	return []byte(s)
}
