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

package seedsvc

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/firstboot/seed"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

var errInjected = errors.New("injected failure")

// fakeOnboarder records the onboarding request and answers with res or err.
type fakeOnboarder struct {
	req *service.OnboardTenantRequest
	res *service.OnboardTenantResult
	err error
	// race runs before a failed onboarding returns: another writer's create.
	race func()
}

func (f *fakeOnboarder) OnboardTenant(_ context.Context, req *service.OnboardTenantRequest) (*service.OnboardTenantResult, error) {
	f.req = req
	if f.err != nil && f.race != nil {
		f.race()
	}
	return f.res, f.err
}

// fakeTenants serves the tenants in ids.
type fakeTenants struct {
	ids     []string
	getErr  error
	listErr error
	undoErr error
	undone  []string
	// undoOwner is the owner the last undo was limited to.
	undoOwner string
	// owner and status are every served tenant's; foreign and active when
	// unset.
	owner  string
	status tenant.Status
}

func (f *fakeTenants) GetTenant(_ context.Context, id string) (*tenant.TenantInfo, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	if !slices.Contains(f.ids, id) {
		return nil, tenant.ErrTenantNotFound
	}
	status := f.status
	if status == "" {
		status = tenant.StatusActive
	}
	return &tenant.TenantInfo{ID: id, Status: status}, nil
}

func (f *fakeTenants) GetTenantWithOwner(ctx context.Context, id string) (*tenant.TenantInfo, string, error) {
	info, err := f.GetTenant(ctx, id)
	if err != nil {
		return nil, "", err
	}
	return info, f.owner, nil
}

func (f *fakeTenants) ListTenants(context.Context) ([]tenant.TenantInfo, error) {
	if f.listErr != nil {
		return nil, f.listErr
	}
	infos := make([]tenant.TenantInfo, 0, len(f.ids))
	for _, id := range f.ids {
		infos = append(infos, tenant.TenantInfo{ID: id})
	}
	return infos, nil
}

func (f *fakeTenants) UndoOwnedCreate(_ context.Context, id, owner string) error {
	f.undone = append(f.undone, id)
	f.undoOwner = owner
	return f.undoErr
}

// fakeRoles holds roles by tenant/name and checks every call carries the
// tenant on its context.
type fakeRoles struct {
	t         *testing.T
	roles     map[string]*role.Role
	getErr    error
	createErr error
	deleteErr error
	// race runs before a failed create returns: another writer's create.
	race    func()
	created []*role.CreateRoleRequest
	deleted []string
}

func newRoles(t *testing.T) *fakeRoles { return &fakeRoles{t: t, roles: map[string]*role.Role{}} }

func (f *fakeRoles) CreateRole(ctx context.Context, req *role.CreateRoleRequest) (*role.Role, error) {
	wantTenant(f.t, ctx, req.TenantID)
	if f.createErr != nil {
		if f.race != nil {
			f.race()
		}
		return nil, f.createErr
	}
	f.created = append(f.created, req)
	r := &role.Role{ID: "id-" + req.Name, Name: req.Name, Permissions: req.Permissions}
	f.roles[req.TenantID+"/"+req.Name] = r
	return r, nil
}

func (f *fakeRoles) GetRoleByName(ctx context.Context, tenantID, name string) (*role.Role, error) {
	wantTenant(f.t, ctx, tenantID)
	if f.getErr != nil {
		return nil, f.getErr
	}
	r, ok := f.roles[tenantID+"/"+name]
	if !ok {
		return nil, &role.RoleNotFoundError{ID: name}
	}
	return r, nil
}

func (f *fakeRoles) DeleteRole(_ context.Context, id string) error {
	if f.deleteErr != nil {
		return f.deleteErr
	}
	f.deleted = append(f.deleted, id)
	return nil
}

// fakeUsers holds users by tenant/username; a user listed in late appears
// only after that many not-found reads.
type fakeUsers struct {
	t         *testing.T
	users     map[string]*user.User
	late      map[string]int
	getErr    error
	updateErr error
	updates   []*user.UpdateUserRequest
}

func newUsers(t *testing.T) *fakeUsers {
	return &fakeUsers{t: t, users: map[string]*user.User{}, late: map[string]int{}}
}

func (f *fakeUsers) GetUserByUsername(ctx context.Context, tenantID, username string) (*user.User, error) {
	wantTenant(f.t, ctx, tenantID)
	if f.getErr != nil {
		return nil, f.getErr
	}
	key := tenantID + "/" + username
	if f.late[key] > 0 {
		f.late[key]--
		return nil, &user.UserNotFoundError{Lookup: username}
	}
	u, ok := f.users[key]
	if !ok {
		return nil, &user.UserNotFoundError{Lookup: username}
	}
	return u, nil
}

func (f *fakeUsers) UpdateUser(_ context.Context, req *user.UpdateUserRequest) (*user.User, error) {
	if f.updateErr != nil {
		return nil, f.updateErr
	}
	f.updates = append(f.updates, req)
	return &user.User{ID: req.ID, RoleIDs: req.RoleIDs}, nil
}

// fakeDatabases holds databases by tenant/name, the tenant read from the
// context as the real service reads it.
type fakeDatabases struct {
	dbs       map[string]bool
	getErr    error
	createErr error
	dropErr   error
	// race runs before a failed create returns: another writer's create.
	race    func()
	created []database.DatabaseConfig
	dropped []string
}

func newDatabases() *fakeDatabases { return &fakeDatabases{dbs: map[string]bool{}} }

func (f *fakeDatabases) CreateForTenant(ctx context.Context, cfg database.DatabaseConfig) (*database.DatabaseInfo, error) {
	if f.createErr != nil {
		if f.race != nil {
			f.race()
		}
		return nil, f.createErr
	}
	f.created = append(f.created, cfg)
	f.dbs[tenant.FromContext(ctx)+"/"+cfg.Name] = true
	return &database.DatabaseInfo{}, nil
}

func (f *fakeDatabases) GetForTenant(ctx context.Context, name string) (*database.DatabaseInfo, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	if !f.dbs[tenant.FromContext(ctx)+"/"+name] {
		return nil, &database.NotFoundError{Name: name}
	}
	return &database.DatabaseInfo{}, nil
}

func (f *fakeDatabases) DropForTenant(ctx context.Context, name string) error {
	if f.dropErr != nil {
		return f.dropErr
	}
	f.dropped = append(f.dropped, tenant.FromContext(ctx)+"/"+name)
	delete(f.dbs, tenant.FromContext(ctx)+"/"+name)
	return nil
}

func wantTenant(t *testing.T, ctx context.Context, tenantID string) {
	t.Helper()
	if got := tenant.FromContext(ctx); got != tenantID {
		t.Errorf("call for tenant %q ran with tenant %q on the context", tenantID, got)
	}
}

type fixture struct {
	target    *Target
	onboard   *fakeOnboarder
	tenants   *fakeTenants
	roles     *fakeRoles
	users     *fakeUsers
	databases *fakeDatabases
}

func newFixture(t *testing.T) *fixture {
	f := &fixture{
		onboard:   &fakeOnboarder{},
		tenants:   &fakeTenants{},
		roles:     newRoles(t),
		users:     newUsers(t),
		databases: newDatabases(),
	}
	f.target = &Target{Onboarding: f.onboard, Tenants: f.tenants, Roles: f.roles, Users: f.users,
		Databases: f.databases, Digest: "d1", UserWait: time.Second}
	return f
}

func TestEnsureTenantOnboardsAnAbsentTenantWithAPresentedCertificate(t *testing.T) {
	f := newFixture(t)
	f.onboard.res = &service.OnboardTenantResult{Admin: service.TenantAdminCredential{CertPEM: []byte("enrolled")}}
	st := seed.Tenant{ID: "acme", DisplayName: "Acme", FirstAdmin: seed.FirstAdmin{
		Username: "alice", CertPEM: "cert", ChainPEM: "chain", TrustAnchorsPEM: "anchors"}}
	created, issued, err := f.target.EnsureTenant(context.Background(), st)
	if err != nil || !created || issued != nil {
		t.Fatalf("EnsureTenant = %v, %q, %v; want created, no issued certificate", created, issued, err)
	}
	req := f.onboard.req
	if req == nil || req.ID != "acme" || req.Name != "Acme" || req.AdminUsername != "alice" ||
		string(req.AdminCertPEM) != "cert" || req.AdminCSRPEM != nil ||
		string(req.AdminChainPEM) != "chain" || string(req.TrustAnchorsPEM) != "anchors" {
		t.Fatalf("onboarding request = %+v", req)
	}
}

func TestEnsureTenantReturnsTheCertificateIssuedForACSR(t *testing.T) {
	f := newFixture(t)
	f.onboard.res = &service.OnboardTenantResult{Admin: service.TenantAdminCredential{CertPEM: []byte("issued")}}
	st := seed.Tenant{ID: "globex", FirstAdmin: seed.FirstAdmin{Username: "bob", CSRPEM: "csr"}}
	created, issued, err := f.target.EnsureTenant(context.Background(), st)
	if err != nil || !created || string(issued) != "issued" {
		t.Fatalf("EnsureTenant = %v, %q, %v; want created with the issued certificate", created, issued, err)
	}
	if f.onboard.req.AdminCertPEM != nil || string(f.onboard.req.AdminCSRPEM) != "csr" ||
		f.onboard.req.AdminChainPEM != nil || f.onboard.req.TrustAnchorsPEM != nil {
		t.Fatalf("onboarding request = %+v", f.onboard.req)
	}
}

func TestEnsureTenantLeavesAnExistingTenantWithItsAdmin(t *testing.T) {
	f := newFixture(t)
	f.tenants.owner = "firstboot-seed/d1"
	f.tenants.ids = []string{"acme"}
	f.users.users["acme/alice"] = &user.User{ID: 1}
	created, issued, err := f.target.EnsureTenant(context.Background(),
		seed.Tenant{ID: "acme", FirstAdmin: seed.FirstAdmin{Username: "alice"}})
	if err != nil || created || issued != nil || f.onboard.req != nil {
		t.Fatalf("EnsureTenant = %v, %q, %v (onboarded %v); want an unchanged tenant", created, issued, err, f.onboard.req)
	}
}

func TestEnsureTenantRefusesATenantTheSeedDidNotCreate(t *testing.T) {
	for _, owner := range []string{"", "firstboot-seed/other"} {
		for _, status := range []tenant.Status{tenant.StatusActive, tenant.StatusProvisioning} {
			f := newFixture(t)
			f.tenants.ids, f.tenants.owner, f.tenants.status = []string{"acme"}, owner, status
			f.users.users["acme/alice"] = &user.User{ID: 1}
			_, _, err := f.target.EnsureTenant(context.Background(),
				seed.Tenant{ID: "acme", FirstAdmin: seed.FirstAdmin{Username: "alice"}})
			var conflict *ConflictError
			if !errors.As(err, &conflict) || conflict.Item != (seed.Item{Kind: seed.KindTenant, Tenant: "acme"}) {
				t.Fatalf("owner %q, %s: err = %v, want *ConflictError for tenant acme", owner, status, err)
			}
			if f.onboard.req != nil {
				t.Fatalf("owner %q, %s: a conflicting tenant was onboarded", owner, status)
			}
			if err := f.target.Remove(context.Background(), conflict.Item); err != nil || len(f.tenants.undone) != 0 {
				t.Fatalf("owner %q, %s: Remove = %v, undone %v; want the tenant left alone", owner, status, err, f.tenants.undone)
			}
		}
	}
}

func TestEnsureTenantOnboardsItsOwnProvisioningTenantAgain(t *testing.T) {
	f := newFixture(t)
	f.tenants.ids, f.tenants.owner, f.tenants.status = []string{"acme"}, "firstboot-seed/d1", tenant.StatusProvisioning
	created, _, err := f.target.EnsureTenant(context.Background(),
		seed.Tenant{ID: "acme", FirstAdmin: seed.FirstAdmin{Username: "alice"}})
	if err != nil || !created || f.onboard.req == nil || f.onboard.req.CreateOwner != "firstboot-seed/d1" {
		t.Fatalf("EnsureTenant = %v, %v (onboarded %+v); want it onboarded under the seed's owner", created, err, f.onboard.req)
	}
}

// A refusal about the seed's own tenant never reports ItemExisted, so the
// rollback removes the tenant.
func TestEnsureTenantFailureOnItsOwnTenantIsNotAConflict(t *testing.T) {
	for name, arrange := range map[string]func(*fixture){
		"no admin":          func(f *fixture) {},
		"suspended":         func(f *fixture) { f.tenants.status = tenant.StatusSuspended },
		"onboarding failed": func(f *fixture) { f.tenants.status = tenant.StatusProvisioning; f.onboard.err = errInjected },
	} {
		f := newFixture(t)
		f.tenants.ids, f.tenants.owner = []string{"acme"}, "firstboot-seed/d1"
		arrange(f)
		_, _, err := f.target.EnsureTenant(context.Background(),
			seed.Tenant{ID: "acme", FirstAdmin: seed.FirstAdmin{Username: "alice"}})
		var existed seed.ExistedError
		if err == nil || errors.As(err, &existed) {
			t.Fatalf("%s: err = %v, want an error that does not report ItemExisted", name, err)
		}
	}
}

func TestTenantWritesNeedTheSeedsDigest(t *testing.T) {
	f := newFixture(t)
	f.target.Digest = ""
	if _, _, err := f.target.EnsureTenant(context.Background(), seed.Tenant{ID: "acme"}); !errors.Is(err, errNoDigest) {
		t.Fatalf("EnsureTenant: err = %v", err)
	}
	if err := f.target.Remove(context.Background(), seed.Item{Kind: seed.KindTenant, Tenant: "acme"}); !errors.Is(err, errNoDigest) {
		t.Fatalf("Remove: err = %v", err)
	}
	if f.onboard.req != nil || len(f.tenants.undone) != 0 {
		t.Fatal("a target with no digest wrote")
	}
}

func TestEnsureTenantPassesOnServiceFailures(t *testing.T) {
	f := newFixture(t)
	f.tenants.getErr = errInjected
	if _, _, err := f.target.EnsureTenant(context.Background(), seed.Tenant{ID: "acme"}); !errors.Is(err, errInjected) {
		t.Fatalf("tenant read failure: err = %v", err)
	}
	f = newFixture(t)
	f.onboard.err = errInjected
	created, _, err := f.target.EnsureTenant(context.Background(), seed.Tenant{ID: "acme"})
	if !errors.Is(err, errInjected) || created {
		t.Fatalf("onboarding failure: created %v, err = %v", created, err)
	}
}

func TestEnsureRoleCreatesAnAbsentRoleInItsTenant(t *testing.T) {
	f := newFixture(t)
	created, err := f.target.EnsureRole(context.Background(), "acme", seed.Role{Name: "reader", Permissions: []string{"db:read", "db:list"}})
	if err != nil || !created {
		t.Fatalf("EnsureRole = %v, %v; want created", created, err)
	}
	req := f.roles.created[0]
	if req.Name != "reader" || req.TenantID != "acme" ||
		!slices.Equal(req.Permissions, []permission.Permission{"db:read", "db:list"}) {
		t.Fatalf("create request = %+v", req)
	}
}

func TestEnsureRoleAcceptsAnExistingRoleWithTheSamePermissions(t *testing.T) {
	f := newFixture(t)
	f.roles.roles["acme/reader"] = &role.Role{ID: "r1", Name: "reader", Permissions: []permission.Permission{"db:list", "db:read", "db:read"}}
	created, err := f.target.EnsureRole(context.Background(), "acme", seed.Role{Name: "reader", Permissions: []string{"db:read", "db:list"}})
	if err != nil || created || len(f.roles.created) != 0 {
		t.Fatalf("EnsureRole = %v, %v (creates %d); want an unchanged role", created, err, len(f.roles.created))
	}
}

func TestEnsureRoleRefusesAnExistingRoleWithOtherPermissions(t *testing.T) {
	f := newFixture(t)
	f.roles.roles["acme/reader"] = &role.Role{ID: "r1", Name: "reader", Permissions: []permission.Permission{"db:write"}}
	_, err := f.target.EnsureRole(context.Background(), "acme", seed.Role{Name: "reader", Permissions: []string{"db:read"}})
	var conflict *ConflictError
	if !errors.As(err, &conflict) || conflict.Item != (seed.Item{Kind: seed.KindRole, Tenant: "acme", Name: "reader"}) {
		t.Fatalf("err = %v, want *ConflictError for role acme/reader", err)
	}
}

func TestEnsureRolePassesOnServiceFailures(t *testing.T) {
	f := newFixture(t)
	f.roles.getErr = errInjected
	if _, err := f.target.EnsureRole(context.Background(), "acme", seed.Role{Name: "reader"}); !errors.Is(err, errInjected) {
		t.Fatalf("role read failure: err = %v", err)
	}
	f = newFixture(t)
	f.roles.createErr = errInjected
	created, err := f.target.EnsureRole(context.Background(), "acme", seed.Role{Name: "reader", Permissions: []string{"db:read"}})
	if !errors.Is(err, errInjected) || created {
		t.Fatalf("role create failure: created %v, err = %v", created, err)
	}
}

func TestEnsureReportsAnItemAnotherWriterCreatedFirstAsExisted(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	f.onboard.err = errInjected
	f.onboard.race = func() { f.tenants.ids = append(f.tenants.ids, "acme") }
	_, _, terr := f.target.EnsureTenant(ctx, seed.Tenant{ID: "acme"})

	f = newFixture(t)
	f.roles.createErr = errInjected
	f.roles.race = func() { f.roles.roles["acme/reader"] = &role.Role{ID: "theirs", Name: "reader"} }
	_, rerr := f.target.EnsureRole(ctx, "acme", seed.Role{Name: "reader", Permissions: []string{"db:read"}})

	f = newFixture(t)
	f.databases.createErr = errInjected
	f.databases.race = func() { f.databases.dbs["acme/orders"] = true }
	_, derr := f.target.EnsureDatabase(ctx, "acme", seed.Database{Name: "orders"})

	for name, err := range map[string]error{"tenant": terr, "role": rerr, "database": derr} {
		var conflict *ConflictError
		var existed seed.ExistedError
		if !errors.As(err, &conflict) || !errors.As(err, &existed) || !existed.ItemExisted() {
			t.Errorf("%s: err = %v, want a *ConflictError that reports ItemExisted", name, err)
		}
	}
}

func TestEnsureRefusalOfAnExistingItemReportsItemExisted(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	f.roles.roles["acme/reader"] = &role.Role{ID: "theirs", Name: "reader", Permissions: []permission.Permission{"db:write"}}
	_, err := f.target.EnsureRole(ctx, "acme", seed.Role{Name: "reader", Permissions: []string{"db:read"}})
	var existed seed.ExistedError
	if !errors.As(err, &existed) || !existed.ItemExisted() {
		t.Fatalf("err = %v, want an error that reports ItemExisted", err)
	}
}

func TestExistsProbesEachKind(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	f.tenants.ids = []string{"acme"}
	f.roles.roles["acme/reader"] = &role.Role{ID: "r1", Name: "reader"}
	f.roles.roles["acme/writer"] = &role.Role{ID: "r2", Name: "writer"}
	f.users.users["acme/alice"] = &user.User{ID: 1, RoleIDs: []string{"r1"}}
	f.databases.dbs["acme/orders"] = true
	cases := map[seed.Item]bool{
		{Kind: seed.KindTenant, Tenant: "acme"}:                                    true,
		{Kind: seed.KindTenant, Tenant: "globex"}:                                  false,
		{Kind: seed.KindRole, Tenant: "acme", Name: "reader"}:                      true,
		{Kind: seed.KindRole, Tenant: "acme", Name: "admin"}:                       false,
		{Kind: seed.KindAssignment, Tenant: "acme", Name: "alice", Role: "reader"}: true,
		{Kind: seed.KindAssignment, Tenant: "acme", Name: "alice", Role: "writer"}: false,
		{Kind: seed.KindAssignment, Tenant: "acme", Name: "alice", Role: "nope"}:   false,
		{Kind: seed.KindAssignment, Tenant: "acme", Name: "bob", Role: "reader"}:   false,
		{Kind: seed.KindDatabase, Tenant: "acme", Name: "orders"}:                  true,
		{Kind: seed.KindDatabase, Tenant: "acme", Name: "ledger"}:                  false,
	}
	for it, want := range cases {
		got, err := f.target.Exists(ctx, it)
		if err != nil || got != want {
			t.Errorf("Exists(%v) = %v, %v; want %v", it, got, err, want)
		}
	}
	if _, err := f.target.Exists(ctx, seed.Item{Kind: "widget", Tenant: "acme"}); err == nil {
		t.Error("Exists of an unknown kind succeeded")
	}
	f.databases.getErr = errInjected
	if _, err := f.target.Exists(ctx, seed.Item{Kind: seed.KindDatabase, Tenant: "acme", Name: "orders"}); !errors.Is(err, errInjected) {
		t.Errorf("Exists on a read failure: err = %v", err)
	}
}

func TestEnsureAssignmentGrantsTheRoleOnceTheAdminAppears(t *testing.T) {
	f := newFixture(t)
	f.roles.roles["acme/reader"] = &role.Role{ID: "r1", Name: "reader"}
	f.users.users["acme/alice"] = &user.User{ID: 7, RoleIDs: []string{"admin"}}
	f.users.late["acme/alice"] = 2
	created, err := f.target.EnsureAssignment(context.Background(), "acme", seed.Assignment{Username: "alice", Role: "reader"})
	if err != nil || !created {
		t.Fatalf("EnsureAssignment = %v, %v; want created", created, err)
	}
	if len(f.users.updates) != 1 || f.users.updates[0].ID != 7 ||
		!slices.Equal(f.users.updates[0].RoleIDs, []string{"admin", "r1"}) {
		t.Fatalf("updates = %+v, want user 7 with roles [admin r1]", f.users.updates)
	}
	if !slices.Equal(f.users.users["acme/alice"].RoleIDs, []string{"admin"}) {
		t.Fatal("the assignment changed the user's role slice in place")
	}
}

func TestEnsureAssignmentLeavesAHeldRole(t *testing.T) {
	f := newFixture(t)
	f.target.UserWait = 0 // the default wait
	f.roles.roles["acme/reader"] = &role.Role{ID: "r1", Name: "reader"}
	f.users.users["acme/alice"] = &user.User{ID: 7, RoleIDs: []string{"r1"}}
	created, err := f.target.EnsureAssignment(context.Background(), "acme", seed.Assignment{Username: "alice", Role: "reader"})
	if err != nil || created || len(f.users.updates) != 0 {
		t.Fatalf("EnsureAssignment = %v, %v (updates %d); want unchanged", created, err, len(f.users.updates))
	}
}

func TestEnsureAssignmentGivesUpOnAnAdminThatNeverAppears(t *testing.T) {
	f := newFixture(t)
	f.target.UserWait = time.Millisecond
	f.roles.roles["acme/reader"] = &role.Role{ID: "r1", Name: "reader"}
	_, err := f.target.EnsureAssignment(context.Background(), "acme", seed.Assignment{Username: "alice", Role: "reader"})
	var notFound *user.UserNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("err = %v, want *user.UserNotFoundError", err)
	}
}

func TestEnsureAssignmentStopsWaitingWhenTheContextEnds(t *testing.T) {
	f := newFixture(t)
	f.target.UserWait = time.Hour
	f.roles.roles["acme/reader"] = &role.Role{ID: "r1", Name: "reader"}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := f.target.EnsureAssignment(ctx, "acme", seed.Assignment{Username: "alice", Role: "reader"})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
}

func TestEnsureAssignmentPassesOnServiceFailures(t *testing.T) {
	ctx := context.Background()
	a := seed.Assignment{Username: "alice", Role: "reader"}

	f := newFixture(t)
	if _, err := f.target.EnsureAssignment(ctx, "acme", a); !isRoleNotFound(err) {
		t.Fatalf("absent role: err = %v, want a role not-found error", err)
	}

	f = newFixture(t)
	f.roles.roles["acme/reader"] = &role.Role{ID: "r1"}
	f.users.getErr = errInjected
	if _, err := f.target.EnsureAssignment(ctx, "acme", a); !errors.Is(err, errInjected) {
		t.Fatalf("user read failure: err = %v", err)
	}

	f = newFixture(t)
	f.roles.roles["acme/reader"] = &role.Role{ID: "r1"}
	f.users.users["acme/alice"] = &user.User{ID: 7}
	f.users.updateErr = errInjected
	if created, err := f.target.EnsureAssignment(ctx, "acme", a); !errors.Is(err, errInjected) || created {
		t.Fatalf("user update failure: created %v, err = %v", created, err)
	}
}

func TestEnsureDatabaseCreatesAnAbsentDatabaseInItsTenant(t *testing.T) {
	f := newFixture(t)
	f.databases.dbs["globex/orders"] = true // the same name in another tenant
	created, err := f.target.EnsureDatabase(context.Background(), "acme", seed.Database{Name: "orders"})
	if err != nil || !created {
		t.Fatalf("EnsureDatabase = %v, %v; want created", created, err)
	}
	if len(f.databases.created) != 1 || f.databases.created[0] != (database.DatabaseConfig{TenantID: "acme", Name: "orders"}) ||
		!f.databases.dbs["acme/orders"] {
		t.Fatalf("created = %+v", f.databases.created)
	}
	created, err = f.target.EnsureDatabase(context.Background(), "acme", seed.Database{Name: "orders"})
	if err != nil || created || len(f.databases.created) != 1 {
		t.Fatalf("second EnsureDatabase = %v, %v; want unchanged", created, err)
	}
}

func TestEnsureDatabasePassesOnServiceFailures(t *testing.T) {
	f := newFixture(t)
	f.databases.getErr = errInjected
	if _, err := f.target.EnsureDatabase(context.Background(), "acme", seed.Database{Name: "orders"}); !errors.Is(err, errInjected) {
		t.Fatalf("database read failure: err = %v", err)
	}
	f = newFixture(t)
	f.databases.createErr = errInjected
	if created, err := f.target.EnsureDatabase(context.Background(), "acme", seed.Database{Name: "orders"}); !errors.Is(err, errInjected) || created {
		t.Fatalf("database create failure: created %v, err = %v", created, err)
	}
}

func TestInitialisedTenantsOmitsTheSystemTenant(t *testing.T) {
	f := newFixture(t)
	f.tenants.ids = []string{tenantid.System, "initech"}
	got, err := f.target.InitialisedTenants(context.Background())
	if err != nil || !slices.Equal(got, []string{"initech"}) {
		t.Fatalf("InitialisedTenants = %v, %v; want [initech]", got, err)
	}
	f.tenants.ids = []string{tenantid.System}
	if got, err := f.target.InitialisedTenants(context.Background()); err != nil || len(got) != 0 {
		t.Fatalf("system tenant only: InitialisedTenants = %v, %v; want none", got, err)
	}
	f.tenants.listErr = errInjected
	if _, err := f.target.InitialisedTenants(context.Background()); !errors.Is(err, errInjected) {
		t.Fatalf("list failure: err = %v", err)
	}
}

// ownTenant serves id as a tenant this fixture's seed created.
func (f *fixture) ownTenant(id string) {
	f.tenants.ids, f.tenants.owner = []string{id}, "firstboot-seed/d1"
}

func TestRemoveTenantUndoesItsCreate(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	if err := f.target.Remove(ctx, seed.Item{Kind: seed.KindTenant, Tenant: "acme"}); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if !slices.Equal(f.tenants.undone, []string{"acme"}) {
		t.Fatalf("undone = %v, want [acme]", f.tenants.undone)
	}
	if f.tenants.undoOwner != "firstboot-seed/d1" {
		t.Fatalf("the undo was limited to owner %q, want the seed's", f.tenants.undoOwner)
	}
	f.tenants.undoErr = tenant.ErrTenantNotFound
	if err := f.target.Remove(ctx, seed.Item{Kind: seed.KindTenant, Tenant: "acme"}); err != nil {
		t.Fatalf("absent tenant: %v", err)
	}
	f.tenants.undoErr = errInjected
	if err := f.target.Remove(ctx, seed.Item{Kind: seed.KindTenant, Tenant: "acme"}); !errors.Is(err, errInjected) {
		t.Fatalf("undo failure: err = %v", err)
	}
}

func TestRemoveRoleDeletesItOnlyWhenPresent(t *testing.T) {
	ctx := context.Background()
	item := seed.Item{Kind: seed.KindRole, Tenant: "acme", Name: "reader"}
	f := newFixture(t)
	f.ownTenant("acme")
	if err := f.target.Remove(ctx, item); err != nil || len(f.roles.deleted) != 0 {
		t.Fatalf("absent role: err %v, deleted %v", err, f.roles.deleted)
	}
	f.roles.roles["acme/reader"] = &role.Role{ID: "r1"}
	if err := f.target.Remove(ctx, item); err != nil || !slices.Equal(f.roles.deleted, []string{"r1"}) {
		t.Fatalf("present role: err %v, deleted %v", err, f.roles.deleted)
	}
	f.roles.deleteErr = &role.RoleNotFoundError{ID: "r1"}
	if err := f.target.Remove(ctx, item); err != nil {
		t.Fatalf("role gone before its delete: %v", err)
	}
	f.roles.deleteErr = errInjected
	if err := f.target.Remove(ctx, item); !errors.Is(err, errInjected) {
		t.Fatalf("delete failure: err = %v", err)
	}
	f.roles.getErr = errInjected
	f.roles.deleteErr = nil
	if err := f.target.Remove(ctx, item); !errors.Is(err, errInjected) {
		t.Fatalf("read failure: err = %v", err)
	}
}

func TestRemoveAssignmentRevokesOnlyTheSeedsRole(t *testing.T) {
	ctx := context.Background()
	item := seed.Item{Kind: seed.KindAssignment, Tenant: "acme", Name: "alice", Role: "reader"}

	f := newFixture(t)
	f.ownTenant("acme")
	if err := f.target.Remove(ctx, item); err != nil {
		t.Fatalf("absent user: %v", err)
	}
	f.users.users["acme/alice"] = &user.User{ID: 7, RoleIDs: []string{"admin", "r1"}}
	if err := f.target.Remove(ctx, item); err != nil || len(f.users.updates) != 0 {
		t.Fatalf("absent role: err %v, updates %d", err, len(f.users.updates))
	}
	f.roles.roles["acme/reader"] = &role.Role{ID: "r1"}
	if err := f.target.Remove(ctx, item); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if len(f.users.updates) != 1 || f.users.updates[0].ID != 7 || !slices.Equal(f.users.updates[0].RoleIDs, []string{"admin"}) {
		t.Fatalf("updates = %+v, want user 7 with roles [admin]", f.users.updates)
	}
	if !slices.Equal(f.users.users["acme/alice"].RoleIDs, []string{"admin", "r1"}) {
		t.Fatal("the removal changed the user's role slice in place")
	}

	// A user holding only the seed's role is left an empty, not nil, role
	// set: nil would mean "no change" to UpdateUser.
	f.users.updates = nil
	f.users.users["acme/alice"] = &user.User{ID: 7, RoleIDs: []string{"r1"}}
	if err := f.target.Remove(ctx, item); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if got := f.users.updates[0].RoleIDs; got == nil || len(got) != 0 {
		t.Fatalf("RoleIDs = %#v, want an empty non-nil slice", got)
	}

	f.users.updates = nil
	f.users.users["acme/alice"] = &user.User{ID: 7, RoleIDs: []string{"admin"}}
	if err := f.target.Remove(ctx, item); err != nil || len(f.users.updates) != 0 {
		t.Fatalf("role not held: err %v, updates %d", err, len(f.users.updates))
	}

	f.users.users["acme/alice"] = &user.User{ID: 7, RoleIDs: []string{"r1"}}
	f.users.updateErr = errInjected
	if err := f.target.Remove(ctx, item); !errors.Is(err, errInjected) {
		t.Fatalf("update failure: err = %v", err)
	}
	f.roles.getErr = errInjected
	if err := f.target.Remove(ctx, item); !errors.Is(err, errInjected) {
		t.Fatalf("role read failure: err = %v", err)
	}
	f.users.getErr = errInjected
	if err := f.target.Remove(ctx, item); !errors.Is(err, errInjected) {
		t.Fatalf("user read failure: err = %v", err)
	}
}

func TestRemoveDatabaseDropsItOnlyWhenPresent(t *testing.T) {
	ctx := context.Background()
	item := seed.Item{Kind: seed.KindDatabase, Tenant: "acme", Name: "orders"}
	f := newFixture(t)
	f.ownTenant("acme")
	if err := f.target.Remove(ctx, item); err != nil || len(f.databases.dropped) != 0 {
		t.Fatalf("absent database: err %v, dropped %v", err, f.databases.dropped)
	}
	f.databases.dbs["acme/orders"] = true
	if err := f.target.Remove(ctx, item); err != nil || !slices.Equal(f.databases.dropped, []string{"acme/orders"}) {
		t.Fatalf("present database: err %v, dropped %v", err, f.databases.dropped)
	}
	f.databases.dbs["acme/orders"] = true
	f.databases.dropErr = &database.NotFoundError{Name: "orders"}
	if err := f.target.Remove(ctx, item); err != nil {
		t.Fatalf("database gone before its drop: %v", err)
	}
	f.databases.dropErr = errInjected
	if err := f.target.Remove(ctx, item); !errors.Is(err, errInjected) {
		t.Fatalf("drop failure: err = %v", err)
	}
	f.databases.getErr = errInjected
	if err := f.target.Remove(ctx, item); !errors.Is(err, errInjected) {
		t.Fatalf("read failure: err = %v", err)
	}
}

// tenantItems is one item of every kind in id, each present in f.
func (f *fixture) tenantItems(id string) []seed.Item {
	f.roles.roles[id+"/reader"] = &role.Role{ID: "r1"}
	f.users.users[id+"/alice"] = &user.User{ID: 7, RoleIDs: []string{"admin", "r1"}}
	f.databases.dbs[id+"/orders"] = true
	return []seed.Item{
		{Kind: seed.KindDatabase, Tenant: id, Name: "orders"},
		{Kind: seed.KindAssignment, Tenant: id, Name: "alice", Role: "reader"},
		{Kind: seed.KindRole, Tenant: id, Name: "reader"},
		{Kind: seed.KindTenant, Tenant: id},
	}
}

// requireRemoved checks how many items were removed from f.
func (f *fixture) requireRemoved(t *testing.T, databases, assignments, roles, tenants int) {
	t.Helper()
	if len(f.databases.dropped) != databases || len(f.users.updates) != assignments ||
		len(f.roles.deleted) != roles || len(f.tenants.undone) != tenants {
		t.Fatalf("dropped %v, %d assignments revoked, roles deleted %v, tenants undone %v; want %d, %d, %d, %d",
			f.databases.dropped, len(f.users.updates), f.roles.deleted, f.tenants.undone,
			databases, assignments, roles, tenants)
	}
}

func TestRemoveChangesOnlyATenantTheSeedOwns(t *testing.T) {
	ctx := context.Background()
	for name, tc := range map[string]struct{ id, owner string }{
		"another seed's":               {"acme", "firstboot-seed/other"},
		"unmarked":                     {"acme", ""},
		"the system tenant, unmarked":  {"system", ""},
		"another subsystem's own mark": {"acme", "d1"},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			f.tenants.ids, f.tenants.owner = []string{tc.id}, tc.owner
			for _, item := range f.tenantItems(tc.id) {
				if err := f.target.Remove(ctx, item); err != nil {
					t.Fatalf("Remove(%s): %v", item, err)
				}
			}
			f.requireRemoved(t, 0, 0, 0, 0)
		})
	}
	t.Run("the seed's own", func(t *testing.T) {
		f := newFixture(t)
		f.ownTenant("acme")
		for _, item := range f.tenantItems("acme") {
			if err := f.target.Remove(ctx, item); err != nil {
				t.Fatalf("Remove(%s): %v", item, err)
			}
		}
		f.requireRemoved(t, 1, 1, 1, 1)
	})
}

// What is stored under an absent tenant's id cannot be told to be the
// seed's; only the tenant's own item is passed on, to finish an undo.
func TestRemoveLeavesTheItemsOfAnAbsentTenant(t *testing.T) {
	f := newFixture(t)
	for _, item := range f.tenantItems("acme") {
		if err := f.target.Remove(context.Background(), item); err != nil {
			t.Fatalf("Remove(%s): %v", item, err)
		}
	}
	f.requireRemoved(t, 0, 0, 0, 1)
}

func TestRemoveStopsWhenTheOwnerCannotBeRead(t *testing.T) {
	f := newFixture(t)
	f.ownTenant("acme")
	f.tenants.getErr = errInjected
	for _, item := range f.tenantItems("acme") {
		if err := f.target.Remove(context.Background(), item); !errors.Is(err, errInjected) {
			t.Fatalf("Remove(%s) = %v, want the read failure", item, err)
		}
	}
	f.requireRemoved(t, 0, 0, 0, 0)
}

func TestRemoveNeedsTheSeedsDigest(t *testing.T) {
	f := newFixture(t)
	f.target.Digest = ""
	f.tenants.ids, f.tenants.owner = []string{"acme"}, "firstboot-seed/"
	for _, item := range f.tenantItems("acme") {
		if err := f.target.Remove(context.Background(), item); !errors.Is(err, errNoDigest) {
			t.Fatalf("Remove(%s) = %v, want errNoDigest", item, err)
		}
	}
	f.requireRemoved(t, 0, 0, 0, 0)
}

// replacedTenants runs replace once GetTenantWithOwner has answered.
type replacedTenants struct {
	Tenants
	replace func()
}

func (r *replacedTenants) GetTenantWithOwner(ctx context.Context, id string) (*tenant.TenantInfo, string, error) {
	info, owner, err := r.Tenants.GetTenantWithOwner(ctx, id)
	r.replace()
	return info, owner, err
}

// A tenant another caller creates between the owner read and the undo is
// left as it is, by the real tenant service.
func TestRemoveLeavesATenantCreatedAfterTheOwnerRead(t *testing.T) {
	ctx := context.Background()
	store := kvstore.NewMemoryKVStore()
	svc, err := tenant.NewKVTenantService(store, nil)
	if err != nil {
		t.Fatal(err)
	}
	noAdmin := tenant.WithFirstAdmin(tenant.FirstAdminBinderFunc(func(context.Context, *tenant.TenantInfo) error { return nil }))
	create := func(opts ...tenant.CreateTenantOption) {
		t.Helper()
		if _, err := svc.CreateTenant(ctx, "acme", "Acme", tenant.IsolationPrefix, append(opts, noAdmin)...); err != nil {
			t.Fatal(err)
		}
	}
	create(tenant.WithCreateOwner("firstboot-seed/d1"))

	f := newFixture(t)
	var foreign *tenant.TenantInfo
	f.target.Tenants = &replacedTenants{Tenants: svc.(Tenants), replace: func() {
		if err := store.Delete(ctx, tenant.MetadataKey("acme")); err != nil {
			t.Fatal(err)
		}
		create()
		if foreign, err = svc.GetTenant(ctx, "acme"); err != nil {
			t.Fatal(err)
		}
	}}
	if err := f.target.Remove(ctx, seed.Item{Kind: seed.KindTenant, Tenant: "acme"}); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	got, err := svc.GetTenant(ctx, "acme")
	if err != nil || !reflect.DeepEqual(got, foreign) {
		t.Fatalf("tenant = %+v, %v; want the other caller's %+v unchanged", got, err, foreign)
	}
}

func TestRemoveRefusesAnUnknownKind(t *testing.T) {
	f := newFixture(t)
	err := f.target.Remove(context.Background(), seed.Item{Kind: "widget", Tenant: "acme"})
	if err == nil || !strings.Contains(err.Error(), `"widget"`) {
		t.Fatalf("err = %v, want an unknown-kind error", err)
	}
}
