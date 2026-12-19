// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package node_test

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ceremonyUsers is the embedded user surface the ceremony tests drive,
// beyond what transport.UserClient names.
type ceremonyUsers interface {
	GetUser(ctx context.Context, id uint64) (*transport.User, error)
	GetUserByEmail(ctx context.Context, tenantID, email string) (*transport.User, error)
	UpdateUser(ctx context.Context, req *transport.UpdateUserRequest) (*transport.User, error)
	EnableUser(ctx context.Context, id uint64) error
	SuspendUser(ctx context.Context, id uint64) error
	ActivatePending(ctx context.Context, userID uint64) (*transport.User, error)
	RecordLogin(ctx context.Context, userID uint64, at time.Time) error
	ActivateWithCertBinding(ctx context.Context, userID uint64, thumbprint string, notAfterUnix int64) (*transport.User, error)
	AddCertBinding(ctx context.Context, userID uint64, thumbprint string, notAfterUnix int64) (*transport.User, error)
	ListRoles(ctx context.Context, req *transport.ListRolesRequest) (*transport.ListRolesResponse, error)
	AssignRole(ctx context.Context, userID uint64, roleID string) error
}

// testThumbprint is a canonical SPKI thumbprint (base64url SHA-256) of seed;
// the binding is only stored and compared, so no key is needed.
func testThumbprint(seed string) string {
	sum := sha256.Sum256([]byte(seed))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

// ceremonyNode is a standalone node whose service principal holds every
// permission the tests try, so each refusal is the ceremony set's.
func ceremonyNode(t *testing.T, prefix string) (*node.Node, ceremonyUsers, audit.AuditLogger, string) {
	t.Helper()
	// The ceremony context acts only in a non-strict tenant (owner ruling
	// 1807 item 1), which a FIPS-140 build's strict floor never leaves.
	node.WithoutFIPSFloorForTest(t)
	principal := uniquePrincipal(prefix)
	permission.RegisterRoleGrant(principal,
		permission.UsersRead, permission.UsersUpdate, permission.UsersEnable, permission.UsersDisable,
		permission.UsersDelete, permission.UsersCreate, permission.UsersAddCertBinding, permission.UsersRecordLogin,
		permission.RolesRead, permission.RolesAssign)
	n, _, trail := newDelegatingNodeWithTrail(t, principal)
	users, ok := n.Client().Users().(ceremonyUsers)
	if !ok {
		t.Fatalf("the embedded user client %T lacks a ceremony test method", n.Client().Users())
	}
	return n, users, trail, principal
}

// createCeremonyUser creates a user of tenantID in lifecycle lc, directly on
// the node's user service (not through the ceremony).
func createCeremonyUser(t *testing.T, n *node.Node, tenantID, name string, lc user.Lifecycle) *user.User {
	t.Helper()
	u, err := n.Services().User.CreateUser(tenant.WithTenantID(context.Background(), tenantID), &user.CreateUserRequest{
		Username: name, Email: name + "@" + tenantID + ".test", Name: "Name " + name,
		TenantID: tenantID, Lifecycle: lc, AuthMethods: []string{"webauthn"},
	})
	if err != nil {
		t.Fatalf("CreateUser %s in %s: %v", name, tenantID, err)
	}
	return u
}

func requireCeremonyRefused(t *testing.T, op string, err error) {
	t.Helper()
	var refused *node.CeremonyOperationRefusedError
	if !errors.As(err, &refused) || !errors.Is(err, node.ErrCeremonyOperationRefused) || refused.Method != op {
		t.Errorf("%s = %v (%T); want *CeremonyOperationRefusedError for %s", op, err, err, op)
	}
}

// TestTenantServiceCeremony_Operations proves, standalone, the ceremony set
// end to end: read by id and by email (the ceremony view only), the
// conditional activations on pending users only, and every write outside
// the set refused with the stored user unchanged.
func TestTenantServiceCeremony_Operations(t *testing.T) {
	n, users, trail, principal := ceremonyNode(t, "ceremony-ops")
	ctx, err := n.TenantServiceContext(context.Background(), delegatingTenant)
	if err != nil {
		t.Fatalf("TenantServiceContext: %v", err)
	}
	active := createCeremonyUser(t, n, delegatingTenant, "ceremony-active", user.LifecycleActive)
	pending := createCeremonyUser(t, n, delegatingTenant, "ceremony-pending", user.LifecyclePending)
	pendingCert := createCeremonyUser(t, n, delegatingTenant, "ceremony-pending-cert", user.LifecyclePending)
	disabled := createCeremonyUser(t, n, delegatingTenant, "ceremony-disabled", user.LifecycleDisabled)
	suspended := createCeremonyUser(t, n, delegatingTenant, "ceremony-suspended", user.LifecycleActive)
	if err := n.Services().User.SuspendUser(tenant.WithTenantID(context.Background(), delegatingTenant), suspended.ID); err != nil {
		t.Fatalf("SuspendUser: %v", err)
	}
	foreign := createCeremonyUser(t, n, otherTenant, "ceremony-foreign", user.LifecyclePending)

	// (1) Read by id and by email: the ceremony view, nothing more.
	byEmail, err := users.GetUserByEmail(ctx, delegatingTenant, active.Email)
	if err != nil {
		t.Fatalf("GetUserByEmail: %v", err)
	}
	byID, err := users.GetUser(ctx, active.ID)
	if err != nil {
		t.Fatalf("GetUser: %v", err)
	}
	for _, got := range []*transport.User{byEmail, byID} {
		if got.ID != active.ID || got.Email != active.Email || got.Name != active.Name || got.TenantID != delegatingTenant ||
			got.Lifecycle != string(user.LifecycleActive) || len(got.AuthMethods) != 1 {
			t.Errorf("ceremony read lost a field: %+v", got)
		}
		if got.Username != "" || got.RoleIDs != nil || got.LastAuth != "" || got.CreatedAt != "" || got.Attributes != nil {
			t.Errorf("ceremony read carries more than ID, Email, Name, TenantID, Lifecycle, AuthMethods: %+v", got)
		}
	}

	// Another tenant's user, by id and by email: refused.
	if _, err := users.GetUser(ctx, foreign.ID); err == nil {
		t.Errorf("GetUser of a %s user admitted the %s ceremony", otherTenant, delegatingTenant)
	}
	if _, err := users.GetUserByEmail(ctx, otherTenant, foreign.Email); err == nil {
		t.Errorf("GetUserByEmail in %s admitted the %s ceremony", otherTenant, delegatingTenant)
	}
	if _, err := users.ActivatePending(ctx, foreign.ID); err == nil {
		t.Errorf("ActivatePending of a %s user admitted the %s ceremony", otherTenant, delegatingTenant)
	}

	// (2) ActivatePending: pending to active; refused on any other state.
	got, err := users.ActivatePending(ctx, pending.ID)
	if err != nil || got.Lifecycle != string(user.LifecycleActive) {
		t.Fatalf("ActivatePending(pending) = %+v, %v; want active", got, err)
	}
	for name, id := range map[string]uint64{"active": active.ID, "suspended": suspended.ID, "disabled": disabled.ID, "just-activated": pending.ID} {
		var notPending *transport.AccountNotPendingError
		if _, err := users.ActivatePending(ctx, id); !errors.As(err, &notPending) {
			t.Errorf("ActivatePending(%s) = %v (%T); want *AccountNotPendingError", name, err, err)
		}
	}

	// (3) No credential change: ActivateWithCertBinding is not a ceremony
	// operation, so a pending user stays pending and unbound.
	_, err = users.ActivateWithCertBinding(ctx, pendingCert.ID, testThumbprint(t.Name()+"/pending"), 0)
	requireCeremonyRefused(t, "ActivateWithCertBinding", err)
	stored, err := n.Services().User.GetUser(tenant.WithTenantID(context.Background(), delegatingTenant), pendingCert.ID)
	if err != nil || len(stored.CertBindings) != 0 || stored.Lifecycle != user.LifecyclePending {
		t.Fatalf("after a refused ActivateWithCertBinding: %+v, %v; want pending with no binding", stored, err)
	}

	// A privileged pending target (a pending tenant Admin): read, activate
	// and record a login, as ruling 362 allows, and nothing further.
	admin, err := n.Services().User.CreateUser(tenant.WithTenantID(context.Background(), delegatingTenant), &user.CreateUserRequest{
		Username: "ceremony-admin", Email: "ceremony-admin@" + delegatingTenant + ".test", Name: "Name ceremony-admin",
		TenantID: delegatingTenant, Lifecycle: user.LifecyclePending, AuthMethods: []string{"webauthn"}, RoleIDs: []string{"admin"},
	})
	if err != nil {
		t.Fatalf("CreateUser pending admin: %v", err)
	}
	if got, err := users.GetUser(ctx, admin.ID); err != nil || got.RoleIDs != nil || got.Lifecycle != string(user.LifecyclePending) {
		t.Errorf("GetUser(pending admin) = %+v, %v; want the ceremony view, pending", got, err)
	}
	_, err = users.ActivateWithCertBinding(ctx, admin.ID, testThumbprint(t.Name()+"/admin"), 0)
	requireCeremonyRefused(t, "ActivateWithCertBinding", err)
	_, err = users.AddCertBinding(ctx, admin.ID, testThumbprint(t.Name()+"/admin-add"), 0)
	requireCeremonyRefused(t, "AddCertBinding", err)
	_, err = users.UpdateUser(ctx, &transport.UpdateUserRequest{ID: admin.ID, Email: "taken@" + delegatingTenant + ".test"})
	requireCeremonyRefused(t, "UpdateUser", err)
	requireCeremonyRefused(t, "AssignRole", users.AssignRole(ctx, admin.ID, "security_officer"))
	if got, err := users.ActivatePending(ctx, admin.ID); err != nil || got.Lifecycle != string(user.LifecycleActive) {
		t.Fatalf("ActivatePending(pending admin) = %+v, %v; want active", got, err)
	}
	if err := users.RecordLogin(ctx, admin.ID, time.Now()); err != nil {
		t.Errorf("RecordLogin(admin) = %v", err)
	}
	adminAfter, err := n.Services().User.GetUser(tenant.WithTenantID(context.Background(), delegatingTenant), admin.ID)
	if err != nil || adminAfter.Email != admin.Email || len(adminAfter.CertBindings) != 0 ||
		len(adminAfter.RoleIDs) != len(admin.RoleIDs) || len(adminAfter.AuthMethods) != 1 {
		t.Errorf("the ceremony changed more than the admin's lifecycle and LastAuth: before %+v, after %+v, %v", admin, adminAfter, err)
	}

	// (4) RecordLogin: the LastAuth write alone, on a user of its own tenant.
	login := createCeremonyUser(t, n, delegatingTenant, "ceremony-login", user.LifecycleActive)
	at := time.Now().UTC().Truncate(time.Second)
	if err := users.RecordLogin(ctx, login.ID, at); err != nil {
		t.Fatalf("RecordLogin: %v", err)
	}
	logged, err := n.Services().User.GetUser(tenant.WithTenantID(context.Background(), delegatingTenant), login.ID)
	if err != nil || logged.LastAuth == nil || !logged.LastAuth.Equal(at) {
		t.Fatalf("after RecordLogin: %+v, %v; want LastAuth %v", logged, err, at)
	}
	if logged.Email != login.Email || logged.Username != login.Username || logged.Name != login.Name ||
		logged.Lifecycle != login.Lifecycle || len(logged.AuthMethods) != len(login.AuthMethods) ||
		len(logged.RoleIDs) != len(login.RoleIDs) || len(logged.CertBindings) != 0 {
		t.Errorf("RecordLogin wrote more than LastAuth: before %+v, after %+v", login, logged)
	}
	if err := users.RecordLogin(ctx, foreign.ID, at); err == nil {
		t.Errorf("RecordLogin of a %s user admitted the %s ceremony", otherTenant, delegatingTenant)
	}
	if fu, err := n.Services().User.GetUser(tenant.WithTenantID(context.Background(), otherTenant), foreign.ID); err != nil || fu.LastAuth != nil {
		t.Errorf("a refused RecordLogin wrote the %s user: %+v, %v", otherTenant, fu, err)
	}

	// A future time never pins the mark: it is stored as the server's now.
	future := createCeremonyUser(t, n, delegatingTenant, "ceremony-login-future", user.LifecycleActive)
	if err := users.RecordLogin(ctx, future.ID, time.Now().Add(24*time.Hour)); err != nil {
		t.Fatalf("RecordLogin(future): %v", err)
	}
	if fu, err := n.Services().User.GetUser(tenant.WithTenantID(context.Background(), delegatingTenant), future.ID); err != nil ||
		fu.LastAuth == nil || fu.LastAuth.After(time.Now()) {
		t.Errorf("after RecordLogin(future): %+v, %v; want LastAuth at or before now", fu, err)
	}
	// Only an active account records a login.
	for name, id := range map[string]uint64{"pending": pendingCert.ID, "suspended": suspended.ID, "disabled": disabled.ID} {
		var notActive *transport.AccountNotActiveError
		if err := users.RecordLogin(ctx, id, time.Now()); !errors.As(err, &notActive) || notActive.ID != id {
			t.Errorf("RecordLogin(%s) = %v (%T); want *AccountNotActiveError", name, err, err)
		}
		if u, err := n.Services().User.GetUser(tenant.WithTenantID(context.Background(), delegatingTenant), id); err != nil || u.LastAuth != nil {
			t.Errorf("a refused RecordLogin(%s) wrote LastAuth: %+v, %v", name, u, err)
		}
	}

	// The tenant is fixed at mint: a context re-scoped to another tenant is
	// refused every call, the ceremony set included.
	moved := tenant.WithTenantID(ctx, otherTenant)
	if _, err := users.GetUser(moved, foreign.ID); !errors.Is(err, auth.ErrCeremonyTenantOverridden) {
		t.Errorf("GetUser on a re-scoped context = %v; want ErrCeremonyTenantOverridden", err)
	}
	if _, err := users.GetUser(moved, active.ID); !errors.Is(err, auth.ErrCeremonyTenantOverridden) {
		t.Errorf("GetUser of its own tenant's user on a re-scoped context = %v; want ErrCeremonyTenantOverridden", err)
	}
	if _, err := users.ActivatePending(moved, foreign.ID); !errors.Is(err, auth.ErrCeremonyTenantOverridden) {
		t.Errorf("ActivatePending on a re-scoped context = %v; want ErrCeremonyTenantOverridden", err)
	}

	// Everything else: refused, whatever the principal holds.
	for _, field := range []transport.UpdateUserRequest{
		{ID: active.ID, Email: "moved@" + delegatingTenant + ".test"},
		{ID: active.ID, Username: "renamed"},
		{ID: active.ID, Name: "Renamed"},
		{ID: active.ID, AuthMethods: []string{}},
		{ID: active.ID, Lifecycle: string(user.LifecycleDisabled)},
		{ID: active.ID, LastAuth: time.Now().UTC().Format(time.RFC3339)},
	} {
		req := field
		_, err := users.UpdateUser(ctx, &req)
		requireCeremonyRefused(t, "UpdateUser", err)
	}
	for _, id := range []uint64{suspended.ID, disabled.ID, active.ID} {
		requireCeremonyRefused(t, "EnableUser", users.EnableUser(ctx, id))
	}
	requireCeremonyRefused(t, "SuspendUser", users.SuspendUser(ctx, active.ID))
	_, err = users.AddCertBinding(ctx, active.ID, testThumbprint(t.Name()+"/add"), 0)
	requireCeremonyRefused(t, "AddCertBinding", err)
	_, err = users.ListRoles(ctx, &transport.ListRolesRequest{TenantID: delegatingTenant})
	requireCeremonyRefused(t, "ListRoles", err)
	requireCeremonyRefused(t, "AssignRole", users.AssignRole(ctx, active.ID, "admin"))

	after, err := n.Services().User.GetUser(tenant.WithTenantID(context.Background(), delegatingTenant), active.ID)
	if err != nil {
		t.Fatalf("GetUser after refusals: %v", err)
	}
	if after.Email != active.Email || after.Username != active.Username || after.Name != active.Name ||
		after.Lifecycle != user.LifecycleActive || len(after.AuthMethods) != 1 || after.LastAuth != nil ||
		len(after.CertBindings) != 0 || len(after.RoleIDs) != len(active.RoleIDs) {
		t.Errorf("a refused write changed the user: before %+v, after %+v", active, after)
	}
	sus, err := n.Services().User.GetUser(tenant.WithTenantID(context.Background(), delegatingTenant), suspended.ID)
	if err != nil || sus.Lifecycle != user.LifecycleSuspended {
		t.Errorf("a refused EnableUser moved the suspended user: %+v, %v", sus, err)
	}

	// The trail marks each ceremony decision as one: reading, activating
	// and recording a login.
	for _, perm := range []permission.Permission{permission.UsersRead, permission.UsersEnable, permission.UsersRecordLogin} {
		page, err := trail.Query(context.Background(), audit.Filter{
			TenantID: delegatingTenant, Actor: sdk.ServicePrincipalSubjectPrefix + principal,
			Action: "auth.authorize", Resource: string(perm), Outcome: "success",
		})
		if err != nil || len(page.Events) == 0 {
			t.Fatalf("Query %s decisions = %d events, %v", perm, len(page.Events), err)
		}
		for _, ev := range page.Events {
			if fmt.Sprint(ev.Attributes[auth.PrincipalKindMetadataKey]) != auth.TenantServiceCeremonyKind {
				t.Errorf("ceremony %s decision not marked %s: %+v", perm, auth.TenantServiceCeremonyKind, ev.Attributes)
			}
		}
	}

	// Every refusal reaches the trail, marked as the ceremony's: a method
	// outside the set and a re-scoped tenant alike.
	refusals, err := trail.Query(context.Background(), audit.Filter{
		TenantID: delegatingTenant, Actor: sdk.ServicePrincipalSubjectPrefix + principal, Action: "auth.ceremony",
	})
	if err != nil {
		t.Fatalf("Query ceremony refusals: %v", err)
	}
	seen := map[string]bool{}
	for _, ev := range refusals.Events {
		if fmt.Sprint(ev.Attributes[auth.PrincipalKindMetadataKey]) != auth.TenantServiceCeremonyKind {
			t.Errorf("ceremony refusal not marked %s: %+v", auth.TenantServiceCeremonyKind, ev.Attributes)
		}
		seen[fmt.Sprint(ev.Attributes["method"])] = true
	}
	for _, method := range []string{"ActivateWithCertBinding", "AddCertBinding", "UpdateUser", "EnableUser", "SuspendUser", "AssignRole", "GetUser", "ActivatePending"} {
		if !seen[method] {
			t.Errorf("no audited refusal of %s; refusals seen %v", method, seen)
		}
	}
}

// TestTenantServiceContext_WildcardGrant pins the intersection on a
// wildcard grant: a principal holding users:* gets every ceremony
// permission, named concretely, and nothing past the ceremony set -- the
// context is minted, the ceremony operations run, every other write is still
// refused.
func TestTenantServiceContext_WildcardGrant(t *testing.T) {
	// The ceremony context acts only in a non-strict tenant (owner ruling
	// 1807 item 1), which a FIPS-140 build's strict floor never leaves.
	node.WithoutFIPSFloorForTest(t)
	principal := uniquePrincipal("ceremony-wildcard")
	permission.RegisterRoleGrant(principal, permission.Permission("users:*"))
	n, _, _ := newDelegatingNodeWithTrail(t, principal)
	users, ok := n.Client().Users().(ceremonyUsers)
	if !ok {
		t.Fatalf("the embedded user client %T lacks a ceremony test method", n.Client().Users())
	}
	ctx, err := n.TenantServiceContext(context.Background(), delegatingTenant)
	if err != nil {
		t.Fatalf("TenantServiceContext with users:* = %v; want minted", err)
	}
	got := append([]string(nil), auth.IdentityFromContext(ctx).ScopePermissions...)
	sort.Strings(got)
	want := []string{string(permission.UsersEnable), string(permission.UsersRead), string(permission.UsersRecordLogin)}
	sort.Strings(want)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("ceremony permissions = %v; want exactly %v", got, want)
	}
	pending := createCeremonyUser(t, n, delegatingTenant, "wildcard-pending", user.LifecyclePending)
	if _, err := users.GetUser(ctx, pending.ID); err != nil {
		t.Errorf("GetUser under users:* = %v", err)
	}
	if u, err := users.ActivatePending(ctx, pending.ID); err != nil || u.Lifecycle != string(user.LifecycleActive) {
		t.Errorf("ActivatePending under users:* = %+v, %v", u, err)
	}
	if err := users.RecordLogin(ctx, pending.ID, time.Now()); err != nil {
		t.Errorf("RecordLogin under users:* = %v", err)
	}
	_, err = users.UpdateUser(ctx, &transport.UpdateUserRequest{ID: pending.ID, Name: "Renamed"})
	requireCeremonyRefused(t, "UpdateUser", err)
	requireCeremonyRefused(t, "SuspendUser", users.SuspendUser(ctx, pending.ID))
}

// TestTenantServiceCeremony_RechecksEveryCall proves the context re-verifies
// on every call: a tenant suspended mid-ceremony refuses the next call, and
// a context past its fixed lifetime refuses every call.
func TestTenantServiceCeremony_RechecksEveryCall(t *testing.T) {
	n, users, _, _ := ceremonyNode(t, "ceremony-recheck")
	u := createCeremonyUser(t, n, delegatingTenant, "ceremony-recheck", user.LifecycleActive)

	t.Run("tenant suspended mid-ceremony", func(t *testing.T) {
		ctx, err := n.TenantServiceContext(context.Background(), delegatingTenant)
		if err != nil {
			t.Fatalf("TenantServiceContext: %v", err)
		}
		if _, err := users.GetUser(ctx, u.ID); err != nil {
			t.Fatalf("GetUser before suspension: %v", err)
		}
		suspendedStatus, activeStatus := tenant.StatusSuspended, tenant.StatusActive
		if _, err := n.Services().Tenant.UpdateTenant(context.Background(), delegatingTenant, tenant.TenantPatch{Status: &suspendedStatus}); err != nil {
			t.Fatalf("suspend %s: %v", delegatingTenant, err)
		}
		t.Cleanup(func() {
			_, _ = n.Services().Tenant.UpdateTenant(context.Background(), delegatingTenant, tenant.TenantPatch{Status: &activeStatus})
		})
		var refused *node.TenantServiceContextError
		if _, err := users.GetUser(ctx, u.ID); !errors.As(err, &refused) || refused.TenantID != delegatingTenant {
			t.Fatalf("GetUser after suspension = %v (%T); want *TenantServiceContextError", err, err)
		}
		if _, err := users.ActivatePending(ctx, u.ID); !errors.As(err, &refused) {
			t.Fatalf("ActivatePending after suspension = %v (%T); want *TenantServiceContextError", err, err)
		}
		if _, err := n.Services().Tenant.UpdateTenant(context.Background(), delegatingTenant, tenant.TenantPatch{Status: &activeStatus}); err != nil {
			t.Fatalf("reactivate %s: %v", delegatingTenant, err)
		}
	})

	t.Run("forged marker without a check", func(t *testing.T) {
		forged := auth.WithIdentity(context.Background(), auth.NewTenantServiceCeremony("forged", delegatingTenant, []string{"users:read"}))
		forged = tenant.WithTenantID(forged, delegatingTenant)
		if _, err := users.GetUser(forged, u.ID); !errors.Is(err, auth.ErrCeremonyCheckMissing) {
			t.Fatalf("GetUser on a hand-built ceremony context = %v (%T); want ErrCeremonyCheckMissing", err, err)
		}
	})
}

// TestTenantServiceContext_ReservedIDsRefused proves every reserved id is
// refused before an identity is minted.
func TestTenantServiceContext_ReservedIDsRefused(t *testing.T) {
	n, _, _, _ := ceremonyNode(t, "ceremony-reserved")
	for _, id := range []string{"default", "custodian", "security-officer", "_internal", "a:b"} {
		got, err := n.TenantServiceContext(context.Background(), id)
		var refused *node.TenantServiceContextError
		var reserved *tenant.ReservedTenantIDError
		if got != nil || !errors.As(err, &refused) || !errors.As(err, &reserved) {
			t.Errorf("TenantServiceContext(%q) = %v, %v (%T); want *TenantServiceContextError wrapping *ReservedTenantIDError", id, got, err, err)
		}
	}
}

// requireStrictTenantRefused fails unless err is the strict-isolation
// refusal of the ceremony context for tenantID.
func requireStrictTenantRefused(t *testing.T, op, tenantID string, err error) {
	t.Helper()
	var refused *node.TenantServiceContextError
	if !errors.As(err, &refused) || refused.TenantID != tenantID || !errors.Is(err, node.ErrTenantServiceContextStrictTenant) {
		t.Errorf("%s = %v (%T); want *TenantServiceContextError for %s wrapping ErrTenantServiceContextStrictTenant", op, err, err, tenantID)
	}
}

// makeTenantStrict opts tenantID into strict isolation, a one-way change.
func makeTenantStrict(t *testing.T, n *node.Node, tenantID string) {
	t.Helper()
	auditChainsUnderTenantKeys(t, n)
	if _, err := n.Services().Tenant.UpdateTenant(context.Background(), tenantID, tenant.TenantPatch{IsolationPolicy: tenant.TenantIsolationPolicyStrict}); err != nil {
		t.Fatalf("make %s strict: %v", tenantID, err)
	}
}

// ownKeyAuditRoute is a tenant.AuditRouteProbe reporting every tenant's audit
// chain under the tenant's own key, off the system shard.
type ownKeyAuditRoute struct{}

func (ownKeyAuditRoute) SystemAuditRoute(context.Context, string) (bool, error) { return false, nil }

// auditChainsUnderTenantKeys puts every tenant's audit chain under its own
// key for the tightening to strict, as the strict tightening tests do: a
// standalone node keeps each chain on the system shard under the node key,
// and a strict tenant's every log is under its own key (go-qrdb#1565).
func auditChainsUnderTenantKeys(t *testing.T, n *node.Node) {
	t.Helper()
	wiring, ok := n.Services().Tenant.(tenant.StrictTighteningWiring)
	if !ok {
		t.Fatalf("the node's tenant service %T has no strict tightening wiring", n.Services().Tenant)
	}
	wiring.SetAuditRouteProbe(ownKeyAuditRoute{})
}

// TestTenantServiceContext_StrictTenantRefused pins owner ruling 1807 item 1:
// the ceremony context is refused in a strict-isolation tenant at mint and
// on every call made with a context minted before the tenant became strict,
// while a tenant that is not strict keeps the ceremony set.
func TestTenantServiceContext_StrictTenantRefused(t *testing.T) {
	n, users, _, _ := ceremonyNode(t, "ceremony-strict")
	u := createCeremonyUser(t, n, delegatingTenant, "ceremony-strict", user.LifecycleActive)
	pending := createCeremonyUser(t, n, delegatingTenant, "ceremony-strict-pending", user.LifecyclePending)

	t.Run("refused at mint", func(t *testing.T) {
		makeTenantStrict(t, n, otherTenant)
		got, err := n.TenantServiceContext(context.Background(), otherTenant)
		if got != nil {
			t.Errorf("TenantServiceContext(strict %s) minted a context", otherTenant)
		}
		requireStrictTenantRefused(t, "TenantServiceContext", otherTenant, err)
	})

	ctx, err := n.TenantServiceContext(context.Background(), delegatingTenant)
	if err != nil {
		t.Fatalf("TenantServiceContext(%s, not strict): %v", delegatingTenant, err)
	}
	t.Run("a tenant that is not strict works", func(t *testing.T) {
		if _, err := users.GetUser(ctx, u.ID); err != nil {
			t.Fatalf("GetUser in a tenant that is not strict: %v", err)
		}
		if err := users.RecordLogin(ctx, u.ID, time.Now()); err != nil {
			t.Fatalf("RecordLogin in a tenant that is not strict: %v", err)
		}
	})

	t.Run("refused on the next call once the tenant is strict", func(t *testing.T) {
		makeTenantStrict(t, n, delegatingTenant)
		_, err := users.GetUser(ctx, u.ID)
		requireStrictTenantRefused(t, "GetUser", delegatingTenant, err)
		_, err = users.GetUserByEmail(ctx, delegatingTenant, u.Email)
		requireStrictTenantRefused(t, "GetUserByEmail", delegatingTenant, err)
		_, err = users.ActivatePending(ctx, pending.ID)
		requireStrictTenantRefused(t, "ActivatePending", delegatingTenant, err)
		requireStrictTenantRefused(t, "RecordLogin", delegatingTenant, users.RecordLogin(ctx, u.ID, time.Now()))
		stored, err := n.Services().User.GetUser(tenant.WithTenantID(context.Background(), delegatingTenant), pending.ID)
		if err != nil || stored.Lifecycle != user.LifecyclePending {
			t.Errorf("a refused ActivatePending moved the user: %+v, %v", stored, err)
		}
		_, err = n.TenantServiceContext(context.Background(), delegatingTenant)
		requireStrictTenantRefused(t, "TenantServiceContext after the change", delegatingTenant, err)
	})
}

// TestTenantServiceContext_StrictClusterFloorRefused proves the effective
// policy is read, not the tenant's own setting alone: a strict cluster
// floor refuses the ceremony context in a tenant that inherits it, at mint
// and on the next call of a context minted before the floor was raised.
func TestTenantServiceContext_StrictClusterFloorRefused(t *testing.T) {
	n, users, _, _ := ceremonyNode(t, "ceremony-strict-floor")
	u := createCeremonyUser(t, n, delegatingTenant, "ceremony-strict-floor", user.LifecycleActive)
	ctx, err := n.TenantServiceContext(context.Background(), delegatingTenant)
	if err != nil {
		t.Fatalf("TenantServiceContext under the default floor: %v", err)
	}
	if _, err := users.GetUser(ctx, u.ID); err != nil {
		t.Fatalf("GetUser under the default floor: %v", err)
	}
	setter, ok := n.Services().Tenant.(interface {
		SetClusterIsolationPolicy(context.Context, tenant.ClusterIsolationPolicy) error
	})
	if !ok {
		t.Fatalf("the node's tenant service %T cannot set the cluster isolation floor", n.Services().Tenant)
	}
	auditChainsUnderTenantKeys(t, n)
	if err := setter.SetClusterIsolationPolicy(context.Background(), tenant.ClusterIsolationPolicyStrict); err != nil {
		t.Fatalf("SetClusterIsolationPolicy(strict): %v", err)
	}
	_, err = users.GetUser(ctx, u.ID)
	requireStrictTenantRefused(t, "GetUser under a strict floor", delegatingTenant, err)
	got, err := n.TenantServiceContext(context.Background(), delegatingTenant)
	if got != nil {
		t.Errorf("TenantServiceContext under a strict floor minted a context")
	}
	requireStrictTenantRefused(t, "TenantServiceContext under a strict floor", delegatingTenant, err)
}
