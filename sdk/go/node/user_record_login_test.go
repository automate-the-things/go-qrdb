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

package node_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// loginRecorder is the embedded user client's activation and login write.
type loginRecorder interface {
	ActivatePending(ctx context.Context, userID uint64) (*transport.User, error)
	RecordLogin(ctx context.Context, userID uint64, at time.Time) error
}

// newLoginRecorder starts a node whose service principal holds perms, and
// returns the principal's context and the node's embedded user client.
func newLoginRecorder(t *testing.T, prefix string, perms ...permission.Permission) (context.Context, *node.Node, loginRecorder) {
	t.Helper()
	principal := uniquePrincipal(prefix)
	permission.RegisterRoleGrant(principal, perms...)
	n, _, _ := newDelegatingNodeWithTrail(t, principal)
	users, ok := n.Client().Users().(loginRecorder)
	if !ok {
		t.Fatalf("the embedded user client %T does not record a login", n.Client().Users())
	}
	ctx, err := n.ServiceContext(context.Background())
	if err != nil {
		t.Fatalf("ServiceContext: %v", err)
	}
	return ctx, n, users
}

// systemUser creates a user of the system tenant in lifecycle lc, directly on
// the node's user service.
func systemUser(t *testing.T, n *node.Node, name string, lc user.Lifecycle) *user.User {
	t.Helper()
	u, err := n.Services().User.CreateUser(tenant.WithTenantID(context.Background(), tenantid.System), &user.CreateUserRequest{
		Username: name, Email: name + "@login.test", Name: "Name " + name,
		TenantID: tenantid.System, Lifecycle: lc, AuthMethods: []string{"webauthn"},
	})
	if err != nil {
		t.Fatalf("CreateUser %s: %v", name, err)
	}
	return u
}

// storedUser reads the system tenant's user id from the node's user service.
func storedUser(t *testing.T, n *node.Node, id uint64) *user.User {
	t.Helper()
	u, err := n.Services().User.GetUser(tenant.WithTenantID(context.Background(), tenantid.System), id)
	if err != nil {
		t.Fatalf("GetUser %d: %v", id, err)
	}
	return u
}

// TestRecordLogin_WritesLastAuthAlone: RecordLogin raises LastAuth, stores no
// time later than the server's and changes no other field; ActivatePending
// moves a pending account to active once.
func TestRecordLogin_WritesLastAuthAlone(t *testing.T) {
	ctx, n, users := newLoginRecorder(t, "recordlogin", permission.UsersEnable, permission.UsersRecordLogin)

	before := systemUser(t, n, "recorded", user.LifecyclePending)
	activated, err := users.ActivatePending(ctx, before.ID)
	if err != nil || activated.Lifecycle != string(user.LifecycleActive) {
		t.Fatalf("ActivatePending = %+v, %v; want an active account", activated, err)
	}
	var notPending *transport.AccountNotPendingError
	if _, err := users.ActivatePending(ctx, before.ID); !errors.As(err, &notPending) {
		t.Errorf("a second ActivatePending = %v (%T); want *AccountNotPendingError", err, err)
	}

	at := time.Now().UTC().Truncate(time.Second)
	if err := users.RecordLogin(ctx, before.ID, at); err != nil {
		t.Fatalf("RecordLogin: %v", err)
	}
	after := storedUser(t, n, before.ID)
	if after.LastAuth == nil || !after.LastAuth.Equal(at) {
		t.Fatalf("LastAuth = %v, want %v", after.LastAuth, at)
	}
	if after.Email != before.Email || after.Username != before.Username || after.Name != before.Name ||
		after.Lifecycle != user.LifecycleActive || len(after.AuthMethods) != len(before.AuthMethods) ||
		len(after.RoleIDs) != len(before.RoleIDs) || len(after.CertBindings) != 0 {
		t.Errorf("RecordLogin wrote more than LastAuth: before %+v, after %+v", before, after)
	}

	if err := users.RecordLogin(ctx, before.ID, at.Add(-time.Hour)); err != nil {
		t.Fatalf("RecordLogin(earlier): %v", err)
	}
	if got := storedUser(t, n, before.ID).LastAuth; got == nil || !got.Equal(at) {
		t.Errorf("after an earlier login LastAuth = %v, want %v", got, at)
	}
	if err := users.RecordLogin(ctx, before.ID, time.Now().Add(24*time.Hour)); err != nil {
		t.Fatalf("RecordLogin(future): %v", err)
	}
	if got := storedUser(t, n, before.ID).LastAuth; got == nil || got.Before(at) || got.After(time.Now()) {
		t.Errorf("after a future login LastAuth = %v, want the server's time", got)
	}
}

// TestRecordLogin_Refusals: an account that is not active records no login,
// and users:update does not authorize RecordLogin.
func TestRecordLogin_Refusals(t *testing.T) {
	ctx, n, users := newLoginRecorder(t, "recordloginrefused", permission.UsersRecordLogin)
	for _, lc := range []user.Lifecycle{user.LifecyclePending, user.LifecycleSuspended, user.LifecycleDisabled} {
		created := lc
		if lc == user.LifecycleSuspended { // only an active account is suspended
			created = user.LifecycleActive
		}
		u := systemUser(t, n, "refused-"+string(lc), created)
		if created != lc {
			if err := n.Services().User.SuspendUser(tenant.WithTenantID(context.Background(), tenantid.System), u.ID); err != nil {
				t.Fatalf("SuspendUser: %v", err)
			}
		}
		var notActive *transport.AccountNotActiveError
		if err := users.RecordLogin(ctx, u.ID, time.Now()); !errors.As(err, &notActive) || notActive.ID != u.ID {
			t.Errorf("RecordLogin(%s) = %v (%T); want *AccountNotActiveError", lc, err, err)
		}
		if got := storedUser(t, n, u.ID).LastAuth; got != nil {
			t.Errorf("a refused RecordLogin(%s) wrote LastAuth %v", lc, got)
		}
	}

	ctx, n, users = newLoginRecorder(t, "recordloginungranted", permission.UsersUpdate)
	u := systemUser(t, n, "ungranted", user.LifecycleActive)
	if err := users.RecordLogin(ctx, u.ID, time.Now()); err == nil {
		t.Error("RecordLogin under users:update was admitted")
	}
	if got := storedUser(t, n, u.ID).LastAuth; got != nil {
		t.Errorf("an unauthorized RecordLogin wrote LastAuth %v", got)
	}
}
