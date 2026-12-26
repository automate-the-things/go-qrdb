package bootstrap

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/firstboot"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// lookupUsers answers GetUserByUsername with left and err; it cannot delete.
type lookupUsers struct {
	firstboot.UserCreator
	left *user.User
	err  error
}

func (u *lookupUsers) GetUserByUsername(context.Context, string, string) (*user.User, error) {
	return u.left, u.err
}

// leftoverUsers is lookupUsers that can delete.
type leftoverUsers struct {
	lookupUsers
	deleteErr error
	deleted   []uint64
}

func (u *leftoverUsers) DeleteUser(_ context.Context, id uint64) error {
	u.deleted = append(u.deleted, id)
	return u.deleteErr
}

func TestDropInterruptedAdmin(t *testing.T) {
	refused := errors.New("refused")
	drop := func(users firstboot.UserCreator) error {
		return dropInterruptedAdmin(context.Background(), Dependencies{Users: users, Logger: discardLogger()}, "acme", "alice")
	}

	left := &leftoverUsers{lookupUsers: lookupUsers{left: &user.User{ID: 7}}}
	if err := drop(left); err != nil || len(left.deleted) != 1 || left.deleted[0] != 7 {
		t.Errorf("leftover account: err = %v, deleted = %v; want account 7 deleted", err, left.deleted)
	}
	none := &leftoverUsers{lookupUsers: lookupUsers{err: &user.UserNotFoundError{}}}
	if err := drop(none); err != nil || len(none.deleted) != 0 {
		t.Errorf("no account: err = %v, deleted = %v; want neither", err, none.deleted)
	}

	unread := &leftoverUsers{lookupUsers: lookupUsers{err: refused}}
	undeletable := &leftoverUsers{lookupUsers: lookupUsers{left: &user.User{ID: 7}}, deleteErr: refused}
	for name, users := range map[string]firstboot.UserCreator{"lookup fails": unread, "delete fails": undeletable} {
		var want *TenantAdminUserCreationError
		if err := drop(users); !errors.As(err, &want) || !errors.Is(err, refused) {
			t.Errorf("%s: err = %v, want *TenantAdminUserCreationError wrapping the cause", name, err)
		}
	}
	if len(unread.deleted) != 0 {
		t.Errorf("deleted %v after a failed lookup", unread.deleted)
	}

	for name, users := range map[string]firstboot.UserCreator{
		"cannot look up": struct{ firstboot.UserCreator }{},
		"cannot delete":  &lookupUsers{left: &user.User{ID: 7}},
	} {
		var want *MissingProvisioningSeamError
		if err := drop(users); !errors.As(err, &want) {
			t.Errorf("%s: err = %v, want *MissingProvisioningSeamError", name, err)
		}
	}
}

// The owner in CreateOptions has the admin an interrupted create left deleted;
// without it, or for a tenant that exists already, the admin is kept.
func TestProvisionTenant_CreateOwnerDropsOnlyAnInterruptedAdmin(t *testing.T) {
	owned := []tenant.CreateTenantOption{tenant.WithCreateOwner("seed/1")}
	for _, tc := range []struct {
		name    string
		opts    []tenant.CreateTenantOption
		exists  bool
		deleted int
	}{
		{"owned create", owned, false, 1},
		{"create without an owner", nil, false, 0},
		{"owned, tenant exists", owned, true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			users := &fakeUsersWithLookup{lookupUser: &user.User{ID: 7}}
			_, err := ProvisionTenant(context.Background(), TenantProvisionConfig{
				AdminUsername: "alice", TenantID: "acme", Isolation: tenant.IsolationPrefix,
				AdminCSRPEM: validAdminCSR(t), CreateOptions: tc.opts,
			}, Dependencies{
				Tenants: &fakeTenants{createAlreadyErr: tc.exists}, Users: users, Roles: &fakeRoles{},
				Signer: &fakeSigner{cert: realCertPEM(t)}, Binder: &fakeBinder{}, Logger: discardLogger(),
				TrustDomain: onboardingTrustDomain,
			})
			if err != nil {
				t.Fatalf("ProvisionTenant: %v", err)
			}
			if len(users.deleteCalls) != tc.deleted || (tc.deleted == 1 && users.deleteCalls[0] != 7) {
				t.Errorf("deleted accounts %v, want %d", users.deleteCalls, tc.deleted)
			}
		})
	}
}
