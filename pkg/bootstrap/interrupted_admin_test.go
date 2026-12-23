package bootstrap

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/firstboot"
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
