package user

import (
	"context"
	"errors"
	"testing"
	"time"
)

// TestUpdateUser_LastAuthOnlyRefusesANonActiveAccount: the login record
// re-checks the lifecycle on the record its conditional commit swaps
// against. A caller that read the account active, then lost a suspend or a
// disable before its write, is refused with *AccountNotActiveError and the
// mark is not moved.
func TestUpdateUser_LastAuthOnlyRefusesANonActiveAccount(t *testing.T) {
	for name, to := range map[string]Lifecycle{
		"suspended": LifecycleSuspended,
		"disabled":  LifecycleDisabled,
		"locked":    LifecycleLocked,
	} {
		t.Run(name, func(t *testing.T) {
			svc := newTestStore(t)
			ctx := context.Background()
			u := createTestUser(t, svc, "login-"+name, "")
			read, err := svc.GetUser(ctx, u.ID)
			if err != nil {
				t.Fatalf("GetUser: %v", err)
			}
			if !read.Lifecycle.CanAuthenticate() {
				t.Fatalf("precondition: %s is %s, want active", read.Username, read.Lifecycle)
			}
			// The lifecycle change lands between the caller's check and its write.
			if _, err := svc.UpdateUser(ctx, &UpdateUserRequest{ID: u.ID, Lifecycle: to}); err != nil {
				t.Fatalf("move to %s: %v", to, err)
			}
			at := time.Now().UTC()
			_, err = svc.UpdateUser(ctx, &UpdateUserRequest{ID: u.ID, LastAuth: &at})
			var notActive *AccountNotActiveError
			if !errors.As(err, &notActive) || notActive.ID != u.ID || notActive.Lifecycle != to {
				t.Fatalf("LastAuth-only update = %v (%T); want *AccountNotActiveError for %s", err, err, to)
			}
			after, err := svc.GetUser(ctx, u.ID)
			if err != nil {
				t.Fatalf("GetUser after: %v", err)
			}
			if after.LastAuth != nil {
				t.Fatalf("LastAuth = %v; a refused login record moved the mark", *after.LastAuth)
			}
		})
	}
}
