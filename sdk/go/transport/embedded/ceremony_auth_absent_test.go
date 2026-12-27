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
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestCeremonyAdmit_RefusedWithoutAuthMiddleware: on a transport with no
// authorization middleware (auth disabled) each ceremony operation is
// refused fail-closed with *CeremonyAuthMiddlewareAbsentError, and no
// handler runs.
func TestCeremonyAdmit_RefusedWithoutAuthMiddleware(t *testing.T) {
	ctx := ceremonyAuditCtx([]string{"users:read", "users:enable", "users:record_login"}, func(context.Context) error { return nil })
	for _, method := range []string{"GetUser", "GetUserByEmail", "ActivatePending", "RecordLogin"} {
		tr, d := newBinderTransport(t)
		_, err := tr.admit(ctx, method)
		var absent *CeremonyAuthMiddlewareAbsentError
		if !errors.As(err, &absent) || absent.Method != method {
			t.Fatalf("admit(%s) = %v (%T); want *CeremonyAuthMiddlewareAbsentError", method, err, err)
		}
		if got := d.handlerCalls(); got != 0 {
			t.Fatalf("admit(%s): handlers reached = %d, want 0", method, got)
		}
	}
}

// TestCeremonyAdmit_NonCeremonyCallerWithoutAuthMiddleware: the refusal is
// the ceremony's alone; an ordinary caller on an auth-disabled transport is
// admitted as before.
func TestCeremonyAdmit_NonCeremonyCallerWithoutAuthMiddleware(t *testing.T) {
	tr, _ := newBinderTransport(t)
	if _, err := tr.admit(acmeCtx(), "GetUser"); err != nil {
		t.Fatalf("admit(GetUser) = %v, want nil", err)
	}
}

// TestRecordLogin_StoreRefusalIsAccountNotActive: when the store's
// LastAuth-only merge finds the account no longer active (a suspend landed
// after RecordLogin's own read), RecordLogin answers
// *transport.AccountNotActiveError naming the state the store saw.
func TestRecordLogin_StoreRefusalIsAccountNotActive(t *testing.T) {
	svc := &mockUserServicer{
		getUserFn: func(_ context.Context, id uint64) (*user.User, error) {
			return &user.User{ID: id, TenantID: "acme", Lifecycle: user.LifecycleActive}, nil
		},
		updateUserFn: func(_ context.Context, req *user.UpdateUserRequest) (*user.User, error) {
			return nil, &user.AccountNotActiveError{ID: req.ID, Lifecycle: user.LifecycleSuspended}
		},
	}
	tr, _ := newBinderTransport(t, WithUserService(svc))
	err := tr.RecordLogin(acmeCtx(), 7, time.Time{})
	var notActive *transport.AccountNotActiveError
	if !errors.As(err, &notActive) || notActive.ID != 7 || notActive.Lifecycle != string(user.LifecycleSuspended) {
		t.Fatalf("RecordLogin = %v (%T); want *transport.AccountNotActiveError for a suspended account", err, err)
	}
}

// TestRecordLogin_DeletingRefusalIsAccountNotActive: a deletion that lands
// between RecordLogin's lifecycle read and its write is refused by the store's
// terminal guard as *user.LifecycleTransitionError out of deleting; the caller
// gets the documented *transport.AccountNotActiveError. A transition error out
// of a non-terminal state is not an account-state answer and passes through.
func TestRecordLogin_DeletingRefusalIsAccountNotActive(t *testing.T) {
	for name, tc := range map[string]struct {
		from      user.Lifecycle
		notActive bool
	}{
		"deleting": {from: user.LifecycleDeleting, notActive: true},
		"active":   {from: user.LifecycleActive, notActive: false},
	} {
		t.Run(name, func(t *testing.T) {
			svc := &mockUserServicer{
				getUserFn: func(_ context.Context, id uint64) (*user.User, error) {
					return &user.User{ID: id, TenantID: "acme", Lifecycle: user.LifecycleActive}, nil
				},
				updateUserFn: func(_ context.Context, req *user.UpdateUserRequest) (*user.User, error) {
					return nil, &user.LifecycleTransitionError{ID: req.ID, From: tc.from, To: tc.from}
				},
			}
			tr, _ := newBinderTransport(t, WithUserService(svc))
			err := tr.RecordLogin(acmeCtx(), 7, time.Time{})
			var notActive *transport.AccountNotActiveError
			if got := errors.As(err, &notActive); got != tc.notActive {
				t.Fatalf("RecordLogin = %v (%T); AccountNotActiveError = %v, want %v", err, err, got, tc.notActive)
			}
			if tc.notActive {
				if notActive.ID != 7 || notActive.Lifecycle != string(user.LifecycleDeleting) {
					t.Fatalf("AccountNotActiveError = %+v; want ID 7, Lifecycle deleting", notActive)
				}
				return
			}
			var transition *user.LifecycleTransitionError
			if !errors.As(err, &transition) {
				t.Fatalf("RecordLogin = %v (%T); want the non-terminal *user.LifecycleTransitionError unchanged", err, err)
			}
		})
	}
}
