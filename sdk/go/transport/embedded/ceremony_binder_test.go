// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package embedded

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
)

var errCeremonyExpired = errors.New("tenant service context expired")

// ceremonyBinder ignores the request's context, as a binder holding a
// cached tenant service context does, and hands back that context with
// the given ceremony check (none when check is nil).
func ceremonyBinder(calls *atomic.Int32, check auth.CeremonyCheck) ContextBinder {
	return func(context.Context) (context.Context, error) {
		calls.Add(1)
		id := auth.NewTenantServiceCeremony("xkms", "acme", []string{"users:read", "users:enable", "users:record_login"})
		ctx := auth.WithIdentity(acmeCtx(), id)
		if check != nil {
			ctx = auth.WithCeremonyCheck(ctx, check)
		}
		return ctx, nil
	}
}

var ceremonyBinderMethods = []string{"GetUser", "GetUserByEmail", "ActivatePending", "RecordLogin"}

// TestCeremonyBinder_ExpiredContextIsRefused: a request with no identity
// whose binder supplies a tenant service context past its lifetime is
// refused on every ceremony operation, with or without a request context.
func TestCeremonyBinder_ExpiredContextIsRefused(t *testing.T) {
	var runs atomic.Int32
	tr, _ := newBinderTransport(t, WithContextBinder(ceremonyBinder(&runs,
		func(context.Context) error { return errCeremonyExpired })))
	for _, in := range []context.Context{context.Background(), nil} {
		for _, method := range ceremonyBinderMethods {
			if _, err := tr.admit(in, method); !errors.Is(err, errCeremonyExpired) {
				t.Errorf("admit(%s, nil ctx=%v) = %v; want the lifetime refusal", method, in == nil, err)
			}
		}
	}
	if runs.Load() == 0 {
		t.Fatal("the binder never ran")
	}
}

// TestCeremonyBinder_MissingCheckIsRefused: a binder-supplied tenant
// service context with no ceremony check gets ErrCeremonyCheckMissing.
func TestCeremonyBinder_MissingCheckIsRefused(t *testing.T) {
	var runs atomic.Int32
	tr, _ := newBinderTransport(t, WithContextBinder(ceremonyBinder(&runs, nil)))
	for _, method := range ceremonyBinderMethods {
		if _, err := tr.admit(context.Background(), method); !errors.Is(err, auth.ErrCeremonyCheckMissing) {
			t.Errorf("admit(%s) = %v; want ErrCeremonyCheckMissing", method, err)
		}
	}
}

// TestCeremonyBinder_LiveContextRunsOnlyTheCeremonySet: a live, checked
// binder-supplied context reaches the ceremony operations, re-checked on
// each call, and nothing else.
func TestCeremonyBinder_LiveContextRunsOnlyTheCeremonySet(t *testing.T) {
	var runs, checks atomic.Int32
	// A ceremony call needs the authorization middleware (it is refused
	// without one: TestCeremonyAdmit_RefusedWithoutAuthMiddleware).
	tr, _ := newBinderTransport(t, WithContextBinder(ceremonyBinder(&runs,
		func(context.Context) error { checks.Add(1); return nil })),
		WithAuthMiddleware(authmw.New(&recordingAuthorizer{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)))))
	for _, method := range ceremonyBinderMethods {
		before := checks.Load()
		bctx, err := tr.admit(context.Background(), method)
		if err != nil {
			t.Fatalf("admit(%s) = %v; want admitted", method, err)
		}
		if !auth.IsTenantServiceCeremony(auth.IdentityFromContext(bctx)) {
			t.Errorf("admit(%s) did not return the bound ceremony context", method)
		}
		if checks.Load() == before {
			t.Errorf("admit(%s) did not run the ceremony check on the bound context", method)
		}
	}
	for _, method := range []string{"UpdateUser", "EnableUser", "AddCertBinding", "Put", "CeremonyStatus"} {
		if _, err := tr.admit(context.Background(), method); !errors.Is(err, auth.ErrCeremonyOperationRefused) {
			t.Errorf("admit(%s) = %v; want ErrCeremonyOperationRefused", method, err)
		}
	}
}

// TestCeremonyBinder_NilAndIdentitylessNeverPanic: a nil request context,
// or a binder that supplies no identity, is decided by the transport's
// own rules and never panics.
func TestCeremonyBinder_NilAndIdentitylessNeverPanic(t *testing.T) {
	var runs atomic.Int32
	tr, _ := newBinderTransport(t, WithContextBinder(func(ctx context.Context) (context.Context, error) {
		runs.Add(1)
		if ctx == nil {
			return context.Background(), nil
		}
		return ctx, nil
	}))
	for _, in := range []context.Context{context.Background(), nil} {
		for _, method := range append([]string{"UpdateUser"}, ceremonyBinderMethods...) {
			if _, err := tr.admit(in, method); err != nil {
				t.Errorf("admit(%s, nil ctx=%v) = %v; want nil", method, in == nil, err)
			}
		}
	}
}
