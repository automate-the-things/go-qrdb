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
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// countingAuthorizer admits everything and counts the decisions it made.
type countingAuthorizer struct{ calls atomic.Int64 }

func (a *countingAuthorizer) Authorize(context.Context, *auth.Identity, string, string) error {
	a.calls.Add(1)
	return nil
}

// TestNilRequest_RefusedTypedBeforeAuthorizing: a nil request to the user
// and role writes and lists is refused with *transport.RequestError wrapping
// *transport.NilRequestError, before any authorization decision is made or
// charged -- not a panic, and not an authorization against a guessed tenant.
func TestNilRequest_RefusedTypedBeforeAuthorizing(t *testing.T) {
	authz := &countingAuthorizer{}
	tr := newExtTransport(t, WithUserService(&mockUserServicer{}), WithRoleService(&mockRoleServicer{}),
		WithAuthMiddleware(middleware.New(authz, middleware.WithRoleResolver(authtest.BuiltInRoles(t)))))
	ctx := auth.WithIdentity(context.Background(), &auth.Identity{Subject: "s", TenantID: tenantid.System})

	calls := map[string]func() error{
		"CreateUser": func() error { _, err := tr.CreateUser(ctx, nil); return err },
		"UpdateUser": func() error { _, err := tr.UpdateUser(ctx, nil); return err },
		"UpdateRole": func() error { _, err := tr.UpdateRole(ctx, nil); return err },
		"ListUsers":  func() error { _, err := tr.ListUsers(ctx, nil); return err },
		"ListRoles":  func() error { _, err := tr.ListRoles(ctx, nil); return err },
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			err := func() (err error) {
				defer func() {
					if r := recover(); r != nil {
						err = fmt.Errorf("panic: %v", r)
					}
				}()
				return call()
			}()
			var reqErr *transport.RequestError
			var nilReq *transport.NilRequestError
			if !errors.As(err, &reqErr) || reqErr.Method != name || !errors.As(err, &nilReq) {
				t.Fatalf("%s(nil) = %v (%T), want *transport.RequestError{Method: %q} wrapping *transport.NilRequestError", name, err, err, name)
			}
			if n := authz.calls.Load(); n != 0 {
				t.Fatalf("%s(nil) made %d authorization decisions before refusing", name, n)
			}
		})
	}
}
