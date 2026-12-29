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
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// wantCredentialKeyStatus fails unless got is what the credential service of
// authtest.CredentialKeys answers.
func wantCredentialKeyStatus(t *testing.T, got *transport.CredentialKeyStatusResponse) {
	t.Helper()
	want := &transport.CredentialKeyStatusResponse{}
	for _, w := range authtest.CredentialKeyWrappings() {
		want.Wrappings = append(want.Wrappings, transport.CredentialKeyWrapping(w))
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("key status = %+v, want %+v", got, want)
	}
}

// TestCredentialKeys_Authorization: in process only the system tenant's
// holder of the permissions reaches the data-key verbs, by the typed call and
// by Request.
func TestCredentialKeys_Authorization(t *testing.T) {
	roles, callers := authtest.CredentialKeyCallers(t)
	for _, c := range callers {
		t.Run(c.Name, func(t *testing.T) {
			caller := authtest.NewFixedAuthenticator(c.Identity)
			keys := &authtest.CredentialKeys{}
			tr, err := New(newMockKVService(), &mockAdminService{}, WithCredentialService(keys),
				WithAuthMiddleware(authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles),
					authmw.WithAuthenticator(caller), authmw.WithUserService(caller.Users()))))
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			if err := tr.Connect(context.Background()); err != nil {
				t.Fatalf("Connect: %v", err)
			}
			t.Cleanup(func() { _ = tr.Close() })
			ctx := auth.WithIdentity(context.Background(), c.Identity)

			var viaRequest *transport.CredentialKeyStatusResponse
			st, statusErr := tr.CredentialKeyStatus(ctx)
			errs := map[string]error{
				"rewrap":                tr.RewrapCredentialKey(ctx),
				"key status":            statusErr,
				"rewrap by Request":     tr.Request(ctx, "RewrapCredentialKey", nil, nil),
				"key status by Request": tr.Request(ctx, "CredentialKeyStatus", nil, &viaRequest),
			}
			for call, err := range errs {
				if c.Admitted && err != nil {
					t.Fatalf("%s: %v", call, err)
				}
				if !c.Admitted && !errors.Is(err, auth.ErrUnauthorized) {
					t.Fatalf("%s = %v, want auth.ErrUnauthorized", call, err)
				}
			}
			if !c.Admitted {
				if n := keys.Calls(); n != 0 {
					t.Fatalf("%d refused calls reached the service", n)
				}
				return
			}
			wantCredentialKeyStatus(t, st)
			wantCredentialKeyStatus(t, viaRequest)
			if n := keys.Calls(); n != 4 {
				t.Fatalf("calls = %d, want 4", n)
			}
		})
	}
}

func TestCredentialKeys_Errors(t *testing.T) {
	nilService := func(err error) bool { return errors.As(err, new(*NilServiceError)) }
	for name, tt := range map[string]struct {
		tr *Transport
		is func(error) bool
	}{
		"no credential service": {newExtTransport(t), nilService},
		"verbs not served": {newExtTransport(t, WithCredentialService(&mockCredentialService{})),
			func(err error) bool { return errors.Is(err, credentials.ErrStrategyNotSupported) }},
		"no usable wrapping": {newExtTransport(t, WithCredentialService(&authtest.CredentialKeys{Err: credentials.ErrDataKeyUnavailable})),
			func(err error) bool { return errors.Is(err, credentials.ErrDataKeyUnavailable) }},
	} {
		t.Run(name, func(t *testing.T) {
			if err := tt.tr.RewrapCredentialKey(context.Background()); !tt.is(err) {
				t.Fatalf("rewrap = %v", err)
			}
			if st, err := tt.tr.CredentialKeyStatus(context.Background()); !tt.is(err) || st != nil {
				t.Fatalf("key status = %+v, %v", st, err)
			}
		})
	}
}

func TestCredentialKeys_ClosedTransport(t *testing.T) {
	tr := newExtTransport(t, WithCredentialService(&authtest.CredentialKeys{}))
	if err := tr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := tr.RewrapCredentialKey(context.Background()); err == nil {
		t.Fatal("rewrap on a closed transport succeeded")
	}
}
