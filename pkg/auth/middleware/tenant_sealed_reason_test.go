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

package middleware

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/internal/tenantseal"
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// refusingUsers is a user store whose every lookup is refused with what refuse
// returns for the lookup's context.
type refusingUsers struct {
	*mockUserServicer
	refuse func(ctx context.Context) error
}

func (u *refusingUsers) GetUserByUsername(ctx context.Context, _, _ string) (*user.User, error) {
	return nil, u.refuse(ctx)
}

func (u *refusingUsers) GetUserByEmail(ctx context.Context, _, _ string) (*user.User, error) {
	return nil, u.refuse(ctx)
}

func (u *refusingUsers) GetUser(ctx context.Context, _ uint64) (*user.User, error) {
	return nil, u.refuse(ctx)
}

// sealedStore refuses as the tenant store resolver does for the sealed tenant
// tenantID.
func sealedStore(tenantID string) func(context.Context) error {
	return func(ctx context.Context) error {
		return tenantseal.ForCaller(ctx, tenantID, tenant.ErrTenantSealed)
	}
}

// refusalAfterLogin authenticates identity by method over a user store that
// refuses with refuse, and returns the refusal of its next operation.
func refusalAfterLogin(t *testing.T, ctx context.Context, identity *auth.Identity, method authMethod, refuse func(context.Context) error) error {
	t.Helper()
	authz := &mockAuthorizer{}
	m := newTestMiddleware(authz, WithUserService(&refusingUsers{mockUserServicer: &mockUserServicer{}, refuse: refuse}))
	ctx, admitted, err := m.finalizeIdentity(ctx, identity, method)
	if err != nil {
		t.Fatalf("finalizeIdentity: %v", err)
	}
	err = m.AuthorizeTenant(ctx, admitted.TenantID, permission.KVPut)
	var unavailable *StoreUnavailableError
	if !errors.As(err, &unavailable) || !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("AuthorizeTenant = %v, want *StoreUnavailableError wrapping ErrTenantSealed", err)
	}
	if authz.calls.Load() != 0 {
		t.Fatal("the authorizer was asked about a caller whose roles cannot be read")
	}
	return err
}

// A caller of a sealed tenant is told so only when it authenticated with a
// certificate that names the tenant. Any other caller is refused the same way
// with no reason.
func TestSealedTenantReason_OnlyForTheTenantsOwnCertificate(t *testing.T) {
	for _, tc := range []struct {
		name   string
		method authMethod
		want   string
	}{
		{"certificate", knownMethod(auth.MethodMTLS), replicaforward.ReasonTenantSealed},
		{"password", knownMethod("password"), ""},
		{"method not observed", unknownMethod(), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The tenant bound by an earlier caller of the same context is
			// replaced, never inherited.
			ctx := tenantseal.WithCertificateTenant(context.Background(), "acme")
			err := refusalAfterLogin(t, ctx, &auth.Identity{Subject: "bob", TenantID: "acme"}, tc.method, sealedStore("acme"))
			if got := refusalReason(err); got != tc.want {
				t.Fatalf("refusalReason(%v) = %q, want %q", err, got, tc.want)
			}
		})
	}
}


// A tenant that seals between the resolution of its store and the read of the
// user is refused at authentication, with the reason for its own certificate
// only.
func TestSealedTenantReason_SealedDuringTheUserLookup(t *testing.T) {
	sealing := func(ctx context.Context) error { return tenantseal.ForCaller(ctx, "acme", seal.ErrSealed) }
	for _, tc := range []struct {
		name   string
		method authMethod
		want   string
	}{
		{"certificate", knownMethod(auth.MethodMTLS), replicaforward.ReasonTenantSealed},
		{"password", knownMethod("password"), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newTestMiddleware(&mockAuthorizer{}, WithUserService(&refusingUsers{mockUserServicer: &mockUserServicer{}, refuse: sealing}))
			_, _, err := m.finalizeIdentity(context.Background(), &auth.Identity{Subject: "bob", TenantID: "acme"}, tc.method)
			if !errors.Is(err, seal.ErrSealed) || ClassifyAuthError(err) != AuthFailureUnavailable {
				t.Fatalf("finalizeIdentity = %v, want an unavailable refusal wrapping seal.ErrSealed", err)
			}
			if got := refusalReason(err); got != tc.want {
				t.Fatalf("refusalReason(%v) = %q, want %q", err, got, tc.want)
			}
		})
	}
}

// A delegation certificate is a service principal's, not one of the tenant's
// own: the store's refusal of a sealed tenant to it carries no reason.
func TestSealedTenantReason_NotForADelegation(t *testing.T) {
	m := newTestMiddleware(&mockAuthorizer{})
	ctx := tenantseal.WithCertificateTenant(context.Background(), "acme")
	ctx, _, err := m.finalizeIdentity(ctx, authtest.NewDelegation(t, dlgGrant).Identity(t), knownMethod(auth.MethodMTLS))
	if err != nil {
		t.Fatalf("finalizeIdentity: %v", err)
	}
	if err := sealedStore("acme")(ctx); tenantseal.Told(err) {
		t.Fatal("the store named the sealed tenant to a delegated service principal")
	}
}

// A tenant whose home store is not reachable is refused like a sealed one, and
// is not sealed: its own certificate is not told that it is.
func TestSealedTenantReason_NotForAnUnreachableHome(t *testing.T) {
	err := refusalAfterLogin(t, context.Background(), &auth.Identity{Subject: "bob", TenantID: "acme"},
		knownMethod(auth.MethodMTLS), func(context.Context) error {
			return &tenant.TenantHomeUnavailableError{TenantID: "acme", Err: tenant.ErrTenantHomeNotAttached}
		})
	if got := refusalReason(err); got != "" {
		t.Fatalf("refusalReason(%v) = %q, want none", err, got)
	}
}

// The status of the refusal is the same with and without the reason, on gRPC
// (and the Unix socket) as an ErrorInfo and on REST as the body's code.
func TestSealedTenantReason_BesideAnUnchangedStatus(t *testing.T) {
	named := tenantseal.WithCertificateTenant(context.Background(), "acme")
	marked := tenantseal.ForCaller(named, "acme", tenant.ErrTenantSealed)
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"told", &StoreUnavailableError{Err: marked}, replicaforward.ReasonTenantSealed},
		{"not told", &StoreUnavailableError{Err: tenant.ErrTenantSealed}, ""},
		{"decision not recorded", &audit.GateError{Component: "authorize", Err: marked}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := status.Convert(GRPCError(tc.err, codes.Internal))
			if st.Code() != codes.Unavailable || st.Message() != tc.err.Error() {
				t.Fatalf("GRPCError = %v %q, want Unavailable %q", st.Code(), st.Message(), tc.err.Error())
			}
			reason := ""
			for _, d := range st.Details() {
				if info, ok := d.(*errdetails.ErrorInfo); ok && info.GetDomain() == replicaforward.ErrorDomain {
					reason = info.GetReason()
				}
			}
			if reason != tc.want {
				t.Fatalf("GRPCError reason = %q, want %q", reason, tc.want)
			}

			rec := httptest.NewRecorder()
			writeRefusal(rec, http.StatusServiceUnavailable, tc.err)
			var body map[string]any
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
				t.Fatalf("decode body: %v", err)
			}
			code, present := body["code"]
			if rec.Code != http.StatusServiceUnavailable || body["error"] != tc.err.Error() || present != (tc.want != "") {
				t.Fatalf("REST refusal = %d %v", rec.Code, body)
			}
			if present && code != tc.want {
				t.Fatalf("REST code = %v, want %q", code, tc.want)
			}
		})
	}
}
