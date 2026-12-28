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

//go:build !integration

package embedded_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// loginPolicyCase is an account's authentication-method policy and whether a
// login through the factor under test is permitted by it.
type loginPolicyCase struct {
	username  string
	policy    []string
	permitted bool
}

// requireLoginPolicy enrolls a factor of domainType on one account per case and
// logs in with a valid proof. A refusal names the method and the policy, and
// never reaches the session issuer.
func requireLoginPolicy(t *testing.T, h *loginHost, domainType auth.AuthFactorType, typ transport.FactorType, method string, cases []loginPolicyCase) {
	t.Helper()
	for _, tc := range cases {
		id := h.account(t, loginTenant, tc.username, tc.policy...)
		key := h.enroll(t, loginTenant, id, domainType, tc.username+"-key")
		before := h.issuer.issuedCount()

		finished, err := h.login(t, loginTenant, typ, key)
		if tc.permitted {
			require.NoError(t, err, "policy %v", tc.policy)
			require.NotEmpty(t, finished.Bearer, "policy %v", tc.policy)
			require.Equal(t, auth.UserSubject(id), finished.Identity.Subject)
			require.Equal(t, before+1, h.issuer.issuedCount(), "policy %v", tc.policy)
			continue
		}
		require.Nil(t, finished, "policy %v", tc.policy)
		var refused *authmw.AuthMethodNotPermittedError
		require.ErrorAs(t, err, &refused, "policy %v", tc.policy)
		require.Equal(t, method, refused.Method)
		require.Equal(t, tc.policy, refused.Permitted)
		require.Equal(t, before, h.issuer.issuedCount(), "policy %v: a refused login reached the session issuer", tc.policy)
	}
}

// TestFinishLogin_RefusesMethodOutsidePolicy: a valid passkey proof gets no
// session on an account whose policy does not name the method.
func TestFinishLogin_RefusesMethodOutsidePolicy(t *testing.T) {
	forEachLoginHost(t, nil, func(t *testing.T, h *loginHost) {
		requireLoginPolicy(t, h, auth.AuthFactorFIDO2, transport.FactorTypeFIDO2, auth.MethodWebAuthn, []loginPolicyCase{
			{username: "certificate-only", policy: []string{auth.MethodMTLS}},
			{username: "passkey", policy: []string{auth.MethodWebAuthn}, permitted: true},
			{username: "unrestricted", permitted: true},
		})
	})
}

// TestFinishLogin_PKCS11PermittedByPolicy: an account can name the pkcs11
// factor as its only method and log in with it.
func TestFinishLogin_PKCS11PermittedByPolicy(t *testing.T) {
	forEachLoginHost(t, nil, func(t *testing.T, h *loginHost) {
		requireLoginPolicy(t, h, auth.AuthFactorPKCS11, transport.FactorTypePKCS11, auth.MethodPKCS11, []loginPolicyCase{
			{username: "token", policy: []string{auth.MethodPKCS11}, permitted: true},
		})
	})
}

// TestFinishLogin_PKCS11OutsidePolicyRefused: a policy that names other methods
// only refuses a pkcs11 login; one that lists it among others permits it.
func TestFinishLogin_PKCS11OutsidePolicyRefused(t *testing.T) {
	forEachLoginHost(t, nil, func(t *testing.T, h *loginHost) {
		requireLoginPolicy(t, h, auth.AuthFactorPKCS11, transport.FactorTypePKCS11, auth.MethodPKCS11, []loginPolicyCase{
			{username: "passkey-only", policy: []string{auth.MethodWebAuthn}},
			{username: "listed", policy: []string{auth.MethodMTLS, auth.MethodPKCS11}, permitted: true},
		})
	})
}

// TestAuthMethodPolicy_PKCS11Writable: the user store takes "pkcs11" in a
// policy, on create and on update, and still refuses a name nothing provides.
func TestAuthMethodPolicy_PKCS11Writable(t *testing.T) {
	forEachLoginNode(t, func(t *testing.T, n *node.Node) {
		ctx := tenant.WithTenantID(context.Background(), loginTenant)
		users := n.Services().User
		policy := []string{auth.MethodPKCS11}
		create := func(username string, methods []string) (*user.User, error) {
			return users.CreateUser(ctx, &user.CreateUserRequest{
				Username: username, WithoutEmailLoginKey: true, TenantID: loginTenant, AuthMethods: methods,
			})
		}
		requireStored := func(id uint64) {
			t.Helper()
			stored, err := users.GetUser(ctx, id)
			require.NoError(t, err)
			require.Equal(t, policy, stored.AuthMethods)
		}

		created, err := create("created", policy)
		require.NoError(t, err)
		requireStored(created.ID)

		updated, err := create("updated", nil)
		require.NoError(t, err)
		_, err = users.UpdateUser(ctx, &user.UpdateUserRequest{ID: updated.ID, AuthMethods: policy})
		require.NoError(t, err)
		requireStored(updated.ID)

		var unknown *user.UnknownAuthMethodError
		_, err = create("refused", []string{"pkcs12"})
		require.ErrorAs(t, err, &unknown)
		require.Equal(t, "pkcs12", unknown.Method)
		_, err = users.UpdateUser(ctx, &user.UpdateUserRequest{ID: updated.ID, AuthMethods: []string{"pkcs12"}})
		require.ErrorAs(t, err, &unknown)
		requireStored(updated.ID)
	})
}
