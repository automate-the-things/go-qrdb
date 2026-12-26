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

package node

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// oauthAuthenticator stands in for an embedder's bearer-token validator: it
// authenticates nothing here, and only its Name matters.
type oauthAuthenticator struct{}

func (oauthAuthenticator) Authenticate(context.Context) (*auth.Identity, error) {
	return nil, auth.ErrUnauthenticated
}

func (oauthAuthenticator) Name() string { return "oauth" }

// TestAuthMethodVocabulary_IsPerNode: the permitted-method vocabulary is the
// built-in set plus THIS node's authenticator chain. Two nodes in one process
// must not share it — a method one node's chain registers must not become
// writable on a node that cannot authenticate with it.
func TestAuthMethodVocabulary_IsPerNode(t *testing.T) {
	ctx := context.Background()
	policy := []string{auth.MethodMTLS, "oauth"}

	withOAuth, err := NewStandaloneNode(ctx, newMemoryNodeCfg(t), nil, WithAuthenticators(auth.ChainAfterMTLS, oauthAuthenticator{}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = withOAuth.Close() })

	without, err := NewStandaloneNode(ctx, newMemoryNodeCfg(t), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = without.Close() })

	ctx = tenant.WithTenantID(ctx, "t1")
	u, err := withOAuth.Services().User.CreateUser(ctx, &user.CreateUserRequest{
		Username: "olga", Email: "olga@example.com", TenantID: "t1", AuthMethods: policy,
	})
	require.NoError(t, err, "the node whose chain has oauth must accept it")
	require.Equal(t, policy, u.AuthMethods)

	_, err = without.Services().User.CreateUser(ctx, &user.CreateUserRequest{
		Username: "olga", Email: "olga@example.com", TenantID: "t1", AuthMethods: policy,
	})
	var unknown *user.UnknownAuthMethodError
	require.True(t, errors.As(err, &unknown), "the node without oauth in its chain accepted it: err = %v", err)
	require.Equal(t, "oauth", unknown.Method)
}
