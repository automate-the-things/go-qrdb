// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build !integration

package node

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/secret"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
)

// consumerTenantKey is the embedding consumer's own context key for the
// request's tenant, read by consumerTenantLookup the way go-quicbaas's
// tenantctx.Lookup reads its own.
type consumerTenantKey struct{}

func consumerTenantLookup(ctx context.Context) (string, bool) {
	id, ok := ctx.Value(consumerTenantKey{}).(string)
	return id, ok && id != ""
}

func consumerTenantCtx(id string) context.Context {
	return context.WithValue(context.Background(), consumerTenantKey{}, id)
}

// requireTenantScopedRetrieve writes a credential under tenant acme and one
// under the system scope through the node's own credential service, then
// reads them back through Node.TenantScopedCredentialRetrieve: acme reads
// its own, globex reads neither, and a request with no tenant reads the
// system store only.
func requireTenantScopedRetrieve(t *testing.T, n *Node) {
	t.Helper()
	ctx := context.Background()
	creds := n.Services().Credential
	require.NotNil(t, creds, "precondition: the node must have a credential service")
	acme := tenant.WithTenantID(ctx, "acme")
	require.NoError(t, creds.CredentialStore(acme, "db-pass", []byte("acme-secret")))
	require.NoError(t, creds.CredentialStore(acme, "acme-only", []byte("acme-only-secret")))
	require.NoError(t, creds.CredentialStore(ctx, "db-pass", []byte("system-secret")))

	retrieve, err := n.TenantScopedCredentialRetrieve(consumerTenantLookup)
	require.NoError(t, err)
	require.NotNil(t, retrieve)

	read := func(ctx context.Context, name string) (string, error) {
		buf, err := retrieve(ctx, name)
		if err != nil {
			return "", err
		}
		defer buf.Destroy()
		var s string
		err = buf.WithBytes(func(b []byte) error {
			s = string(b)
			return nil
		})
		return s, err
	}

	got, err := read(consumerTenantCtx("acme"), "db-pass")
	require.NoError(t, err, "acme reads its own credential")
	require.Equal(t, "acme-secret", got)

	got, err = read(ctx, "db-pass")
	require.NoError(t, err, "no tenant in context reads the system store")
	require.Equal(t, "system-secret", got)

	// globex has no db-pass of its own: it reads neither acme's nor the
	// system's.
	_, err = read(consumerTenantCtx("globex"), "db-pass")
	require.Truef(t, errors.Is(err, credentials.ErrCredentialNotFound),
		"globex read of db-pass = %v, want ErrCredentialNotFound", err)
	_, err = read(consumerTenantCtx("globex"), "acme-only")
	require.Truef(t, errors.Is(err, credentials.ErrCredentialNotFound),
		"globex read of acme's credential = %v, want ErrCredentialNotFound", err)

	// The system scope cannot read a tenant's credential.
	_, err = read(ctx, "acme-only")
	require.Truef(t, errors.Is(err, credentials.ErrCredentialNotFound),
		"system read of acme's credential = %v, want ErrCredentialNotFound", err)

	// A tenant with no barrier of its own never falls back to the system
	// store.
	_, err = read(consumerTenantCtx("unknown-tenant"), "db-pass")
	require.Error(t, err, "an unknown tenant must not read the system store")
}

func TestNode_TenantScopedCredentialRetrieve_Standalone(t *testing.T) {
	ctx := context.Background()
	// An auth-disabled node serves no tenant but the system tenant under a
	// strict cluster floor, and a FIPS-140 build sets that floor at boot
	// (tenant.StrictIsolationAuthDisabledError): this test of tenant data on
	// an auth-disabled node runs as a non-FIPS build would.
	withoutFIPSFloor(t)
	n, err := NewStandaloneNode(ctx, newTenantIsolationConfig(t), nil,
		WithTenantIsolation(),
		WithDefaultTenantEntitlements(&quota.Entitlements{
			AllowedIsolationModes:     []string{quota.IsolationModeBarrier},
			AllowSystemManagedBarrier: true,
			AllowVolumeStorage:        true,
			AllowedVolumePools:        []string{"default"},
		}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	require.False(t, n.IsSealed(), "none-strategy node must boot unsealed")
	createDefaultPool(t, n)
	router, ok := n.Services().StoreResolver.(tenant.HomeRouter)
	require.True(t, ok, "the node's StoreResolver must route tenant homes")
	for _, id := range []string{"acme", "globex"} {
		_, err := n.Services().Tenant.CreateTenant(ctx, id, id,
			tenant.IsolationBarrier, tenant.WithBarrierAutoUnseal(true), tenanttest.FirstAdmin())
		require.NoErrorf(t, err, "CreateTenant(%s, IsolationBarrier)", id)
		require.NoError(t, router.EnsureHome(ctx, id), "EnsureHome(%s)", id)
	}
	_, isLocal := n.Services().TenantHomes().(*tenant.LocalHomes)
	require.True(t, isLocal, "a standalone node attaches tenant.LocalHomes")

	requireTenantScopedRetrieve(t, n)
}

func TestNode_TenantScopedCredentialRetrieve_Raft(t *testing.T) {
	n, err := NewClusteredNode(context.Background(), newRaftIsolationConfig(t), raftMembers(), nil,
		WithTenantIsolation(),
		WithDefaultTenantEntitlements(raftEntitlements()),
		WithNoSyncWrites(),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	createDefaultPool(t, n)
	createRaftTenant(t, n, "acme", "Acme Corp")
	createRaftTenant(t, n, "globex", "Globex")
	_, isLocal := n.Services().TenantHomes().(*tenant.LocalHomes)
	require.False(t, isLocal, "a clustered node attaches its Raft-backed homes, not tenant.LocalHomes")
	require.NotNil(t, n.Services().TenantHomes())

	requireTenantScopedRetrieve(t, n)
}

func TestNode_TenantScopedCredentialRetrieve_NoBarrier(t *testing.T) {
	cfg := qrdbconfig.DefaultConfig()
	cfg.Seal.Enabled = false
	cfg.Auth.Enabled = qrdbconfig.BoolPtr(false)
	cfg.Raft.DataDir = t.TempDir()
	cfg.Databases = []qrdbconfig.DatabaseConfig{
		{Name: "default", Backend: string(database.BackendMemory)},
	}
	cfg.Protocols.REST, cfg.Protocols.GRPC, cfg.Protocols.QUIC = false, false, false
	cfg.Protocols.Unix, cfg.Protocols.MCP = false, false

	n, err := NewStandaloneNode(context.Background(), cfg, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	require.Nil(t, n.BarrierRegistry(), "precondition: seal disabled leaves no barrier registry")

	retrieve, err := n.TenantScopedCredentialRetrieve(consumerTenantLookup)
	require.ErrorIs(t, err, secret.ErrTenantScopedRetrieveUnavailable)
	require.Nil(t, retrieve)
}

func TestNode_TenantScopedCredentialRetrieve_ClosedNode(t *testing.T) {
	n, err := NewStandaloneNode(context.Background(), sealedStandaloneConfig(t, t.TempDir()), nil,
		WithSealPassphrase([]byte(nodeSealPass)))
	require.NoError(t, err)
	retrieve, err := n.TenantScopedCredentialRetrieve(consumerTenantLookup)
	require.NoError(t, err)
	require.NoError(t, n.Close())

	// A retrieve built before Close resolves the node's parts on every
	// call, so once the barrier is gone it fails with the typed error.
	buf, err := retrieve(context.Background(), "db-pass")
	if buf != nil {
		buf.Destroy()
	}
	require.ErrorIs(t, err, secret.ErrTenantScopedRetrieveUnavailable)
}
