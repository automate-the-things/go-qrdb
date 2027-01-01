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

package lifecycle

import (
	"context"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// newCredentialOptionsRegistry returns a barrier registry over an initialized
// system barrier with one tenant, acme, on its own initialized barrier.
func newCredentialOptionsRegistry(t *testing.T) *seal.BarrierRegistry {
	t.Helper()
	ctx := context.Background()
	newBarrier := func(pass string) *seal.StorageBarrier {
		strategy, err := seal.NewSoftwareStrategy(ctx, []byte(pass))
		require.NoError(t, err)
		b, err := seal.NewStorageBarrier(slog.Default(), seal.NewMemoryBackend(), seal.BarrierConfig{}, strategy)
		require.NoError(t, err)
		require.NoError(t, b.Initialize(ctx, seal.MustCredentials(ctx, []byte(pass))))
		t.Cleanup(func() { _ = b.Close() })
		return b
	}
	registry, err := seal.NewBarrierRegistry(slog.Default(), newBarrier("system-pass"))
	require.NoError(t, err)
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte("acme-pass"))
	require.NoError(t, err)
	tb, err := registry.RegisterTenant(ctx, "acme", seal.NewMemoryBackend(), seal.BarrierConfig{}, strategy)
	require.NoError(t, err)
	require.NoError(t, tb.Barrier().Initialize(ctx, seal.MustCredentials(ctx, []byte("acme-pass"))))
	return registry
}

func newCredentialOptionsCore(t *testing.T) *credentials.CredentialService {
	t.Helper()
	core, err := credentials.NewCredentialService(nil, nil, slog.Default())
	require.NoError(t, err)
	return core
}

// With no barrier registry the option list is empty, so a tenant caller is
// refused rather than handed a lookup over a nil registry.
func TestCredentialServiceOptions_NilRegistryBindsNothing(t *testing.T) {
	opts := credentialServiceOptions(Infra{})
	assert.Empty(t, opts)

	svc := service.NewCredentialService(newCredentialOptionsCore(t), opts...)
	_, err := svc.CredentialStrategy(tenant.WithTenantID(context.Background(), "acme"))
	var unsupported *service.CapabilityUnsupportedError
	require.ErrorAs(t, err, &unsupported)
}

// With a barrier registry the option binds it, so a tenant with its own
// barrier is served from a barrier-strategy store over that barrier while
// the system tenant keeps the node-wide store.
// credentialOptionsHomes is a tenant.HomeStoreSource that serves one store.
type credentialOptionsHomes struct{ store kvstore.KVStore }

func (h credentialOptionsHomes) EnsureHome(context.Context, string) error { return nil }

func (h credentialOptionsHomes) HomeStore(context.Context, string) (kvstore.KVStore, error) {
	return h.store, nil
}

func TestCredentialServiceOptions_RegistryBindsTenantStores(t *testing.T) {
	opts := credentialServiceOptions(Infra{BarrierRegistry: newCredentialOptionsRegistry(t)})
	require.Len(t, opts, 1)

	svc := service.NewCredentialService(newCredentialOptionsCore(t), opts...)
	acme := tenant.WithTenantID(context.Background(), "acme")

	// Before the homes are attached the tenant barrier alone is no store
	// of record: it is node-local, so every node would keep its own.
	_, err := svc.CredentialStrategy(acme)
	require.Error(t, err)

	// The store of record is the tenant's replicated home store, attached
	// through the node the way lifecycle attaches it once the stores that
	// host the homes have started.
	home := kvstoretest.NewGuardedMemoryStore()
	n := &Node{StoreResolver: &homeRouterResolver{}, Credential: svc}
	require.True(t, attachHomeSource(n, credentialOptionsHomes{home}, nil))

	got, err := svc.CredentialStrategy(acme)
	require.NoError(t, err)
	assert.Equal(t, credentials.StrategyBarrier, got)

	require.NoError(t, svc.CredentialStore(acme, "db-password", []byte("s3cret")))
	keys, err := home.List(context.Background(), "")
	require.NoError(t, err)
	assert.NotEmpty(t, keys, "a tenant's credential must be written to its home store")

	// A second service bound to the same home store, as another node's
	// would be, reads the same record.
	peer := service.NewCredentialService(newCredentialOptionsCore(t), opts...)
	require.True(t, attachHomeSource(&Node{StoreResolver: &homeRouterResolver{}, Credential: peer}, credentialOptionsHomes{home}, nil))
	names, err := peer.CredentialList(acme)
	require.NoError(t, err)
	assert.Contains(t, names, "db-password")

	got, err = svc.CredentialStrategy(context.Background())
	require.NoError(t, err)
	assert.Equal(t, credentials.StrategyManual, got)
}
