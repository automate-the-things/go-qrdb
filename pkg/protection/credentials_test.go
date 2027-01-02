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

package protection_test

import (
	"context"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/protection"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// The backends these tests register: a provider that stores values under its
// own key, and one that stores them in the clear.
const (
	envelopeBackend  = "protection-test-envelope"
	plaintextBackend = "protection-test-plaintext"
	testProvider     = "test-cloud"
)

func init() {
	for name, custody := range map[string]credentials.CustodyClass{
		envelopeBackend:  credentials.CustodyProviderEnvelope,
		plaintextBackend: credentials.CustodyProviderPlaintext,
	} {
		backend := testBackend{Name: name, Provider: testProvider, Custody: custody}
		if err := credentials.RegisterBackend(name, func(map[string]string) (credentials.Backend, error) {
			return backend, nil
		}); err != nil {
			panic(err)
		}
	}
}

// testBackend is a registered backend that keeps values in the local store.
type testBackend credentials.BackendDescriptor

func (b testBackend) Descriptor() credentials.BackendDescriptor {
	return credentials.BackendDescriptor(b)
}

func (testBackend) Open(_ string, local credentials.Store) (credentials.Store, error) {
	return local, nil
}

// credentialService is a node's credential service under the backend named.
func credentialService(t *testing.T, backend string) *credentials.CredentialService {
	t.Helper()
	store, err := credentials.NewKVStore(kvstoretest.NewGuardedMemoryStore())
	require.NoError(t, err)
	svc, err := credentials.NewCredentialService(
		&credentials.Config{Strategy: credentials.StrategyBarrier, Backend: backend}, store, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	return svc
}

// credentialStores resolves every tenant's credential service as a node does,
// from system, its own.
func (f *fixture) credentialStores(system *credentials.CredentialService) credentialStores {
	homes := memoryHomes{kvstoretest.NewGuardedMemoryStore()}
	return func(ctx context.Context, tenantID string) (*credentials.CredentialService, error) {
		return credentials.TenantStore(ctx, f.registry, homes, system, tenantID)
	}
}

// credentialStores is the source of a reporter's credential services.
type credentialStores func(context.Context, string) (*credentials.CredentialService, error)

// withOwn is stores where the open store of acme is own, kept by a backend of
// its own.
func (stores credentialStores) withOwn(own *credentials.CredentialService) credentialStores {
	return func(ctx context.Context, tenantID string) (*credentials.CredentialService, error) {
		store, err := stores(ctx, tenantID)
		if err != nil || tenantID != acme {
			return store, err
		}
		return own, nil
	}
}

// credentialPart is the credential part of tenantID's report.
func (f *fixture) credentialPart(ctx context.Context, t *testing.T, tenantID string) *protection.CredentialProtection {
	t.Helper()
	got, err := f.reporter.TenantStore(ctx, tenantID)
	require.NoError(t, err)
	return got.Credentials
}

// createSystem creates the system tenant.
func (f *fixture) createSystem(t *testing.T) {
	t.Helper()
	_, err := f.tenants.CreateTenant(tenant.WithInternalCall(t.Context()),
		tenantid.System, tenantid.System, tenant.IsolationPrefix, tenanttest.FirstAdmin())
	require.NoError(t, err)
}

// memoryHomes gives every tenant one in-memory home store.
type memoryHomes struct{ kvstore.KVStore }

func (memoryHomes) EnsureHome(context.Context, string) error { return nil }

func (h memoryHomes) HomeStore(context.Context, string) (kvstore.KVStore, error) {
	return h.KVStore, nil
}

// The credential parts these tests expect.
var (
	localPart  = &protection.CredentialProtection{Backend: "local", Provider: "qrdb", Custody: credentials.CustodyPlatform}
	sealedPart = &protection.CredentialProtection{Backend: "sealed"}
)

// TestReporter_Credentials_LocalIsPlatform: a store that no other backend was
// chosen for is kept in the barrier store, under the platform's keys. Only a
// tenant that has a credential store gets the part.
func TestReporter_Credentials_LocalIsPlatform(t *testing.T) {
	t.Run("tenant with its own barrier", func(t *testing.T) {
		f := newFixture(t)
		f.reporter.Credentials = f.credentialStores(credentialService(t, ""))
		ctx := f.createKeyed(t, seal.StrategyPassphrase, []byte(passphrase), "")
		require.Equal(t, localPart, f.credentialPart(ctx, t, acme))
	})
	t.Run("system tenant", func(t *testing.T) {
		f := newFixture(t)
		f.reporter.Credentials = f.credentialStores(credentialService(t, ""))
		f.createSystem(t)
		require.Equal(t, localPart, f.credentialPart(t.Context(), t, tenantid.System))
	})
	t.Run("tenant without a barrier has no credential store", func(t *testing.T) {
		f := newFixture(t)
		stores := f.credentialStores(credentialService(t, ""))
		f.reporter.Credentials = stores
		ctx := f.create(t, tenant.IsolationPrefix)
		_, err := stores(ctx, acme)
		require.ErrorIs(t, err, credentials.ErrNoTenantBarrier)
		require.Nil(t, f.credentialPart(ctx, t, acme))
	})
}

// TestReporter_Credentials_RegisteredBackendCustody: a tenant whose store is
// kept by a registered backend is reported with that backend, its provider and
// its custody class, and another backend is another report.
func TestReporter_Credentials_RegisteredBackendCustody(t *testing.T) {
	f := newFixture(t)
	ctx := f.createKeyed(t, seal.StrategyPassphrase, []byte(passphrase), "")
	stores := f.credentialStores(credentialService(t, ""))
	for backend, custody := range map[string]credentials.CustodyClass{
		envelopeBackend:  credentials.CustodyProviderEnvelope,
		plaintextBackend: credentials.CustodyProviderPlaintext,
	} {
		t.Run(string(custody), func(t *testing.T) {
			f.reporter.Credentials = stores.withOwn(credentialService(t, backend))
			require.Equal(t, &protection.CredentialProtection{Backend: backend, Provider: testProvider, Custody: custody},
				f.credentialPart(ctx, t, acme))
		})
	}
}

// TestReporter_Credentials_NodeBackendIsNotATenants: the node's backend is
// reported for the system tenant only; another tenant's report states the
// backend of its own store.
func TestReporter_Credentials_NodeBackendIsNotATenants(t *testing.T) {
	f := newFixture(t)
	f.createSystem(t)
	ctx := f.createKeyed(t, seal.StrategyPassphrase, []byte(passphrase), "")
	f.reporter.Credentials = f.credentialStores(credentialService(t, envelopeBackend)).withOwn(credentialService(t, ""))

	require.Equal(t, localPart, f.credentialPart(ctx, t, acme))
	require.Equal(t, &protection.CredentialProtection{
		Backend: envelopeBackend, Provider: testProvider, Custody: credentials.CustodyProviderEnvelope,
	}, f.credentialPart(t.Context(), t, tenantid.System))
}

// TestReporter_Credentials_SealedTenantSaysSealed: while a tenant's barrier is
// not open on this node, its report says so in place of a backend and states
// no provider and no custody, whatever the node's backend is.
func TestReporter_Credentials_SealedTenantSaysSealed(t *testing.T) {
	t.Run("sealed", func(t *testing.T) {
		f := newFixture(t)
		f.reporter.Credentials = f.credentialStores(credentialService(t, envelopeBackend))
		ctx := f.createKeyed(t, seal.StrategyPassphrase, []byte(passphrase), "")
		require.NotEqual(t, sealedPart, f.credentialPart(ctx, t, acme))
		require.NoError(t, f.tenants.TenantBarrierSeal(ctx, acme))
		require.Equal(t, sealedPart, f.credentialPart(ctx, t, acme))
	})
	t.Run("not registered", func(t *testing.T) {
		f := newFixture(t)
		ctx := f.create(t, tenant.IsolationBarrier)
		f.registry, _, _ = sealtest.PooledRegistry(t, f.node)
		stores := f.credentialStores(credentialService(t, envelopeBackend))
		f.reporter.Credentials = stores
		_, err := stores(ctx, acme)
		require.ErrorIs(t, err, credentials.ErrNoTenantBarrier)
		require.Equal(t, sealedPart, f.credentialPart(ctx, t, acme))
	})
}

// TestReporter_Credentials_ManualKeepsNothingAtRest: under the manual strategy
// the system store keeps its values in memory and writes none to its backend.
// The system tenant's report says so and claims no custody; another tenant's
// store is a barrier store still.
func TestReporter_Credentials_ManualKeepsNothingAtRest(t *testing.T) {
	f := newFixture(t)
	f.createSystem(t)
	ctx := f.createKeyed(t, seal.StrategyPassphrase, []byte(passphrase), "")
	store, err := credentials.NewKVStore(kvstoretest.NewGuardedMemoryStore())
	require.NoError(t, err)
	system, err := credentials.NewCredentialService(
		&credentials.Config{Strategy: credentials.StrategyManual}, store, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	f.reporter.Credentials = f.credentialStores(system)

	require.NoError(t, system.StoreCredential(t.Context(), "db-password", []byte("value")))
	keys, err := store.List(t.Context(), "")
	require.NoError(t, err)
	require.Empty(t, keys, "nothing is kept at rest")

	require.Equal(t, &protection.CredentialProtection{Backend: "manual"}, f.credentialPart(t.Context(), t, tenantid.System))
	require.Equal(t, localPart, f.credentialPart(ctx, t, acme))
}

// TestReporter_Credentials_UnresolvedStoreIsAnError: a credential store that
// cannot be resolved fails the report; the report never leaves the part out
// for it.
func TestReporter_Credentials_UnresolvedStoreIsAnError(t *testing.T) {
	f := newFixture(t)
	system := credentialService(t, "")
	ctx := f.createKeyed(t, seal.StrategyPassphrase, []byte(passphrase), "")
	for name, tc := range map[string]struct {
		stores credentialStores
		want   error
	}{
		"homes not attached": {func(ctx context.Context, tenantID string) (*credentials.CredentialService, error) {
			return credentials.TenantStore(ctx, f.registry, nil, system, tenantID)
		}, credentials.ErrTenantHomesUnbound},
		"no service": {func(context.Context, string) (*credentials.CredentialService, error) {
			return nil, nil
		}, credentials.ErrNilStore},
	} {
		t.Run(name, func(t *testing.T) {
			f.reporter.Credentials = tc.stores
			got, err := f.reporter.TenantStore(ctx, acme)
			require.Nil(t, got)
			require.ErrorIs(t, err, tc.want)
		})
	}
}
