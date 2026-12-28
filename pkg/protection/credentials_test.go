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

// credentialPart is the credential part of tenantID's report.
func (f *fixture) credentialPart(ctx context.Context, t *testing.T, tenantID string) *protection.CredentialProtection {
	t.Helper()
	got, err := f.reporter.TenantStore(ctx, tenantID)
	require.NoError(t, err)
	return got.Credentials
}

// memoryHomes gives every tenant one in-memory home store.
type memoryHomes struct{ kvstore.KVStore }

func (memoryHomes) EnsureHome(context.Context, string) error { return nil }

func (h memoryHomes) HomeStore(context.Context, string) (kvstore.KVStore, error) {
	return h.KVStore, nil
}

// TestReporter_Credentials_LocalIsPlatform: a node that names no backend keeps
// credentials in its own barrier store, under the platform's keys. Only a
// tenant that has a credential store gets the part.
func TestReporter_Credentials_LocalIsPlatform(t *testing.T) {
	local := &protection.CredentialProtection{Backend: "local", Provider: "qrdb", Custody: credentials.CustodyPlatform}

	t.Run("tenant with its own barrier", func(t *testing.T) {
		f := newFixture(t)
		f.reporter.Credentials = credentialService(t, "")
		ctx := f.createKeyed(t, seal.StrategyPassphrase, []byte(passphrase), "")
		require.Equal(t, local, f.credentialPart(ctx, t, acme))
	})
	t.Run("system tenant", func(t *testing.T) {
		f := newFixture(t)
		f.reporter.Credentials = credentialService(t, "")
		_, err := f.tenants.CreateTenant(tenant.WithInternalCall(t.Context()),
			tenantid.System, tenantid.System, tenant.IsolationPrefix, tenanttest.FirstAdmin())
		require.NoError(t, err)
		require.Equal(t, local, f.credentialPart(t.Context(), t, tenantid.System))
	})
	t.Run("tenant without a barrier has no credential store", func(t *testing.T) {
		f := newFixture(t)
		system := credentialService(t, "")
		f.reporter.Credentials = system
		ctx := f.create(t, tenant.IsolationPrefix)
		_, err := credentials.TenantStore(ctx, f.registry, memoryHomes{kvstoretest.NewGuardedMemoryStore()}, system, acme)
		require.ErrorIs(t, err, credentials.ErrNoTenantBarrier)
		require.Nil(t, f.credentialPart(ctx, t, acme))
	})
}

// TestReporter_Credentials_RegisteredBackendCustody: a node that selects a
// registered backend reports that backend, its provider and its custody class,
// which are those of the tenant's own credential service, and reports them
// while the tenant's barrier is sealed too.
func TestReporter_Credentials_RegisteredBackendCustody(t *testing.T) {
	for backend, custody := range map[string]credentials.CustodyClass{
		envelopeBackend:  credentials.CustodyProviderEnvelope,
		plaintextBackend: credentials.CustodyProviderPlaintext,
	} {
		t.Run(string(custody), func(t *testing.T) {
			f := newFixture(t)
			system := credentialService(t, backend)
			f.reporter.Credentials = system
			ctx := f.createKeyed(t, seal.StrategyPassphrase, []byte(passphrase), "")
			want := &protection.CredentialProtection{Backend: backend, Provider: testProvider, Custody: custody}
			require.Equal(t, want, f.credentialPart(ctx, t, acme))

			own, err := credentials.TenantStore(ctx, f.registry, memoryHomes{kvstoretest.NewGuardedMemoryStore()}, system, acme)
			require.NoError(t, err)
			require.Equal(t, credentials.BackendDescriptor{Name: want.Backend, Provider: want.Provider, Custody: want.Custody},
				own.Backend(), "the tenant's own service uses the backend reported")

			require.NoError(t, f.tenants.TenantBarrierSeal(ctx, acme))
			require.Equal(t, want, f.credentialPart(ctx, t, acme))
		})
	}
	t.Run("another backend is another report", func(t *testing.T) {
		f := newFixture(t)
		ctx := f.create(t, tenant.IsolationBarrier)
		f.reporter.Credentials = credentialService(t, "")
		before := f.credentialPart(ctx, t, acme)
		f.reporter.Credentials = credentialService(t, envelopeBackend)
		require.NotEqual(t, before, f.credentialPart(ctx, t, acme))
	})
}
