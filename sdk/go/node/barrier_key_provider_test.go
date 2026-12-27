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
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
)

// errKeyProviderRefused stops the barrier init once the provider has been
// asked: the request is what the test asserts.
var errKeyProviderRefused = errors.New("key provider refused")

// refusingKeyProvider records every barrier-key request and refuses it.
type refusingKeyProvider struct {
	mu       sync.Mutex
	requests []seal.BarrierKeyRequest
}

func (p *refusingKeyProvider) BarrierStrategy(_ context.Context, req seal.BarrierKeyRequest) (seal.BarrierKeyStrategy, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.requests = append(p.requests, req)
	return seal.BarrierKeyStrategy{}, errKeyProviderRefused
}

var _ seal.BarrierKeyProvider = (*refusingKeyProvider)(nil)

// TestStandaloneNode_BarrierKeyProviderReachesTenantService proves the
// server option an embedder passes is the provider the node's tenant service
// asks, under the standalone node's identity: the TenantService is built
// before server.New, so the builder must forward the option itself.
func TestStandaloneNode_BarrierKeyProviderReachesTenantService(t *testing.T) {
	ctx := context.Background()
	// An auth-disabled node serves no tenant but the system tenant under a
	// strict cluster floor, and a FIPS-140 build sets that floor at boot
	// (tenant.StrictIsolationAuthDisabledError): this test of tenant data on
	// an auth-disabled node runs as a non-FIPS build would.
	withoutFIPSFloor(t)
	provider := &refusingKeyProvider{}
	n, err := NewStandaloneNode(ctx, newTenantIsolationConfig(t),
		[]server.ServerOption{server.WithBarrierKeyProvider(provider)}, WithTenantIsolation())
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })

	svc := n.Services().Tenant
	_, err = svc.CreateTenant(ctx, "acme", "acme", "", tenanttest.FirstAdmin())
	require.NoError(t, err)
	_, err = svc.UpdateEntitlements(ctx, "acme", &quota.Entitlements{AllowedBarrierModes: []string{"test-kms"}})
	require.NoError(t, err)

	_, err = svc.TenantBarrierInitWithStrategy(ctx, "acme", nil, 0, 0, "test-kms", nil)
	require.ErrorIs(t, err, errKeyProviderRefused)
	require.Len(t, provider.requests, 1)
	require.Equal(t, "tenant/acme", provider.requests[0].Barrier)
	require.Equal(t, lifecycle.LocalNodeID, provider.requests[0].NodeID)
}

// TestWithCryptoInfra_ForwardsBarrierKeySeams pins the one place every node
// builder -- standalone, clustered, sealed or not -- hands the seal registry
// and the barrier key provider to BuildServices.
func TestWithCryptoInfra_ForwardsBarrierKeySeams(t *testing.T) {
	reg := seal.NewDefaultStrategyRegistry()
	provider := &refusingKeyProvider{}

	infra, err := withCryptoInfra(lifecycle.Infra{}, nil, []server.ServerOption{
		server.WithStrategyRegistry(reg),
		server.WithBarrierKeyProvider(provider),
	})
	require.NoError(t, err)
	require.Same(t, reg, infra.StrategyRegistry)
	require.Same(t, provider, infra.BarrierKeyProvider)
}
