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

package tenant

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
)

// recordingKeyProvider records every request and answers it with the
// configured result, or when none is set as a sealtest.KeyProvider does: a
// request with a key reference gets that reference's own device strategy,
// and one without the strategy the default provider resolves by name. The
// request is answered as it was made, key reference included.
type recordingKeyProvider struct {
	mu       sync.Mutex
	requests []seal.BarrierKeyRequest
	result   *seal.BarrierKeyStrategy
	err      error
	keys     *sealtest.KeyProvider
}

var _ seal.BarrierKeyProvider = (*recordingKeyProvider)(nil)

func (p *recordingKeyProvider) BarrierStrategy(ctx context.Context, req seal.BarrierKeyRequest) (seal.BarrierKeyStrategy, error) {
	p.mu.Lock()
	p.requests = append(p.requests, req)
	if p.keys == nil {
		p.keys = sealtest.NewKeyProvider()
	}
	keys := p.keys
	p.mu.Unlock()
	if p.err != nil {
		return seal.BarrierKeyStrategy{}, p.err
	}
	if p.result != nil {
		return *p.result, nil
	}
	return keys.BarrierStrategy(ctx, req)
}

// entitleKeyStrategy entitles tenantID to keyStatusStrategy, the strategy a
// key provider resolves for a key reference in these tests, beside the none
// strategy a tenant is entitled to by default.
func entitleKeyStrategy(t *testing.T, svc *TenantService, tenantID string) {
	t.Helper()
	_, err := svc.UpdateEntitlements(context.Background(), tenantID, &quota.Entitlements{
		AllowedBarrierModes: []string{string(keyStatusStrategy), string(seal.StrategyNone)},
	})
	require.NoError(t, err)
}

// newKeyProviderService builds a TenantService over provider and creates
// tenantID, ready for a barrier init.
func newKeyProviderService(t *testing.T, tenantID string, provider seal.BarrierKeyProvider, opts ...TenantServiceOption) *TenantService {
	t.Helper()
	opts = append([]TenantServiceOption{WithBarrierKeyProvider(provider)}, opts...)
	svc, err := NewTenantService(seal.NewMemoryBackend(), newTestBarrierRegistry(t), testLogger(), opts...)
	require.NoError(t, err)
	_, err = svc.CreateTenant(context.Background(), tenantID, tenantID, "", testFirstAdmin())
	require.NoError(t, err)
	return svc
}

// TestTenantBarrierInit_RequestNamesBarrierNodeAndKeyRef pins what a node
// tells the provider: the tenant barrier, its own identity, the strategy, the
// key reference the caller passed and the first epoch.
func TestTenantBarrierInit_RequestNamesBarrierNodeAndKeyRef(t *testing.T) {
	const tenantID = "key-request"
	provider := &recordingKeyProvider{}
	svc := newKeyProviderService(t, tenantID, provider, WithNodeID("10.0.0.1:7000"), WithBarrierInitBook(&bookDouble{}))
	entitleKeyStrategy(t, svc, tenantID)

	_, err := svc.TenantBarrierInitWithStrategy(context.Background(), tenantID, nil, 0, 0, keyStatusStrategy, nil,
		WithInitStatement([]byte("signed")), WithBarrierKeyRef("slot-9"))
	require.NoError(t, err)

	require.Len(t, provider.requests, 1)
	require.Equal(t, seal.BarrierKeyRequest{
		Barrier:    "tenant/" + tenantID,
		NodeID:     "10.0.0.1:7000",
		StrategyID: keyStatusStrategy,
		KeyRef:     "slot-9",
		Epoch:      1,
	}, provider.requests[0])
}

// TestTenantBarrierInit_DefaultProviderRefusesKeyRef refuses an init that
// names a key reference on a node whose provider is the default one: it cannot
// resolve the reference, so the barrier is not keyed under a strategy chosen
// by name and stays uninitialized.
func TestTenantBarrierInit_DefaultProviderRefusesKeyRef(t *testing.T) {
	const tenantID = "default-key-ref"
	svc := newKeyProviderService(t, tenantID, seal.NewBarrierKeyProvider(nil), WithBarrierInitBook(&bookDouble{}))
	entitleKeyStrategy(t, svc, tenantID)
	ctx := WithTenantID(context.Background(), tenantID)

	_, err := svc.TenantBarrierInitWithStrategy(ctx, tenantID, nil, 0, 0, keyStatusStrategy, nil,
		WithInitStatement([]byte("signed")), WithBarrierKeyRef("kms://owner-key"))
	require.ErrorIs(t, err, seal.ErrKeyRefNotHonored)
	require.NotErrorIs(t, err, seal.ErrBarrierKeyRefused, "a node that cannot honor a reference is not a release decision")
	var barrierErr *BarrierError
	require.ErrorAs(t, err, &barrierErr)
	require.Equal(t, "strategy", barrierErr.Op)

	st, err := svc.TenantBarrierStatus(ctx, tenantID)
	require.NoError(t, err)
	require.False(t, st.Initialized)
	require.Nil(t, st.KeyProvider, "a configuration error records no provider outcome")

	_, err = svc.TenantBarrierInitWithStrategy(ctx, tenantID, nil, 0, 0, seal.StrategyNone, nil)
	require.NoError(t, err, "the same init without a key reference is a strategy chosen by name")
}

// TestTenantBarrierInit_KeyRefWithBuiltinStrategyRefused refuses an init, and
// a signed init's begin, that names a built-in strategy with a key reference
// before anything is prepared or claimed: no built-in honors a reference, so
// the provider is not asked, no statement is claimed and the barrier stays
// unregistered.
func TestTenantBarrierInit_KeyRefWithBuiltinStrategyRefused(t *testing.T) {
	for _, builtin := range []seal.StrategyID{seal.StrategyPassphrase, seal.StrategyShamir, seal.StrategySystemBarrier, seal.StrategyNone} {
		t.Run(string(builtin), func(t *testing.T) {
			book := &bookDouble{}
			svc, hook := newClaimService(t, book, "acme")
			ctx := WithTenantID(context.Background(), "acme")
			wantNotHonored := func(err error) {
				t.Helper()
				var notHonored *seal.KeyRefNotHonoredError
				require.ErrorIs(t, err, seal.ErrKeyRefNotHonored)
				require.ErrorAs(t, err, &notHonored)
				require.Equal(t, builtin, notHonored.Strategy)
				require.Equal(t, "tenant/acme", notHonored.Barrier)
			}

			_, err := svc.TenantBarrierInitWithStrategy(ctx, "acme", []byte("correct horse battery"), 2, 3, builtin, nil,
				WithInitStatement([]byte("signed")), WithBarrierKeyRef("kms://owner-key"))
			wantNotHonored(err)
			_, err = svc.TenantBarrierInitBegin(ctx, &TenantBarrierInitBeginRequest{
				TenantID: "acme", Strategy: builtin, KeyRef: "kms://owner-key", SignerPublicKey: signerSPKI, Threshold: 2, Shares: 3,
			})
			wantNotHonored(err)

			require.Empty(t, svc.keyProvider.(*recordingKeyProvider).requests, "the provider was asked")
			require.Empty(t, book.claimed(), "a statement was claimed")
			require.Zero(t, hook.count())
			_, err = svc.registry.GetTenant("acme")
			require.ErrorIs(t, err, seal.ErrTenantNotFound, "the barrier was registered")
		})
	}
}

// TestTenantBarrierInit_OwnerKeyRefused refuses seal.StrategyOwnerKey at each
// start of a tenant barrier init, for a tenant entitled to it and with a
// provider that answers the name: the provider is not asked, no statement is
// prepared or claimed and the barrier stays unregistered.
func TestTenantBarrierInit_OwnerKeyRefused(t *testing.T) {
	starts := map[string]func(context.Context, *TenantService) error{
		"init": func(ctx context.Context, svc *TenantService) error {
			_, err := svc.TenantBarrierInitWithStrategy(ctx, "acme", nil, 0, 0, seal.StrategyOwnerKey, nil,
				WithInitStatement([]byte("signed")))
			return err
		},
		"signed init": func(ctx context.Context, svc *TenantService) error {
			_, err := svc.TenantBarrierInitBegin(ctx, &TenantBarrierInitBeginRequest{
				TenantID: "acme", Strategy: seal.StrategyOwnerKey, SignerPublicKey: signerSPKI,
			})
			return err
		},
		"self init": func(ctx context.Context, svc *TenantService) error {
			return svc.TenantBarrierSelfInit(ctx, "acme", seal.StrategyOwnerKey, "", 1)
		},
	}
	for name, start := range starts {
		t.Run(name, func(t *testing.T) {
			book := &bookDouble{recorded: map[string]BarrierInitTerms{
				"acme": {StrategyID: seal.StrategyOwnerKey, Epoch: 1},
			}}
			svc, hook := newClaimService(t, book, "acme")
			_, err := svc.UpdateEntitlements(context.Background(), "acme", &quota.Entitlements{
				AllowedBarrierModes: []string{string(seal.StrategyOwnerKey)},
			})
			require.NoError(t, err)
			registered, err := sealtest.NewDeviceStrategy(seal.StrategyOwnerKey)
			require.NoError(t, err)
			provider := svc.keyProvider.(*recordingKeyProvider)
			provider.result = &seal.BarrierKeyStrategy{Strategy: registered, Credential: seal.CredentialNone}

			err = start(WithTenantID(context.Background(), "acme"), svc)
			assert.Empty(t, provider.requests, "the provider was asked")
			assert.Empty(t, book.claimed(), "a statement was claimed")
			assert.Zero(t, hook.count())
			var refused *InvalidStrategyError
			require.ErrorAs(t, err, &refused)
			require.Equal(t, string(seal.StrategyOwnerKey), refused.Strategy)
			_, err = svc.registry.GetTenant("acme")
			require.ErrorIs(t, err, seal.ErrTenantNotFound, "the barrier was registered")
		})
	}
}

// TestTenantBarrierInit_NoKeyRefOrNodeID leaves both empty when neither the
// service nor the caller names them.
func TestTenantBarrierInit_NoKeyRefOrNodeID(t *testing.T) {
	const tenantID = "key-request-bare"
	provider := &recordingKeyProvider{}
	svc := newKeyProviderService(t, tenantID, provider)

	_, err := svc.TenantBarrierInitWithStrategy(context.Background(), tenantID, nil, 0, 0, seal.StrategyNone, nil)
	require.NoError(t, err)

	require.Len(t, provider.requests, 1)
	require.Empty(t, provider.requests[0].NodeID)
	require.Empty(t, provider.requests[0].KeyRef)
}

func TestTenantBarrierInit_ProviderErrorIsBarrierError(t *testing.T) {
	const tenantID = "key-provider-refuses"
	errRefused := errors.New("device unavailable")
	svc := newKeyProviderService(t, tenantID, &recordingKeyProvider{err: errRefused})

	_, err := svc.TenantBarrierInitWithStrategy(context.Background(), tenantID, nil, 0, 0, seal.StrategyNone, nil)

	var barrierErr *BarrierError
	require.ErrorAs(t, err, &barrierErr)
	require.Equal(t, "strategy", barrierErr.Op)
	require.ErrorIs(t, err, errRefused)
}

func TestTenantBarrierInit_ProviderNilStrategy(t *testing.T) {
	const tenantID = "key-provider-nil"
	svc := newKeyProviderService(t, tenantID, &recordingKeyProvider{result: &seal.BarrierKeyStrategy{}})

	_, err := svc.TenantBarrierInitWithStrategy(context.Background(), tenantID, nil, 0, 0, seal.StrategyNone, nil)

	var barrierErr *BarrierError
	require.ErrorAs(t, err, &barrierErr)
	require.ErrorIs(t, err, ErrNilBarrierStrategy)
}

func TestTenantBarrierInit_ProviderNotRegisteredIsInvalidStrategy(t *testing.T) {
	const tenantID = "key-provider-unregistered"
	svc := newKeyProviderService(t, tenantID, &recordingKeyProvider{
		err: &seal.StrategyNotRegisteredError{Name: seal.StrategyNone, Available: []seal.StrategyID{seal.StrategyPassphrase}},
	})

	_, err := svc.TenantBarrierInitWithStrategy(context.Background(), tenantID, nil, 0, 0, seal.StrategyNone, nil)

	var invalid *InvalidStrategyError
	require.ErrorAs(t, err, &invalid)
	require.Equal(t, string(seal.StrategyNone), invalid.Strategy)
	require.Equal(t, []string{string(seal.StrategyPassphrase)}, invalid.Available)
}
