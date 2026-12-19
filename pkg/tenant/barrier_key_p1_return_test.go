// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package tenant

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-enclave"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
)

// credentialKeyProvider releases a sealtest device strategy for a key
// reference, as sealtest.KeyProvider does, but declares credential as what
// it needs from a caller.
type credentialKeyProvider struct {
	keys       *sealtest.KeyProvider
	credential seal.CredentialKind
}

func (p *credentialKeyProvider) BarrierStrategy(ctx context.Context, req seal.BarrierKeyRequest) (seal.BarrierKeyStrategy, error) {
	resolved, err := p.keys.BarrierStrategy(ctx, req)
	resolved.Credential = p.credential
	return resolved, err
}

// TestTenantBarrierInit_KeyRefStrategyNeedsCredentialRefused refuses an init
// whose key reference resolves to a protected strategy declaring a
// passphrase, then shares: nothing is claimed, no barrier is initialized, no
// provider outcome is recorded, and the caller's passphrase reaches nothing.
func TestTenantBarrierInit_KeyRefStrategyNeedsCredentialRefused(t *testing.T) {
	for _, credential := range []seal.CredentialKind{seal.CredentialPassphrase, seal.CredentialShares} {
		t.Run(credential.String(), func(t *testing.T) {
			book := &bookDouble{}
			provider := &credentialKeyProvider{keys: sealtest.NewKeyProvider(), credential: credential}
			svc := newKeyProviderService(t, "acme", provider, WithBarrierInitBook(book))
			entitleKeyStrategy(t, svc, "acme")
			ctx := WithTenantID(context.Background(), "acme")

			_, err := svc.TenantBarrierInitWithStrategy(ctx, "acme", []byte("owner-passphrase"), 0, 0, keyStatusStrategy, nil,
				WithInitStatement([]byte("signed")), WithBarrierKeyRef(providerUnsealKeyRef))
			var notHonored *seal.KeyRefNotHonoredError
			require.ErrorAs(t, err, &notHonored)
			require.Equal(t, keyStatusStrategy, notHonored.Strategy)
			require.Empty(t, book.claimed(), "no statement is claimed")
			st, err := svc.TenantBarrierStatus(ctx, "acme")
			require.NoError(t, err)
			require.False(t, st.Initialized)
			require.Nil(t, st.KeyProvider, "a configuration error records no provider outcome")
		})
	}
}

// TestTenantBarrierUnseal_KeyRefStrategyNeedsCredentialRefused: a provider
// that turns to a strategy declaring a passphrase after init is refused on
// the resolve again, and the barrier stays sealed.
func TestTenantBarrierUnseal_KeyRefStrategyNeedsCredentialRefused(t *testing.T) {
	device, err := sealtest.NewDeviceStrategy(keyStatusStrategy)
	require.NoError(t, err)
	f := newProviderUnsealFixture(t, device)
	f.provider.mu.Lock()
	f.provider.result.Credential = seal.CredentialPassphrase
	f.provider.mu.Unlock()

	err = f.unseal()
	if !errors.Is(err, seal.ErrKeyRefNotHonored) {
		t.Fatalf("unseal with a strategy that takes a credential = %v, want seal.ErrKeyRefNotHonored", err)
	}
	require.True(t, f.barrier(t).IsSealed())
}


// TestTenantBarrierUnseal_KeyRefStrategyNeedsCredentialRecordedAsRefusal: a
// barrier released by its provider once, then restarted, whose provider now
// declares a passphrase for the same key reference is refused, and the
// status shows that attempt as a refusal at its own time, not the earlier
// release.
func TestTenantBarrierUnseal_KeyRefStrategyNeedsCredentialRecordedAsRefusal(t *testing.T) {
	device, err := sealtest.NewDeviceStrategy(keyStatusStrategy)
	require.NoError(t, err)
	f := newProviderUnsealFixture(t, device)
	ctx := WithTenantID(context.Background(), "acme")

	require.NoError(t, f.unseal())
	released, err := f.svc.TenantBarrierStatus(ctx, "acme")
	require.NoError(t, err)
	require.NotNil(t, released.KeyProvider)
	require.Equal(t, string(seal.BarrierKeyReleased), released.KeyProvider.Outcome)
	require.False(t, released.KeyProvider.AttemptedAt.IsZero())

	f.restart(t)
	f.provider.mu.Lock()
	f.provider.result.Credential = seal.CredentialPassphrase
	f.provider.mu.Unlock()
	// Attempt times are kept to the second.
	time.Sleep(1100 * time.Millisecond)

	err = f.unseal()
	require.ErrorIs(t, err, seal.ErrKeyRefNotHonored)
	require.True(t, f.barrier(t).IsSealed())
	st, err := f.svc.TenantBarrierStatus(ctx, "acme")
	require.NoError(t, err)
	require.NotNil(t, st.KeyProvider)
	require.Equal(t, string(seal.BarrierKeyRefused), st.KeyProvider.Outcome)
	require.True(t, st.KeyProvider.AttemptedAt.After(released.KeyProvider.AttemptedAt),
		"refused attempt at %v, want after the release at %v", st.KeyProvider.AttemptedAt, released.KeyProvider.AttemptedAt)
}

// TestTenantBarrierSelfInit_OutageWrappingAlreadyInitializedIsAnOutage: a
// released strategy whose init answers an outage wrapping
// seal.ErrAlreadyInitialized is an outage, recorded as one, and the barrier
// is not acknowledged as initialized.
// sealFaultStrategy is a sealtest device strategy whose seal answers err.
type sealFaultStrategy struct {
	*sealtest.DeviceStrategy
	err error
}

func (s *sealFaultStrategy) SealRootKey(context.Context, []byte, seal.Credentials) (*seal.SealedRootKey, error) {
	return nil, s.err
}

func (s *sealFaultStrategy) SealRootKeyProtected(context.Context, enclave.ByteAccess, seal.Credentials) (*seal.SealedRootKey, error) {
	return nil, s.err
}

func TestTenantBarrierSelfInit_OutageWrappingAlreadyInitializedIsAnOutage(t *testing.T) {
	device, err := sealtest.NewDeviceStrategy(keyStatusStrategy)
	require.NoError(t, err)
	strategy := &sealFaultStrategy{DeviceStrategy: device,
		err: &seal.BarrierKeyUnavailableError{Barrier: "tenant/acme", Err: seal.ErrAlreadyInitialized}}
	provider := &recordingKeyProvider{result: &seal.BarrierKeyStrategy{
		Strategy: strategy, Credential: seal.CredentialNone, Custody: seal.CustodyOwner,
	}}
	book := &bookDouble{recorded: map[string]BarrierInitTerms{
		"acme": {StrategyID: keyStatusStrategy, KeyRef: providerUnsealKeyRef, Epoch: 1},
	}}
	svc := newKeyProviderService(t, "acme", provider, WithNodeID("node-a"), WithBarrierInitBook(book))

	err = svc.TenantBarrierSelfInit(context.Background(), "acme", keyStatusStrategy, providerUnsealKeyRef, 1)
	require.ErrorIs(t, err, seal.ErrBarrierKeyUnavailable)
	require.NotErrorIs(t, err, seal.ErrAlreadyInitialized, "the outage's cause stays on the node")
	st, err := svc.TenantBarrierStatus(WithTenantID(context.Background(), "acme"), "acme")
	require.NoError(t, err)
	require.False(t, st.Initialized)
	require.NotNil(t, st.KeyProvider)
	require.Equal(t, string(seal.BarrierKeyUnavailable), st.KeyProvider.Outcome)
}

// TestTenantBarrierUnseal_RegisteredStrategyRefusalSanitized: a standalone
// tenant initialized with an injected strategy, no statement and no key
// reference unseals through its registered strategy; a refusal that strategy
// answers reaches the caller without the provider's reason.
func TestTenantBarrierUnseal_RegisteredStrategyRefusalSanitized(t *testing.T) {
	device, err := sealtest.NewDeviceStrategy(keyStatusStrategy)
	require.NoError(t, err)
	provider := &recordingKeyProvider{result: &seal.BarrierKeyStrategy{
		Strategy: device, Credential: seal.CredentialNone, Custody: seal.CustodyOwner,
	}}
	svc := newKeyProviderService(t, "acme", provider)
	entitleKeyStrategy(t, svc, "acme")
	ctx := WithTenantID(context.Background(), "acme")
	_, err = svc.TenantBarrierInitWithStrategy(ctx, "acme", nil, 0, 0, keyStatusStrategy, nil)
	require.NoError(t, err)
	require.NoError(t, svc.registry.SealTenant("acme"))

	const reason = "pcr 7 mismatch on node-a"
	device.InjectFault(&seal.BarrierKeyRefusedError{Barrier: "tenant/acme", Reason: reason})
	err = svc.TenantBarrierUnseal(ctx, "acme", []byte("unused"))
	require.ErrorIs(t, err, seal.ErrBarrierKeyRefused)
	var refused *seal.BarrierKeyRefusedError
	require.ErrorAs(t, err, &refused)
	require.Empty(t, refused.Reason, "the provider's reason stays on the node")
	require.False(t, strings.Contains(err.Error(), reason))
}

// TestTenantBarrierInit_ShamirCompletionKeepsTheCurrentStatement: a prepared
// split never keys a barrier whose book names another configuration, whether
// the echo carries no statement or replays the first Shamir statement after a
// later epoch was signed.
func TestTenantBarrierInit_ShamirCompletionKeepsTheCurrentStatement(t *testing.T) {
	referenced := BarrierInitTerms{StrategyID: keyStatusStrategy, KeyRef: providerUnsealKeyRef, Epoch: 1}
	for name, c := range map[string]struct {
		current   BarrierInitTerms
		statement bool
		check     func(t *testing.T, err error)
	}{
		"no statement under a referenced statement": {referenced, false, func(t *testing.T, err error) {
			var required *InitStatementRequiredError
			require.ErrorAs(t, err, &required)
		}},
		"replayed statement under a later epoch": {BarrierInitTerms{StrategyID: keyStatusStrategy, KeyRef: providerUnsealKeyRef, Epoch: 2}, true, func(t *testing.T, err error) {
			require.ErrorIs(t, err, seal.ErrAlreadyInitialized)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			book := &bookDouble{}
			svc, ctx := newShamirClaimService(t, book, "acme")
			p := prepareShamir(t, svc, ctx, "acme")
			book.mu.Lock()
			book.recorded = map[string]BarrierInitTerms{"acme": c.current}
			book.mu.Unlock()

			opts := []TenantBarrierInitOption{WithPreparedShamir(p.Roster, p.UnsealKeyCheck)}
			if c.statement {
				opts = append(opts, WithInitStatement(shamirStatement(p)))
			}
			_, err := svc.TenantBarrierInitWithStrategy(ctx, "acme", nil, 2, 2, seal.StrategyShamir, nil, opts...)
			c.check(t, err)
			require.False(t, initialized(t, svc, "acme"), "the split keyed a barrier another statement governs")
		})
	}
}

// TestTenantBarrierUnseal_SupersededByAReleaseThatLeftItSealed: the newer
// release that superseded an unseal no longer has the barrier open, so the
// older call answers a retryable outage, never AlreadyUnsealed.
func TestTenantBarrierUnseal_SupersededByAReleaseThatLeftItSealed(t *testing.T) {
	var gated *gatedKeyProvider
	f := newKeyStatusFixtureOver(t, func(p *sealtest.KeyProvider) seal.BarrierKeyProvider {
		gated = &gatedKeyProvider{inner: p}
		return gated
	})
	f.restart(t)

	entered, release := gated.hold()
	older := make(chan error, 1)
	go func() { older <- f.unseal() }()
	<-entered
	require.NoError(t, f.unseal())
	require.NoError(t, f.svc.registry.SealTenant("acme"))
	close(release)

	err := <-older
	require.NotErrorIs(t, err, seal.ErrAlreadyUnsealed)
	require.ErrorIs(t, err, seal.ErrBarrierKeyUnavailable)
	require.True(t, f.status(t).Sealed)
}

// TestTenantBarrierStatus_UnreferencedStatementReportsNoProvider: once the
// current signed statement names no key reference, the outcome recorded for
// the earlier referenced configuration is not reported.
func TestTenantBarrierStatus_UnreferencedStatementReportsNoProvider(t *testing.T) {
	f := newKeyStatusFixture(t)
	require.NotNil(t, f.status(t).KeyProvider, "the referenced configuration's release is reported")

	book, ok := f.svc.initBook.(*bookDouble)
	require.True(t, ok)
	book.mu.Lock()
	book.recorded = map[string]BarrierInitTerms{"acme": {StrategyID: keyStatusStrategy, Epoch: 2}}
	book.mu.Unlock()
	// The marker names the reference the statement lost: status says so.
	require.Equal(t, keyRefStatementMissing, f.status(t).KeyProvider.Outcome)
	// A barrier with no marker (keyed before markers) reports no provider.
	require.NoError(t, f.svc.removeKeyRefMarker(f.ctx, "acme"))
	require.Nil(t, f.status(t).KeyProvider)
}

// size is the number of keys held or waited on.
func (k *keyedLock) size() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return len(k.entries)
}

// TestLockInit_ReleasesItsEntry: an init lock keeps no entry once every
// holder and waiter is gone, so tenants a node only inspected cost nothing,
// and it still excludes a second holder of the same tenant.
func TestLockInit_ReleasesItsEntry(t *testing.T) {
	svc := newKeyProviderService(t, "acme", sealtest.NewKeyProvider())
	for _, id := range []string{"retired-1", "retired-2", "retired-3"} {
		svc.lockInit(id)()
	}
	require.Zero(t, svc.initLocks.size())

	unlock := svc.lockInit("acme")
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		entered bool
	)
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer svc.lockInit("acme")()
		mu.Lock()
		entered = true
		mu.Unlock()
	}()
	require.Eventually(t, func() bool {
		svc.initLocks.mu.Lock()
		defer svc.initLocks.mu.Unlock()
		return svc.initLocks.entries["acme"].refs == 2
	}, time.Second, time.Millisecond, "the second holder waits on the same entry")
	mu.Lock()
	require.False(t, entered, "a second holder entered a held init lock")
	mu.Unlock()
	unlock()
	wg.Wait()
	require.True(t, entered)
	require.Zero(t, svc.initLocks.size())
}
