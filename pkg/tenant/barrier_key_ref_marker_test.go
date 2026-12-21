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
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
)

// markerFaultStore answers getErr, putErr or deleteErr for every
// key-reference marker key, and passes every other key to the node's store.
type markerFaultStore struct {
	seal.StorageBackend
	getErr, putErr, deleteErr error
}

func (s *markerFaultStore) Get(ctx context.Context, key string) ([]byte, error) {
	if strings.HasPrefix(key, barrierKeyRefMarkerPrefix) && s.getErr != nil {
		return nil, s.getErr
	}
	return s.StorageBackend.Get(ctx, key)
}

func (s *markerFaultStore) Put(ctx context.Context, key string, data []byte) error {
	if strings.HasPrefix(key, barrierKeyRefMarkerPrefix) && s.putErr != nil {
		return s.putErr
	}
	return s.StorageBackend.Put(ctx, key, data)
}

func (s *markerFaultStore) Delete(ctx context.Context, key string) error {
	if strings.HasPrefix(key, barrierKeyRefMarkerPrefix) && s.deleteErr != nil {
		return s.deleteErr
	}
	return s.StorageBackend.Delete(ctx, key)
}

var errMarkerStore = errors.New("marker store down")

// faultMarkerStore puts a markerFaultStore in front of the node-local store
// svc keeps its markers in.
func faultMarkerStore(t *testing.T, svc *TenantService) *markerFaultStore {
	t.Helper()
	store := &markerFaultStore{StorageBackend: svc.keyRefMarkers}
	svc.keyRefMarkers = store
	return store
}

// newMarkerService is a service for tenant "acme" whose provider releases a
// credential-free device strategy for keyStatusStrategy, with an init book.
func newMarkerService(t *testing.T) (*TenantService, *bookDouble, *recordingKeyProvider) {
	t.Helper()
	device, err := sealtest.NewDeviceStrategy(keyStatusStrategy)
	require.NoError(t, err)
	provider := &recordingKeyProvider{result: &seal.BarrierKeyStrategy{
		Strategy: device, Credential: seal.CredentialNone, Custody: seal.CustodyOwner,
	}}
	book := &bookDouble{}
	svc := newKeyProviderService(t, "acme", provider, WithNodeID("node-a"), WithBarrierInitBook(book))
	entitleKeyStrategy(t, svc, "acme")
	return svc, book, provider
}

func initWithKeyRef(svc *TenantService, keyRef string) error {
	_, err := svc.TenantBarrierInitWithStrategy(WithTenantID(context.Background(), "acme"), "acme", nil, 0, 0,
		keyStatusStrategy, nil, WithInitStatement([]byte("signed")), WithBarrierKeyRef(keyRef))
	return err
}

func putMarker(t *testing.T, svc *TenantService, tenantID string, marker barrierKeyRefMarker) {
	t.Helper()
	data, err := json.Marshal(marker)
	require.NoError(t, err)
	require.NoError(t, svc.keyRefMarkers.Put(context.Background(), barrierKeyRefMarkerKey(tenantID), data))
}

func markerStatus(t *testing.T, svc *TenantService) *BarrierKeyProviderStatus {
	t.Helper()
	st, err := svc.TenantBarrierStatus(WithTenantID(context.Background(), "acme"), "acme")
	require.NoError(t, err)
	return st.KeyProvider
}

func providerRequests(p *recordingKeyProvider) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.requests)
}

// TestTenantBarrierInit_KeyRefMarkerWritten: an init with a key reference
// leaves its marker, holding the strategy and the reference as JSON, under a
// prefix ListTenants never scans, in the node's own system store (the
// registry's system barrier) and never in the tenant metadata store, which a
// cluster replicates.
func TestTenantBarrierInit_KeyRefMarkerWritten(t *testing.T) {
	svc, book, _ := newMarkerService(t)
	require.NoError(t, initWithKeyRef(svc, providerUnsealKeyRef))
	require.Len(t, book.claimed(), 1)

	data, err := svc.registry.SystemBarrier().Get(context.Background(), "__sys:tenants-barrier-key-ref/acme")
	require.NoError(t, err)
	require.JSONEq(t, `{"strategy_id":"test-kms","key_ref":"kms://owner-key"}`, string(data))
	_, err = svc.store.Get(context.Background(), "__sys:tenants-barrier-key-ref/acme")
	require.ErrorIs(t, err, seal.ErrSecretNotFound, "the marker is not in replicated tenant metadata")

	tenants, err := svc.ListTenants(context.Background())
	require.NoError(t, err)
	require.Len(t, tenants, 1, "the marker is no tenant")
}

// TestTenantBarrierInit_KeyRefMarkerWriteFailsNothingClaimed: a marker that
// cannot be written refuses the init before the statement is claimed or any
// barrier registered.
func TestTenantBarrierInit_KeyRefMarkerWriteFailsNothingClaimed(t *testing.T) {
	svc, book, _ := newMarkerService(t)
	faultMarkerStore(t, svc).putErr = errMarkerStore

	err := initWithKeyRef(svc, providerUnsealKeyRef)
	require.ErrorIs(t, err, errMarkerStore)
	require.Empty(t, book.claimed(), "no statement is claimed")
	requireUnregistered(t, svc, "acme")
}

// TestTenantBarrierInit_KeyRefMarkerBindsLaterInit: a marker an init left
// before it claimed its statement (a crash) refuses a later init naming
// another reference, or none, and admits one naming the same terms.
func TestTenantBarrierInit_KeyRefMarkerBindsLaterInit(t *testing.T) {
	svc, book, _ := newMarkerService(t)
	putMarker(t, svc, "acme", barrierKeyRefMarker{StrategyID: keyStatusStrategy, KeyRef: providerUnsealKeyRef})

	require.Error(t, initWithKeyRef(svc, "kms://other-key"))
	_, err := svc.TenantBarrierInitWithStrategy(WithTenantID(context.Background(), "acme"), "acme", nil, 0, 0,
		seal.StrategyNone, nil, WithInitStatement([]byte("signed")))
	require.Error(t, err, "an init without the marker's reference")
	require.Empty(t, book.claimed(), "no statement is claimed")
	requireUnregistered(t, svc, "acme")

	require.NoError(t, initWithKeyRef(svc, providerUnsealKeyRef))
	require.Len(t, book.claimed(), 1)
}

// TestClaimInit_KeyRefMarkerBindsLaterClaim: claimInit itself refuses terms
// other than a marker's, as a stored statement with other terms is refused.
func TestClaimInit_KeyRefMarkerBindsLaterClaim(t *testing.T) {
	svc, book, _ := newMarkerService(t)
	putMarker(t, svc, "acme", barrierKeyRefMarker{StrategyID: keyStatusStrategy, KeyRef: providerUnsealKeyRef})
	info, err := svc.GetTenant(context.Background(), "acme")
	require.NoError(t, err)

	err = svc.claimInit(context.Background(), info, []byte("signed"), keyStatusStrategy, "kms://other-key")
	require.ErrorIs(t, err, seal.ErrAlreadyInitialized)
	require.Empty(t, book.claimed())
}

// TestResolveStrategy_KeyRefMarkerMismatchRefused: a request naming terms
// other than the marker's is *InitStatementMissingError before any provider
// is asked.
func TestResolveStrategy_KeyRefMarkerMismatchRefused(t *testing.T) {
	svc, _, provider := newMarkerService(t)
	putMarker(t, svc, "acme", barrierKeyRefMarker{StrategyID: keyStatusStrategy, KeyRef: providerUnsealKeyRef})

	_, _, err := svc.resolveStrategy(context.Background(), "acme", keyStatusStrategy, "kms://other-key", 1)
	var missing *InitStatementMissingError
	require.ErrorAs(t, err, &missing)
	require.Zero(t, providerRequests(provider), "the provider is not asked")

	_, _, err = svc.resolveStrategy(context.Background(), "acme", keyStatusStrategy, providerUnsealKeyRef, 1)
	require.NoError(t, err)
}

// TestTenantBarrierUnseal_KeyRefMarkerStatementDeletedAfterRestart: init
// with a reference, restart over the same stores with the statement gone (or
// replaced by one naming another reference): the marker keeps the barrier
// sealed through unsealBarrier's no-statement branch and the watcher's
// self-init, though the provider would release, and status says why.
func TestTenantBarrierUnseal_KeyRefMarkerStatementDeletedAfterRestart(t *testing.T) {
	for name, recorded := range map[string]map[string]BarrierInitTerms{
		"deleted":       nil,
		"other-key-ref": {"acme": {StrategyID: keyStatusStrategy, KeyRef: "kms://other-key", Epoch: 1}},
	} {
		t.Run(name, func(t *testing.T) {
			device, err := sealtest.NewDeviceStrategy(keyStatusStrategy)
			require.NoError(t, err)
			f := newProviderUnsealFixture(t, device)
			f.book.mu.Lock()
			f.book.claims = nil
			f.book.recorded = recorded
			f.book.mu.Unlock()

			var missing *InitStatementMissingError
			require.ErrorAs(t, f.unseal(), &missing)
			require.Equal(t, "acme", missing.TenantID)
			require.True(t, f.barrier(t).IsSealed())

			err = f.svc.TenantBarrierSelfInit(context.Background(), "acme", keyStatusStrategy, providerUnsealKeyRef, 1)
			require.ErrorAs(t, err, &missing)
			require.Zero(t, providerRequests(f.provider), "the provider is never asked")
			require.True(t, f.barrier(t).IsSealed())

			st := markerStatus(t, f.svc)
			require.NotNil(t, st)
			require.Equal(t, keyRefStatementMissing, st.Outcome)
		})
	}
}

// TestTenantBarrierUnseal_KeyRefMarkerUnreadableStaysSealed: a marker that
// cannot be read, or cannot be decoded, keeps the barrier sealed on unseal
// and self-init, and status says the marker is unreadable.
func TestTenantBarrierUnseal_KeyRefMarkerUnreadableStaysSealed(t *testing.T) {
	for name, fault := range map[string]func(t *testing.T, svc *TenantService){
		"read-fails": func(t *testing.T, svc *TenantService) { faultMarkerStore(t, svc).getErr = errMarkerStore },
		"undecodable": func(t *testing.T, svc *TenantService) {
			require.NoError(t, svc.keyRefMarkers.Put(context.Background(), barrierKeyRefMarkerKey("acme"), []byte("{")))
		},
	} {
		t.Run(name, func(t *testing.T) {
			device, err := sealtest.NewDeviceStrategy(keyStatusStrategy)
			require.NoError(t, err)
			f := newProviderUnsealFixture(t, device)
			fault(t, f.svc)

			var berr *BarrierError
			require.ErrorAs(t, f.unseal(), &berr)
			require.Equal(t, "key-ref marker", berr.Op)
			require.True(t, f.barrier(t).IsSealed())
			err = f.svc.TenantBarrierSelfInit(context.Background(), "acme", keyStatusStrategy, providerUnsealKeyRef, 1)
			require.ErrorAs(t, err, &berr)
			require.Zero(t, providerRequests(f.provider), "the provider is never asked")

			st := markerStatus(t, f.svc)
			require.NotNil(t, st)
			require.Equal(t, keyRefMarkerUnreadable, st.Outcome)
		})
	}
}

// TestTenantBarrierUnseal_KeyRefMarkerMatchingStatementUnseals: a marker the
// stored statement matches changes nothing: the barrier unseals through the
// provider, and status reports the provider's outcome.
func TestTenantBarrierUnseal_KeyRefMarkerMatchingStatementUnseals(t *testing.T) {
	device, err := sealtest.NewDeviceStrategy(keyStatusStrategy)
	require.NoError(t, err)
	f := newProviderUnsealFixture(t, device)
	require.NoError(t, f.unseal())
	require.False(t, f.barrier(t).IsSealed())
	st := markerStatus(t, f.svc)
	require.NotNil(t, st)
	require.Equal(t, string(seal.BarrierKeyReleased), st.Outcome)
}

// TestTenantBarrierSelfInit_WritesKeyRefMarker: the node that applies a
// claimed statement with a reference writes its own marker before it keys
// the barrier; a failed write keys nothing.
func TestTenantBarrierSelfInit_WritesKeyRefMarker(t *testing.T) {
	newSelfInit := func(t *testing.T) (*TenantService, *recordingKeyProvider) {
		svc, book, provider := newMarkerService(t)
		book.recorded = map[string]BarrierInitTerms{
			"acme": {StrategyID: keyStatusStrategy, KeyRef: providerUnsealKeyRef, Epoch: 1},
		}
		return svc, provider
	}
	t.Run("written", func(t *testing.T) {
		svc, _ := newSelfInit(t)
		require.NoError(t, svc.TenantBarrierSelfInit(context.Background(), "acme", keyStatusStrategy, providerUnsealKeyRef, 1))
		marker, found, err := svc.keyRefMarker(context.Background(), "acme")
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, barrierKeyRefMarker{StrategyID: keyStatusStrategy, KeyRef: providerUnsealKeyRef}, marker)
	})
	t.Run("write-fails", func(t *testing.T) {
		svc, _ := newSelfInit(t)
		faultMarkerStore(t, svc).putErr = errMarkerStore
		err := svc.TenantBarrierSelfInit(context.Background(), "acme", keyStatusStrategy, providerUnsealKeyRef, 1)
		require.ErrorIs(t, err, errMarkerStore)
		requireUnregistered(t, svc, "acme")
	})
}

// TestReconcileDeletedTenants_RemovesKeyRefMarker: the retirement of a
// tenant removes its marker, and a marker that cannot be removed fails the
// pass, so the next one tries again.
func TestReconcileDeletedTenants_RemovesKeyRefMarker(t *testing.T) {
	svc, _, _ := newMarkerService(t)
	info, err := svc.GetTenant(context.Background(), "acme")
	require.NoError(t, err)
	mem, ok := svc.store.(*seal.MemoryBackend)
	require.True(t, ok)
	putMarker(t, svc, "acme", barrierKeyRefMarker{StrategyID: keyStatusStrategy, KeyRef: providerUnsealKeyRef})
	retireElsewhere(t, mem, info)

	store := faultMarkerStore(t, svc)
	store.deleteErr = errMarkerStore
	report, err := svc.ReconcileDeletedTenants(context.Background())
	require.ErrorIs(t, err, errMarkerStore, "a marker not removed fails the pass")
	require.NotNil(t, report)
	require.NotEmpty(t, report.Failed)
	_, found, err := svc.keyRefMarker(context.Background(), "acme")
	require.NoError(t, err)
	require.True(t, found)

	store.deleteErr = nil
	_, err = svc.ReconcileDeletedTenants(context.Background())
	require.NoError(t, err)
	_, found, err = svc.keyRefMarker(context.Background(), "acme")
	require.NoError(t, err)
	require.False(t, found, "retirement removes the marker")
}

// TestTenantBarrierInit_ShamirKeyRefMarkerRefusesTheClaim: a marker a
// referenced init left also binds a Shamir completion, which claims no
// statement and keys no barrier under it.
func TestTenantBarrierInit_ShamirKeyRefMarkerRefusesTheClaim(t *testing.T) {
	book := &bookDouble{}
	svc, ctx := newShamirClaimService(t, book, "acme")
	first, err := svc.TenantBarrierInitWithStrategy(ctx, "acme", nil, 2, 2, seal.StrategyShamir, shamirClaimRoster(t))
	require.NoError(t, err)
	putMarker(t, svc, "acme", barrierKeyRefMarker{StrategyID: keyStatusStrategy, KeyRef: providerUnsealKeyRef})

	statement := shamirStatement(&seal.ShamirInitParams{Threshold: 2, Roster: first.Roster, UnsealKeyCheck: first.UnsealKeyCheck})
	_, err = svc.TenantBarrierInitWithStrategy(ctx, "acme", nil, 2, 2, seal.StrategyShamir, nil,
		WithInitStatement(statement))
	require.ErrorIs(t, err, seal.ErrAlreadyInitialized)
	require.Empty(t, book.claimed(), "no statement is claimed")
	require.False(t, initialized(t, svc, "acme"))
}
