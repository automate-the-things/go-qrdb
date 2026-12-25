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
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// TestTenantBarrierInit_InactiveBookDropsItsMarker: a book refused by the
// per-node barrier keys gate refuses the claim before anything is proposed,
// so the claim can never commit and its marker is removed: an init with
// other terms, once the gate opens, is not refused by it.
func TestTenantBarrierInit_InactiveBookDropsItsMarker(t *testing.T) {
	for name, refusal := range map[string]error{
		"gate":    notActivePerNodeBarrierKeys(),
		"wrapped": fmt.Errorf("claim: %w", notActivePerNodeBarrierKeys()),
	} {
		t.Run(name, func(t *testing.T) {
			svc, book, _ := newMarkerService(t)
			book.err = refusal

			require.Error(t, initWithKeyRef(svc, providerUnsealKeyRef))
			requireMarker(t, svc, false)
			require.Empty(t, book.claimed())

			book.err = nil
			require.NoError(t, initWithKeyRef(svc, "kms://other-key"))
		})
	}
}

// laterEpochBook is a pendingClaimBook whose reads, once a claim is pending,
// find a later epoch naming another key reference: the book shows only the
// latest epoch, so whether the pending claim holds the first one is unknown.
type laterEpochBook struct{ *pendingClaimBook }

func (b *laterEpochBook) ClaimTenantInit(ctx context.Context, tenantID string, strategy seal.StrategyID, keyRef string, statement []byte) error {
	err := b.pendingClaimBook.ClaimTenantInit(ctx, tenantID, strategy, keyRef, statement)
	b.mu.Lock()
	b.recorded = map[string]BarrierInitTerms{tenantID: {StrategyID: keyStatusStrategy, KeyRef: "kms://rotated-key", Epoch: 2}}
	b.mu.Unlock()
	return err
}

// TestTenantBarrierInit_UnknownClaimUnderLaterEpochKeepsItsMarker: a claim
// that timed out, where the book has since advanced to a later epoch naming
// other terms, may hold the first epoch: its marker stays.
func TestTenantBarrierInit_UnknownClaimUnderLaterEpochKeepsItsMarker(t *testing.T) {
	svc, book, _ := newMarkerService(t)
	svc.initBook = &laterEpochBook{pendingClaimBook: &pendingClaimBook{bookDouble: book}}

	require.Error(t, initWithKeyRef(svc, providerUnsealKeyRef))
	requireMarker(t, svc, true)
}

// TestTenantBarrierInit_UnregisteredBarrierWithRootKeyClaimsNothing: a
// barrier this node no longer holds in its registry -- released, as a
// restart leaves it -- still keeps its root key in its pooled store: an init
// with other terms is refused before it writes a marker or claims a
// statement, and leaves the barrier unregistered.
func TestTenantBarrierInit_UnregisteredBarrierWithRootKeyClaimsNothing(t *testing.T) {
	svc, book, _ := newMarkerService(t)
	ctx := context.Background()
	require.NoError(t, initWithKeyRef(svc, providerUnsealKeyRef))
	require.NoError(t, svc.registry.ReleaseTenant(ctx, "acme"))
	require.NoError(t, svc.removeKeyRefMarker(ctx, "acme"))
	book.mu.Lock()
	book.claims = nil
	book.mu.Unlock()

	err := initWithKeyRef(svc, "kms://other-key")
	require.ErrorIs(t, err, seal.ErrAlreadyInitialized)
	require.Empty(t, book.claimed(), "no statement is claimed")
	requireMarker(t, svc, false)
	requireUnregistered(t, svc, "acme")
}

// TestTenantBarrierInit_ShamirPrepareUnderKeyRefMarkerRegistersNothing: a
// marker a referenced init left refuses a Shamir prepare under the init
// lock, before it reconfigures the barrier or registers an officer and
// splits shares the completion -- which the marker refuses as well -- could
// never key.
func TestTenantBarrierInit_ShamirPrepareUnderKeyRefMarkerRegistersNothing(t *testing.T) {
	book := &bookDouble{}
	svc, ctx := newShamirClaimService(t, book, "acme")
	putMarker(t, svc, "acme", barrierKeyRefMarker{StrategyID: keyStatusStrategy, KeyRef: providerUnsealKeyRef})

	first, err := svc.TenantBarrierInitWithStrategy(ctx, "acme", nil, 2, 2, seal.StrategyShamir, shamirClaimRoster(t))
	require.ErrorIs(t, err, seal.ErrAlreadyInitialized)
	require.Nil(t, first, "no shares are split")
	officers, err := svc.TenantBarrierOfficerList(ctx, "acme")
	require.NoError(t, err)
	require.Empty(t, officers, "no officer is registered")
	require.Empty(t, book.claimed())
	require.False(t, initialized(t, svc, "acme"))
}

// TestTenantBarrierInit_ShamirPrepareOverColdRootKeyRegistersNothing: a
// barrier whose root key record exists but whose metadata is missing
// reports no initialization time; its root key still refuses a Shamir
// prepare before it reconfigures the barrier or registers an officer.
func TestTenantBarrierInit_ShamirPrepareOverColdRootKeyRegistersNothing(t *testing.T) {
	book := &bookDouble{}
	svc, ctx := newShamirClaimService(t, book, "acme")
	// The tenant barrier namespaces its store under "acme/".
	base := seal.NewMemoryBackend()
	require.NoError(t, base.Put(ctx, "acme/tenant/acme/root-key", []byte(`{"sealed":"by another strategy"}`)))
	registerColdBarrier(t, svc, "acme", base)
	before, err := svc.registry.TenantStatus("acme")
	require.NoError(t, err)

	first, err := svc.TenantBarrierInitWithStrategy(ctx, "acme", nil, 2, 2, seal.StrategyShamir, shamirClaimRoster(t))
	require.ErrorIs(t, err, seal.ErrAlreadyInitialized)
	require.Nil(t, first, "no shares are split")
	officers, err := svc.TenantBarrierOfficerList(ctx, "acme")
	require.NoError(t, err)
	require.Empty(t, officers, "no officer is registered")
	after, err := svc.registry.TenantStatus("acme")
	require.NoError(t, err)
	require.Equal(t, before, after, "the barrier is not reconfigured")
}

// TestReconcileDeletedTenants_AbsentKeyRefMarkerWritesNothing: a pass over a
// retired tenant that has no marker deletes nothing -- a delete is a
// tombstone write, on every pass -- and a marker read that fails fails the
// pass, so the next one tries again.
func TestReconcileDeletedTenants_AbsentKeyRefMarkerWritesNothing(t *testing.T) {
	svc, _, _ := newMarkerService(t)
	info, err := svc.GetTenant(context.Background(), "acme")
	require.NoError(t, err)
	mem, ok := svc.store.(*seal.MemoryBackend)
	require.True(t, ok)
	retireElsewhere(t, mem, info)

	store := faultMarkerStore(t, svc)
	store.deleteErr = errMarkerStore
	for pass := 0; pass < 2; pass++ {
		_, err = svc.ReconcileDeletedTenants(context.Background())
		require.NoError(t, err, "pass %d deleted an absent marker", pass)
	}

	store.deleteErr = nil
	store.getErr = errMarkerStore
	report, err := svc.ReconcileDeletedTenants(context.Background())
	require.ErrorIs(t, err, errMarkerStore, "a marker that cannot be read fails the pass")
	require.NotNil(t, report)
	require.NotEmpty(t, report.Failed)
}
