// Copyright 2026 Jeremy Hahn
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
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
)

// TestTenantBarrierInit_ShamirWithoutBookKeyRefMarkerRefused: a node with no
// init book still checks the marker before it keys a Shamir barrier on the
// echoed split.
func TestTenantBarrierInit_ShamirWithoutBookKeyRefMarkerRefused(t *testing.T) {
	svc, err := NewTenantService(seal.NewMemoryBackend(), newTestBarrierRegistry(t), testLogger(),
		WithTenantHolderDeps(ceremony.HolderDeps{CA: newTenantHolderCA(t), TrustDomain: holderTrustDomain}))
	require.NoError(t, err)
	ctx := tenantAdminCtx("acme")
	_, err = svc.CreateTenant(ctx, "acme", "acme", "", testFirstAdmin())
	require.NoError(t, err)
	first, err := svc.TenantBarrierInitWithStrategy(ctx, "acme", nil, 2, 2, seal.StrategyShamir, shamirClaimRoster(t))
	require.NoError(t, err)
	putMarker(t, svc, "acme", barrierKeyRefMarker{StrategyID: keyStatusStrategy, KeyRef: providerUnsealKeyRef})

	_, err = svc.TenantBarrierInitWithStrategy(ctx, "acme", nil, 2, 2, seal.StrategyShamir, nil,
		WithPreparedShamir(first.Roster, first.UnsealKeyCheck))
	require.ErrorIs(t, err, seal.ErrAlreadyInitialized)
	require.False(t, initialized(t, svc, "acme"))
}

// TestTenantBarrierArmShamir_KeyRefMarkerRefused: a node whose marker names a
// key reference is never armed for holder shares, and a marker it cannot
// read arms nothing.
func TestTenantBarrierArmShamir_KeyRefMarkerRefused(t *testing.T) {
	t.Run("marked", func(t *testing.T) {
		svc, _ := newClaimService(t, &bookDouble{}, "acme")
		_, params := firstNodeShamir(t)
		putMarker(t, svc, "acme", barrierKeyRefMarker{StrategyID: keyStatusStrategy, KeyRef: providerUnsealKeyRef})

		err := svc.TenantBarrierArmShamir(context.Background(), "acme", params.Roster, params.UnsealKeyCheck)
		var missing *InitStatementMissingError
		require.ErrorAs(t, err, &missing)
		requireUnregistered(t, svc, "acme")
	})
	t.Run("unreadable", func(t *testing.T) {
		svc, _ := newClaimService(t, &bookDouble{}, "acme")
		_, params := firstNodeShamir(t)
		faultMarkerStore(t, svc).getErr = errMarkerStore

		err := svc.TenantBarrierArmShamir(context.Background(), "acme", params.Roster, params.UnsealKeyCheck)
		require.ErrorIs(t, err, errMarkerStore)
		requireUnregistered(t, svc, "acme")
	})
}

// TestTenantBarrierInit_RejectedClaimLeavesNoKeyRefMarker: an init whose
// statement the book refuses, or which another stored statement contradicts,
// leaves no marker binding the tenant to its unverified reference, so a later
// init with other terms is not refused for it.
func TestTenantBarrierInit_RejectedClaimLeavesNoKeyRefMarker(t *testing.T) {
	t.Run("book-refuses", func(t *testing.T) {
		svc, book, _ := newMarkerService(t)
		book.err = errStatementMismatch
		require.ErrorIs(t, initWithKeyRef(svc, "kms://attacker-key"), errStatementMismatch)
		_, found, err := svc.keyRefMarker(context.Background(), "acme")
		require.NoError(t, err)
		require.False(t, found, "a refused claim leaves no marker")

		book.err = nil
		require.NoError(t, initWithKeyRef(svc, providerUnsealKeyRef))
	})
	t.Run("other-terms-stored", func(t *testing.T) {
		svc, book, _ := newMarkerService(t)
		book.recorded = map[string]BarrierInitTerms{
			"acme": {StrategyID: keyStatusStrategy, KeyRef: providerUnsealKeyRef, Epoch: 1},
		}
		require.Error(t, initWithKeyRef(svc, "kms://attacker-key"))
		_, found, err := svc.keyRefMarker(context.Background(), "acme")
		require.NoError(t, err)
		require.False(t, found, "no marker is written for terms the book contradicts")
		require.Empty(t, book.claimed(), "no statement is claimed")
	})
}

// TestTenantBarrierSelfInit_ReferencedNeedsAStatement: a self-init naming a
// key reference keys nothing, and asks no provider, unless a stored statement
// names it: a later unseal needs one.
func TestTenantBarrierSelfInit_ReferencedNeedsAStatement(t *testing.T) {
	t.Run("no-book", func(t *testing.T) {
		device, err := sealtest.NewDeviceStrategy(keyStatusStrategy)
		require.NoError(t, err)
		provider := &recordingKeyProvider{result: &seal.BarrierKeyStrategy{
			Strategy: device, Credential: seal.CredentialNone, Custody: seal.CustodyOwner,
		}}
		svc := newKeyProviderService(t, "acme", provider, WithNodeID("node-a"))
		entitleKeyStrategy(t, svc, "acme")

		err = svc.TenantBarrierSelfInit(context.Background(), "acme", keyStatusStrategy, providerUnsealKeyRef, 1)
		var required *InitStatementRequiredError
		require.ErrorAs(t, err, &required)
		require.Zero(t, providerRequests(provider), "the provider is not asked")
		requireUnregistered(t, svc, "acme")
	})
	t.Run("no-statement", func(t *testing.T) {
		svc, _, provider := newMarkerService(t)
		err := svc.TenantBarrierSelfInit(context.Background(), "acme", keyStatusStrategy, providerUnsealKeyRef, 1)
		var missing *InitStatementMissingError
		require.ErrorAs(t, err, &missing)
		require.Zero(t, providerRequests(provider), "the provider is not asked")
		requireUnregistered(t, svc, "acme")
	})
}

// fadingBook answers its book's statements for the next answers reads, and
// no statement after them, as a book whose statement is deleted mid-unseal.
type fadingBook struct {
	*bookDouble
	mu      sync.Mutex
	answers int
}

func (b *fadingBook) TenantInit(ctx context.Context, tenantID string) (BarrierInitTerms, bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.answers == 0 {
		return BarrierInitTerms{}, false, nil
	}
	b.answers--
	return b.bookDouble.TenantInit(ctx, tenantID)
}

// TestTenantBarrierUnseal_KeyRefMarkerDispatchesOnTheStatementItChecked: a
// marked barrier dispatches on the statement its marker was checked against,
// read once: a statement deleted after that read never sends the unseal to a
// registered-strategy fallback.
func TestTenantBarrierUnseal_KeyRefMarkerDispatchesOnTheStatementItChecked(t *testing.T) {
	device, err := sealtest.NewDeviceStrategy(keyStatusStrategy)
	require.NoError(t, err)
	f := newProviderUnsealFixture(t, device)
	f.svc.initBook = &fadingBook{bookDouble: f.book, answers: 1}

	require.Error(t, f.unseal())
	require.Equal(t, 1, providerRequests(f.provider), "the marked barrier goes to its provider")
	require.True(t, f.barrier(t).IsSealed())
}

// TestTenantBarrierStatus_KeyRefMarkerPollKeepsAttemptTime: status polled
// while a marker keeps the barrier sealed reports the last provider attempt's
// time, unchanged by the poll; with none, the time is omitted.
func TestTenantBarrierStatus_KeyRefMarkerPollKeepsAttemptTime(t *testing.T) {
	device, err := sealtest.NewDeviceStrategy(keyStatusStrategy)
	require.NoError(t, err)
	f := newProviderUnsealFixture(t, device)
	f.book.mu.Lock()
	f.book.claims = nil
	f.book.mu.Unlock()
	var missing *InitStatementMissingError
	require.ErrorAs(t, f.unseal(), &missing)

	first := markerStatus(t, f.svc)
	require.NotNil(t, first)
	require.Equal(t, keyRefStatementMissing, first.Outcome)
	require.False(t, first.AttemptedAt.IsZero(), "the init's provider attempt is reported")
	second := markerStatus(t, f.svc)
	require.Equal(t, first.AttemptedAt, second.AttemptedAt, "a poll is no provider attempt")

	// A marker with no provider attempt behind it reports no time at all.
	svc, _, _ := newMarkerService(t)
	putMarker(t, svc, "acme", barrierKeyRefMarker{StrategyID: keyStatusStrategy, KeyRef: providerUnsealKeyRef})
	none := markerStatus(t, svc)
	require.NotNil(t, none)
	require.Equal(t, keyRefStatementMissing, none.Outcome)
	require.True(t, none.AttemptedAt.IsZero(), "a poll is no provider attempt")
	data, err := json.Marshal(none)
	require.NoError(t, err)
	require.NotContains(t, string(data), "attempted_at")
}
