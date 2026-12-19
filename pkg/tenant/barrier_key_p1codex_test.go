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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealretire"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
)

// TestKeyRefMarkers_StagedByEnableEncryption: the keyspace an
// enable-encryption migration stages, verifies and commits includes the
// key-reference markers, under a staging prefix of their own.
func TestKeyRefMarkers_StagedByEnableEncryption(t *testing.T) {
	staging := map[string]bool{}
	var found bool
	for _, rec := range sealretire.StagedRecords() {
		require.False(t, staging[rec.StagingPrefix], "staging prefix %q shared", rec.StagingPrefix)
		staging[rec.StagingPrefix] = true
		found = found || rec.Prefix == barrierKeyRefMarkerPrefix
	}
	require.True(t, found, "enable-encryption stages %q", barrierKeyRefMarkerPrefix)
}

// requireMarker asserts whether acme has a key-reference marker.
func requireMarker(t *testing.T, svc *TenantService, want bool) {
	t.Helper()
	_, found, err := svc.keyRefMarker(context.Background(), "acme")
	require.NoError(t, err)
	require.Equal(t, want, found, "acme's key-reference marker present")
}

// TestTenantBarrierUnseal_UnmarkedKeyedBarrierIsMarked: a barrier keyed
// under a reference before markers existed (a valid statement, no marker) is
// marked by its first unseal, so a statement removed later keeps it sealed
// instead of opening it as a statementless barrier.
func TestTenantBarrierUnseal_UnmarkedKeyedBarrierIsMarked(t *testing.T) {
	device, err := sealtest.NewDeviceStrategy(keyStatusStrategy)
	require.NoError(t, err)
	f := newProviderUnsealFixture(t, device)
	require.NoError(t, f.svc.removeKeyRefMarker(context.Background(), "acme"))

	require.NoError(t, f.unseal())
	requireMarker(t, f.svc, true)

	f.restart(t)
	f.setStatement(nil)
	var missing *InitStatementMissingError
	require.ErrorAs(t, f.unseal(), &missing)
	require.True(t, f.barrier(t).IsSealed())
}

// TestTenantBarrierInit_ReferencedInitOfAnInitializedBarrierClaimsNothing:
// a referenced init of a barrier already initialized without a statement is
// refused before its terms are claimed or marked.
func TestTenantBarrierInit_ReferencedInitOfAnInitializedBarrierClaimsNothing(t *testing.T) {
	svc, book, _ := newMarkerService(t)
	_, err := svc.TenantBarrierInitWithStrategy(WithTenantID(context.Background(), "acme"), "acme", nil, 0, 0,
		seal.StrategyNone, nil)
	require.NoError(t, err)

	require.ErrorIs(t, initWithKeyRef(svc, providerUnsealKeyRef), seal.ErrAlreadyInitialized)
	require.Empty(t, book.claimed(), "no terms are claimed")
	requireMarker(t, svc, false)
}

// readbackFailBook is a book whose reads fail once a claim is stored: a
// claim accepted whose readback cannot be made.
type readbackFailBook struct{ *bookDouble }

func (b readbackFailBook) TenantInit(ctx context.Context, tenantID string) (BarrierInitTerms, bool, error) {
	if len(b.claimed()) > 0 {
		return BarrierInitTerms{}, false, errors.New("book unreachable")
	}
	return b.bookDouble.TenantInit(ctx, tenantID)
}

// lateCommitBook stores a claim and then answers an error: a claim whose
// commit the caller cannot know.
type lateCommitBook struct{ *bookDouble }

func (b lateCommitBook) ClaimTenantInit(ctx context.Context, tenantID string, strategy seal.StrategyID, keyRef string, statement []byte) error {
	if err := b.bookDouble.ClaimTenantInit(ctx, tenantID, strategy, keyRef, statement); err != nil {
		return err
	}
	return errors.New("claim outcome unknown")
}

// TestTenantBarrierInit_MarkerKeptUnlessClaimRejected: an init whose claim
// fails keeps its marker unless the book shows the claim rejected.
func TestTenantBarrierInit_MarkerKeptUnlessClaimRejected(t *testing.T) {
	for name, tc := range map[string]struct {
		book func(*bookDouble) BarrierInitBook
		kept bool
	}{
		"readback-fails": {func(b *bookDouble) BarrierInitBook { return readbackFailBook{b} }, true},
		"commit-unknown": {func(b *bookDouble) BarrierInitBook { return lateCommitBook{b} }, true},
		"claim-rejected": {func(b *bookDouble) BarrierInitBook {
			b.err = errors.New("statement refused")
			return b
		}, false},
	} {
		t.Run(name, func(t *testing.T) {
			svc, book, _ := newMarkerService(t)
			svc.initBook = tc.book(book)
			require.Error(t, initWithKeyRef(svc, providerUnsealKeyRef))
			requireMarker(t, svc, tc.kept)
		})
	}
}

// TestTenantBarrierStatus_UnreadableStatementSuppressesCachedStatus: while
// the statement cannot be read, status reports no provider record, with or
// without a marker.
func TestTenantBarrierStatus_UnreadableStatementSuppressesCachedStatus(t *testing.T) {
	for name, marked := range map[string]bool{"marker": true, "no-marker": false} {
		t.Run(name, func(t *testing.T) {
			device, err := sealtest.NewDeviceStrategy(keyStatusStrategy)
			require.NoError(t, err)
			f := newProviderUnsealFixture(t, device)
			if !marked {
				require.NoError(t, f.svc.removeKeyRefMarker(context.Background(), "acme"))
			}
			require.NoError(t, f.unseal())
			if !marked {
				require.NoError(t, f.svc.removeKeyRefMarker(context.Background(), "acme"))
			}
			require.NotNil(t, markerStatus(t, f.svc), "the release is reported while the statement verifies")

			f.book.mu.Lock()
			f.book.readErr = errors.New("statement signature invalid")
			f.book.mu.Unlock()
			require.Nil(t, markerStatus(t, f.svc))
		})
	}
}

// TestTenantBarrierInit_FailedOwnerInitOfRetiredTenantIsNotFound: an owner
// init whose provider refuses while the tenant is retired answers
// ErrTenantNotFound (docs/plans/2697.md, R8).
func TestTenantBarrierInit_FailedOwnerInitOfRetiredTenantIsNotFound(t *testing.T) {
	svc, _, provider := newMarkerService(t)
	provider.err = &seal.BarrierKeyRefusedError{Barrier: "tenant/acme", Reason: "revoked"}
	hooked := &afterAnswerKeyProvider{inner: provider}
	svc.keyProvider = hooked
	hooked.after = func() {
		require.NoError(t, svc.store.Delete(context.Background(), metadataPrefix+"acme"))
	}

	err := initWithKeyRef(svc, providerUnsealKeyRef)
	require.ErrorIs(t, err, ErrTenantNotFound)
	require.NotErrorIs(t, err, seal.ErrBarrierKeyRefused)
}
