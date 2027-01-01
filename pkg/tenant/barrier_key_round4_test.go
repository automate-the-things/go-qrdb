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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
)

// rootKeyFaultStore answers readErr for every read of a root key record --
// an Exists or a Get of a key ending in /root-key -- and passes everything
// else to the memory backend it wraps.
type rootKeyFaultStore struct {
	*seal.MemoryBackend
	readErr error
}

func (s *rootKeyFaultStore) Exists(ctx context.Context, key string) (bool, error) {
	if s.readErr != nil && strings.HasSuffix(key, "/root-key") {
		return false, s.readErr
	}
	return s.MemoryBackend.Exists(ctx, key)
}

func (s *rootKeyFaultStore) Get(ctx context.Context, key string) ([]byte, error) {
	if s.readErr != nil && strings.HasSuffix(key, "/root-key") {
		return nil, s.readErr
	}
	return s.MemoryBackend.Get(ctx, key)
}

// registerColdBarrier registers tenantID's barrier over base, as a restart
// finds it: no initialization metadata, so its status reports no
// initialization time.
func registerColdBarrier(t *testing.T, svc *TenantService, tenantID string, base seal.StorageBackend) {
	t.Helper()
	registerBarrierOver(t, svc, tenantID, base)
	st, err := svc.registry.TenantStatus(tenantID)
	require.NoError(t, err)
	require.True(t, st.InitializedAt.IsZero(), "the cold barrier reports no initialization time")
}

// registerBarrierOver registers tenantID's barrier over base, whatever its
// stored record says and whether or not it can be read.
func registerBarrierOver(t *testing.T, svc *TenantService, tenantID string, base seal.StorageBackend) {
	t.Helper()
	device, err := sealtest.NewDeviceStrategy(keyStatusStrategy)
	require.NoError(t, err)
	_, err = svc.registry.RegisterTenant(context.Background(), tenantID, base,
		seal.BarrierConfig{RootKeyPath: "tenant/" + tenantID + "/root-key"}, device)
	require.NoError(t, err)
}

// requireNoMarker fails when tenantID has a key-reference marker.
func requireNoMarker(t *testing.T, svc *TenantService, tenantID string) {
	t.Helper()
	data, err := svc.keyRefMarkers.Get(context.Background(), barrierKeyRefMarkerKey(tenantID))
	if err == nil && data != nil {
		t.Fatalf("tenant %s has a key-reference marker %s, want none", tenantID, data)
	}
	if err != nil && !errors.Is(err, seal.ErrSecretNotFound) {
		t.Fatalf("read marker: %v", err)
	}
}

// TestTenantBarrierInit_ColdBarrierWithRootKeyClaimsNothing: a barrier whose
// root key record exists but whose metadata is missing is refused before the
// init writes a marker or claims a statement naming its terms.
func TestTenantBarrierInit_ColdBarrierWithRootKeyClaimsNothing(t *testing.T) {
	svc, book, _ := newMarkerService(t)
	// The tenant barrier namespaces its store under "acme/".
	base := seal.NewMemoryBackend()
	require.NoError(t, base.Put(context.Background(), "acme/tenant/acme/root-key", []byte(`{"strategy":"another-strategy"}`)))
	registerColdBarrier(t, svc, "acme", base)

	err := initWithKeyRef(svc, providerUnsealKeyRef)
	require.ErrorIs(t, err, seal.ErrAlreadyInitialized)
	require.Empty(t, book.claimed(), "no statement is claimed")
	requireNoMarker(t, svc, "acme")
}

// TestTenantBarrierInit_RootKeyReadFailureClaimsNothing: a root key record
// that cannot be read refuses the init with the read failure, before any
// marker or statement.
func TestTenantBarrierInit_RootKeyReadFailureClaimsNothing(t *testing.T) {
	svc, book, _ := newMarkerService(t)
	readErr := errors.New("root key store down")
	base := &rootKeyFaultStore{MemoryBackend: seal.NewMemoryBackend()}
	registerColdBarrier(t, svc, "acme", base)
	base.readErr = readErr

	err := initWithKeyRef(svc, providerUnsealKeyRef)
	require.ErrorIs(t, err, readErr)
	require.NotErrorIs(t, err, seal.ErrAlreadyInitialized)
	require.Empty(t, book.claimed(), "no statement is claimed")
	requireNoMarker(t, svc, "acme")
}

// TestTenantBarrierSelfInit_StalePlatformStatementInitializesNothing: a
// platform statement delivered after the stored statement advanced to a
// referenced configuration registers and initializes nothing, with or
// without a marker that matches the stored statement.
func TestTenantBarrierSelfInit_StalePlatformStatementInitializesNothing(t *testing.T) {
	for _, marked := range []bool{false, true} {
		t.Run(map[bool]string{false: "unmarked", true: "marked"}[marked], func(t *testing.T) {
			book := &bookDouble{}
			svc, reg := newPlatformService(t, book, &platformSignerDouble{raw: []byte("signed")})
			ctx := context.Background()
			_, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationRaft, WithBarrierAutoUnseal(true), testFirstAdmin())
			require.NoError(t, err)
			joinWithoutBarrier(t, reg, "acme")
			advanced := BarrierInitTerms{StrategyID: keyStatusStrategy, KeyRef: providerUnsealKeyRef, Epoch: 2}
			book.mu.Lock()
			book.recorded = map[string]BarrierInitTerms{"acme": advanced}
			book.mu.Unlock()
			if marked {
				putMarker(t, svc, "acme", barrierKeyRefMarker{StrategyID: advanced.StrategyID, KeyRef: advanced.KeyRef})
			}

			require.NoError(t, svc.TenantBarrierSelfInit(ctx, "acme", seal.StrategySystemBarrier, "", 1))
			_, err = reg.GetTenant("acme")
			require.ErrorIs(t, err, seal.ErrTenantNotFound, "the stale statement registered a barrier")
		})
	}
}

// TestTenantBarrierSelfInit_PlatformStatementReadFailureInitializesNothing:
// a stored statement that cannot be read under the lock refuses the
// platform self-init with the read failure.
func TestTenantBarrierSelfInit_PlatformStatementReadFailureInitializesNothing(t *testing.T) {
	book := &bookDouble{}
	svc, reg := newPlatformService(t, book, &platformSignerDouble{raw: []byte("signed")})
	ctx := context.Background()
	_, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationRaft, WithBarrierAutoUnseal(true), testFirstAdmin())
	require.NoError(t, err)
	joinWithoutBarrier(t, reg, "acme")
	readErr := errors.New("init book unreadable")
	book.mu.Lock()
	book.readErr = readErr
	book.mu.Unlock()

	require.ErrorIs(t, svc.TenantBarrierSelfInit(ctx, "acme", seal.StrategySystemBarrier, "", 1), readErr)
	_, err = reg.GetTenant("acme")
	require.ErrorIs(t, err, seal.ErrTenantNotFound)
}

// refusedClaimError is a book's definitive refusal of a claim, as
// barrierinit's statement and conflict errors are (ClaimRefusal).
type refusedClaimError struct{}

func (refusedClaimError) Error() string      { return "statement refused" }
func (refusedClaimError) ClaimRefused() bool { return true }

// pendingClaimBook answers every claim with an error whose outcome is
// unknown and stores nothing: the proposal is still in flight, and commit
// stores it later, after the init's readback found no statement.
type pendingClaimBook struct {
	*bookDouble
	pending []initClaim
}

func (b *pendingClaimBook) ClaimTenantInit(_ context.Context, tenantID string, strategy seal.StrategyID, keyRef string, statement []byte) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.pending = append(b.pending, initClaim{tenantID, strategy, keyRef, string(statement)})
	return errors.New("claim proposal outcome unknown")
}

func (b *pendingClaimBook) commit() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.claims, b.pending = append(b.claims, b.pending...), nil
}

// TestTenantBarrierInit_PendingClaimKeepsItsMarker: a claim whose outcome is
// unknown keeps its marker though the readback finds no statement, so when
// the proposal commits afterward the marker still binds the barrier to its
// terms and an init with other terms is refused.
func TestTenantBarrierInit_PendingClaimKeepsItsMarker(t *testing.T) {
	svc, book, _ := newMarkerService(t)
	pending := &pendingClaimBook{bookDouble: book}
	svc.initBook = pending

	require.Error(t, initWithKeyRef(svc, providerUnsealKeyRef))
	requireMarker(t, svc, true)

	pending.commit()
	svc.initBook = book
	require.Error(t, initWithKeyRef(svc, "kms://other-key"), "an init with other terms is refused")
	requireMarker(t, svc, true)
	data, err := svc.keyRefMarkers.Get(context.Background(), barrierKeyRefMarkerKey("acme"))
	require.NoError(t, err)
	require.Contains(t, string(data), providerUnsealKeyRef)
}

// TestTenantBarrierInit_UnknownClaimLostToOtherTermsDropsItsMarker: a claim
// whose outcome is unknown, where the book reads back another statement's
// terms, can never commit: its marker is removed.
func TestTenantBarrierInit_UnknownClaimLostToOtherTermsDropsItsMarker(t *testing.T) {
	svc, book, _ := newMarkerService(t)
	svc.initBook = &readHookBook{pendingClaimBook: &pendingClaimBook{bookDouble: book}}

	require.Error(t, initWithKeyRef(svc, providerUnsealKeyRef))
	requireMarker(t, svc, false)
}

// readHookBook is a pendingClaimBook whose reads, once a claim is pending,
// find another statement's terms: a rival claim won the first epoch.
type readHookBook struct{ *pendingClaimBook }

func (b *readHookBook) ClaimTenantInit(ctx context.Context, tenantID string, strategy seal.StrategyID, keyRef string, statement []byte) error {
	err := b.pendingClaimBook.ClaimTenantInit(ctx, tenantID, strategy, keyRef, statement)
	b.mu.Lock()
	b.recorded = map[string]BarrierInitTerms{tenantID: {StrategyID: keyStatusStrategy, KeyRef: "kms://rival-key", Epoch: 1}}
	b.mu.Unlock()
	return err
}

// TestTenantBarrierUnseal_UnmarkedBarrierMarkedOnProviderFailure: a barrier
// keyed under a reference before markers existed is marked by its first
// unseal even when the provider refuses or is down, so a statement lost
// afterward keeps it sealed instead of sending it to its registered
// strategies.
func TestTenantBarrierUnseal_UnmarkedBarrierMarkedOnProviderFailure(t *testing.T) {
	for name, failure := range map[string]error{
		"refused":     &seal.BarrierKeyRefusedError{Barrier: "tenant/acme", Reason: "revoked"},
		"unavailable": &seal.BarrierKeyUnavailableError{Barrier: "tenant/acme", Err: errors.New("kms down")},
	} {
		t.Run(name, func(t *testing.T) {
			device, err := sealtest.NewDeviceStrategy(keyStatusStrategy)
			require.NoError(t, err)
			f := newProviderUnsealFixture(t, device)
			require.NoError(t, f.svc.removeKeyRefMarker(context.Background(), "acme"))
			f.provider.mu.Lock()
			f.provider.err = failure
			f.provider.mu.Unlock()

			require.Error(t, f.unseal())
			require.True(t, f.barrier(t).IsSealed())
			requireMarker(t, f.svc, true)

			f.provider.mu.Lock()
			f.provider.err = nil
			f.provider.mu.Unlock()
			f.restart(t)
			f.setStatement(nil)
			var missing *InitStatementMissingError
			require.ErrorAs(t, f.unseal(), &missing)
			require.True(t, f.barrier(t).IsSealed())
		})
	}
}

// TestTenantBarrierInit_ColdBarrierWithoutRootKeyInitializes: the check
// refuses only a barrier holding a key; an empty registered shell is keyed.
func TestTenantBarrierInit_ColdBarrierWithoutRootKeyInitializes(t *testing.T) {
	svc, book, _ := newMarkerService(t)
	registerColdBarrier(t, svc, "acme", seal.NewMemoryBackend())

	require.NoError(t, initWithKeyRef(svc, providerUnsealKeyRef))
	require.Len(t, book.claimed(), 1)
}
