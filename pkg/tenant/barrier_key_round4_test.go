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
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
)

// existsFaultStore answers existsErr for every Exists and passes everything
// else to the memory backend it wraps.
type existsFaultStore struct {
	*seal.MemoryBackend
	existsErr error
}

func (s *existsFaultStore) Exists(ctx context.Context, key string) (bool, error) {
	if s.existsErr != nil {
		return false, s.existsErr
	}
	return s.MemoryBackend.Exists(ctx, key)
}

// registerColdBarrier registers tenantID's barrier over base, as a restart
// finds it: no initialization metadata, so its status reports no
// initialization time.
func registerColdBarrier(t *testing.T, svc *TenantService, tenantID string, base seal.StorageBackend) {
	t.Helper()
	device, err := sealtest.NewDeviceStrategy(keyStatusStrategy)
	require.NoError(t, err)
	_, err = svc.registry.RegisterTenant(context.Background(), tenantID, base,
		seal.BarrierConfig{RootKeyPath: "tenant/" + tenantID + "/root-key"}, device)
	require.NoError(t, err)
	st, err := svc.registry.TenantStatus(tenantID)
	require.NoError(t, err)
	require.True(t, st.InitializedAt.IsZero(), "the cold barrier reports no initialization time")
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
	require.NoError(t, base.Put(context.Background(), "acme/tenant/acme/root-key", []byte(`{"sealed":"by another strategy"}`)))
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
	base := &existsFaultStore{MemoryBackend: seal.NewMemoryBackend()}
	registerColdBarrier(t, svc, "acme", base)
	base.existsErr = readErr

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

// TestTenantBarrierInit_ColdBarrierWithoutRootKeyInitializes: the check
// refuses only a barrier holding a key; an empty registered shell is keyed.
func TestTenantBarrierInit_ColdBarrierWithoutRootKeyInitializes(t *testing.T) {
	svc, book, _ := newMarkerService(t)
	registerColdBarrier(t, svc, "acme", seal.NewMemoryBackend())

	require.NoError(t, initWithKeyRef(svc, providerUnsealKeyRef))
	require.Len(t, book.claimed(), 1)
}
