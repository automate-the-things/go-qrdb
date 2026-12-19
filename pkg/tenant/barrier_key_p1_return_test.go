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
