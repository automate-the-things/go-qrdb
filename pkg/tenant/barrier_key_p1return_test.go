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
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
)

// afterAnswerKeyProvider answers through inner and, once after is set, runs
// it after inner has answered and before the answer is returned: what
// happens on the node while a provider's answer is in flight.
type afterAnswerKeyProvider struct {
	inner seal.BarrierKeyProvider
	mu    sync.Mutex
	after func()
}

func (p *afterAnswerKeyProvider) BarrierStrategy(ctx context.Context, req seal.BarrierKeyRequest) (seal.BarrierKeyStrategy, error) {
	resolved, err := p.inner.BarrierStrategy(ctx, req)
	p.mu.Lock()
	after := p.after
	p.after = nil
	p.mu.Unlock()
	if after != nil {
		after()
	}
	return resolved, err
}

// newAfterAnswerFixture is newProviderUnsealFixture (a device strategy
// released for acme's referenced statement, restarted sealed) with its
// provider behind an afterAnswerKeyProvider.
func newAfterAnswerFixture(t *testing.T) (providerUnsealFixture, *afterAnswerKeyProvider) {
	t.Helper()
	device, err := sealtest.NewDeviceStrategy(keyStatusStrategy)
	require.NoError(t, err)
	f := newProviderUnsealFixture(t, device)
	hooked := &afterAnswerKeyProvider{inner: f.provider}
	f.svc.keyProvider = hooked
	return f, hooked
}

// setStatement replaces acme's stored statement with terms, or removes it
// when terms is nil.
func (f providerUnsealFixture) setStatement(terms *BarrierInitTerms) {
	f.book.mu.Lock()
	defer f.book.mu.Unlock()
	f.book.claims = nil
	f.book.recorded = nil
	if terms != nil {
		f.book.recorded = map[string]BarrierInitTerms{"acme": *terms}
	}
}

// TestTenantBarrierUnseal_RetiredDuringCallIsNotFound: a tenant retired
// while its provider is asked -- its record deleted while the statement
// still verifies, with or without teardown having cleared the provider
// record -- answers ErrTenantNotFound (docs/plans/2697.md, R8). The release
// opens nothing and records nothing.
func TestTenantBarrierUnseal_RetiredDuringCallIsNotFound(t *testing.T) {
	for name, clearRecord := range map[string]bool{
		"record-deleted":         false,
		"record-deleted-cleared": true,
	} {
		t.Run(name, func(t *testing.T) {
			f, hooked := newAfterAnswerFixture(t)
			hooked.after = func() {
				require.NoError(t, f.svc.store.Delete(context.Background(), metadataPrefix+"acme"))
				if clearRecord {
					f.svc.keyAttempts.forget("acme")
				}
			}

			err := f.unseal()
			require.ErrorIs(t, err, ErrTenantNotFound)
			require.NotErrorIs(t, err, seal.ErrBarrierKeyUnavailable)
			require.True(t, f.barrier(t).IsSealed(), "a retired tenant's barrier stays sealed")
			require.Nil(t, f.svc.keyAttempts.status("acme"), "nothing is recorded for a retired tenant")
		})
	}
}

// TestTenantBarrierUnseal_EarlierRefusalIsNotTheReplacementsAnswer: a
// refusal recorded for epoch 1 before a later epoch-1 request, whose release
// arrives once the statement has advanced to epoch 2, decided nothing for
// epoch 2: the request answers an outage, to ask again (docs/plans/2697.md,
// R7). A refusal recorded for epoch 2 after the request began is its answer.
func TestTenantBarrierUnseal_EarlierRefusalIsNotTheReplacementsAnswer(t *testing.T) {
	epoch2 := BarrierInitTerms{StrategyID: keyStatusStrategy, KeyRef: providerUnsealKeyRef, Epoch: 2}
	refused := &seal.BarrierKeyRefusedError{Barrier: "tenant/acme", Reason: "revoked"}
	for name, tc := range map[string]struct {
		newerEpoch2Refusal bool
		want               error
	}{
		"earlier-refusal":      {false, seal.ErrBarrierKeyUnavailable},
		"newer-epoch2-refusal": {true, seal.ErrBarrierKeyRefused},
	} {
		t.Run(name, func(t *testing.T) {
			f, hooked := newAfterAnswerFixture(t)
			f.provider.err = refused
			require.ErrorIs(t, f.unseal(), seal.ErrBarrierKeyRefused)
			f.provider.err = nil

			hooked.after = func() {
				f.setStatement(&epoch2)
				if !tc.newerEpoch2Refusal {
					return
				}
				f.provider.err = refused
				_, att, err := f.svc.resolveStrategy(context.Background(), "acme", keyStatusStrategy, providerUnsealKeyRef, 2)
				require.ErrorIs(t, err, seal.ErrBarrierKeyRefused)
				unlock := f.svc.lockInit("acme")
				f.svc.keyAttempts.commit(att)
				unlock()
				f.provider.err = nil
			}

			err := f.unseal()
			require.ErrorIs(t, err, tc.want)
			if !tc.newerEpoch2Refusal {
				require.NotErrorIs(t, err, seal.ErrBarrierKeyRefused)
			}
			require.True(t, f.barrier(t).IsSealed())
		})
	}
}

// TestTenantBarrierStatus_ReportsOnlyTheRecordedTerms: status publishes a
// recorded outcome only while the verified statement names the strategy,
// key reference and epoch it answered. A later epoch not yet asked about,
// another key reference, or no statement reports no provider outcome.
func TestTenantBarrierStatus_ReportsOnlyTheRecordedTerms(t *testing.T) {
	for name, terms := range map[string]*BarrierInitTerms{
		"later-epoch":   {StrategyID: keyStatusStrategy, KeyRef: providerUnsealKeyRef, Epoch: 2},
		"other-key-ref": {StrategyID: keyStatusStrategy, KeyRef: "kms://other-key", Epoch: 1},
		"no-statement":  nil,
	} {
		t.Run(name, func(t *testing.T) {
			f, _ := newAfterAnswerFixture(t)
			require.NoError(t, f.unseal())
			st := markerStatus(t, f.svc)
			require.NotNil(t, st)
			require.Equal(t, string(seal.BarrierKeyReleased), st.Outcome)

			// The marker would report the statement missing for the last
			// two; without it, status reads the record and the statement.
			require.NoError(t, f.svc.removeKeyRefMarker(context.Background(), "acme"))
			f.setStatement(terms)
			require.Nil(t, markerStatus(t, f.svc), "status attributes an outcome to terms it never answered")
		})
	}
}

// TestTenantBarrierUnseal_StatementLostWhileStrategyRegistered: a barrier
// initialized with a key reference and sealed without a restart still holds
// the released strategy. Its statement lost, it stays sealed: the marker is
// read before the registered strategies are.
func TestTenantBarrierUnseal_StatementLostWhileStrategyRegistered(t *testing.T) {
	svc, book, provider := newMarkerService(t)
	require.NoError(t, initWithKeyRef(svc, providerUnsealKeyRef))
	require.NoError(t, svc.registry.SealTenant("acme"))
	book.mu.Lock()
	book.claims = nil
	book.mu.Unlock()
	requests := providerRequests(provider)

	err := svc.TenantBarrierUnseal(WithTenantID(context.Background(), "acme"), "acme", []byte("unused"))
	var missing *InitStatementMissingError
	require.ErrorAs(t, err, &missing)
	tb, err := svc.registry.GetTenant("acme")
	require.NoError(t, err)
	require.True(t, tb.IsSealed())
	require.Equal(t, requests, providerRequests(provider), "the provider is not asked")
}
