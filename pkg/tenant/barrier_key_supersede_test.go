// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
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

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
)

// entitledKeyService is newKeyProviderService with an init book and tenantID
// entitled to keyStatusStrategy.
func entitledKeyService(t *testing.T, tenantID string, provider seal.BarrierKeyProvider, book *bookDouble) *TenantService {
	t.Helper()
	svc := newKeyProviderService(t, tenantID, provider, WithNodeID("node-a"), WithBarrierInitBook(book))
	if _, err := svc.UpdateEntitlements(context.Background(), tenantID, &quota.Entitlements{
		AllowedBarrierModes: []string{string(keyStatusStrategy)},
	}); err != nil {
		t.Fatalf("UpdateEntitlements: %v", err)
	}
	return svc
}

// requireUnregistered fails unless tenantID's barrier was never registered
// on svc's node.
func requireUnregistered(t *testing.T, svc *TenantService, tenantID string) {
	t.Helper()
	if _, err := svc.registry.GetTenant(tenantID); err == nil {
		t.Fatalf("tenant %s has a registered barrier, want none", tenantID)
	}
}

// TestTenantBarrierInit_SupersededReleaseInitializesNothing: the owner's init
// asks the provider, a watcher's newer attempt is refused while it waits, and
// the owner's late release claims, registers and initializes nothing.
func TestTenantBarrierInit_SupersededReleaseInitializesNothing(t *testing.T) {
	inner := sealtest.NewKeyProvider()
	gated := &gatedKeyProvider{inner: inner}
	book := &bookDouble{}
	svc := entitledKeyService(t, "acme", gated, book)
	ctx := WithTenantID(context.Background(), "acme")

	entered, release := gated.hold()
	owner := make(chan error, 1)
	go func() {
		_, err := svc.TenantBarrierInitWithStrategy(ctx, "acme", nil, 0, 0, keyStatusStrategy, nil,
			WithInitStatement([]byte("signed")), WithBarrierKeyRef(providerUnsealKeyRef))
		owner <- err
	}()
	<-entered

	// The watcher's attempt, begun after the owner's, is refused and
	// committed under the init lock as TenantBarrierSelfInit commits it.
	inner.Refuse("revoked")
	_, watcher, err := svc.resolveStrategy(ctx, "acme", keyStatusStrategy, providerUnsealKeyRef, 1)
	if !errors.Is(err, seal.ErrBarrierKeyRefused) {
		t.Fatalf("watcher attempt = %v, want ErrBarrierKeyRefused", err)
	}
	unlock := svc.lockInit("acme")
	svc.keyAttempts.commit(watcher)
	unlock()

	close(release)
	if err := <-owner; !errors.Is(err, seal.ErrBarrierKeyRefused) {
		t.Fatalf("owner init answered after the newer refusal = %v, want ErrBarrierKeyRefused", err)
	}
	if len(book.claims) != 0 {
		t.Fatalf("a superseded release claimed the statement: %+v", book.claims)
	}
	requireUnregistered(t, svc, "acme")
	if st := svc.keyAttempts.status("acme"); st == nil || st.Outcome != string(seal.BarrierKeyRefused) {
		t.Fatalf("key provider = %+v, want the newer refusal", st)
	}
}

// TestTenantBarrierInit_KeyRefNeedsAStatement refuses an init naming a key
// reference that no verified statement will keep -- on a composition without
// an init book, and on one with a book but no statement -- before the
// provider is asked.
func TestTenantBarrierInit_KeyRefNeedsAStatement(t *testing.T) {
	for name, opts := range map[string][]TenantServiceOption{
		"no book":      nil,
		"no statement": {WithBarrierInitBook(&bookDouble{})},
	} {
		t.Run(name, func(t *testing.T) {
			provider := &recordingKeyProvider{}
			svc := newKeyProviderService(t, "acme", provider, opts...)
			entitleKeyStrategy(t, svc, "acme")
			_, err := svc.TenantBarrierInitWithStrategy(context.Background(), "acme", nil, 0, 0, keyStatusStrategy, nil,
				WithBarrierKeyRef(providerUnsealKeyRef))
			var required *InitStatementRequiredError
			if !errors.As(err, &required) || required.TenantID != "acme" {
				t.Fatalf("init = %v, want *InitStatementRequiredError", err)
			}
			if len(provider.requests) != 0 {
				t.Fatalf("provider asked %d times, want none", len(provider.requests))
			}
			requireUnregistered(t, svc, "acme")
		})
	}
}

// TestResolveStrategy_ResolvedStrategyChecked checks the strategy a provider
// returns, not only the one asked for: a built-in strategy (none, which
// passes CheckProtected) or another strategy than the signed one is refused,
// initializes nothing and records no outcome.
func TestResolveStrategy_ResolvedStrategyChecked(t *testing.T) {
	other, err := sealtest.NewDeviceStrategy("other-kms")
	if err != nil {
		t.Fatalf("NewDeviceStrategy: %v", err)
	}
	for name, tc := range map[string]struct {
		strategy seal.SealingStrategy
		check    func(error) bool
	}{
		"built-in none": {seal.NewNoneStrategy(), func(err error) bool {
			var notHonored *seal.KeyRefNotHonoredError
			return errors.As(err, &notHonored)
		}},
		"another strategy": {other, func(err error) bool {
			var mismatch *strategyMismatchError
			return errors.As(err, &mismatch) && mismatch.resolved == "other-kms"
		}},
	} {
		t.Run(name, func(t *testing.T) {
			provider := &recordingKeyProvider{result: &seal.BarrierKeyStrategy{
				Strategy: tc.strategy, Credential: seal.CredentialNone, Custody: seal.CustodyOwner,
			}}
			svc := entitledKeyService(t, "acme", provider, &bookDouble{})
			_, err := svc.TenantBarrierInitWithStrategy(context.Background(), "acme", nil, 0, 0, keyStatusStrategy, nil,
				WithInitStatement([]byte("signed")), WithBarrierKeyRef(providerUnsealKeyRef))
			if !tc.check(err) {
				t.Fatalf("init = %v, want the resolved strategy refused", err)
			}
			requireUnregistered(t, svc, "acme")
			if st := svc.keyAttempts.status("acme"); st != nil {
				t.Fatalf("a refused resolution recorded %+v", *st)
			}
		})
	}
}

// TestBarrierKeyAttempts_ObsoleteEpochNotRecorded: an attempt about an
// earlier epoch than the one recorded is superseded however late it was
// ordered, and its answer neither replaces the record nor may be used.
func TestBarrierKeyAttempts_ObsoleteEpochNotRecorded(t *testing.T) {
	var a barrierKeyAttempts
	newer := a.begin("acme", barrierKeyConfig{strategy: keyStatusStrategy, keyRef: "k", epoch: 2})
	if !a.commit(newer.answer(seal.BarrierKeyRefused, seal.CustodyNone)) {
		t.Fatal("the epoch-2 refusal was not current")
	}
	older := a.begin("acme", barrierKeyConfig{strategy: keyStatusStrategy, keyRef: "k", epoch: 1})
	if a.current(older) {
		t.Fatal("an epoch-1 attempt reads as current after an epoch-2 answer")
	}
	if a.commit(older.answer(seal.BarrierKeyReleased, seal.CustodyOwner)) {
		t.Fatal("an epoch-1 release committed over the epoch-2 refusal")
	}
	if st := a.status("acme"); st == nil || st.Outcome != string(seal.BarrierKeyRefused) {
		t.Fatalf("status = %+v, want the epoch-2 refusal", st)
	}
}

// TestTenantBarrierUnseal_StatementReplacedMidAttempt: an unseal asks the
// provider about the statement it read, the statement moves to a new epoch
// while it waits, and the answer for the old one neither unseals nor is
// recorded.
func TestTenantBarrierUnseal_StatementReplacedMidAttempt(t *testing.T) {
	var gated *gatedKeyProvider
	f := newKeyStatusFixtureOver(t, func(p *sealtest.KeyProvider) seal.BarrierKeyProvider {
		gated = &gatedKeyProvider{inner: p}
		return gated
	})
	f.restart(t)
	before := f.status(t).KeyProvider

	entered, release := gated.hold()
	unsealed := make(chan error, 1)
	go func() { unsealed <- f.unseal() }()
	<-entered
	book, ok := f.svc.initBook.(*bookDouble)
	if !ok {
		t.Fatalf("the fixture's init book is %T", f.svc.initBook)
	}
	book.mu.Lock()
	book.recorded = map[string]BarrierInitTerms{"acme": {StrategyID: keyStatusStrategy, KeyRef: providerUnsealKeyRef, Epoch: 2}}
	book.mu.Unlock()
	close(release)

	if err := <-unsealed; err == nil {
		t.Fatal("an answer for a replaced statement unsealed")
	}
	st := f.status(t)
	if !st.Sealed {
		t.Fatal("an answer for a replaced statement opened the barrier")
	}
	// The record keeps the epoch-1 release; status publishes no outcome for
	// the epoch-2 statement, which no provider has answered yet.
	if rec := f.svc.keyAttempts.status("acme"); rec == nil || before == nil || *rec != *before {
		t.Fatalf("key provider record = %+v, want it unchanged from %+v", rec, before)
	}
	if st.KeyProvider != nil {
		t.Fatalf("status key provider = %+v under an epoch no provider answered, want none", *st.KeyProvider)
	}
}

// TestTenantBarrierUnseal_TwoReleasesNoFalseOutage: two unseals overlap and
// the newer release opens the barrier first; the older one, superseded by a
// release, reports the open barrier, not a provider outage.
func TestTenantBarrierUnseal_TwoReleasesNoFalseOutage(t *testing.T) {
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
	if err := f.unseal(); err != nil {
		t.Fatalf("newer unseal: %v", err)
	}
	close(release)
	// The older call answers what a repeated unseal of the open barrier
	// answers (docs/plans/2697.md R6), never nil and never an outage.
	if err := <-older; !errors.Is(err, seal.ErrAlreadyUnsealed) || errors.Is(err, seal.ErrBarrierKeyUnavailable) {
		t.Fatalf("older unseal superseded by a release = %v, want seal.ErrAlreadyUnsealed", err)
	}
	if f.status(t).Sealed {
		t.Fatal("the barrier is sealed after two releases")
	}

	// Superseded by a release for another configuration (a statement that
	// is no longer current), an attempt answers an outage to ask again.
	other := barrierKeyConfig{strategy: keyStatusStrategy, keyRef: "another-ref", epoch: 1}
	rec, ok := f.svc.keyAttempts.record("acme")
	if !ok {
		t.Fatal("no record after two releases")
	}
	err := f.svc.supersededAnswer("acme", &keyAttempt{tenantID: "acme", config: other}, &rec.config, errors.New("repeated"))
	if !errors.Is(err, seal.ErrBarrierKeyUnavailable) {
		t.Fatalf("superseded by a release for another configuration = %v, want unavailable", err)
	}
}

// TestResolveStrategy_OutageWrappingARefusal is an outage, recorded as one,
// when its cause is a refusal: the client is told to retry, not denied.
func TestResolveStrategy_OutageWrappingARefusal(t *testing.T) {
	var switchable *switchableKeyProvider
	f := newKeyStatusFixtureOver(t, func(p *sealtest.KeyProvider) seal.BarrierKeyProvider {
		switchable = &switchableKeyProvider{inner: p}
		return switchable
	})
	f.restart(t)
	switchable.failWith(&seal.BarrierKeyUnavailableError{Barrier: "tenant/acme",
		Err: &seal.BarrierKeyRefusedError{Barrier: "tenant/acme", Reason: "upstream said no"}})

	err := f.unseal()
	if !errors.Is(err, seal.ErrBarrierKeyUnavailable) || errors.Is(err, seal.ErrBarrierKeyRefused) {
		t.Fatalf("unseal = %v, want an outage and no refusal", err)
	}
	if st := f.status(t); st.KeyProvider == nil || st.KeyProvider.Outcome != string(seal.BarrierKeyUnavailable) {
		t.Fatalf("key provider = %+v, want the outage recorded", st.KeyProvider)
	}
}

// TestReconcileDeletedTenants_DelayedFirstSelfInit: a watcher's first
// self-init waits on the provider while its tenant is retired on another
// node; this node's reconciliation finds nothing to reclaim -- no directory,
// no registration -- and still invalidates the attempt, so the late release
// registers no barrier and leaves no entry for the retired id.
func TestReconcileDeletedTenants_DelayedFirstSelfInit(t *testing.T) {
	inner := sealtest.NewKeyProvider()
	gated := &gatedKeyProvider{inner: inner}
	book := &bookDouble{recorded: map[string]BarrierInitTerms{
		"late": {StrategyID: keyStatusStrategy, KeyRef: providerUnsealKeyRef, Epoch: 1},
	}}
	svc := newKeyProviderService(t, "late", gated, WithNodeID("node-a"), WithBarrierInitBook(book))
	info, err := svc.GetTenant(context.Background(), "late")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}

	entered, release := gated.hold()
	selfInit := make(chan error, 1)
	go func() {
		selfInit <- svc.TenantBarrierSelfInit(context.Background(), "late", keyStatusStrategy, providerUnsealKeyRef, 1)
	}()
	<-entered

	store, ok := svc.store.(*seal.MemoryBackend)
	if !ok {
		t.Fatalf("the service's store is %T", svc.store)
	}
	retireElsewhere(t, store, info)
	report, err := svc.ReconcileDeletedTenants(context.Background())
	if err != nil {
		t.Fatalf("ReconcileDeletedTenants: %v", err)
	}
	if len(report.Reclaimed) != 0 {
		t.Fatalf("reclaimed %+v, want the fully-reclaimed path", report.Reclaimed)
	}
	close(release)
	if err := <-selfInit; !errors.Is(err, ErrTenantNotFound) {
		t.Fatalf("a self-init outliving its tenant's retirement = %v, want ErrTenantNotFound", err)
	}
	requireUnregistered(t, svc, "late")
	if n := keyAttemptEntries(svc); n != 0 {
		t.Fatalf("%d provider record entries for a retired id, want 0", n)
	}
}
