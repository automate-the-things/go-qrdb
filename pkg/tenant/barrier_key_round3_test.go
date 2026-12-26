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
	"fmt"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
)

// requireUninitialized fails when tenantID's barrier is initialized.
func requireUninitialized(t *testing.T, svc *TenantService, tenantID string) {
	t.Helper()
	if st, err := svc.registry.TenantStatus(tenantID); err == nil && !st.InitializedAt.IsZero() {
		t.Fatalf("tenant %s's barrier is initialized, want it uninitialized", tenantID)
	}
}

// TestTenantBarrierInit_ReplayOfFirstStatementAfterAdvance initializes
// nothing: the book accepts a replay of epoch 1 once epoch 2 is signed, and
// the owner init reads the current terms again under its lock.
func TestTenantBarrierInit_ReplayOfFirstStatementAfterAdvance(t *testing.T) {
	book := &bookDouble{recorded: map[string]BarrierInitTerms{
		"adv": {StrategyID: keyStatusStrategy, KeyRef: providerUnsealKeyRef, Epoch: 2},
	}}
	svc := entitledKeyService(t, "adv", sealtest.NewKeyProvider(), book)
	_, err := svc.TenantBarrierInitWithStrategy(WithTenantID(context.Background(), "adv"), "adv", nil, 0, 0,
		keyStatusStrategy, nil, WithInitStatement([]byte("signed")), WithBarrierKeyRef(providerUnsealKeyRef))
	if !errors.Is(err, seal.ErrAlreadyInitialized) {
		t.Fatalf("init replaying epoch 1 after epoch 2 = %v, want seal.ErrAlreadyInitialized", err)
	}
	requireUninitialized(t, svc, "adv")
}

// TestTenantBarrierInit_StatementlessWhileAStatementExists is refused: a
// legacy statementless init holds only while the book has no statement.
func TestTenantBarrierInit_StatementlessWhileAStatementExists(t *testing.T) {
	book := &bookDouble{recorded: map[string]BarrierInitTerms{
		"legacy": {StrategyID: seal.StrategyPassphrase, Epoch: 1},
	}}
	svc := entitledKeyService(t, "legacy", sealtest.NewKeyProvider(), book)
	if _, err := svc.UpdateEntitlements(context.Background(), "legacy", &quota.Entitlements{
		AllowedBarrierModes: []string{string(seal.StrategyPassphrase)},
	}); err != nil {
		t.Fatalf("UpdateEntitlements: %v", err)
	}
	_, err := svc.TenantBarrierInitWithStrategy(WithTenantID(context.Background(), "legacy"), "legacy",
		[]byte("a long enough passphrase"), 0, 0, seal.StrategyPassphrase, nil)
	var required *InitStatementRequiredError
	if !errors.As(err, &required) {
		t.Fatalf("statementless init under a stored statement = %v, want *InitStatementRequiredError", err)
	}
	requireUninitialized(t, svc, "legacy")
}

// TestTenantBarrierUnseal_StatementReadFailureIsReturned answers the read
// failure, not a superseded attempt, and opens nothing.
func TestTenantBarrierUnseal_StatementReadFailureIsReturned(t *testing.T) {
	var gated *gatedKeyProvider
	f := newKeyStatusFixtureOver(t, func(p *sealtest.KeyProvider) seal.BarrierKeyProvider {
		gated = &gatedKeyProvider{inner: p}
		return gated
	})
	f.restart(t)
	book, ok := f.svc.initBook.(*bookDouble)
	if !ok {
		t.Fatalf("the fixture's init book is %T", f.svc.initBook)
	}
	readErr := errors.New("init book unreadable")

	entered, release := gated.hold()
	unsealed := make(chan error, 1)
	go func() { unsealed <- f.unseal() }()
	<-entered
	book.mu.Lock()
	book.readErr = readErr
	book.mu.Unlock()
	close(release)
	err := <-unsealed
	book.mu.Lock()
	book.readErr = nil
	book.mu.Unlock()

	if !errors.Is(err, readErr) {
		t.Fatalf("unseal with an unreadable statement = %v, want the read failure", err)
	}
	if !f.status(t).Sealed {
		t.Fatal("an answer whose statement could not be read opened the barrier")
	}
}

// TestTenantBarrierUnseal_KeyUseOutageRecordedAndSanitized records an outage
// the released strategy reports while it opens the key, and keeps its cause
// from the caller.
func TestTenantBarrierUnseal_KeyUseOutageRecordedAndSanitized(t *testing.T) {
	f := newKeyStatusFixture(t)
	f.restart(t)
	device := f.provider.Device(seal.BarrierKeyRequest{
		Barrier: string(clusterseal.TenantBarrier("acme")), NodeID: "node-a",
		StrategyID: keyStatusStrategy, KeyRef: providerUnsealKeyRef, Epoch: 1,
	})
	if device == nil {
		t.Fatal("the provider holds no device for acme")
	}
	const cause = "hsm slot 7 offline"
	device.InjectFault(&seal.BarrierKeyUnavailableError{Barrier: "tenant/acme", Err: errors.New(cause)})
	t.Cleanup(func() { device.InjectFault(nil) })

	err := f.unseal()
	if !errors.Is(err, seal.ErrBarrierKeyUnavailable) {
		t.Fatalf("unseal = %v, want seal.ErrBarrierKeyUnavailable", err)
	}
	if strings.Contains(err.Error(), cause) {
		t.Fatalf("unseal error %q carries the outage cause", err)
	}
	var down *seal.BarrierKeyUnavailableError
	if errors.As(err, &down) && down.Err != nil {
		t.Fatalf("the outage reaching the caller wraps %v", down.Err)
	}
	st := f.status(t)
	if st.KeyProvider == nil || st.KeyProvider.Outcome != string(seal.BarrierKeyUnavailable) {
		t.Fatalf("key provider = %+v, want unavailable", st.KeyProvider)
	}
}

// TestTenantBarrierSelfInit_TenantGoneBeforeRegistration registers nothing:
// the live record is read again under the init lock retirement takes.
func TestTenantBarrierSelfInit_TenantGoneBeforeRegistration(t *testing.T) {
	gated := &gatedKeyProvider{inner: sealtest.NewKeyProvider()}
	book := &bookDouble{recorded: map[string]BarrierInitTerms{
		"gone": {StrategyID: keyStatusStrategy, KeyRef: providerUnsealKeyRef, Epoch: 1},
	}}
	svc := newKeyProviderService(t, "gone", gated, WithNodeID("node-a"), WithBarrierInitBook(book))

	entered, release := gated.hold()
	selfInit := make(chan error, 1)
	go func() {
		selfInit <- svc.TenantBarrierSelfInit(context.Background(), "gone", keyStatusStrategy, providerUnsealKeyRef, 1)
	}()
	<-entered
	if err := svc.store.Delete(context.Background(), metadataPrefix+"gone"); err != nil {
		t.Fatalf("delete the tenant record: %v", err)
	}
	close(release)
	if err := <-selfInit; !errors.Is(err, ErrTenantNotFound) {
		t.Fatalf("self-init for a tenant gone mid-call = %v, want ErrTenantNotFound", err)
	}
	requireUnregistered(t, svc, "gone")
	if n := keyAttemptEntries(svc); n != 0 {
		t.Fatalf("%d provider record entries for a gone tenant, want 0", n)
	}
}

// TestStatementNames_RequestWithoutKeyRef is checked against the current
// statement too: one that has since gained a key reference names it no more.
func TestStatementNames_RequestWithoutKeyRef(t *testing.T) {
	book := &bookDouble{recorded: map[string]BarrierInitTerms{
		"named": {StrategyID: keyStatusStrategy, KeyRef: providerUnsealKeyRef, Epoch: 2},
	}}
	svc := entitledKeyService(t, "named", sealtest.NewKeyProvider(), book)
	_, ok, err := svc.statementNames(context.Background(), "named",
		barrierKeyConfig{strategy: keyStatusStrategy, epoch: 1}, nil)
	if err != nil || ok {
		t.Fatalf("statementNames(no key reference) = %v, %v; want false, nil", ok, err)
	}
	_, ok, err = svc.statementNames(context.Background(), "named",
		barrierKeyConfig{strategy: keyStatusStrategy, keyRef: providerUnsealKeyRef, epoch: 2}, nil)
	if err != nil || !ok {
		t.Fatalf("statementNames(current) = %v, %v; want true, nil", ok, err)
	}
	book.readErr = fmt.Errorf("verify: %w", errors.New("bad signature"))
	if _, _, err := svc.statementNames(context.Background(), "named",
		barrierKeyConfig{strategy: keyStatusStrategy, keyRef: providerUnsealKeyRef, epoch: 2}, nil); err == nil {
		t.Fatal("statementNames with an unverifiable statement returned no error")
	}
}

// TestTenantBarrierInit_ShamirPrepareKeepsTheProviderRecord leaves what was
// recorded for the running configuration while a Shamir split is only
// prepared: the barrier still runs that configuration until the second
// request keys it, and only then is the record cleared.
func TestTenantBarrierInit_ShamirPrepareKeepsTheProviderRecord(t *testing.T) {
	svc, ctx := newShamirClaimService(t, &bookDouble{}, "acme")
	old := svc.keyAttempts.begin("acme", barrierKeyConfig{strategy: keyStatusStrategy, keyRef: "kms://old-key", epoch: 1})
	svc.keyAttempts.commit(old.answer(seal.BarrierKeyReleased, seal.CustodyOwner))

	p := prepareShamir(t, svc, ctx, "acme")
	if st := svc.keyAttempts.status("acme"); st == nil {
		t.Fatal("preparing a Shamir split cleared the provider record")
	}
	if _, err := svc.TenantBarrierInitWithStrategy(ctx, "acme", nil, 2, 2, seal.StrategyShamir, nil,
		WithPreparedShamir(p.Roster, p.UnsealKeyCheck)); err != nil {
		t.Fatalf("second request: %v", err)
	}
	if st := svc.keyAttempts.status("acme"); st != nil {
		t.Fatalf("provider record after the Shamir init completed = %+v, want none", *st)
	}
}
