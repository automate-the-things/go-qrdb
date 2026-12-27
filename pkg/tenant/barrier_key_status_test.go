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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
)

const keyStatusStrategy seal.StrategyID = "test-kms"

// keyStatusFixture is tenant "acme" whose barrier was initialized through a
// sealtest.KeyProvider with a key reference, holding one value.
type keyStatusFixture struct {
	svc      *TenantService
	provider *sealtest.KeyProvider
	ctx      context.Context
}

func newKeyStatusFixture(t *testing.T) keyStatusFixture {
	t.Helper()
	return newKeyStatusFixtureOver(t, func(p *sealtest.KeyProvider) seal.BarrierKeyProvider { return p })
}

// newKeyStatusFixtureOver is newKeyStatusFixture with the node's provider
// what wrap makes of the fixture's sealtest.KeyProvider.
func newKeyStatusFixtureOver(t *testing.T, wrap func(*sealtest.KeyProvider) seal.BarrierKeyProvider) keyStatusFixture {
	t.Helper()
	f := keyStatusFixture{provider: sealtest.NewKeyProvider(), ctx: WithTenantID(context.Background(), "acme")}
	f.svc = newKeyProviderService(t, "acme", wrap(f.provider), WithNodeID("node-a"), WithBarrierInitBook(&bookDouble{}))
	if _, err := f.svc.UpdateEntitlements(context.Background(), "acme", &quota.Entitlements{
		AllowedBarrierModes: []string{string(keyStatusStrategy)},
	}); err != nil {
		t.Fatalf("UpdateEntitlements: %v", err)
	}
	if _, err := f.svc.TenantBarrierInitWithStrategy(f.ctx, "acme", nil, 0, 0, keyStatusStrategy, nil,
		WithInitStatement([]byte("signed")), WithBarrierKeyRef(providerUnsealKeyRef)); err != nil {
		t.Fatalf("TenantBarrierInitWithStrategy: %v", err)
	}
	tb, err := f.svc.registry.GetTenant("acme")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if err := tb.Barrier().Put(f.ctx, "k", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	return f
}

// restart drops the tenant's in-memory barrier and re-registers its shell
// with the system barrier's strategies, as the boot path does.
func (f keyStatusFixture) restart(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	if err := f.svc.registry.ReleaseTenant(ctx, "acme"); err != nil {
		t.Fatalf("ReleaseTenant: %v", err)
	}
	var system []seal.SealingStrategy
	for _, s := range f.svc.registry.SystemBarrier().Strategies() {
		system = append(system, s)
	}
	if _, err := f.svc.registry.RegisterTenantPooledWithStrategy(ctx, "acme", system...); err != nil {
		t.Fatalf("RegisterTenantPooledWithStrategy(restart): %v", err)
	}
}

func (f keyStatusFixture) unseal() error {
	return f.svc.TenantBarrierUnseal(f.ctx, "acme", []byte("unused"))
}

func (f keyStatusFixture) status(t *testing.T) *TenantBarrierStatus {
	t.Helper()
	st, err := f.svc.TenantBarrierStatus(f.ctx, "acme")
	if err != nil {
		t.Fatalf("TenantBarrierStatus: %v", err)
	}
	return st
}

// wantKeyProvider checks the provider outcome a status reports.
func wantKeyProvider(t *testing.T, st *TenantBarrierStatus, outcome seal.BarrierKeyOutcome, custody string, since time.Time) {
	t.Helper()
	if st.KeyProvider == nil {
		t.Fatalf("status has no key provider outcome, want %q", outcome)
	}
	got := *st.KeyProvider
	if got.Outcome != string(outcome) || got.Custody != custody {
		t.Fatalf("key provider = %+v, want outcome %q custody %q", got, outcome, custody)
	}
	if got.AttemptedAt.Before(since.Truncate(time.Second)) || got.AttemptedAt.Location() != time.UTC {
		t.Fatalf("attempted at %v, want UTC at or after %v", got.AttemptedAt, since)
	}
}

// TestTenantBarrierStatus_ProviderOutcomes reports a release, a refusal and
// an unavailable provider as three outcomes, with the custody of the last
// release and the time of the attempt; a refused or unavailable barrier
// stays sealed and opens once the provider releases again.
func TestTenantBarrierStatus_ProviderOutcomes(t *testing.T) {
	start := time.Now()
	f := newKeyStatusFixture(t)
	st := f.status(t)
	if st.Sealed {
		t.Fatal("an initialized barrier reports sealed")
	}
	wantKeyProvider(t, st, seal.BarrierKeyReleased, "owner", start)

	f.restart(t)
	f.provider.Refuse("pcr 7 changed")
	if err := f.unseal(); !errors.Is(err, seal.ErrBarrierKeyRefused) {
		t.Fatalf("unseal while refused = %v, want ErrBarrierKeyRefused", err)
	}
	st = f.status(t)
	if !st.Sealed {
		t.Fatal("a refused barrier is not sealed")
	}
	wantKeyProvider(t, st, seal.BarrierKeyRefused, "owner", start)

	f.provider.TakeDown()
	if err := f.unseal(); !errors.Is(err, seal.ErrBarrierKeyUnavailable) {
		t.Fatalf("unseal while down = %v, want ErrBarrierKeyUnavailable", err)
	}
	st = f.status(t)
	if !st.Sealed {
		t.Fatal("a barrier whose provider is down is not sealed")
	}
	wantKeyProvider(t, st, seal.BarrierKeyUnavailable, "owner", start)

	f.provider.Allow()
	f.provider.SetCustody(seal.CustodyPlatform)
	if err := f.unseal(); err != nil {
		t.Fatalf("unseal once allowed: %v", err)
	}
	st = f.status(t)
	if st.Sealed {
		t.Fatal("the barrier stayed sealed once the provider released")
	}
	wantKeyProvider(t, st, seal.BarrierKeyReleased, "platform", start)
	tb, err := f.svc.registry.GetTenant("acme")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if got, err := tb.Barrier().Get(f.ctx, "k"); err != nil || string(got) != "v" {
		t.Fatalf("Get after unseal = %q, %v", got, err)
	}
}

// TestTenantBarrierStatus_NoProviderDetail never carries the reason a
// provider gives for a refusal, in the status or in the error a caller sees,
// and reports no provider outcome for a barrier without a key reference.
func TestTenantBarrierStatus_NoProviderDetail(t *testing.T) {
	const reason = "quote rejected: pcr 7 expected 3f9a"
	f := newKeyStatusFixture(t)
	f.restart(t)
	f.provider.Refuse(reason)

	err := f.unseal()
	if !errors.Is(err, seal.ErrBarrierKeyRefused) {
		t.Fatalf("unseal = %v, want ErrBarrierKeyRefused", err)
	}
	if strings.Contains(err.Error(), "pcr 7") {
		t.Fatalf("unseal error carries the provider's reason: %v", err)
	}
	raw, err := json.Marshal(f.status(t))
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if strings.Contains(string(raw), "pcr 7") || strings.Contains(string(raw), "quote") {
		t.Fatalf("status carries the provider's reason: %s", raw)
	}
	if !strings.Contains(string(raw), `"outcome":"refused"`) {
		t.Fatalf("status has no refused outcome: %s", raw)
	}

	const plain = "plain-barrier"
	if _, err := f.svc.CreateTenant(context.Background(), plain, plain, "", testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if _, err := f.svc.TenantBarrierInitWithStrategy(WithTenantID(context.Background(), plain), plain, nil, 0, 0, seal.StrategyNone, nil); err != nil {
		t.Fatalf("TenantBarrierInitWithStrategy: %v", err)
	}
	st, err := f.svc.TenantBarrierStatus(WithTenantID(context.Background(), plain), plain)
	if err != nil {
		t.Fatalf("TenantBarrierStatus: %v", err)
	}
	if st.KeyProvider != nil {
		t.Fatalf("a barrier without a key reference reports a provider outcome: %+v", st.KeyProvider)
	}
}

// TestTenantBarrierUnseal_ProviderDetailStaysInTheLog returns a refusal and
// an unavailable provider as fresh typed errors naming only the outcome and
// the barrier: the provider's reason and the failure behind an outage reach
// this node's log, never the caller, not even through errors.As.
func TestTenantBarrierUnseal_ProviderDetailStaysInTheLog(t *testing.T) {
	var logged bytes.Buffer
	provider := sealtest.NewKeyProvider()
	svc, err := NewTenantService(seal.NewMemoryBackend(), newTestBarrierRegistry(t),
		slog.New(slog.NewTextHandler(&logged, nil)),
		WithBarrierKeyProvider(provider), WithNodeID("node-a"), WithBarrierInitBook(&bookDouble{}))
	if err != nil {
		t.Fatalf("NewTenantService: %v", err)
	}
	f := keyStatusFixture{svc: svc, provider: provider, ctx: WithTenantID(context.Background(), "acme")}
	if _, err := svc.CreateTenant(context.Background(), "acme", "acme", "", testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if _, err := svc.UpdateEntitlements(context.Background(), "acme", &quota.Entitlements{
		AllowedBarrierModes: []string{string(keyStatusStrategy)},
	}); err != nil {
		t.Fatalf("UpdateEntitlements: %v", err)
	}
	if _, err := svc.TenantBarrierInitWithStrategy(f.ctx, "acme", nil, 0, 0, keyStatusStrategy, nil,
		WithInitStatement([]byte("signed")), WithBarrierKeyRef(providerUnsealKeyRef)); err != nil {
		t.Fatalf("TenantBarrierInitWithStrategy: %v", err)
	}
	f.restart(t)

	const reason = "quote rejected: pcr 7 expected 3f9a"
	provider.Refuse(reason)
	err = f.unseal()
	var refused *seal.BarrierKeyRefusedError
	if !errors.As(err, &refused) || refused.Reason != "" || refused.Barrier != "tenant/acme" {
		t.Fatalf("unseal while refused = %v (%+v), want a refusal naming only tenant/acme", err, refused)
	}
	if !strings.Contains(logged.String(), "pcr 7") {
		t.Fatalf("the refusal's reason is not in the node's log: %s", logged.String())
	}

	provider.TakeDown()
	err = f.unseal()
	if !errors.Is(err, seal.ErrBarrierKeyUnavailable) {
		t.Fatalf("unseal while down = %v, want ErrBarrierKeyUnavailable", err)
	}
	if errors.Is(err, sealtest.ErrKeyProviderDown) || strings.Contains(err.Error(), sealtest.ErrKeyProviderDown.Error()) {
		t.Fatalf("unseal while down carries the provider's failure: %v", err)
	}
	var unavailable *seal.BarrierKeyUnavailableError
	if !errors.As(err, &unavailable) || unavailable.Err != nil || unavailable.Barrier != "tenant/acme" {
		t.Fatalf("unseal while down = %+v, want an outage naming only tenant/acme", unavailable)
	}
	if !strings.Contains(logged.String(), sealtest.ErrKeyProviderDown.Error()) {
		t.Fatalf("the outage's cause is not in the node's log: %s", logged.String())
	}
}

// TestResolveStrategy_UnprotectedProviderStrategyRefused refuses a provider's
// strategy for a barrier with a key reference that does not keep the key in
// protected memory, and records no outcome for it.
func TestResolveStrategy_UnprotectedProviderStrategyRefused(t *testing.T) {
	const tenantID = "unprotected"
	unprotected := struct{ seal.SealingStrategy }{seal.NewNoneStrategy()}
	svc := newKeyProviderService(t, tenantID, &recordingKeyProvider{result: &seal.BarrierKeyStrategy{
		Strategy: unprotected, Credential: seal.CredentialNone, Custody: seal.CustodyOwner,
	}}, WithBarrierInitBook(&bookDouble{}))
	entitleKeyStrategy(t, svc, tenantID)

	_, err := svc.TenantBarrierInitWithStrategy(context.Background(), tenantID, nil, 0, 0, keyStatusStrategy, nil,
		WithInitStatement([]byte("signed")), WithBarrierKeyRef("slot-9"))
	if !errors.Is(err, seal.ErrUnprotectedStrategy) {
		t.Fatalf("init = %v, want ErrUnprotectedStrategy", err)
	}
	var barrierErr *BarrierError
	if !errors.As(err, &barrierErr) || barrierErr.Op != "strategy" {
		t.Fatalf("init = %v, want a strategy BarrierError", err)
	}
	if st := svc.keyAttempts.status(tenantID); st != nil {
		t.Fatalf("an unprotected strategy recorded outcome %+v", st)
	}
}

// TestTenantBarrierStatus_RejectedInitKeepsActiveStatus leaves the status of
// the barrier that is active as it was when another init is rejected: one the
// provider refuses or cannot answer, and one it releases a key for but that
// cannot configure an already initialized barrier.
func TestTenantBarrierStatus_RejectedInitKeepsActiveStatus(t *testing.T) {
	f := newKeyStatusFixture(t)
	before := f.status(t).KeyProvider
	if before == nil {
		t.Fatal("an initialized barrier with a key reference reports no provider outcome")
	}
	want := *before
	reinit := func() error {
		_, err := f.svc.TenantBarrierInitWithStrategy(f.ctx, "acme", nil, 0, 0, keyStatusStrategy, nil,
			WithInitStatement([]byte("signed")), WithBarrierKeyRef(providerUnsealKeyRef))
		return err
	}

	f.provider.Refuse("not this key")
	if err := reinit(); !errors.Is(err, seal.ErrBarrierKeyRefused) {
		t.Fatalf("refused init = %v, want ErrBarrierKeyRefused", err)
	}
	f.provider.TakeDown()
	if err := reinit(); !errors.Is(err, seal.ErrBarrierKeyUnavailable) {
		t.Fatalf("init while down = %v, want ErrBarrierKeyUnavailable", err)
	}
	f.provider.Allow()
	f.provider.SetCustody(seal.CustodyNone)
	if err := reinit(); err == nil {
		t.Fatal("a second init of an initialized barrier succeeded")
	}

	got := f.status(t).KeyProvider
	if got == nil || *got != want {
		t.Fatalf("key provider after rejected inits = %+v, want %+v", got, want)
	}
}

// TestTenantBarrierStatus_InitWithoutKeyRefClears drops what was recorded for
// an earlier configuration once the barrier is initialized without a key
// reference: no provider outcome describes it.
func TestTenantBarrierStatus_InitWithoutKeyRefClears(t *testing.T) {
	const tenantID = "key-ref-cleared"
	svc := newKeyProviderService(t, tenantID, sealtest.NewKeyProvider())
	ctx := WithTenantID(context.Background(), tenantID)
	old := svc.keyAttempts.begin(tenantID, barrierKeyConfig{strategy: keyStatusStrategy, keyRef: "kms://old-key", epoch: 1})
	svc.keyAttempts.commit(old.answer(seal.BarrierKeyReleased, seal.CustodyOwner))

	if _, err := svc.TenantBarrierInitWithStrategy(ctx, tenantID, nil, 0, 0, seal.StrategyNone, nil); err != nil {
		t.Fatalf("TenantBarrierInitWithStrategy: %v", err)
	}
	st, err := svc.TenantBarrierStatus(ctx, tenantID)
	if err != nil {
		t.Fatalf("TenantBarrierStatus: %v", err)
	}
	if st.KeyProvider != nil {
		t.Fatalf("key provider after an init without a key reference = %+v, want none", *st.KeyProvider)
	}
}

// TestTenantBarrierStatus_TeardownForgets drops a deleted tenant's provider
// outcome with its barrier.
func TestTenantBarrierStatus_TeardownForgets(t *testing.T) {
	f := newKeyStatusFixture(t)
	if f.svc.keyAttempts.status("acme") == nil {
		t.Fatal("an initialized barrier with a key reference has no provider outcome")
	}
	if err := f.svc.DeleteTenant(context.Background(), "acme"); err != nil {
		t.Fatalf("DeleteTenant: %v", err)
	}
	if st := f.svc.keyAttempts.status("acme"); st != nil {
		t.Fatalf("key provider after teardown = %+v, want none", *st)
	}
}

// gatedKeyProvider answers through inner at once but, while gate is set,
// holds the answer of the next call until gate is closed, announcing on
// entered that it holds one.
type gatedKeyProvider struct {
	inner   seal.BarrierKeyProvider
	mu      sync.Mutex
	gate    chan struct{}
	entered chan struct{}
}

func (p *gatedKeyProvider) hold() (entered, release chan struct{}) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.gate, p.entered = make(chan struct{}), make(chan struct{})
	return p.entered, p.gate
}

func (p *gatedKeyProvider) BarrierStrategy(ctx context.Context, req seal.BarrierKeyRequest) (seal.BarrierKeyStrategy, error) {
	resolved, err := p.inner.BarrierStrategy(ctx, req)
	p.mu.Lock()
	gate, entered := p.gate, p.entered
	p.gate, p.entered = nil, nil
	p.mu.Unlock()
	if gate != nil {
		close(entered)
		<-gate
	}
	return resolved, err
}

// TestTenantBarrierStatus_LateAnswerDoesNotReplaceNewer keeps the answer to
// the newer of two concurrent provider calls: the older call's release,
// completing last, does not replace the refusal the newer one recorded, and
// each attempt is timed from when it asked.
func TestTenantBarrierStatus_LateAnswerDoesNotReplaceNewer(t *testing.T) {
	const tenantID = "key-order"
	inner := sealtest.NewKeyProvider()
	provider := &gatedKeyProvider{inner: inner}
	svc := newKeyProviderService(t, tenantID, provider, WithNodeID("node-a"))
	ctx := WithTenantID(context.Background(), tenantID)
	resolve := func() error {
		_, attempt, err := svc.resolveStrategy(ctx, tenantID, keyStatusStrategy, providerUnsealKeyRef, 1)
		svc.keyAttempts.commit(attempt)
		return err
	}

	entered, release := provider.hold()
	asked := time.Now().UTC().Truncate(time.Second)
	older := make(chan error, 1)
	go func() { older <- resolve() }()
	<-entered

	inner.Refuse("revoked")
	if err := resolve(); !errors.Is(err, seal.ErrBarrierKeyRefused) {
		t.Fatalf("newer attempt = %v, want ErrBarrierKeyRefused", err)
	}
	close(release)
	if err := <-older; err != nil {
		t.Fatalf("older attempt = %v, want a release", err)
	}
	if st := svc.keyAttempts.status(tenantID); st == nil || st.Outcome != string(seal.BarrierKeyRefused) {
		t.Fatalf("key provider after a late release = %+v, want the newer refusal", st)
	}

	// An attempt answered in a later second than it asked is timed from when
	// it asked.
	inner.Allow()
	entered, release = provider.hold()
	slow := make(chan error, 1)
	go func() { slow <- resolve() }()
	<-entered
	// Times are kept in whole seconds: hold the answer until the clock has
	// passed into the second after the one the provider was asked in.
	entry := time.Now().Truncate(time.Second)
	require.Eventually(t, func() bool { return time.Now().Truncate(time.Second).After(entry) },
		10*time.Second, 10*time.Millisecond, "the clock never reached the next second")
	close(release)
	if err := <-slow; err != nil {
		t.Fatalf("slow attempt = %v, want a release", err)
	}
	answered := time.Now().UTC().Truncate(time.Second)
	st := svc.keyAttempts.status(tenantID)
	if st == nil || st.Outcome != string(seal.BarrierKeyReleased) {
		t.Fatalf("key provider after a slow release = %+v, want it", st)
	}
	if st.AttemptedAt.Before(asked) || !st.AttemptedAt.Before(answered) {
		t.Fatalf("attempted at %v, want when it asked: from %v, before it was answered at %v", st.AttemptedAt, asked, answered)
	}

	// An attempt begun before the record is cleared is not recorded after it.
	entered, release = provider.hold()
	cleared := make(chan error, 1)
	go func() { cleared <- resolve() }()
	<-entered
	svc.keyAttempts.forget(tenantID)
	close(release)
	if err := <-cleared; err != nil {
		t.Fatalf("attempt across the clearing = %v, want a release", err)
	}
	if st := svc.keyAttempts.status(tenantID); st != nil {
		t.Fatalf("key provider after the clearing = %+v, want none", *st)
	}
	// The clearing is kept only while the attempt begun before it is in
	// flight.
	if n := keyAttemptEntries(svc); n != 0 {
		t.Fatalf("%d provider record entries once every attempt settled, want 0", n)
	}
}

// keyAttemptEntries counts what svc holds per tenant for provider attempts:
// recorded outcomes, clearings and attempts in flight.
func keyAttemptEntries(svc *TenantService) int {
	svc.keyAttempts.mu.Lock()
	defer svc.keyAttempts.mu.Unlock()
	return len(svc.keyAttempts.last) + len(svc.keyAttempts.pending)
}

// TestTenantBarrierUnseal_SupersededReleaseUnsealsNothing applies the order
// that decides which provider answer is recorded to which one is used: of two
// overlapping unseals, the older one's release, arriving after the newer
// one's refusal, unseals nothing, and the barrier stays sealed until the
// provider releases again.
func TestTenantBarrierUnseal_SupersededReleaseUnsealsNothing(t *testing.T) {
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

	f.provider.Refuse("revoked")
	if err := f.unseal(); !errors.Is(err, seal.ErrBarrierKeyRefused) {
		t.Fatalf("newer unseal = %v, want ErrBarrierKeyRefused", err)
	}
	close(release)
	if err := <-older; !errors.Is(err, seal.ErrBarrierKeyRefused) {
		t.Fatalf("older unseal answered after the newer refusal = %v, want ErrBarrierKeyRefused", err)
	}
	st := f.status(t)
	if !st.Sealed {
		t.Fatal("a release superseded by a newer refusal unsealed the barrier")
	}
	if st.KeyProvider == nil || st.KeyProvider.Outcome != string(seal.BarrierKeyRefused) {
		t.Fatalf("key provider = %+v, want the newer refusal", st.KeyProvider)
	}

	f.provider.Allow()
	if err := f.unseal(); err != nil {
		t.Fatalf("unseal once released again: %v", err)
	}
	if f.status(t).Sealed {
		t.Fatal("the barrier stays sealed after a current release")
	}
}

// switchableKeyProvider answers through inner until fail is set, then with
// fail.
type switchableKeyProvider struct {
	inner seal.BarrierKeyProvider
	mu    sync.Mutex
	fail  error
}

func (p *switchableKeyProvider) failWith(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.fail = err
}

func (p *switchableKeyProvider) BarrierStrategy(ctx context.Context, req seal.BarrierKeyRequest) (seal.BarrierKeyStrategy, error) {
	p.mu.Lock()
	fail := p.fail
	p.mu.Unlock()
	if fail != nil {
		return seal.BarrierKeyStrategy{}, fail
	}
	return p.inner.BarrierStrategy(ctx, req)
}

// TestResolveStrategy_OutcomeBeforeItsCause reads a provider outcome before
// any cause it wraps: an outage whose cause is a StrategyNotRegisteredError is
// an outage, recorded as one, and the strategies that cause names reach
// neither the caller's message nor errors.As.
func TestResolveStrategy_OutcomeBeforeItsCause(t *testing.T) {
	var switchable *switchableKeyProvider
	f := newKeyStatusFixtureOver(t, func(p *sealtest.KeyProvider) seal.BarrierKeyProvider {
		switchable = &switchableKeyProvider{inner: p}
		return switchable
	})
	f.restart(t)
	switchable.failWith(&seal.BarrierKeyUnavailableError{Barrier: "tenant/acme", Err: &seal.StrategyNotRegisteredError{
		Name: keyStatusStrategy, Available: []seal.StrategyID{"hsm-secret-a", "hsm-secret-b"},
	}})

	err := f.unseal()
	if !errors.Is(err, seal.ErrBarrierKeyUnavailable) {
		t.Fatalf("unseal during the outage = %v, want ErrBarrierKeyUnavailable", err)
	}
	var invalid *InvalidStrategyError
	var notRegistered *seal.StrategyNotRegisteredError
	if errors.As(err, &invalid) || errors.As(err, &notRegistered) || strings.Contains(err.Error(), "hsm-secret") {
		t.Fatalf("unseal during the outage carries the provider's strategy list: %v", err)
	}
	st := f.status(t)
	if !st.Sealed {
		t.Fatal("the barrier unsealed during the outage")
	}
	if st.KeyProvider == nil || st.KeyProvider.Outcome != string(seal.BarrierKeyUnavailable) {
		t.Fatalf("key provider = %+v, want the outage recorded", st.KeyProvider)
	}
}

// TestBarrierKeyAttempts_TeardownLeavesNoEntry leaves nothing in the provider
// record for a retired tenant: neither one whose barrier never asked a
// provider nor one whose barrier did.
func TestBarrierKeyAttempts_TeardownLeavesNoEntry(t *testing.T) {
	f := newKeyStatusFixture(t)
	if _, err := f.svc.CreateTenant(context.Background(), "bare", "bare", "", testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	for _, id := range []string{"bare", "acme"} {
		if err := f.svc.DeleteTenant(context.Background(), id); err != nil {
			t.Fatalf("DeleteTenant(%s): %v", id, err)
		}
	}
	if n := keyAttemptEntries(f.svc); n != 0 {
		t.Fatalf("%d provider record entries after teardown, want 0", n)
	}
}
