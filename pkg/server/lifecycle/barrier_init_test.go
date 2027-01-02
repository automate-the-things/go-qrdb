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

package lifecycle

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"errors"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
	"github.com/jeremyhahn/go-qrdb/pkg/clock/clocktest"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// selfInitCall is one TenantBarrierSelfInit call.
type selfInitCall struct {
	tenantID string
	strategy seal.StrategyID
	keyRef   string
	epoch    uint64
}

// armCall is one TenantBarrierArmShamir call.
type armCall struct {
	tenantID      string
	roster, check []byte
}

// selfIniterDouble records each self-init and arming it is handed and answers
// with err.
type selfIniterDouble struct {
	calls []selfInitCall
	arms  []armCall
	err   error
}

func (d *selfIniterDouble) TenantBarrierSelfInit(_ context.Context, tenantID string, strategyID seal.StrategyID, keyRef string, epoch uint64) error {
	d.calls = append(d.calls, selfInitCall{tenantID, strategyID, keyRef, epoch})
	return d.err
}

func (d *selfIniterDouble) TenantBarrierArmShamir(_ context.Context, tenantID string, roster, check []byte) error {
	d.arms = append(d.arms, armCall{tenantID, roster, check})
	return d.err
}

var _ barrierSelfIniter = (*selfIniterDouble)(nil)

// placementsDouble lists each tenant's placements, or fails with err.
type placementsDouble struct {
	byTenant map[string][]*placement.Placement
	err      error
}

func (d *placementsDouble) ListForTenant(_ context.Context, tenantID string) ([]*placement.Placement, error) {
	if d.err != nil {
		return nil, d.err
	}
	return d.byTenant[tenantID], nil
}

var _ tenantPlacements = (*placementsDouble)(nil)

func placedOn(nodes ...string) *placement.Placement {
	p := &placement.Placement{}
	for i, n := range nodes {
		p.Replicas = append(p.Replicas, placement.Replica{ReplicaID: uint64(i + 1), NodeID: n, RaftAddr: n})
	}
	return p
}

func TestBarrierInitWatch_HandleInitializesThisNodesTenantKey(t *testing.T) {
	self := &selfIniterDouble{}
	w := &barrierInitWatch{init: &BarrierInit{selfInit: self}}
	// A statement past the barrier's first epoch hands that epoch on: the
	// provider is asked for the current epoch's key.
	s := barrierinit.InitStatement{Barrier: clusterseal.TenantBarrier("acme"), Epoch: 3, StrategyID: "test-kms", KeyRef: "kms://owner-key"}
	if err := w.handle(context.Background(), s); err != nil {
		t.Fatalf("handle: %v", err)
	}
	want := selfInitCall{tenantID: "acme", strategy: "test-kms", keyRef: "kms://owner-key", epoch: 3}
	if len(self.calls) != 1 || self.calls[0] != want {
		t.Fatalf("self-inits = %+v, want [%+v]", self.calls, want)
	}

	// A failed init is the watcher's to retry on its next poll.
	self.err = errors.New("provider unavailable")
	if err := w.handle(context.Background(), s); !errors.Is(err, self.err) {
		t.Fatalf("handle = %v, want the self-init failure", err)
	}
}

func TestBarrierInitWatch_HandleArmsAShamirTenantFromTheStatement(t *testing.T) {
	self := &selfIniterDouble{}
	w := &barrierInitWatch{init: &BarrierInit{selfInit: self}}
	s := barrierinit.InitStatement{Barrier: clusterseal.TenantBarrier("acme"), Epoch: 1, StrategyID: seal.StrategyShamir,
		Threshold: 2, Roster: []byte("roster"), UnsealKeyCheck: []byte("check")}
	if err := w.handle(context.Background(), s); err != nil {
		t.Fatalf("handle: %v", err)
	}
	if len(self.calls) != 0 || len(self.arms) != 1 || self.arms[0].tenantID != "acme" ||
		string(self.arms[0].roster) != "roster" || string(self.arms[0].check) != "check" {
		t.Fatalf("self-inits = %+v, arms = %+v", self.calls, self.arms)
	}
	self.err = errors.New("pool unavailable")
	if err := w.handle(context.Background(), s); !errors.Is(err, self.err) {
		t.Fatalf("handle = %v, want the arming failure", err)
	}
}

// TestBarrierInitWatch_HandleRefusesAKeyRefOnABuiltinStrategy refuses a
// signed statement that names a built-in strategy -- Shamir included -- with
// a key reference before it reaches any entry point: no replica is armed for
// holder-quorum unseal, and no key is initialized, while the reference goes
// unused.
func TestBarrierInitWatch_HandleRefusesAKeyRefOnABuiltinStrategy(t *testing.T) {
	for _, id := range []seal.StrategyID{seal.StrategyShamir, seal.StrategyNone, seal.StrategyPassphrase} {
		self := &selfIniterDouble{}
		w := &barrierInitWatch{init: &BarrierInit{selfInit: self}}
		s := barrierinit.InitStatement{Barrier: clusterseal.TenantBarrier("acme"), Epoch: 1, StrategyID: id,
			KeyRef: "kms://owner-key", Threshold: 2, Roster: []byte("roster"), UnsealKeyCheck: []byte("check")}
		err := w.handle(context.Background(), s)
		var notHonored *seal.KeyRefNotHonoredError
		if !errors.As(err, &notHonored) {
			t.Fatalf("handle(%s) = %v, want *seal.KeyRefNotHonoredError", id, err)
		}
		if len(self.calls) != 0 || len(self.arms) != 0 {
			t.Fatalf("handle(%s): self-inits = %+v, arms = %+v, want none", id, self.calls, self.arms)
		}
	}
}

func TestBarrierInitWatch_HandleRefusesALevelItDoesNotInitialize(t *testing.T) {
	self := &selfIniterDouble{}
	w := &barrierInitWatch{init: &BarrierInit{selfInit: self}}
	for _, b := range []clusterseal.Barrier{clusterseal.NodeBarrier(), clusterseal.DatabaseBarrier("acme", "orders")} {
		err := w.handle(context.Background(), barrierinit.InitStatement{Barrier: b, Epoch: 1, StrategyID: seal.StrategyNone})
		var unsupported *UnsupportedBarrierKindError
		if !errors.As(err, &unsupported) || unsupported.Barrier != b || unsupported.Error() == "" {
			t.Fatalf("handle(%s) = %v, want *UnsupportedBarrierKindError", b, err)
		}
	}
	if len(self.calls) != 0 {
		t.Fatalf("a non-tenant statement reached the tenant service: %+v", self.calls)
	}
}

func TestBarrierInitWatch_ServesATenantPlacedOnThisNode(t *testing.T) {
	w := &barrierInitWatch{
		self: "10.0.0.2:7000",
		placements: &placementsDouble{byTenant: map[string][]*placement.Placement{
			// The home group is elsewhere; a dedicated database has a replica here.
			"acme":   {placedOn("10.0.0.1:7000"), placedOn("10.0.0.1:7000", "10.0.0.2:7000")},
			"globex": {placedOn("10.0.0.1:7000", "10.0.0.3:7000")},
		}},
	}
	ctx := context.Background()
	for b, want := range map[clusterseal.Barrier]bool{
		clusterseal.TenantBarrier("acme"):             true,
		clusterseal.TenantBarrier("globex"):           false,
		clusterseal.TenantBarrier("initech"):          false,
		clusterseal.NodeBarrier():                     false,
		clusterseal.DatabaseBarrier("acme", "orders"): false,
	} {
		got, err := w.serves(ctx, b)
		if err != nil || got != want {
			t.Fatalf("serves(%s) = %v, %v; want %v", b, got, err, want)
		}
	}
}

func TestBarrierInitWatch_ServesReportsAnUnreadablePlacementTable(t *testing.T) {
	unavailable := errors.New("placement table unavailable")
	w := &barrierInitWatch{self: "10.0.0.2:7000", placements: &placementsDouble{err: unavailable}}
	if _, err := w.serves(context.Background(), clusterseal.TenantBarrier("acme")); !errors.Is(err, unavailable) {
		t.Fatalf("serves = %v, want the placement failure", err)
	}
}

// signallingSelfIniter hands each self-init to calls.
type signallingSelfIniter struct {
	calls chan selfInitCall
}

func (d *signallingSelfIniter) TenantBarrierSelfInit(_ context.Context, tenantID string, strategyID seal.StrategyID, keyRef string, epoch uint64) error {
	d.calls <- selfInitCall{tenantID, strategyID, keyRef, epoch}
	return nil
}

func (d *signallingSelfIniter) TenantBarrierArmShamir(_ context.Context, tenantID string, _, _ []byte) error {
	d.calls <- selfInitCall{tenantID, seal.StrategyShamir, "", 0}
	return nil
}

// The node's composition end to end: the owner's statement, claimed through
// the claimer its tenant service is given and verified against the pinned
// first admin, reaches this node's own self-init through the watcher, which
// stops with the node.
func TestStartBarrierInitWatcher_InitializesAPlacedTenantFromItsClaimedStatement(t *testing.T) {
	ctx := context.Background()
	bi, self := newClaimedBarrierInit(t, "acme")

	placements, _ := newPlacementStoreOverHub(t)
	home := placedOn("10.0.0.1:7000", "10.0.0.2:7000")
	home.TenantID, home.Database = "acme", "home"
	if err := placements.Put(ctx, home); err != nil {
		t.Fatalf("Put placement: %v", err)
	}
	n := &Node{BarrierInit: bi, PlacementStore: placements}
	if err := startBarrierInitWatcher(n, "10.0.0.2:7000", slog.New(slog.DiscardHandler)); err != nil {
		t.Fatalf("startBarrierInitWatcher: %v", err)
	}
	got := <-self.calls
	if want := (selfInitCall{tenantID: "acme", strategy: seal.StrategyNone, epoch: 1}); got != want {
		t.Fatalf("self-init = %+v, want %+v", got, want)
	}
	if err := n.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

// newOwnedBarrierInit returns barrier init records over a fresh system store
// in which tenantID's first admin is pinned, the self-initializer they deliver
// to, and that admin's key.
func newOwnedBarrierInit(t *testing.T, tenantID string) (*BarrierInit, *signallingSelfIniter, *ecdsa.PrivateKey) {
	t.Helper()
	ctx := context.Background()
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	bi := newBarrierInit(service.NewKVService(backend.NewLocalBackend(engine.NewKVEngine(stg)), 0), clocktest.NewAt(platformNow))
	self := &signallingSelfIniter{calls: make(chan selfInitCall, 1)}
	bi.selfInit = self

	owner, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	thumbprint, err := user.PublicKeySPKIThumbprint(owner.Public())
	if err != nil {
		t.Fatal(err)
	}
	if err := bi.Anchors.PinFirstAdmin(ctx, clusterseal.TenantBarrier(tenantID), thumbprint); err != nil {
		t.Fatalf("PinFirstAdmin: %v", err)
	}
	return bi, self, owner
}

// newSignedBarrierInit is newOwnedBarrierInit with the first admin's signed
// epoch-1 statement for the none strategy, unclaimed.
func newSignedBarrierInit(t *testing.T, tenantID string) (*BarrierInit, *signallingSelfIniter, []byte) {
	t.Helper()
	bi, self, owner := newOwnedBarrierInit(t, tenantID)
	signed, err := barrierinit.Sign(owner, barrierinit.InitStatement{
		Barrier: clusterseal.TenantBarrier(tenantID), Epoch: 1, IssuedAt: platformNow.Unix(), StrategyID: seal.StrategyNone,
	})
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	raw, err := signed.Marshal()
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	return bi, self, raw
}

// newClaimedBarrierInit is newSignedBarrierInit with the statement claimed
// through a claimer that gates nothing, as a standalone node's does.
func newClaimedBarrierInit(t *testing.T, tenantID string) (*BarrierInit, *signallingSelfIniter) {
	t.Helper()
	bi, self, raw := newSignedBarrierInit(t, tenantID)
	if err := bi.claimer(nil).ClaimTenantInit(context.Background(), tenantID, seal.StrategyNone, "", raw); err != nil {
		t.Fatalf("ClaimTenantInit: %v", err)
	}
	return bi, self
}

// The pin of an undone create is released, so the tenant's id can be created
// again with another admin; a pin to another admin is left as it is.
func TestOnboardingPins_ReleaseAPin(t *testing.T) {
	ctx := context.Background()
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	bi := newBarrierInit(service.NewKVService(backend.NewLocalBackend(engine.NewKVEngine(stg)), 0), clocktest.NewAt(platformNow))
	pins := onboardingPins{Pins: bi.Anchors, kv: bi.KV}
	acme := clusterseal.TenantBarrier("acme")

	if err := pins.UnpinFirstAdmin(ctx, acme, "first"); err != nil {
		t.Fatalf("UnpinFirstAdmin with no pin: %v", err)
	}
	if err := pins.PinFirstAdmin(ctx, acme, "first"); err != nil {
		t.Fatalf("PinFirstAdmin: %v", err)
	}
	if err := pins.UnpinFirstAdmin(ctx, acme, "other"); err != nil {
		t.Fatalf("UnpinFirstAdmin of another admin: %v", err)
	}
	if got, err := bi.TenantFirstAdmin(ctx, "acme"); err != nil || got != "first" {
		t.Fatalf("pin = %q, %v; want first", got, err)
	}
	if err := pins.UnpinFirstAdmin(ctx, acme, "first"); err != nil {
		t.Fatalf("UnpinFirstAdmin: %v", err)
	}
	if got, err := bi.TenantFirstAdmin(ctx, "acme"); err != nil || got != "" {
		t.Fatalf("pin after its release = %q, %v; want none", got, err)
	}
	if err := pins.PinFirstAdmin(ctx, acme, "second"); err != nil {
		t.Fatalf("PinFirstAdmin after a release: %v", err)
	}
}

func TestStartBarrierInitWatcher_NoOpWithoutItsParts(t *testing.T) {
	for name, n := range map[string]*Node{
		"no barrier init":    {PlacementStore: &placement.Store{}},
		"no placement table": {BarrierInit: &BarrierInit{}},
	} {
		t.Run(name, func(t *testing.T) {
			if err := startBarrierInitWatcher(n, "10.0.0.2:7000", slog.New(slog.DiscardHandler)); err != nil {
				t.Fatalf("startBarrierInitWatcher = %v, want nil", err)
			}
			if len(n.closers) != 0 {
				t.Fatal("a watcher was started without its parts")
			}
		})
	}
}

func TestStartLocalBarrierInitWatcher_InitializesATenantFromItsClaimedStatement(t *testing.T) {
	bi, self := newClaimedBarrierInit(t, "acme")
	n := &Node{BarrierInit: bi}
	if err := startLocalBarrierInitWatcher(n, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatalf("startLocalBarrierInitWatcher: %v", err)
	}
	got := <-self.calls
	if want := (selfInitCall{tenantID: "acme", strategy: seal.StrategyNone, epoch: 1}); got != want {
		t.Fatalf("self-init = %+v, want %+v", got, want)
	}
	if err := n.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestStartLocalBarrierInitWatcher_NoOpWithoutBarrierInit(t *testing.T) {
	n := &Node{}
	if err := startLocalBarrierInitWatcher(n, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatalf("startLocalBarrierInitWatcher = %v, want nil", err)
	}
	if len(n.closers) != 0 {
		t.Fatal("a watcher was started without barrier init records")
	}
}

func TestServesEveryTenant_ServesTenantBarriersOnly(t *testing.T) {
	tests := map[string]struct {
		barrier clusterseal.Barrier
		want    bool
	}{
		"tenant":   {barrier: clusterseal.TenantBarrier("acme"), want: true},
		"node":     {barrier: clusterseal.NodeBarrier()},
		"database": {barrier: clusterseal.DatabaseBarrier("acme", "orders")},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := servesEveryTenant(context.Background(), tt.barrier)
			if err != nil || got != tt.want {
				t.Fatalf("servesEveryTenant(%s) = %v, %v; want %v, nil", tt.barrier, got, err, tt.want)
			}
		})
	}
}

func TestStandaloneHost(t *testing.T) {
	tests := map[string]struct {
		host service.Host
		want bool
	}{
		"standalone": {host: newStandaloneHost(), want: true},
		"raft":       {host: raftAddrHost{AdminHost: newStandaloneHost(), addr: "10.0.0.1:7000"}},
		"no host":    {},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if got := standaloneHost(tt.host); got != tt.want {
				t.Fatalf("standaloneHost = %v, want %v", got, tt.want)
			}
		})
	}
}

// perNodeBarrierKeysActive is a gated host on which per-node-barrier-keys is
// active.
var perNodeBarrierKeysActive = gatedHost{enabled: map[feature.Feature]bool{featuregate.PerNodeBarrierKeys: true}}

func TestPerNodeBarrierKeysRequired_NilOnAHostThatGatesNothing(t *testing.T) {
	for name, host := range map[string]service.Host{"standalone": newStandaloneHost(), "no host": nil} {
		t.Run(name, func(t *testing.T) {
			if required := perNodeBarrierKeysRequired(host); required != nil {
				t.Fatalf("perNodeBarrierKeysRequired = %v, want nil: the host gates nothing", required())
			}
		})
	}
}

func TestPerNodeBarrierKeysRequired_FollowsTheGate(t *testing.T) {
	// Another feature being active does not stand in for this one.
	before := gatedHost{enabled: map[feature.Feature]bool{featuregate.GuardedWrites: true}}
	var notActive *feature.NotActiveError
	err := perNodeBarrierKeysRequired(before)()
	if !errors.As(err, &notActive) || notActive.Feature != featuregate.PerNodeBarrierKeys || notActive.ShardID != 0 {
		t.Fatalf("required before activation = %v, want cluster-wide NotActiveError(%s)", err, featuregate.PerNodeBarrierKeys)
	}
	if err := perNodeBarrierKeysRequired(perNodeBarrierKeysActive)(); err != nil {
		t.Fatalf("required after activation = %v, want nil", err)
	}
}

// TestBarrierInitClaimer_RecordsNothingBeforeActivation pins that the claimer
// the tenant service is composed with waits on the same gate: before
// per-node-barrier-keys is active a statement is refused and not recorded,
// so no node initialises a key from it.
func TestBarrierInitClaimer_RecordsNothingBeforeActivation(t *testing.T) {
	const tenantID = "acme"
	bi, _, raw := newSignedBarrierInit(t, tenantID)
	ctx := context.Background()

	var notActive *feature.NotActiveError
	err := bi.claimer(perNodeBarrierKeysRequired(gatedHost{})).ClaimTenantInit(ctx, tenantID, seal.StrategyNone, "", raw)
	if !errors.As(err, &notActive) || notActive.Feature != featuregate.PerNodeBarrierKeys {
		t.Fatalf("ClaimTenantInit before activation = %v, want NotActiveError(%s)", err, featuregate.PerNodeBarrierKeys)
	}
	if err := bi.claimer(perNodeBarrierKeysRequired(perNodeBarrierKeysActive)).ClaimTenantInit(ctx, tenantID, seal.StrategyNone, "", raw); err != nil {
		t.Fatalf("ClaimTenantInit after activation = %v, want nil: the refused claim recorded nothing", err)
	}
}

// The tenant service reads a barrier's verified statement back in its own
// terms: the strategy, key reference and epoch the owner signed.
func TestTenantInitBook_ReadsTheClaimedStatement(t *testing.T) {
	bi, _ := newClaimedBarrierInit(t, "acme")
	terms, found, err := bi.book(nil).TenantInit(context.Background(), "acme")
	if err != nil || !found {
		t.Fatalf("TenantInit = (%+v, %v, %v), want the claimed statement", terms, found, err)
	}
	want := tenant.BarrierInitTerms{StrategyID: seal.StrategyNone, Epoch: 1}
	if terms != want {
		t.Fatalf("terms = %+v, want %+v", terms, want)
	}
}

// A barrier with no statement is not found rather than an error: the tenant
// service decides whether its isolation could have been initialized without
// one.
func TestTenantInitBook_NoStatementIsNotFound(t *testing.T) {
	bi, _ := newClaimedBarrierInit(t, "acme")
	terms, found, err := bi.book(nil).TenantInit(context.Background(), "globex")
	if err != nil || found || terms != (tenant.BarrierInitTerms{}) {
		t.Fatalf("TenantInit(no statement) = (%+v, %v, %v), want not found", terms, found, err)
	}
}

// A protection report reads the same verified terms from the node's
// BarrierInit, and finds none for a barrier without a statement.
func TestBarrierInit_TenantInitReadsTheClaimedStatement(t *testing.T) {
	bi, _ := newClaimedBarrierInit(t, "acme")
	terms, found, err := bi.TenantInit(context.Background(), "acme")
	if want := (tenant.BarrierInitTerms{StrategyID: seal.StrategyNone, Epoch: 1}); err != nil || !found || terms != want {
		t.Fatalf("TenantInit = (%+v, %v, %v), want %+v", terms, found, err, want)
	}
	terms, found, err = bi.TenantInit(context.Background(), "globex")
	if err != nil || found || terms != (tenant.BarrierInitTerms{}) {
		t.Fatalf("TenantInit(no statement) = (%+v, %v, %v), want not found", terms, found, err)
	}
}

// A statement whose anchors cannot be read is an error, never not-found.
func TestTenantInitBook_AnUnreadableAnchorIsAnError(t *testing.T) {
	bi, _ := newClaimedBarrierInit(t, "acme")
	boom := errors.New("anchors unreadable")
	book := tenantInitBook{barrierinit.NewClaimer(barrierinit.NewBook(bi.KV, nil),
		func(context.Context, clusterseal.Barrier) (barrierinit.Anchors, error) {
			return barrierinit.Anchors{}, boom
		})}
	if _, found, err := book.TenantInit(context.Background(), "acme"); !errors.Is(err, boom) || found {
		t.Fatalf("TenantInit = (found %v, %v), want the anchor error", found, err)
	}
}
