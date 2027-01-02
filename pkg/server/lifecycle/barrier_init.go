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
	"crypto"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"log/slog"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
	"github.com/jeremyhahn/go-qrdb/pkg/clienttrust"
	"github.com/jeremyhahn/go-qrdb/pkg/clock"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// BarrierInit is this node's half of per-node barrier init
// (docs/barrier-seal/architecture.md): the init records and anchors in the
// system store, and the tenant service that initializes this node's own key
// for a barrier from its owner's verified, keyless statement. No key leaves
// the node it was generated on.
type BarrierInit struct {
	// KV is the system store the init records and anchors live in.
	KV barrierinit.KV
	// Anchors holds each barrier's pinned first admin: pinned when its owner
	// is onboarded, and what every statement for it is verified against.
	Anchors *barrierinit.Pins

	selfInit barrierSelfIniter
	// tenants reads a tenant's custody choice: whether the platform signs for
	// its barrier.
	tenants tenantCustody
	// barriers holds this node's tenant barriers, whose state says which ones
	// wait to be unsealed; nil tells nothing of them.
	barriers *seal.BarrierRegistry
	// platform is the CA this cluster's node certificates chain to, which a
	// platform-custody tenant's statement is signed under; nil until the
	// node's TLS identity is composed (SetPlatformAnchor).
	platform atomic.Pointer[x509.CertPool]
	// clock is the node's time source: the time every statement is verified
	// at, and the issue time of the statements the platform signs. Nil is the
	// real clock.
	clock clock.Clock
	// policies reads the tenants' signed placement policies, which admission
	// judges a node by; nil enforces none.
	policies placementpolicy.PolicySource
	// members resolves the member identities a policy names; nil on a node
	// without a Raft host, which then has no identity a policy admits.
	members service.MemberIdentityHost
}

// now is the time on b's clock.
func (b *BarrierInit) now() time.Time {
	if b.clock == nil {
		return clock.Real().Now()
	}
	return b.clock.Now()
}

// barrierSelfIniter initializes this node's own tenant barrier key from a
// verified statement's strategy, key reference and epoch, or, for a Shamir barrier,
// arms it to take its own key from its holders' first quorum.
type barrierSelfIniter interface {
	TenantBarrierSelfInit(ctx context.Context, tenantID string, strategyID seal.StrategyID, keyRef string, epoch uint64) error
	TenantBarrierArmShamir(ctx context.Context, tenantID string, roster, check []byte) error
}

var _ barrierSelfIniter = (*tenant.TenantService)(nil)

// tenantCustody reads a tenant's record, replicated cluster metadata, which
// carries its custody choice (TenantInfo.BarrierAutoUnseal).
type tenantCustody interface {
	GetTenant(ctx context.Context, tenantID string) (*tenant.TenantInfo, error)
}

var _ tenantCustody = (*tenant.TenantService)(nil)

// SetPlatformAnchor makes pool, the CA this cluster's node certificates chain
// to, the anchor a platform-custody tenant's statements verify against.
func (b *BarrierInit) SetPlatformAnchor(pool *x509.CertPool) {
	b.platform.Store(pool)
}

// TenantFirstAdmin returns the SPKI thumbprint tenantID's barrier was pinned
// to when its owner was onboarded; empty when none is. It is what the auth
// middleware's trust-on-first-init window admits once the pending admin
// record is consumed.
func (b *BarrierInit) TenantFirstAdmin(ctx context.Context, tenantID string) (string, error) {
	return b.Anchors.FirstAdmin(ctx, clusterseal.TenantBarrier(tenantID))
}

// anchors is what every statement this node claims or watches verifies
// against: the barrier's pinned first admin and, for a tenant that chose
// platform custody, the CA node certificates chain to -- so the platform's
// statement for it verifies, and for no other tenant. A tenant whose record
// cannot be read yet fails the lookup, which the watcher retries.
func (b *BarrierInit) anchors(ctx context.Context, barrier clusterseal.Barrier) (barrierinit.Anchors, error) {
	a, err := b.Anchors.Anchors(ctx, barrier)
	if err != nil {
		return barrierinit.Anchors{}, err
	}
	a.At = b.now()
	platform := b.platform.Load()
	if platform == nil || b.tenants == nil || barrier.Kind() != clusterseal.KindTenant {
		return a, nil
	}
	info, err := b.tenants.GetTenant(ctx, barrier.Tenant())
	if err != nil {
		return barrierinit.Anchors{}, err
	}
	if info.BarrierAutoUnseal {
		a.Platform = platform
	}
	return a, nil
}

// onboardingPins pins a tenant's first admin at its create and, unlike the
// Pins every reader holds, releases the pin when that create is undone: an
// undone tenant's id can be created again, with another admin.
type onboardingPins struct {
	*barrierinit.Pins
	kv barrierinit.KV
}

// UnpinFirstAdmin releases b's pin when it is thumbprint: the guarded write
// leaves an empty value, which reads as no pin.
func (p onboardingPins) UnpinFirstAdmin(ctx context.Context, b clusterseal.Barrier, thumbprint string) error {
	pinned, err := p.FirstAdmin(ctx, b)
	if err != nil || pinned != thumbprint {
		return err
	}
	key := barrierinit.AnchorPrefix + string(b)
	raw, found, err := p.kv.Get(ctx, key)
	if err != nil || !found {
		return err
	}
	_, err = p.kv.PutIf(ctx, key, raw, nil)
	return err
}

// tenantRecordReclaimer deletes a deleted tenant's keyspace and then the two
// records the cluster keeps about the tenant outside that keyspace: its first
// admin's pin and its placement policy. The tenant service runs it once the
// tenant's record is gone and before its id can be created again, for an
// operator's delete and for the undo of a create alike, so neither record is
// left to a later tenant of the same id. A record it cannot release fails the
// reclamation, and the delete is issued again to finish it.
type tenantRecordReclaimer struct {
	tenant.KeyspaceReclaimer
	kv barrierinit.KV
}

// ReclaimTenantKeyspace implements tenant.KeyspaceReclaimer.
func (r tenantRecordReclaimer) ReclaimTenantKeyspace(ctx context.Context, tenantID string) error {
	if err := r.KeyspaceReclaimer.ReclaimTenantKeyspace(ctx, tenantID); err != nil {
		return err
	}
	for _, key := range []string{
		barrierinit.AnchorPrefix + string(clusterseal.TenantBarrier(tenantID)),
		placementpolicy.Prefix + tenantID,
	} {
		if err := r.release(ctx, key); err != nil {
			return &tenantRecordReleaseError{key: key, err: err}
		}
	}
	return nil
}

// release leaves key with an empty value, which its readers take for no
// record. A record already released, or never written, needs no write.
func (r tenantRecordReclaimer) release(ctx context.Context, key string) error {
	raw, found, err := r.kv.Get(ctx, key)
	if err != nil || !found || len(raw) == 0 {
		return err
	}
	stored, err := r.kv.PutIf(ctx, key, raw, nil)
	if err != nil || stored {
		return err
	}
	// Another pass of the same delete may have released it first.
	raw, found, err = r.kv.Get(ctx, key)
	if err != nil || !found || len(raw) == 0 {
		return err
	}
	return errTenantRecordChanged
}

// errTenantRecordChanged is the release of a record that was written while it
// was being released.
var errTenantRecordChanged = errors.New("the record changed while it was released")

// tenantRecordReleaseError is a deleted tenant's record that could not be
// released.
type tenantRecordReleaseError struct {
	key string
	err error
}

// Error implements error.
func (e *tenantRecordReleaseError) Error() string {
	return "lifecycle: release deleted tenant's record " + strconv.Quote(e.key) + ": " + e.err.Error()
}

// Unwrap returns the store's error.
func (e *tenantRecordReleaseError) Unwrap() error { return e.err }

// tenantReclaimer is what n's tenant service deletes a tenant's data through:
// keyspace, and the tenant's cluster records when n keeps any.
func (n *Node) tenantReclaimer(keyspace tenant.KeyspaceReclaimer) tenant.KeyspaceReclaimer {
	if n.BarrierInit == nil {
		return keyspace
	}
	return tenantRecordReclaimer{KeyspaceReclaimer: keyspace, kv: n.BarrierInit.KV}
}

// newBarrierInit returns the records over kv, the system store, verifying
// and signing statements at the time on clk (nil is the real clock).
func newBarrierInit(kv service.KVServicer, clk clock.Clock) *BarrierInit {
	initKV := server.NewBarrierInitKV(kv)
	return &BarrierInit{KV: initKV, Anchors: barrierinit.NewPins(initKV), clock: clk,
		policies: placementpolicy.NewBook(initKV, nil).Policies()}
}

// claimer is what tenant barrier inits claim their owner's statement through:
// a Book that records nothing until required returns nil
// (featuregate.PerNodeBarrierKeys; nil on a node that gates nothing),
// verifying against anchors.
func (b *BarrierInit) claimer(required func() error) *barrierinit.Claimer {
	return barrierinit.NewClaimer(barrierinit.NewBook(b.KV, required), b.anchors)
}

// nodePlatformSigner signs the platform's init statements with this node's
// key under its certificate (tenant.PlatformInitSigner), issued at the time
// now returns.
type nodePlatformSigner struct {
	key         crypto.Signer
	certificate []byte
	now         func() time.Time
}

var _ tenant.PlatformInitSigner = nodePlatformSigner{}

// SignPlatformInit implements tenant.PlatformInitSigner.
func (p nodePlatformSigner) SignPlatformInit(tenantID string) ([]byte, error) {
	return barrierinit.SignPlatformInit(p.key, p.certificate, tenantID, p.now())
}

// wirePlatformInit makes n's statements for platform-custody tenants trust the
// CA node certificates chain to, pool, and makes n's tenant creates sign the
// platform's statement with id's key under its leaf certificate. A node
// without a certificate, a signing key or a pool wires none, and so refuses to
// create a platform-custody raft tenant, and claims nothing for a barrier or
// volume one: no peer could verify a statement it signed.
func wirePlatformInit(n *Node, pool *x509.CertPool, id *tls.Certificate) {
	if n == nil || n.BarrierInit == nil || pool == nil || id == nil || len(id.Certificate) == 0 {
		return
	}
	key, ok := id.PrivateKey.(crypto.Signer)
	if !ok {
		return
	}
	n.BarrierInit.SetPlatformAnchor(pool)
	if wiring, ok := n.Tenant.(tenant.PlatformInitWiring); ok {
		wiring.SetPlatformInitSigner(nodePlatformSigner{key: key, certificate: id.Certificate[0], now: n.BarrierInit.now})
	}
}

// book is the tenant service's view of claimer: it claims statements and
// reads a barrier's verified statement back when the barrier is unsealed.
func (b *BarrierInit) book(required func() error) tenantInitBook {
	return tenantInitBook{b.claimer(required)}
}

// tenantInitBook adapts a barrierinit.Claimer to tenant.BarrierInitBook,
// which names the statement's terms in the tenant package's own type
// (pkg/tenant cannot import pkg/barrierinit, which depends on it).
type tenantInitBook struct {
	*barrierinit.Claimer
}

var _ tenant.BarrierInitBook = tenantInitBook{}

// TenantInit returns the terms of tenantID's verified init statement, and
// found false when the barrier has none.
func (t tenantInitBook) TenantInit(ctx context.Context, tenantID string) (tenant.BarrierInitTerms, bool, error) {
	s, err := t.Claimer.TenantInit(ctx, tenantID)
	var none *barrierinit.NoInitStatementError
	switch {
	case errors.As(err, &none):
		return tenant.BarrierInitTerms{}, false, nil
	case err != nil:
		return tenant.BarrierInitTerms{}, false, err
	}
	return tenant.BarrierInitTerms{StrategyID: s.StrategyID, KeyRef: s.KeyRef, Epoch: s.Epoch}, true, nil
}

// placementPolicies is the tenants' signed placement policies over the same
// system store and anchors as their barrier init statements: a policy
// verifies against the tenant barrier's signers, at this node's time, with
// the cluster's allowed algorithms. Epoch 1 is the pinned first admin's; a
// later one is signed under a certificate of the tenant's own CA, which
// tenantCA returns. Nothing is recorded until required returns nil
// (featuregate.ServingSetPlacement). A policy is counted against the
// committed member identities of host's cluster
// (service.ClusterMemberIdentities), never its Raft addresses.
func (b *BarrierInit) placementPolicies(host service.MemberIdentityHost, required func() error, tenantCA tenantCAPool) *placementpolicy.Service {
	anchors := func(ctx context.Context, tenantID string) (barrierinit.Anchors, error) {
		a, err := b.anchors(ctx, clusterseal.TenantBarrier(tenantID))
		if err != nil {
			return barrierinit.Anchors{}, err
		}
		if a.CA, err = tenantCA(ctx, tenantID); err != nil {
			return barrierinit.Anchors{}, err
		}
		return a, nil
	}
	// This service is not given the composer's seams yet, so a policy with a selector or
	// one that requires attestation admits no node here and is refused: the
	// tenant is never told a policy holds that no node can satisfy.
	return placementpolicy.NewService(placementpolicy.NewBook(b.KV, required), anchors,
		placementpolicy.DefaultAlgorithms(), func(ctx context.Context) ([]string, error) {
			return service.ClusterMemberIdentities(ctx, host)
		}, nil, nil, b.now)
}

// tenantCAPool returns the public CA certificates that certify a tenant's
// principals, nil when the tenant has none.
type tenantCAPool func(ctx context.Context, tenantID string) (*x509.CertPool, error)

// tenantCA is the tenantCAPool over n's trust sources: tenantID's own CA, as
// the certificate provider publishes it, and the trust anchors registered for
// tenantID. It reads certificates only, and creates no CA for a tenant that
// has none. No other tenant's CA, nor the cluster's, is ever in the pool. The
// sources are read at each call: n composes them after its tenant services.
func (n *Node) tenantCA(ctx context.Context, tenantID string) (*x509.CertPool, error) {
	pool, found := x509.NewCertPool(), false
	if src, ok := n.CertProv.(clienttrust.CertSource); ok {
		issuers, err := src.CACertPEMs(ctx)
		if err != nil {
			return nil, err
		}
		for _, raw := range issuers {
			block, _ := pem.Decode(raw)
			if block == nil {
				continue
			}
			issuer, err := x509.ParseCertificate(block.Bytes)
			if err != nil {
				continue // no key it certifies verifies against it
			}
			own, err := src.IsTenantIssuer(ctx, tenantID, issuer)
			if err != nil {
				return nil, err
			}
			if own {
				pool.AddCert(issuer)
				found = true
			}
		}
	}
	if n.TrustAnchors != nil {
		bundle, err := n.TrustAnchors.CABundle(ctx, tenantID)
		if err != nil {
			return nil, err
		}
		if pool.AppendCertsFromPEM(bundle) {
			found = true
		}
	}
	if !found {
		return nil, nil
	}
	return pool, nil
}

// featureRequired is the activation check of f for host: one that refuses
// with *feature.NotActiveError until the cluster has activated f. A host that
// gates nothing (a standalone node, whose groups hold only this binary) has f
// exactly when this build supports it: nil then, and otherwise a check that
// always refuses.
func featureRequired(host service.Host, f feature.Feature) func() error {
	gated, ok := host.(service.FeatureGatedHost)
	if !ok {
		if slices.Contains(featuregate.Supported(), f) {
			return nil
		}
		return func() error { return &feature.NotActiveError{Feature: f} }
	}
	return func() error {
		if gated.FeatureEnabled(0, f) {
			return nil
		}
		return &feature.NotActiveError{Feature: f}
	}
}

// servingSetPlacementRequired is the serving-set-placement activation check
// for host, which no placement policy is recorded before.
func servingSetPlacementRequired(host service.Host) func() error {
	return featureRequired(host, featuregate.ServingSetPlacement)
}

// perNodeBarrierKeysRequired is the per-node-barrier-keys activation check
// for host: nil on a host that gates nothing (a standalone node, whose groups
// hold only this binary), otherwise one that refuses with
// *feature.NotActiveError until the cluster has activated the feature. A
// single-member cluster activates at its first check.
func perNodeBarrierKeysRequired(host service.Host) func() error {
	gated, ok := host.(service.FeatureGatedHost)
	if !ok {
		return nil
	}
	return func() error {
		// The feature is judged cluster-wide, so no group is named.
		if gated.FeatureEnabled(0, featuregate.PerNodeBarrierKeys) {
			return nil
		}
		return &feature.NotActiveError{Feature: featuregate.PerNodeBarrierKeys}
	}
}

// UnsupportedBarrierKindError is returned for an init record of a barrier
// level this node does not yet initialize its own key for from a statement.
// The watcher retries it on its next poll.
type UnsupportedBarrierKindError struct {
	Barrier clusterseal.Barrier
}

// Error implements error.
func (e *UnsupportedBarrierKindError) Error() string {
	return "lifecycle: no per-node init for barrier " + strconv.Quote(string(e.Barrier))
}

// tenantPlacements lists a tenant's placements: its home group and its
// dedicated databases. *placement.Store implements it.
type tenantPlacements interface {
	ListForTenant(ctx context.Context, tenantID string) ([]*placement.Placement, error)
}

// barrierInitWatch is what a node's barrierinit.Watcher is composed from: the
// statements it handles and the barriers it serves, by level.
type barrierInitWatch struct {
	init *BarrierInit
	// placements is where a clustered node's serves looks its tenants up; a
	// standalone node serves every tenant barrier (servesEveryTenant).
	placements tenantPlacements
	// self is this node's identity in placements, its Raft address.
	self string
}

// handle initializes this node's own key for s's barrier, dispatched on the
// barrier's level. A node the tenant's placement policy refuses is neither
// armed nor initialized, even when placement still names it: the refusal is
// returned, and the watcher asks again on its next poll.
func (w *barrierInitWatch) handle(ctx context.Context, s barrierinit.InitStatement) error {
	handlers := map[clusterseal.Kind]func(context.Context, barrierinit.InitStatement) error{
		clusterseal.KindTenant: func(ctx context.Context, s barrierinit.InitStatement) error {
			// No built-in strategy honors a key reference: a signed
			// statement naming one with a reference arms and initializes
			// nothing, whichever entry point its strategy dispatches to.
			if err := seal.CheckKeyRef(string(s.Barrier), s.StrategyID, s.KeyRef); err != nil {
				return err
			}
			if gate := w.init.admission(w.self); gate != nil {
				if _, err := gate.AdmitReplica(ctx, s.Barrier.Tenant(), 0, placement.Replica{RaftAddr: w.self}); err != nil {
					return err
				}
			}
			if s.StrategyID == seal.StrategyShamir {
				return w.init.selfInit.TenantBarrierArmShamir(ctx, s.Barrier.Tenant(), s.Roster, s.UnsealKeyCheck)
			}
			return w.init.selfInit.TenantBarrierSelfInit(ctx, s.Barrier.Tenant(), s.StrategyID, s.KeyRef, s.Epoch)
		},
	}
	h, ok := handlers[s.Barrier.Kind()]
	if !ok {
		return &UnsupportedBarrierKindError{Barrier: s.Barrier}
	}
	return h(ctx, s)
}

// serves reports whether this node serves b: whether a group of b's tenant --
// its home group, or one of its dedicated databases -- has a replica placed
// here. Only tenant barriers are served from a statement today.
func (w *barrierInitWatch) serves(ctx context.Context, b clusterseal.Barrier) (bool, error) {
	if b.Kind() != clusterseal.KindTenant {
		return false, nil
	}
	ps, err := w.placements.ListForTenant(ctx, b.Tenant())
	if err != nil {
		return false, err
	}
	for _, p := range ps {
		if _, ok := p.ReplicaForNode(w.self); ok {
			return true, nil
		}
	}
	return false, nil
}

// startBarrierInitWatcher runs a barrierinit.Watcher on this node until it
// stops: each tenant barrier one of whose groups is placed here is
// initialized with this node's own key once its owner's statement is claimed
// and verifies. It is a no-op on a node with no barrier init records (no
// tenant service) or no placement table.
func startBarrierInitWatcher(n *Node, self string, logger *slog.Logger) error {
	if n.BarrierInit == nil || n.PlacementStore == nil {
		return nil
	}
	watch := &barrierInitWatch{init: n.BarrierInit, placements: n.PlacementStore, self: self}
	return runBarrierInitWatcher(n, watch.serves, watch.handle, logger)
}

// startLocalBarrierInitWatcher runs a barrierinit.Watcher on a standalone
// node until it stops. A standalone node is the only node, so it serves every
// tenant barrier: each one is initialized with this node's own key once its
// owner's statement is claimed and verifies, which on this node is the init
// that claimed it, and so already done. It is a no-op on a node with no
// barrier init records (no tenant service).
func startLocalBarrierInitWatcher(n *Node, logger *slog.Logger) error {
	if n.BarrierInit == nil {
		return nil
	}
	watch := &barrierInitWatch{init: n.BarrierInit}
	return runBarrierInitWatcher(n, servesEveryTenant, watch.handle, logger)
}

// servesEveryTenant is a standalone node's barrierinit.WatcherConfig.Serves:
// every tenant barrier, and no other level yet.
func servesEveryTenant(_ context.Context, b clusterseal.Barrier) (bool, error) {
	return b.Kind() == clusterseal.KindTenant, nil
}

// awaitsUnseal reports whether this node holds b's key and the barrier is
// sealed while the node barrier, which its records lie under, is open. It
// reads memory alone for an open barrier.
func (b *BarrierInit) awaitsUnseal(barrier clusterseal.Barrier) bool {
	if b.barriers == nil {
		return false
	}
	if system := b.barriers.SystemBarrier(); system == nil || system.IsSealed() {
		return false
	}
	st, err := b.barriers.TenantStatus(barrier.Tenant())
	return err == nil && st.Sealed && !st.InitializedAt.IsZero()
}

// keyedInitWait bounds how long the watcher waits for one barrier's key
// provider before it goes on to the next barrier.
const keyedInitWait = 2 * time.Second

// keyedInits handles the statements that name a key reference. The watcher
// hands each epoch over once, but the barrier it keys is sealed again by every
// restart and by the node's seal, so the statement is kept and handled again
// on each poll while the barrier waits to be unsealed. Each barrier is handled
// on its own goroutine: a provider that refuses one, or does not answer, holds
// up no other.
type keyedInits struct {
	ctx    context.Context
	awaits func(clusterseal.Barrier) bool
	serves func(context.Context, clusterseal.Barrier) (bool, error)
	inner  func(context.Context, barrierinit.InitStatement) error
	logger *slog.Logger
	// patience is keyedInitWait, and interval the time between two polls.
	patience, interval time.Duration

	running sync.WaitGroup
	mu      sync.Mutex
	kept    map[clusterseal.Barrier]*keyedInit
	// closed says wait was called: no further call starts.
	closed bool
}

// keyedInit is one barrier's latest statement. The fields after it are guarded
// by keyedInits.mu.
type keyedInit struct {
	statement barrierinit.InitStatement
	// busy says a call for the statement has not returned.
	busy bool
	// handled says one returned nil: only a barrier waiting to be unsealed is
	// handled again.
	handled bool
}

func newKeyedInits(ctx context.Context, awaits func(clusterseal.Barrier) bool, serves func(context.Context, clusterseal.Barrier) (bool, error), inner func(context.Context, barrierinit.InitStatement) error, logger *slog.Logger) *keyedInits {
	return &keyedInits{ctx: ctx, awaits: awaits, serves: serves, inner: inner, logger: logger,
		patience: keyedInitWait, interval: barrierinit.DefaultPollInterval,
		kept: make(map[clusterseal.Barrier]*keyedInit)}
}

// handle is the watcher's Handle. A statement whose call fails is the
// watcher's to deliver again; one whose call has not returned in time is kept
// here, and the watcher goes on.
func (k *keyedInits) handle(ctx context.Context, s barrierinit.InitStatement) error {
	if s.Barrier.Kind() != clusterseal.KindTenant || s.KeyRef == "" {
		k.forget(s.Barrier)
		return k.inner(ctx, s)
	}
	e := &keyedInit{statement: s, busy: true}
	answer := make(chan error, 1)
	k.mu.Lock()
	if k.closed {
		k.mu.Unlock()
		return context.Canceled
	}
	k.kept[s.Barrier] = e
	k.running.Go(func() { answer <- k.call(e) })
	k.mu.Unlock()

	wait := time.NewTimer(k.patience)
	defer wait.Stop()
	select {
	case err := <-answer:
		if err != nil {
			k.forget(s.Barrier)
		}
		return err
	case <-wait.C:
		k.logger.Warn("barrier init: key provider has not answered; going on with other barriers",
			slog.String("barrier", string(s.Barrier)))
		return nil
	case <-ctx.Done():
		// The caller left: the statement is delivered again.
		k.forget(s.Barrier)
		return ctx.Err()
	}
}

// forget drops b's kept statement.
func (k *keyedInits) forget(b clusterseal.Barrier) {
	k.mu.Lock()
	defer k.mu.Unlock()
	delete(k.kept, b)
}

// call handles e's statement and records how it went.
func (k *keyedInits) call(e *keyedInit) error {
	err := k.inner(k.ctx, e.statement)
	k.mu.Lock()
	defer k.mu.Unlock()
	e.busy = false
	e.handled = e.handled || err == nil
	return err
}

// start polls the kept statements until the context ends.
func (k *keyedInits) start() {
	k.running.Go(func() {
		ticker := time.NewTicker(k.interval)
		defer ticker.Stop()
		for {
			select {
			case <-k.ctx.Done():
				return
			case <-ticker.C:
				k.poll()
			}
		}
	})
}

// poll starts a call for every kept statement that needs one and has none.
func (k *keyedInits) poll() {
	k.mu.Lock()
	defer k.mu.Unlock()
	for b, e := range k.kept {
		if e.busy || (e.handled && !k.awaits(b)) {
			continue
		}
		e.busy = true
		k.running.Go(func() { k.again(e) })
	}
}

// again handles e's statement once more, if this node still serves its
// barrier. A failure is logged, and the next poll tries again.
func (k *keyedInits) again(e *keyedInit) {
	serves, err := k.serves(k.ctx, e.statement.Barrier)
	if err == nil && serves {
		err = k.call(e)
	} else {
		k.mu.Lock()
		e.busy = false
		k.mu.Unlock()
	}
	if err != nil && k.ctx.Err() == nil && !raftHostClosed(err) {
		k.logger.Warn("barrier init: tenant barrier stays sealed; retrying",
			slog.String("barrier", string(e.statement.Barrier)), slog.Any("error", err))
	}
}

// wait returns once every call has: the context has ended by then.
func (k *keyedInits) wait() {
	k.mu.Lock()
	k.closed = true
	k.mu.Unlock()
	k.running.Wait()
}

// runBarrierInitWatcher runs a barrierinit.Watcher over n's init records,
// serving the barriers serves reports, until n is closed. A tenant barrier
// whose statement names a key reference is handled again on every later poll
// (keyedInits), which is what unseals it once the node restarted, the node
// barrier was unsealed or its key provider answers again.
func runBarrierInitWatcher(n *Node, serves func(context.Context, clusterseal.Barrier) (bool, error), handle func(context.Context, barrierinit.InitStatement) error, logger *slog.Logger) error {
	// The watcher stops with the node's work (StopWork), which shutdown
	// ends before it closes the hosts the watcher reads through.
	ctx, cancel := context.WithCancel(n.work.context())
	keyed := newKeyedInits(ctx, n.BarrierInit.awaitsUnseal, serves, handle, logger)
	w, err := barrierinit.NewWatcher(barrierinit.WatcherConfig{
		KV:         n.BarrierInit.KV,
		Anchors:    n.BarrierInit.anchors,
		Serves:     serves,
		Handle:     keyed.handle,
		HostClosed: raftHostClosed,
		Logger:     logger,
	})
	if err != nil {
		cancel()
		return err
	}
	if wiring, ok := n.Tenant.(tenant.BarrierInitDeliveryWiring); ok {
		wiring.SetBarrierInitDelivery(watcherDelivery{watcher: w})
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = w.Run(ctx) //nolint:errcheck // Run returns nil; it logs each incomplete poll itself
	}()
	keyed.start()
	n.addCloser(func() error {
		cancel()
		<-done
		keyed.wait()
		return nil
	})
	return nil
}

// startDatabaseUnsealer opens n's sealed databases whose barrier names a key
// reference, now and on every poll until n's work stops: a restart, the node
// barrier's unseal or a key provider that answers again needs no caller. A
// standalone node starts it with its services. A clustered node starts it in
// ComposeRaftTenantCluster, once its cluster sealer reads the seal records:
// before that the sealer refuses nothing, and a database its owner sealed
// cluster-wide would open. A second call does nothing.
func startDatabaseUnsealer(n *Node) {
	if n.dbManager == nil || !n.unsealsDatabases.CompareAndSwap(false, true) {
		return
	}
	dbManager := n.dbManager
	ctx, cancel := context.WithCancel(n.work.context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(barrierinit.DefaultPollInterval)
		defer ticker.Stop()
		for {
			dbManager.UnsealUnattended(ctx)
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	n.addCloser(func() error {
		cancel()
		<-done
		return nil
	})
}

// watcherDelivery is the tenant service's on-demand delivery through this
// node's init watcher: a holder quorum request reaching a node whose watcher
// has not yet polled the tenant's statement delivers it first.
type watcherDelivery struct{ watcher *barrierinit.Watcher }

// Compile-time check.
var _ tenant.BarrierInitDelivery = watcherDelivery{}

// DeliverTenantInit delivers tenantID's barrier's latest statement now.
func (d watcherDelivery) DeliverTenantInit(ctx context.Context, tenantID string) error {
	return d.watcher.Deliver(ctx, clusterseal.TenantBarrier(tenantID))
}
