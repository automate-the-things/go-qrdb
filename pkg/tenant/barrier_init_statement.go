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
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// BarrierInitBook claims and reads a tenant barrier's signed init statement
// (barrierinit.Claimer).
//
// ClaimTenantInit parses statement, refuses one naming any other barrier,
// strategy or key, verifies it against the barrier's anchors and records it
// with a guarded create-if-absent, so a concurrent init with other parameters
// loses before any key exists.
//
// TenantInit returns what the barrier's current recorded statement says it
// unseals with, once that statement verifies against the barrier's anchors;
// found is false when the barrier has no recorded statement. A statement that
// no longer verifies, or a record that cannot be read, is an error.
type BarrierInitBook interface {
	ClaimTenantInit(ctx context.Context, tenantID string, strategyID seal.StrategyID, keyRef string, statement []byte) error
	// ClaimTenantShamirInit claims a Shamir statement, which must sign
	// exactly the split this node prepared.
	ClaimTenantShamirInit(ctx context.Context, tenantID string, prepared *seal.ShamirInitParams, statement []byte) error
	TenantInit(ctx context.Context, tenantID string) (terms BarrierInitTerms, found bool, err error)
	// PrepareTenantInit returns tenantID's unsigned epoch-1 statement naming
	// signerSPKI as its signing key, encoded, and the message that key signs:
	// the first half of TenantBarrierInitBegin. prepared is a Shamir init's
	// split, nil for every other strategy.
	PrepareTenantInit(tenantID string, strategyID seal.StrategyID, keyRef string, prepared *seal.ShamirInitParams, signerSPKI []byte, issuedAt time.Time) (statement, message []byte, err error)
	// AttachTenantInit returns the encoded statement PrepareTenantInit
	// returned, carrying signature, once it verifies under the key the
	// statement names.
	AttachTenantInit(statement, signature []byte) ([]byte, error)
}

// BarrierInitTerms is what a tenant barrier's verified init statement says
// the barrier is sealed with: the strategy, the key reference the node's
// BarrierKeyProvider resolves it from, and the statement's epoch.
type BarrierInitTerms struct {
	StrategyID seal.StrategyID
	KeyRef     string
	Epoch      uint64
}

// InitStatementMissingError refuses to unseal a raft-isolated tenant's
// barrier that has no recorded init statement. Such a barrier cannot have
// been initialized through this service, which claims the statement before
// any key exists, so nothing signed says which strategy and key it unseals
// with, and the node's default strategies are never guessed at instead.
type InitStatementMissingError struct {
	TenantID string
}

// Error returns a human-readable description.
func (e *InitStatementMissingError) Error() string {
	return "tenant: barrier of " + strconv.Quote(e.TenantID) +
		" has no recorded init statement to unseal from"
}

// barrierInitClaims is the book a tenant barrier's init statement is claimed
// through; see WithBarrierInitBook.
type barrierInitClaims struct {
	initBook BarrierInitBook
	// platformSigner signs the platform's init statement for a tenant that
	// chose platform custody; see SetPlatformInitSigner.
	platformSigner atomic.Pointer[platformSignerBox]
	// initDelivery brings this node's barrier up to its latest claimed
	// statement on demand; see SetBarrierInitDelivery.
	initDelivery atomic.Pointer[initDeliveryBox]
	// initLocks serializes this node's inits of a tenant's barrier: the
	// owner's call and the watcher's.
	initLocks keyedLock
	// signedInits holds the statements TenantBarrierInitBegin issued and
	// TenantBarrierInitComplete has not yet redeemed.
	signedInits signedInitBook
}

// lockInit takes tenantID's init lock and returns its release.
func (c *barrierInitClaims) lockInit(tenantID string) func() {
	return c.initLocks.lock(tenantID)
}

// keyedLock is one mutex per key, held in its map only while a holder or a
// waiter needs it, so the keys it has seen (every retired tenant a
// reconciliation inspects, say) cost nothing once released. The zero value
// is ready to use.
type keyedLock struct {
	mu      sync.Mutex
	entries map[string]*keyedLockEntry
}

type keyedLockEntry struct {
	mu   sync.Mutex
	refs int
}

// lock takes key's mutex and returns its release, which must be called once.
func (k *keyedLock) lock(key string) func() {
	k.mu.Lock()
	if k.entries == nil {
		k.entries = make(map[string]*keyedLockEntry)
	}
	e, ok := k.entries[key]
	if !ok {
		e = &keyedLockEntry{}
		k.entries[key] = e
	}
	e.refs++
	k.mu.Unlock()

	e.mu.Lock()
	return func() {
		e.mu.Unlock()
		k.mu.Lock()
		if e.refs--; e.refs == 0 {
			delete(k.entries, key)
		}
		k.mu.Unlock()
	}
}

// WithBarrierInitBook makes tenant barrier initialization claim the owner's
// signed init statement in book before this node generates its key: every
// other node serving the barrier initializes its own key from that record
// (pkg/barrierinit.Watcher, TenantBarrierSelfInit). A raft-isolated tenant,
// whose barrier every node of its groups serves, is refused without a
// statement (*InitStatementRequiredError). Without the option no statement is
// claimed, which is right only for a composition that serves each barrier on
// one node.
func WithBarrierInitBook(book BarrierInitBook) TenantServiceOption {
	return func(s *TenantService) { s.initBook = book }
}

// WithSignedInitTTL sets how long a TenantBarrierInitBegin reference stays
// redeemable (tenant.signed_init_ttl). A value outside (0, SignedInitTTL]
// leaves the default SignedInitTTL.
func WithSignedInitTTL(ttl time.Duration) TenantServiceOption {
	return func(s *TenantService) {
		if ttl > 0 && ttl <= SignedInitTTL {
			s.signedInits.ttl = ttl
		}
	}
}

// WithInitStatement carries the barrier owner's signed init statement, as
// barrierinit.InitStatement.Marshal encodes it, into one init. Empty is no
// statement.
func WithInitStatement(raw []byte) TenantBarrierInitOption {
	return func(o *tenantBarrierInitOptions) { o.statement = raw }
}

// InitStatementRequiredError reports a tenant barrier init made without the
// owner's signed init statement on a tenant whose barrier more than one node
// serves: the other nodes could never initialize their own keys. It also
// reports an init naming a key reference without one, or on a composition
// with no init book: only a claimed, verified statement keeps the reference
// for the unseals that must ask the provider for it again.
type InitStatementRequiredError struct {
	TenantID string
}

// Error returns a human-readable description.
func (e *InitStatementRequiredError) Error() string {
	return "tenant: barrier init for " + strconv.Quote(e.TenantID) +
		" needs the barrier owner's signed init statement"
}

// claimInit claims statement as info's epoch-1 init statement for exactly the
// strategy and key this init resolved. A composition without a book claims
// nothing; with one, a raft-isolated tenant gets no further than here without
// a statement.
func (s *TenantService) claimInit(ctx context.Context, info *TenantInfo, statement []byte, strategyID seal.StrategyID, keyRef string) error {
	if err := s.requireDurableKeyRef(info.ID, statement, keyRef); err != nil {
		return err
	}
	if s.initBook == nil {
		return nil
	}
	if err := seal.CheckKeyRef(string(clusterseal.TenantBarrier(info.ID)), strategyID, keyRef); err != nil {
		return &BarrierError{TenantID: info.ID, Op: "init statement", Err: err}
	}
	// The key-reference marker is written before the statement is claimed,
	// and one an unclaimed init left binds this init to its terms. A
	// statement the book already holds for other terms refuses the init
	// before the marker is written, and a marker this init wrote is removed
	// again only once the book shows the claim rejected (see claimRejected):
	// a rejected init binds the tenant to nothing, while a claim that may
	// have committed, or a crash between the write and the claim, still
	// leaves its terms bound.
	if keyRef != "" {
		if err := s.requireNoOtherTerms(ctx, info.ID, strategyID, keyRef); err != nil {
			return err
		}
	}
	wrote, err := s.markKeyRef(ctx, info.ID, strategyID, keyRef)
	if err != nil {
		return err
	}
	claimed, err := s.claimStatement(ctx, info, statement, strategyID, keyRef)
	if err != nil {
		if wrote && !claimed && s.claimRejected(ctx, info.ID, strategyID, keyRef, err) {
			return s.unmarkRejected(ctx, info.ID, err)
		}
		return err
	}
	return nil
}

// ClaimRefusal is implemented by a BarrierInitBook claim error that is a
// definitive refusal: the book decided it without proposing the claim, or
// found the barrier already claimed by another statement, so the claim can
// never commit afterward. ClaimRefused reports true for such an error. Any
// other claim error -- a store or Raft write whose outcome is unknown, a
// timeout -- leaves the claim possibly pending.
type ClaimRefusal interface {
	ClaimRefused() bool
}

// claimRefused reports whether err, a failed claim, is a definitive refusal
// (see ClaimRefusal). A book refused for a feature the cluster has not
// activated (feature.NotActiveError) is one as well: the gate refuses the
// claim before anything is proposed.
func claimRefused(err error) bool {
	var refusal ClaimRefusal
	if errors.As(err, &refusal) && refusal.ClaimRefused() {
		return true
	}
	var inactive *feature.NotActiveError
	return errors.As(err, &inactive)
}

// claimRejected reports whether a claim that failed with claimErr is
// established as rejected. A book that, read again, holds a statement naming
// another strategy or key reference rejected it: that statement holds the
// barrier's first epoch, and a pending claim for these terms can no longer
// commit. A book that holds no statement establishes absence only at the
// time of the read: a claim handed to Raft may still commit after it, so
// absence rejects the claim only when claimErr is a definitive refusal, and
// so does a read that fails. A statement naming this init's terms, or one at
// a later epoch -- the book reads only the latest, so the first epoch this
// claim may hold is not in view -- leaves the claim committed or unknown,
// and its marker then stays.
func (s *TenantService) claimRejected(ctx context.Context, tenantID string, strategyID seal.StrategyID, keyRef string, claimErr error) bool {
	terms, found, err := s.initBook.TenantInit(ctx, tenantID)
	switch {
	case err == nil && found && terms.Epoch == 1:
		return terms.StrategyID != strategyID || terms.KeyRef != keyRef
	case err == nil && found:
		// The book reads only the latest epoch: the first one, which this
		// claim may hold, is not in view, and the claim's outcome stays
		// unknown.
		return false
	default:
		return claimRefused(claimErr)
	}
}

// requireNoOtherTerms refuses an init of tenantID when the book already holds
// a statement naming other terms than an epoch-1 strategyID and keyRef, or
// cannot be read; no statement passes.
func (s *TenantService) requireNoOtherTerms(ctx context.Context, tenantID string, strategyID seal.StrategyID, keyRef string) error {
	if err := s.requireFirstInitTerms(ctx, tenantID, strategyID, keyRef); err != nil {
		var missing *InitStatementMissingError
		if errors.As(err, &missing) {
			return nil
		}
		return err
	}
	return nil
}

// claimStatement is claimInit's claim, once the marker is settled: statement
// is claimed as info's epoch-1 statement for strategyID and keyRef; with no
// statement, a non-Raft tenant whose book holds none needs none. claimed
// reports that the book accepted the claim, even when the readback of its
// terms then fails.
func (s *TenantService) claimStatement(ctx context.Context, info *TenantInfo, statement []byte, strategyID seal.StrategyID, keyRef string) (claimed bool, err error) {
	if len(statement) == 0 {
		if info.IsolationType == IsolationRaft {
			return false, &InitStatementRequiredError{TenantID: info.ID}
		}
		return false, s.requireNoInitStatement(ctx, info.ID)
	}
	if err := s.initBook.ClaimTenantInit(ctx, info.ID, strategyID, keyRef, statement); err != nil {
		return false, err
	}
	if err := s.requireFirstInitTerms(ctx, info.ID, strategyID, keyRef); err != nil {
		return true, err
	}
	s.logger.Info("tenant barrier init statement claimed",
		slog.String("tenant_id", info.ID),
		slog.String("strategy", string(strategyID)))
	return true, nil
}

// requireNoInitStatement allows a legacy statementless init only while the
// book confirms the barrier has no statement: one a statement governs is
// initialized by that statement's terms alone (docs/SPEC.md,
// barrier-key-provider).
func (s *TenantService) requireNoInitStatement(ctx context.Context, tenantID string) error {
	_, found, err := s.initBook.TenantInit(ctx, tenantID)
	if err != nil {
		return &BarrierError{TenantID: tenantID, Op: "init statement", Err: err}
	}
	if found {
		return &InitStatementRequiredError{TenantID: tenantID}
	}
	return nil
}

// requireFirstInitTerms reads the current terms again after a claim. The book
// accepts a replay of the barrier's first statement even once a later epoch
// is signed, and an init whose terms they no longer are initializes nothing.
func (s *TenantService) requireFirstInitTerms(ctx context.Context, tenantID string, strategyID seal.StrategyID, keyRef string) error {
	terms, found, err := s.initBook.TenantInit(ctx, tenantID)
	switch {
	case err != nil:
		return &BarrierError{TenantID: tenantID, Op: "init statement", Err: err}
	case !found:
		return &InitStatementMissingError{TenantID: tenantID}
	case terms.Epoch != 1 || terms.StrategyID != strategyID || terms.KeyRef != keyRef:
		return &BarrierError{TenantID: tenantID, Op: "init statement", Err: seal.ErrAlreadyInitialized}
	}
	return nil
}

// requireDurableKeyRef refuses an init naming a key reference unless it
// carries a statement this node's init book will claim: an unseal finds the
// reference only in the verified record, so one never recorded would leave
// later unseals to a cached or absent strategy that no provider is asked
// for. An init without a reference needs nothing here.
func (s *TenantService) requireDurableKeyRef(tenantID string, statement []byte, keyRef string) error {
	if keyRef == "" || (s.initBook != nil && len(statement) > 0) {
		return nil
	}
	return &InitStatementRequiredError{TenantID: tenantID}
}

// requireStatedKeyRef refuses a referenced self-init of tenantID unless the
// book holds a verified statement this node can read: no book is
// *InitStatementRequiredError, no statement *InitStatementMissingError, and a
// book that cannot be read refuses it as well.
func (s *TenantService) requireStatedKeyRef(ctx context.Context, tenantID string) error {
	if s.initBook == nil {
		return &InitStatementRequiredError{TenantID: tenantID}
	}
	_, found, err := s.initBook.TenantInit(ctx, tenantID)
	switch {
	case err != nil:
		return &BarrierError{TenantID: tenantID, Op: "init statement", Err: err}
	case !found:
		return &InitStatementMissingError{TenantID: tenantID}
	}
	return nil
}

// PlatformInitSigner signs, with this node's own key and certificate, the
// platform's epoch-1 init statement for a tenant that chose platform custody
// (barrierinit.SignPlatformInit). No owner signs for a barrier the platform
// keeps; every node serving it verifies the statement against the cluster CA
// and initializes its own key from it.
type PlatformInitSigner interface {
	SignPlatformInit(tenantID string) ([]byte, error)
}

// PlatformInitWiring is how a composition wires the platform signer, which
// holds this node's certificate and so exists only after the tenant service is
// built.
type PlatformInitWiring interface {
	SetPlatformInitSigner(PlatformInitSigner)
}

// Compile-time check.
var _ PlatformInitWiring = (*TenantService)(nil)

// SetPlatformInitSigner makes the create of an isolated tenant that chose
// platform custody claim the platform's statement signed by signer, so every
// node of its groups initializes its own key for the barrier. A node composed
// without one has no cluster identity to sign with and no peer that could
// verify it: a raft tenant's create is refused (InitStatementRequiredError),
// and a barrier or volume tenant's claims nothing (claimPlatformInit).
func (s *TenantService) SetPlatformInitSigner(signer PlatformInitSigner) {
	s.platformSigner.Store(&platformSignerBox{signer: signer})
}

// platformSignerBox lets the signer be swapped atomically: it is wired after
// the service is built, while creates may be reading it.
type platformSignerBox struct{ signer PlatformInitSigner }

// platformInitSigner returns the wired platform signer, or nil.
func (c *barrierInitClaims) platformInitSigner() PlatformInitSigner {
	if box := c.platformSigner.Load(); box != nil {
		return box.signer
	}
	return nil
}

// BarrierInitDelivery delivers a tenant barrier's latest claimed init
// statement to this node now, as the node's init watcher would on its next
// poll (barrierinit.Watcher.Deliver). A tenant with no statement, or one this
// node does not serve, delivers nothing.
type BarrierInitDelivery interface {
	DeliverTenantInit(ctx context.Context, tenantID string) error
}

// BarrierInitDeliveryWiring is how a composition wires the delivery, which
// is the init watcher and so exists only after the tenant service is built.
type BarrierInitDeliveryWiring interface {
	SetBarrierInitDelivery(BarrierInitDelivery)
}

// Compile-time check.
var _ BarrierInitDeliveryWiring = (*TenantService)(nil)

// SetBarrierInitDelivery makes a holder quorum request bring this node's
// barrier up to its latest claimed statement before answering it, so every
// node serving the tenant gives the answer its creator gives rather than the
// one its last watcher poll left. A node composed without one answers from
// its registry as it stands.
func (s *TenantService) SetBarrierInitDelivery(d BarrierInitDelivery) {
	s.initDelivery.Store(&initDeliveryBox{delivery: d})
}

// initDeliveryBox lets the delivery be swapped atomically: it is wired after
// the service is built, while requests may be reading it.
type initDeliveryBox struct{ delivery BarrierInitDelivery }

// deliverInit brings tenantID's barrier on this node up to its latest claimed
// statement; it is a no-op on a node with no delivery wired. The caller must
// not hold tenantID's init lock: the delivery arms the barrier under it.
func (c *barrierInitClaims) deliverInit(ctx context.Context, tenantID string) error {
	box := c.initDelivery.Load()
	if box == nil || box.delivery == nil {
		return nil
	}
	if err := box.delivery.DeliverTenantInit(ctx, tenantID); err != nil {
		return &BarrierError{TenantID: tenantID, Op: "init delivery", Err: err}
	}
	return nil
}

// homeAcrossNodes reports whether info's tenant has a home group, which
// placement spreads across every node of the cluster
// (defaultStoreResolver.EnsureHome): each isolated type does, and each node
// of that group needs its own key for the tenant's barrier.
func homeAcrossNodes(info *TenantInfo) bool {
	_, routed := barrierRoutedIsolation[info.EffectiveIsolationType()]
	return routed
}

// claimPlatformInit claims the platform's init statement for info, an
// isolated tenant created with platform custody whose record has just
// committed: that record is where every node, this one included, reads the
// custody choice its anchors trust the platform's signature by. Any other
// tenant, and a composition without a book, claim nothing. A node without a
// platform signer (SetPlatformInitSigner) claims an empty statement, which
// claimInit refuses for a raft tenant, whose groups exist only across a
// cluster's nodes; a standalone node composes no signer and serves a barrier
// or volume tenant's barrier on itself alone.
func (s *TenantService) claimPlatformInit(ctx context.Context, info *TenantInfo) error {
	if s.initBook == nil || !homeAcrossNodes(info) || !info.BarrierAutoUnseal {
		return nil
	}
	var statement []byte
	if signer := s.platformInitSigner(); signer != nil {
		var err error
		if statement, err = signer.SignPlatformInit(info.ID); err != nil {
			return &BarrierError{TenantID: info.ID, Op: "init statement", Err: err}
		}
	}
	return s.claimInit(ctx, info, statement, seal.StrategySystemBarrier, "")
}

// platformSelfInit initializes this node's own key for the barrier of info, a
// tenant that chose platform custody, exactly as the node that created it did:
// registered on the tenant's volume layout with its posture recorded, so a
// restart unseals it unattended (seal.BarrierRegistry.RestoreVolumeTenants),
// and sealed under this node's own system barrier. A tenant whose owner keeps
// custody is refused (ErrNotPlatformCustody) whatever statement names it.
// config is the delivered statement's strategy, key reference and epoch.
func (s *TenantService) platformSelfInit(ctx context.Context, info *TenantInfo, config barrierKeyConfig) error {
	if !info.BarrierAutoUnseal {
		return &BarrierError{TenantID: info.ID, Op: "initialize", Err: ErrNotPlatformCustody}
	}
	defer s.lockInit(info.ID)()
	// The delivered statement is checked again under the lock an owner init
	// claims under: a marker that no longer matches the stored statement
	// keeps the barrier as it is, and a delivery the stored statement no
	// longer names -- one the book advanced past to a referenced
	// configuration, say -- registers and initializes nothing, so the system
	// barrier never keys a barrier its current provider was not asked about.
	if err := s.requireMarkedStatement(ctx, info.ID); err != nil {
		return err
	}
	stated, names, err := s.statementNames(ctx, info.ID, config, nil)
	if err != nil {
		return err
	}
	if !names {
		s.logger.Info("tenant barrier platform init statement superseded; nothing initialized",
			slog.String("tenant_id", info.ID),
			slog.Bool("statement_stored", stated != nil))
		return nil
	}
	if _, err := s.registry.GetTenant(info.ID); err != nil {
		if _, _, regErr := s.registry.RegisterVolumeTenant(ctx, info.ID, true); regErr != nil {
			return &BarrierError{TenantID: info.ID, Op: "register", Err: regErr}
		}
	}
	err = s.registry.InitializeTenant(ctx, info.ID, seal.Credentials{})
	switch {
	case errors.Is(err, seal.ErrAlreadyInitialized):
		return nil
	case err != nil:
		return &BarrierError{TenantID: info.ID, Op: "initialize", Err: err}
	}
	s.logger.Info("tenant barrier initialized from the platform's init statement",
		slog.String("tenant_id", info.ID))
	return nil
}

// TenantBarrierSelfInit initializes this node's own key for tenantID's
// barrier, through this node's BarrierKeyProvider, from the strategy, key
// reference and epoch of the owner's init statement -- the provider is asked
// for that epoch's key: one the watcher has already
// verified against the barrier's anchors, and which carries no key. Only a
// strategy whose key needs no caller credential is initialized here: a key
// the provider resolves, or -- for a tenant that chose platform custody, whose
// statement the platform signed -- this node's system barrier
// (platformSelfInit). A passphrase key needs the owner's passphrase on every node, which the owner's
// client supplies to each one, and a Shamir barrier is initialized by its
// holders' ceremony; both are left alone and reported done. A barrier this
// node has already initialized is done too, so a redelivered or later-epoch
// statement changes nothing -- except that a sealed one whose owner names a
// key reference is unsealed through the provider, with no call from anyone,
// unless its owner sealed it (unsealUnattended).
//
// The barrier-ready hook is not run: the owner's init already ran it, as the
// owner, on the node that took the init, and what it completes is replicated.
// This node has no caller to run it as; a status read or unseal here runs it
// as that caller should it still have work to do.
func (s *TenantService) TenantBarrierSelfInit(ctx context.Context, tenantID string, strategyID seal.StrategyID, keyRef string, epoch uint64) error {
	// A barrier keyed under a reference whose stored statement is lost or
	// differs initializes nothing (see requireMarkedStatement).
	if err := s.requireMarkedStatement(ctx, tenantID); err != nil {
		return err
	}
	// No built-in strategy honors a key reference: a statement naming one
	// with a reference initializes nothing, Shamir and platform included.
	if err := seal.CheckKeyRef(string(clusterseal.TenantBarrier(tenantID)), strategyID, keyRef); err != nil {
		return &BarrierError{TenantID: tenantID, Op: "init statement", Err: err}
	}
	if strategyID == seal.StrategyShamir {
		return nil
	}
	// A key reference is keyed only from a statement this node can read
	// again: without one the next unseal could never resolve the barrier,
	// so the provider is not asked (as claimInit refuses an owner init).
	if keyRef != "" {
		if err := s.requireStatedKeyRef(ctx, tenantID); err != nil {
			return err
		}
	}
	info, err := s.GetTenant(ctx, tenantID)
	if err != nil {
		return err
	}
	if strategyID == seal.StrategySystemBarrier {
		return s.platformSelfInit(ctx, info, barrierKeyConfig{strategy: strategyID, keyRef: keyRef, epoch: epoch})
	}
	// A barrier this node keyed before is not initialized again: with a key
	// reference, its provider is asked to open it, should it be sealed.
	if keyRef != "" {
		switch keyed, err := s.holdsRootKey(ctx, tenantID); {
		case err != nil:
			return err
		case keyed:
			return s.unsealUnattended(ctx, tenantID, epoch)
		}
	}
	resolved, attempt, err := s.resolveStrategy(ctx, tenantID, strategyID, keyRef, epoch)

	// As on unseal (unsealBarrier), the answer is committed under the
	// barrier's init lock, and one a newer attempt has superseded initializes
	// nothing.
	defer s.lockInit(tenantID)()
	// Retirement clears the provider record under this lock: a tenant
	// retired while its provider was asked is answered as retired, before
	// any superseded answer, and registered nothing.
	if liveErr := s.liveTenant(ctx, tenantID); liveErr != nil {
		s.keyAttempts.abandon(attempt)
		return liveErr
	}
	config := barrierKeyConfig{strategy: strategyID, keyRef: keyRef, epoch: epoch}
	stated, names, readErr := s.statementNames(ctx, tenantID, config, attempt)
	switch {
	case readErr != nil:
		return readErr
	case !names && err != nil:
		// A superseded failure answers its own outcome and records nothing.
		return err
	case !names:
		return s.supersededAnswer(tenantID, attempt, stated, nil)
	}
	current := s.keyAttempts.commit(attempt)
	if err != nil {
		return err
	}
	if !current {
		// A newer release for this same configuration initialized the
		// barrier, or will: a repeated self-init answers nil.
		return s.supersededAnswer(tenantID, attempt, stated, nil)
	}
	if resolved.Credential != seal.CredentialNone {
		return nil
	}
	// This node applies the claimed statement: its key-reference marker is
	// written before the key is made, under the lock retirement removes it
	// under, and a failed write keys nothing.
	if _, err := s.markKeyRef(ctx, tenantID, strategyID, keyRef); err != nil {
		return err
	}

	if _, err := s.registry.GetTenant(tenantID); err != nil {
		if _, regErr := s.registry.RegisterTenantPooledWithStrategy(ctx, tenantID, resolved.Strategy); regErr != nil {
			return &BarrierError{TenantID: tenantID, Op: "register", Err: regErr}
		}
	}
	err = s.registry.InitializeTenantWithStrategy(ctx, tenantID, resolved.Strategy, seal.Credentials{})
	_, isOutcome := seal.BarrierKeyOutcomeOf(err)
	switch {
	case err != nil && isOutcome:
		// A typed outcome the released strategy answers is read before any
		// sentinel it wraps: an outage wrapping ErrAlreadyInitialized is an
		// outage, recorded as one and retried, never an initialized barrier.
		return s.keyUseFailure(tenantID, "initialize", attempt, err)
	case errors.Is(err, seal.ErrAlreadyInitialized):
		return nil
	case err != nil:
		return s.keyUseFailure(tenantID, "initialize", attempt, err)
	}
	s.logger.Info("tenant barrier initialized from its init statement",
		slog.String("tenant_id", tenantID),
		slog.String("strategy", string(strategyID)))
	return nil
}

// TenantBarrierArmShamir arms this node's barrier for a Shamir tenant from the
// owner's init statement (pkg/barrierinit.Watcher): roster is the share
// holders' roster the first node split the unseal key to, and check that
// key's seal.UnsealKeyCheck. The node holds no key until its holders' first
// unseal quorum reaches it; that quorum's key must match check, and the node
// then generates and seals its own root key (seal.StorageBarrier.ArmShamir).
// The unseal key is never relayed between nodes.
//
// A statement that carries neither a roster nor a check value arms nothing.
// Arming a node that already holds its key is a no-op.
func (s *TenantService) TenantBarrierArmShamir(ctx context.Context, tenantID string, roster, check []byte) error {
	if len(roster) == 0 && len(check) == 0 {
		return nil
	}
	if _, err := s.GetTenant(ctx, tenantID); err != nil {
		return err
	}
	defer s.lockInit(tenantID)()
	// A barrier marked for a key reference is never armed for holder
	// shares, and a marker that cannot be read arms nothing.
	if err := s.matchKeyRefMarker(ctx, tenantID, seal.StrategyShamir, ""); err != nil {
		return err
	}
	if err := s.registry.ArmTenantShamir(ctx, tenantID, roster, check); err != nil {
		return &BarrierError{TenantID: tenantID, Op: "arm", Err: err}
	}
	return nil
}

// RegisterTenantShell registers tenantID's barrier on this node as an
// uninitialized, sealed shell, once placement assigns the node to one of the
// tenant's groups and the node has no barrier for it yet. No key exists: the
// shell is what lets status, init and unseal reach the node, and this node's
// own init -- self-init from the tenant's init statement, the owner's init, or
// a key import -- then initializes it. Only an isolated tenant has a home group
// placed across nodes (homeAcrossNodes), so any other tenant is left alone, as
// is one this node has no record of or already holds a barrier for.
func (s *TenantService) RegisterTenantShell(ctx context.Context, tenantID string) error {
	info, err := s.GetTenant(ctx, tenantID)
	switch {
	case errors.Is(err, ErrTenantNotFound):
		return nil
	case err != nil:
		return err
	}
	if !homeAcrossNodes(info) {
		return nil
	}
	defer s.lockInit(tenantID)()
	if _, err := s.registry.GetTenant(tenantID); err == nil {
		return nil
	}
	if _, _, err := s.registry.RegisterVolumeTenant(ctx, tenantID, info.BarrierAutoUnseal); err != nil && !errors.Is(err, seal.ErrTenantAlreadyExists) {
		return &BarrierError{TenantID: tenantID, Op: "register", Err: err}
	}
	s.logger.Info("tenant barrier shell registered for its placement",
		slog.String("tenant_id", tenantID))
	return nil
}

// unsealBarrier unseals info's registered barrier for req, with its creds or
// with none for a barrier whose owner names a key reference
// (unsealRequest.checkUnsealKey). Once it succeeds, req holds the tenant's
// owner lock (applyUnseal), which the caller releases.
//
// With a book, the strategy is the one the barrier's verified init statement
// names, resolved through this node's BarrierKeyProvider with the
// statement's key reference and epoch -- exactly the request that sealed this
// node's key -- and the barrier unseals with that strategy alone
// (seal.BarrierRegistry.UnsealTenantWithStrategy). The shell a node
// registers on restart carries the node's default strategy set, which may
// lack the provider's strategy or hold a differently configured one under
// the same ID; neither is ever tried for a barrier that has a statement.
//
// A Shamir statement unseals as before: its key is reconstructed from holder
// shares, not resolved by the provider. So does a none statement on a barrier
// enable-encryption has since migrated (see migratedOffNone). A platform
// statement (seal.StrategySystemBarrier) unseals with the platform strategy
// the barrier was registered and initialized with (platformSelfInit), which
// no provider resolves, and only for a tenant in platform custody
// (ErrNotPlatformCustody otherwise). A barrier with
// no statement unseals
// with its registered strategies only where an init without one is allowed
// (see claimInit); a raft-isolated tenant's is refused with
// *InitStatementMissingError.
func (s *TenantService) unsealBarrier(ctx context.Context, info *TenantInfo, req *unsealRequest) error {
	// A barrier keyed under a reference whose statement is lost or differs
	// stays sealed on every branch below, never opens as a statementless one.
	// The statement the marker is checked against is the one dispatched on:
	// it is read once.
	marker, marked, err := s.keyRefMarker(ctx, info.ID)
	if err != nil {
		return err
	}
	var terms BarrierInitTerms
	var found bool
	switch {
	case marked:
		terms, found, err = s.markedStatement(ctx, info.ID, marker)
		if err != nil {
			return err
		}
	case s.initBook == nil:
		return s.unsealRegistered(ctx, info.ID, req)
	default:
		terms, found, err = s.initBook.TenantInit(ctx, info.ID)
	}
	if err == nil && found {
		// A stored statement naming a built-in strategy with a key reference
		// is refused before any strategy is tried: no built-in honors one.
		err = seal.CheckKeyRef(string(clusterseal.TenantBarrier(info.ID)), terms.StrategyID, terms.KeyRef)
	}
	switch {
	case err != nil:
		return &BarrierError{TenantID: info.ID, Op: "init statement", Err: err}
	case !found && info.IsolationType == IsolationRaft:
		return &InitStatementMissingError{TenantID: info.ID}
	case marked:
		// A marked barrier opens only through its provider, with the terms
		// its marker validated: no registered-strategy fallback below.
	case !found, terms.StrategyID == seal.StrategyShamir, s.migratedOffNone(info.ID, terms.StrategyID):
		return s.unsealRegistered(ctx, info.ID, req)
	case terms.StrategyID == seal.StrategySystemBarrier:
		if !info.BarrierAutoUnseal {
			return &BarrierError{TenantID: info.ID, Op: "unseal", Err: ErrNotPlatformCustody}
		}
		return s.unsealRegistered(ctx, info.ID, req)
	}
	if err := req.checkUnsealKey(terms.KeyRef != ""); err != nil {
		return err
	}
	resolved, attempt, err := s.resolveStrategy(ctx, info.ID, terms.StrategyID, terms.KeyRef, terms.Epoch)
	if err == nil {
		// The provider was asked under no lock. What it released is applied
		// under the owner lock, and not at all when the owner sealed the
		// barrier meanwhile and nobody authorized this unseal.
		if applyErr := s.applyUnseal(ctx, info.ID, req); applyErr != nil {
			s.keyAttempts.abandon(attempt)
			return applyErr
		}
	}
	// The order that decides which answer is recorded also decides which is
	// used. Every answer is committed under the barrier's init lock, and a
	// release unseals under it too, so no newer answer is recorded between a
	// release's and its unseal, and a release a newer attempt (or a clearing)
	// has superseded unseals nothing.
	defer s.lockInit(info.ID)()
	// Retirement clears the provider record under this lock: a tenant
	// retired while its provider was asked is answered as retired, and its
	// answer is neither recorded nor used (docs/plans/2697.md, R8).
	if liveErr := s.liveTenant(ctx, info.ID); liveErr != nil {
		s.keyAttempts.abandon(attempt)
		return liveErr
	}
	config := barrierKeyConfig{strategy: terms.StrategyID, keyRef: terms.KeyRef, epoch: terms.Epoch}
	stated, names, readErr := s.statementNames(ctx, info.ID, config, attempt)
	switch {
	case readErr != nil:
		return readErr
	case !names && err != nil:
		// A superseded failure answers its own outcome and records nothing.
		return err
	case !names:
		return s.supersededAnswer(info.ID, attempt, stated, nil)
	}
	if !marked {
		// A barrier keyed under a reference before markers existed has a
		// valid statement and no marker: its terms, just revalidated, are
		// marked whatever the provider answered -- a release before it is
		// used, a refusal or an outage all the same -- so a statement lost
		// later keeps the barrier sealed rather than sending it to its
		// registered strategies. A marker that cannot be written opens
		// nothing; with a provider failure, that failure stays the answer.
		if _, markErr := s.markKeyRef(ctx, info.ID, terms.StrategyID, terms.KeyRef); markErr != nil {
			if err == nil {
				s.keyAttempts.abandon(attempt)
				return markErr
			}
			s.logger.Warn("tenant barrier key-reference marker not written after a provider failure",
				slog.String("tenant_id", info.ID), slog.Any("error", markErr))
		}
	}
	current := s.keyAttempts.commit(attempt)
	if err != nil {
		return err
	}
	if !current {
		// A newer release for this same configuration unsealed the barrier
		// under this lock: this call answers what a repeated unseal does.
		return s.supersededAnswer(info.ID, attempt, stated,
			&BarrierError{TenantID: info.ID, Op: "unseal", Err: seal.ErrAlreadyUnsealed})
	}
	creds := req.creds
	if resolved.Credential == seal.CredentialNone {
		// The provider binds this barrier to no credential: the root key was
		// sealed without one, so the caller's bytes must not reach the
		// strategy (a device binds whatever credential it is given).
		creds = seal.Credentials{}
	}
	if err := s.registry.UnsealTenantWithStrategy(ctx, info.ID, resolved.Strategy, creds); err != nil {
		// A typed outcome the released strategy answers while opening the
		// key replaces the release just recorded, and is sanitized.
		return s.keyUseFailure(info.ID, "unseal", attempt, err)
	}
	return nil
}

// migratedOffNone reports whether tenantID's statement names the none
// strategy while its root key is now sealed with another one. enable-encryption
// is the one sanctioned strategy change and records no later-epoch statement,
// so the epoch-1 statement no longer names the root key's strategy; that
// barrier unseals with its registered strategies, as it did before the
// statement was consulted.
func (s *TenantService) migratedOffNone(tenantID string, stated seal.StrategyID) bool {
	if stated != seal.StrategyNone {
		return false
	}
	st, err := s.registry.TenantStatus(tenantID)
	if err != nil {
		return false
	}
	return st.Strategy != "" && st.Strategy != seal.StrategyNone
}

// unsealRegistered unseals tenantID's barrier with the strategy registered
// under its persisted root key's strategy ID and req's credential. No key
// reference is named for it, so it needs the caller's key.
func (s *TenantService) unsealRegistered(ctx context.Context, tenantID string, req *unsealRequest) error {
	if err := req.checkUnsealKey(false); err != nil {
		return err
	}
	if err := s.applyUnseal(ctx, tenantID, req); err != nil {
		return err
	}
	if err := s.registry.UnsealTenant(ctx, tenantID, req.creds); err != nil {
		// A registered strategy can be a provider's: its typed outcome is
		// sanitized as on every other path, with no attempt to record.
		return s.keyUseFailure(tenantID, "unseal", nil, err)
	}
	return nil
}

// statementNames reports whether tenantID's verified init statement, read
// now, still names config, the configuration the request (and att, its
// provider attempt when it has a key reference) was made for. It is read
// under the barrier's init lock, where every answer is committed, so an
// answer for a statement a newer epoch (or another strategy or key
// reference) has replaced is abandoned: neither recorded nor used. A request
// with no key reference is checked all the same. A composition with no init
// book has nothing to compare. A statement that can no longer be read or
// verified is no confirmed change: att is abandoned and the failure is
// returned, never answered as a superseded attempt. stated is the
// configuration the statement names now (config itself with no init book;
// nil when there is no statement), what a superseded answer is decided for.
func (s *TenantService) statementNames(ctx context.Context, tenantID string, config barrierKeyConfig, att *keyAttempt) (stated *barrierKeyConfig, names bool, err error) {
	if s.initBook == nil {
		return &config, true, nil
	}
	terms, found, err := s.initBook.TenantInit(ctx, tenantID)
	if err != nil {
		// A read or verification failure confirms no change: nothing is
		// recorded for the attempt, and the failure is the answer.
		s.keyAttempts.abandon(att)
		return nil, false, &BarrierError{TenantID: tenantID, Op: "init statement", Err: err}
	}
	if found {
		stated = &barrierKeyConfig{strategy: terms.StrategyID, keyRef: terms.KeyRef, epoch: terms.Epoch}
	}
	if stated != nil && *stated == config {
		return stated, true, nil
	}
	s.keyAttempts.abandon(att)
	return stated, false, nil
}
