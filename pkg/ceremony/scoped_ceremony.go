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

package ceremony

import (
	"context"
	"log/slog"
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// ScopedCeremonyService is the share-holder authority for one tenant or
// database barrier: the same holder engine as the system ceremony, scoped to
// that barrier's unseal-key domain and, for a tenant barrier, its
// recovery-key domain. There is exactly one per active tenant or database
// barrier with share holders; the tenant or database service creates it and
// installs it as the barrier's distributor and holder verifier.
type ScopedCeremonyService struct {
	mu     sync.Mutex
	deps   HolderDeps
	holder *holderScope
	// recovery holds the recovery-domain holders of a tenant barrier: the
	// holders of the recovery shares of its root key. It is nil for a
	// database barrier, which has no recovery domain.
	recovery *holderScope
	logger   *slog.Logger
}

// Compile-time checks.
var (
	_ seal.CeremonyDistributor = (*ScopedCeremonyService)(nil)
	_ seal.HolderVerifier      = (*ScopedCeremonyService)(nil)
)

// NewTenantCeremonyService constructs the holder authority for tenantID.
// Holder records live in backend: the tenant barrier itself when it exists
// (encrypted at rest), or the service store during pre-initialization
// enrolment.
func NewTenantCeremonyService(tenantID string, backend seal.StorageBackend, deps HolderDeps, logger *slog.Logger) (*ScopedCeremonyService, error) {
	if tenantID == "" {
		return nil, ErrEmptyTenantID
	}
	return newScopedCeremonyService(ScopeTenant(tenantID), tenantID, backend, deps, logger)
}

// NewDatabaseCeremonyService constructs the holder authority for the
// database barrier of database in tenantID. Its holders are issued
// certificates in the database's tenant (OU=[tenant, profile]); their records live in
// backend, the database barrier's own storage.
func NewDatabaseCeremonyService(tenantID, database string, backend seal.StorageBackend, deps HolderDeps, logger *slog.Logger) (*ScopedCeremonyService, error) {
	if tenantID == "" {
		return nil, ErrEmptyTenantID
	}
	if database == "" {
		return nil, ErrEmptyDatabase
	}
	return newScopedCeremonyService(ScopeDatabase(tenantID, database), tenantID, backend, deps, logger)
}

// newScopedCeremonyService builds the holder authority for scope, whose
// holders' identities belong to tenantID.
func newScopedCeremonyService(scope BarrierScope, tenantID string, backend seal.StorageBackend, deps HolderDeps, logger *slog.Logger) (*ScopedCeremonyService, error) {
	if backend == nil {
		return nil, ErrNilBackend
	}
	// deps carries no CA on a BYO-TLS node, and none in the sealed window
	// before Key A is readable: the holder authority is built anyway,
	// because only enrolment signs. Quorum submission, unseal, claim,
	// unenrolment, rekey and roster changes verify, and serve without one.
	if logger == nil {
		return nil, ErrNilLogger
	}
	sealed := func() bool { return false }
	if b, ok := backend.(interface{ IsSealed() bool }); ok {
		sealed = b.IsSealed
	}
	h, err := newHolderScope(scope, seal.DomainUnseal, tenantID, backend, DefaultShareTTL, sealed, logger)
	if err != nil {
		return nil, err
	}
	svc := &ScopedCeremonyService{deps: deps, holder: h, logger: logger}
	// A tenant barrier has a recovery domain, as the system barrier does
	// (CeremonyService.recovery): its holders are kept under their own
	// scope, so an unseal holder is never a recovery holder by accident.
	if scope.kind == scopeTenant {
		r, err := newHolderScope(tenantRecoveryScope(tenantID), seal.DomainRecovery, tenantID, backend, DefaultShareTTL, sealed, logger)
		if err != nil {
			return nil, err
		}
		svc.recovery = r
	}
	return svc, nil
}

// scope returns the holder scope of domain: the unseal holders, or, on a
// tenant barrier, the recovery holders. Any other domain, and the recovery
// domain of a database barrier, is refused with seal.QuorumOpInvalidError.
func (t *ScopedCeremonyService) scope(domain seal.QuorumDomain) (*holderScope, error) {
	switch {
	case domain == seal.DomainUnseal:
		return t.holder, nil
	case domain == seal.DomainRecovery && t.recovery != nil:
		return t.recovery, nil
	default:
		return nil, &seal.QuorumOpInvalidError{Domain: domain}
	}
}

// quorumScope returns the holder scope a round of op runs in: the recovery
// domain for OpRecover, the unseal domain for every other op.
// The recovery round of a database barrier is refused with
// seal.QuorumOpInvalidError; an op that no domain runs is refused by the
// unseal domain's holder engine.
func (t *ScopedCeremonyService) quorumScope(op seal.QuorumOp) (*holderScope, error) {
	if op != seal.OpRecover {
		return t.holder, nil
	}
	if t.recovery == nil {
		return nil, &seal.QuorumOpInvalidError{Domain: seal.DomainRecovery, Op: op}
	}
	return t.recovery, nil
}

// RegisterRecoveryOfficer enrols a recovery holder of a tenant barrier, as
// CeremonyService.RegisterOfficer does for the system recovery domain. No
// share exists until GenerateRecoveryKeys distributes the domain.
func (t *ScopedCeremonyService) RegisterRecoveryOfficer(ctx context.Context, req RegisterOfficerRequest) (*RegisterOfficerResult, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	h, err := t.scope(seal.DomainRecovery)
	if err != nil {
		return nil, err
	}
	return h.register(ctx, &t.deps, req)
}

// ListRecoveryOfficers reports the tenant barrier's recovery holders.
func (t *ScopedCeremonyService) ListRecoveryOfficers(ctx context.Context) ([]*OfficerStatus, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	h, err := t.scope(seal.DomainRecovery)
	if err != nil {
		return nil, err
	}
	return h.status(ctx)
}

// BeginClaimRecoveryShare issues the claim nonce to a recovery holder.
func (t *ScopedCeremonyService) BeginClaimRecoveryShare(ctx context.Context, username, callerThumbprint string) (*ChallengeResponse, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	h, err := t.scope(seal.DomainRecovery)
	if err != nil {
		return nil, err
	}
	return h.beginClaim(ctx, &t.deps, username, callerThumbprint)
}

// CompleteClaimRecoveryShare releases a recovery holder's sealed share.
func (t *ScopedCeremonyService) CompleteClaimRecoveryShare(ctx context.Context, username, nonceHex string, signature []byte, callerThumbprint string) (*ShareClaimResult, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	h, err := t.scope(seal.DomainRecovery)
	if err != nil {
		return nil, err
	}
	return h.completeClaim(ctx, &t.deps, username, nonceHex, signature, callerThumbprint)
}

// GenerateRecoveryKeys splits recovery shares of the tenant barrier's root
// key to its registered recovery holders, through the same holder engine
// call as the system barrier's (holderScope.generateRecoveryKeys). The
// barrier must be unsealed. The root key is wrapped only under the
// recovery domain's own key, never under the operator's or the system
// barrier's key.
func (t *ScopedCeremonyService) GenerateRecoveryKeys(ctx context.Context, barrier *seal.StorageBarrier, threshold int, policy seal.FactorPolicy) (*seal.RecoveryKeyResult, error) {
	t.mu.Lock()
	h, err := t.scope(seal.DomainRecovery)
	t.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if barrier == nil {
		return nil, ErrNilBackend
	}
	return h.generateRecoveryKeys(ctx, &t.mu, barrier, threshold, policy)
}

// RegisterOfficer enrols a share holder of the tenant barrier.
func (t *ScopedCeremonyService) RegisterOfficer(ctx context.Context, req RegisterOfficerRequest) (*RegisterOfficerResult, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.holder.register(ctx, &t.deps, req)
}

// InitializeShamir initializes barrier, the tenant or database barrier this
// service is installed on, under Shamir custody
// (seal.StorageBarrier.InitializeShamir), with the initialization marked in
// flight: a registration, an unenrolment or a second initialization is
// refused with ErrInitializationInProgress until it has finished, so the
// holder set the barrier validates is the one it splits the key to. Every
// Shamir initialization of a tenant or database barrier goes through here;
// one made on the barrier directly is not serialized against them.
func (t *ScopedCeremonyService) InitializeShamir(ctx context.Context, barrier *seal.StorageBarrier, policy seal.FactorPolicy) (*seal.ShamirInitParams, error) {
	return t.holder.initializeShamir(ctx, &t.mu, barrier.InitializeShamir, policy)
}

// PrepareShamir is InitializeShamir's first half for the two-request
// initialization (seal.StorageBarrier.PrepareShamir), under the same in-flight
// marking: it splits a fresh unseal key to the holders and returns its check
// value and roster for the owner to sign, leaving the barrier sealed and
// keyless until seal.StorageBarrier.CompleteShamir claims that statement.
func (t *ScopedCeremonyService) PrepareShamir(ctx context.Context, barrier *seal.StorageBarrier, policy seal.FactorPolicy) (*seal.ShamirInitParams, error) {
	return t.holder.initializeShamir(ctx, &t.mu, barrier.PrepareShamir, policy)
}

// InitializeShamirWithRoster validates, registers, and initializes an
// entire M-of-N officer roster atomically -- the tenant/database-barrier
// counterpart of CeremonyService.Initialize's own M-of-N path for the
// system barrier, reusing the SAME pure, side-effect-free batch validator
// (validateOfficerCredentials) so the two inline-roster paths can never
// drift apart (go-qrdb#560 review B3's reasoning, applied here for the
// first time to a tenant or database barrier's own init).
//
// Every officer is validated BEFORE any of them is registered: role
// validity, principal name, self-enrolment, CSR/key/KEM/factors, and a key
// shared by two officers in the roster. What validation cannot catch --
// the real side effects that still run after it (the CA signing fault, a
// persist I/O error, a name or key race against a holder enrolled
// concurrently) -- is covered by registering in order and rolling back
// every officer already registered, in reverse order, the moment a LATER
// one fails; a failure in InitializeShamir itself (the barrier's own split,
// or persisting its result) rolls back the same way, because by then every
// officer in the roster is already committed exactly as a mid-loop failure
// would leave them.
func (t *ScopedCeremonyService) InitializeShamirWithRoster(
	ctx context.Context,
	barrier *seal.StorageBarrier,
	roster []OfficerConfig,
	enroller string,
	policy seal.FactorPolicy,
) (*seal.ShamirInitParams, []*RegisterOfficerResult, error) {
	return t.splitWithRoster(ctx, barrier.InitializeShamir, roster, enroller, policy)
}

// PrepareShamirWithRoster is InitializeShamirWithRoster with PrepareShamir's
// split: the roster is validated, registered and rolled back on a failure
// exactly as there, and the barrier stays sealed and keyless until the
// owner's signed statement completes it.
func (t *ScopedCeremonyService) PrepareShamirWithRoster(
	ctx context.Context,
	barrier *seal.StorageBarrier,
	roster []OfficerConfig,
	enroller string,
	policy seal.FactorPolicy,
) (*seal.ShamirInitParams, []*RegisterOfficerResult, error) {
	return t.splitWithRoster(ctx, barrier.PrepareShamir, roster, enroller, policy)
}

// splitWithRoster registers roster and runs split, rolling every registered
// officer back when either fails.
func (t *ScopedCeremonyService) splitWithRoster(
	ctx context.Context,
	split shamirSplit,
	roster []OfficerConfig,
	enroller string,
	policy seal.FactorPolicy,
) (*seal.ShamirInitParams, []*RegisterOfficerResult, error) {
	if err := validateOfficerCredentials(&t.deps, roster, enroller); err != nil {
		return nil, nil, err
	}

	t.mu.Lock()
	var registered []string
	var results []*RegisterOfficerResult
	for _, o := range roster {
		req := RegisterOfficerRequest{
			Username: o.Username, Role: o.Role, CSRPEM: o.CSRPEM,
			Factors: o.Factors, Designated: o.Designated, Enroller: enroller,
		}
		if o.EncryptionKEM != "" || len(o.EncryptionKey) > 0 {
			req.EncryptionKey = &EncryptionKeyEnrolment{KEM: o.EncryptionKEM, PublicKey: o.EncryptionKey}
		}
		reg, err := t.holder.register(ctx, &t.deps, req)
		if err != nil {
			t.rollbackRosterInit(ctx, registered)
			t.mu.Unlock()
			return nil, nil, err
		}
		registered = append(registered, o.Username)
		results = append(results, reg)
	}
	t.mu.Unlock()

	// initializeShamir manages its own locking (whileInitializing, passed
	// the same t.mu), exactly like the unrostered InitializeShamir above;
	// the lock is released first because the barrier calls back into this
	// service as its distributor.
	params, err := t.holder.initializeShamir(ctx, &t.mu, split, policy)
	if err != nil {
		t.mu.Lock()
		t.rollbackRosterInit(ctx, registered)
		t.mu.Unlock()
		return nil, nil, err
	}
	return params, results, nil
}

// rollbackRosterInit undoes a partially-committed inline roster
// (InitializeShamirWithRoster's own counterpart of
// CeremonyService.rollbackOfficerInit): it removes every officer in
// registered, in reverse enrollment order. Unlike the system barrier's
// rollback, there is no SO/User PIN to un-provision here -- a tenant or
// database barrier is authorized by RBAC alone, never a PIN.
//
// It never masks the caller's own failure: every error here is LOGGED, not
// returned, for the same reason CeremonyService.rollbackOfficerInit's own
// doc comment gives. Must be called with t.mu held; does not unlock.
func (t *ScopedCeremonyService) rollbackRosterInit(ctx context.Context, registered []string) {
	for i := len(registered) - 1; i >= 0; i-- {
		username := registered[i]
		if err := t.holder.removeEnrolled(ctx, username, func() error { return nil }); err != nil {
			t.logger.Error("ceremony: failed to roll back a partially-registered officer after a later officer's enrolment failed",
				slog.String("username", username), slog.Any("error", err))
		}
	}
}

// UnenrolOfficer removes an enrolled holder before the barrier is
// initialized. After initialization a holder is removed by revocation.
func (t *ScopedCeremonyService) UnenrolOfficer(ctx context.Context, username string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.holder.unenrol(ctx, &t.deps, username)
}

// ListOfficers returns every holder with its claim state.
func (t *ScopedCeremonyService) ListOfficers(ctx context.Context) ([]*OfficerStatus, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.holder.status(ctx)
}

// BeginClaimShare issues the claim nonce to a holder.
func (t *ScopedCeremonyService) BeginClaimShare(ctx context.Context, username, callerThumbprint string) (*ChallengeResponse, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.holder.beginClaim(ctx, &t.deps, username, callerThumbprint)
}

// CompleteClaimShare delivers the holder's share envelope exactly once.
func (t *ScopedCeremonyService) CompleteClaimShare(ctx context.Context, username, nonceHex string, signature []byte, callerThumbprint string) (*ShareClaimResult, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.holder.completeClaim(ctx, &t.deps, username, nonceHex, signature, callerThumbprint)
}

// BeginQuorum issues a factor challenge for a holder's submission to op on
// barrier, the tenant or database barrier this service is installed on.
// OpRecover is answered by the recovery holders, every other op by the unseal
// holders (quorumScope).
func (t *ScopedCeremonyService) BeginQuorum(ctx context.Context, barrier *seal.StorageBarrier, op seal.QuorumOp, username, factor string) (*QuorumChallenge, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	h, err := t.quorumScope(op)
	if err != nil {
		return nil, err
	}
	return h.beginQuorum(ctx, &t.deps, barrier, op, username, factor)
}

// StartRekey opens a rekey round on barrier, the tenant or database barrier
// this service is installed on (seal.StorageBarrier.StartRekey), and records
// its opening, or its refusal, on the compliance trail. Every rekey of the
// scope's holder set, a revocation included, is opened here.
func (t *ScopedCeremonyService) StartRekey(ctx context.Context, barrier *seal.StorageBarrier, params seal.RekeyParams) (*seal.QuorumRoundInfo, error) {
	// The barrier calls back into PrepareRoster, which takes t.mu, so the
	// lock is held only to read the deps.
	t.mu.Lock()
	deps := t.deps
	t.mu.Unlock()
	return t.holder.startRekey(ctx, &deps, params, func(p seal.RekeyParams) (*seal.QuorumRoundInfo, error) {
		return barrier.StartRekey(ctx, seal.DomainUnseal, p)
	})
}

// PrepareRoster implements seal.CeremonyDistributor.
func (t *ScopedCeremonyService) PrepareRoster(ctx context.Context, domain seal.QuorumDomain, threshold int, policy seal.FactorPolicy, exclude []string) (*seal.HolderRoster, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	h, err := t.scope(domain)
	if err != nil {
		return nil, err
	}
	return h.prepareRoster(ctx, domain, threshold, policy, exclude)
}

// Distribute implements seal.CeremonyDistributor.
func (t *ScopedCeremonyService) Distribute(ctx context.Context, secret *secure.Buffer, roster *seal.HolderRoster, digest []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	h, err := t.rosterScope(roster)
	if err != nil {
		return 0, err
	}
	return h.distribute(ctx, secret, roster, digest)
}

// rosterScope returns the holder scope of roster's domain. A nil roster names
// no domain and is refused with seal.InvalidRosterError.
func (t *ScopedCeremonyService) rosterScope(roster *seal.HolderRoster) (*holderScope, error) {
	if roster == nil {
		return nil, &seal.InvalidRosterError{Reason: "no roster"}
	}
	return t.scope(roster.Domain)
}

// Committed implements seal.CeremonyDistributor.
func (t *ScopedCeremonyService) Committed(ctx context.Context, roster *seal.HolderRoster, removed []string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	h, err := t.rosterScope(roster)
	if err != nil {
		return err
	}
	return h.committed(ctx, &t.deps, roster, removed)
}

// AdmitSubmission implements seal.HolderVerifier: a share submission passes
// the caller's quorum throttle, in the submission bucket.
func (t *ScopedCeremonyService) AdmitSubmission(ctx context.Context, domain seal.QuorumDomain) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	h, err := t.scope(domain)
	if err != nil {
		return err
	}
	_, err = h.throttle(ctx, &t.deps, quorumKindSubmit)
	return err
}

// VerifyHolder implements seal.HolderVerifier.
func (t *ScopedCeremonyService) VerifyHolder(ctx context.Context, domain seal.QuorumDomain, op seal.QuorumOp, holder string, roster *seal.HolderRoster, digest []byte, proof seal.HolderProof) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	h, err := t.scope(domain)
	if err != nil {
		return &seal.QuorumOpInvalidError{Domain: domain, Op: op}
	}
	return h.verifyHolder(ctx, &t.deps, domain, op, holder, roster, digest, proof)
}

// Cleanup destroys every held envelope and pending challenge.
func (t *ScopedCeremonyService) Cleanup() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.holder.cleanup()
	if t.recovery != nil {
		t.recovery.cleanup()
	}
}

// ScopedCeremonyRegistry manages the set of active ScopedCeremonyService
// instances, one per tenant or database barrier operating under the Shamir
// strategy, keyed by a caller-chosen scope key.
type ScopedCeremonyRegistry struct {
	mu       sync.RWMutex
	services map[string]*ScopedCeremonyService
}

// NewScopedCeremonyRegistry creates a new ScopedCeremonyRegistry.
func NewScopedCeremonyRegistry() *ScopedCeremonyRegistry {
	return &ScopedCeremonyRegistry{
		services: make(map[string]*ScopedCeremonyService),
	}
}

// Get retrieves the ScopedCeremonyService for the given tenant ID, if present.
func (r *ScopedCeremonyRegistry) Get(tenantID string) (*ScopedCeremonyService, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	svc, ok := r.services[tenantID]
	return svc, ok
}

// Set registers a ScopedCeremonyService for the given tenant ID, replacing
// any existing entry.
func (r *ScopedCeremonyRegistry) Set(tenantID string, svc *ScopedCeremonyService) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.services[tenantID] = svc
}

// Delete removes the ScopedCeremonyService for the given tenant ID. If a
// service is found, its Cleanup method is called before removal to destroy
// any remaining share enclaves.
func (r *ScopedCeremonyRegistry) Delete(tenantID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if svc, ok := r.services[tenantID]; ok {
		svc.Cleanup()
		delete(r.services, tenantID)
	}
}
