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

package credentials

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

const credentialPrefix = "__sys:credentials/" //nolint:gosec // G101: the system key prefix the records live under, not a credential

// The prefixes a credential's other records live under, beside its value
// (see the storage layout in versioned.go). The embedded KV, transaction and
// watch surfaces refuse every key under them, as they do the value prefix.
const (
	MetaKeyPrefix    = "__sys:credential-meta/"
	VersionKeyPrefix = "__sys:credential-versions/"
	StagedKeyPrefix  = "__sys:credential-staged/"
)

// CredentialService manages named credentials using a configurable strategy.
// The manual strategy stores credentials in-memory with blocking retrieval
// semantics. The barrier strategy delegates to a seal.StorageBarrier for
// encrypted persistence.
type CredentialService struct {
	// store holds barrier-strategy records. In a running node it is the
	// system shard's replicated KV, bound by BindStore once that KV exists,
	// so every node reads and conditionally writes the same records.
	store    *boundStore
	strategy string
	// backend keeps the records: every store bound is opened through it
	// (backend.go). It is the local backend unless Config.Backend names
	// another.
	backend Backend
	// tenant is the id of the tenant whose records the service keeps,
	// passed to backend.Open: empty (the system tenant) unless WithTenant
	// or ForTenant set it.
	tenant string
	logger *slog.Logger
	mu     sync.RWMutex
	// manualCreds holds manual-strategy credential values at rest inside
	// go-enclave sealed enclaves (secure.Secret) — never as raw,
	// garbage-collected heap bytes. The plaintext is only materialized
	// transiently (Open → copy → Destroy) when a value is read.
	manualCreds map[string]*secure.Secret
	waitersMu   sync.Mutex
	waiters     map[string][]chan waiterDelivery

	// Manual-strategy versioned-rotation state. Guarded by mu.
	// manualVersions stores non-current grace-period values keyed by
	// [name][version], also enclave-protected. manualMeta stores the
	// metadata sidecar (current version + grace history) keyed by name.
	// Both are lazily initialised on the first rotate; legacy untracked
	// credentials remain in manualCreds with no entry here.
	manualVersions map[string]map[uint64]*secure.Secret
	manualMeta     map[string]*credentialMeta

	// audit is an optional compliance-grade audit logger. When set, every
	// credential mutation (store, submit, rotate, delete, gc) emits an
	// audit event capturing the acting identity from context. A nil logger
	// disables emission. It is read via auditLogger()/SetAuditLogger under
	// mu so the daemon can attach it after construction (the seal subsystem
	// builds the service before the compliance logger exists).
	audit audit.AuditLogger

	// rotationSource produces the value a scheduled rotation writes. Nil
	// means RotateDue rotates nothing and reports ErrNoRotationValueSource
	// for each due credential.
	rotationSource RotationValueSource

	// now is the clock SetRotationPolicy reads; tests replace it.
	now func() time.Time

	// rotationAttemptTimeout bounds one credential's attempt in a RotateDue
	// pass; tests shorten it.
	rotationAttemptTimeout time.Duration

	// legacy is the node-local store holding this node's records under the
	// old credentials/ layout, nil when there is none (WithLegacyStore).
	legacy Store
	// admitMu admits credential operations against store (re)binding.
	// Every public credential operation holds it shared from admission to
	// return; a store (re)binding holds it exclusive while it publishes
	// the store and records the pending move, so no operation runs
	// against a store whose move from the earlier one is not yet recorded.
	admitMu ctxRWMutex
	// migrateMu serializes the migration and the resolve verbs, and guards
	// migrated and conflicts.
	migrateMu ctxMutex
	// migrated reports that the migration from legacy ran to completion.
	migrated bool
	// conflicts holds the unresolved migration conflicts, by name.
	conflicts map[string]*CredentialMigrationConflictError
	// migratedBarriers records the barriers ForBarrier has migrated with no
	// conflict left, keyed by *seal.StorageBarrier, so it migrates each once.
	migratedBarriers sync.Map
	// onMigrated, when set, runs once the migration from legacy finishes
	// with no conflict (deriveTenant records the barrier in its parent).
	// Callers hold migrateMu.
	onMigrated func()
	// layoutMu guards layoutFrom: the store an earlier binding kept the
	// replicated layout in, until BindStoreFrom has moved it into the
	// bound store; nil when there is nothing to move.
	layoutMu   ctxMutex
	layoutFrom Store

	// keyWrapper wraps the data key every credential value is sealed
	// under (keywrap.go); nil is the default software strategy.
	keyWrapper KeyWrapper
	// previousWrapper is the strategy this node used before keyWrapper, or
	// nil; replicaID is the member whose wrappings the service keeps.
	previousWrapper KeyWrapper
	replicaID       uint64

	// sealGate says whether the sealed value format may be written
	// (SetSealedFormatGate). Never nil; shared with derived services.
	sealGate *sealedFormatGate

	// deliverer asks another member for a data key this one cannot open
	// (SetDataKeyDeliverer). Never nil; shared with derived services.
	deliverer *dataKeyDeliverer

	// testHooks are interleaving seams for this package's tests; every
	// field is nil in production.
	testHooks serviceTestHooks
}

// serviceTestHooks lets a test run code at fixed points of retrieveManual to
// force an interleaving with a concurrent submit deterministically.
type serviceTestHooks struct {
	// afterManualMiss runs after the fast-path existence check misses and
	// before the waiter is registered.
	afterManualMiss func()
	// afterWaiterRegistered runs after the waiter is registered and before
	// the existence re-check.
	afterWaiterRegistered func()
	// beforePolicyWrite runs once in SetRotationPolicy, after the current
	// value is read and before the guarded metadata write, on the first
	// attempt only.
	beforePolicyWrite func()
	// afterAdmit runs right after a credential operation is admitted
	// (admitMu held shared).
	afterAdmit func()
	// bindPublished runs in BindStoreFrom after the new store and its
	// pending move are published and before admitMu is released.
	bindPublished func()
	// afterReadValue runs in ReadCredential after the value is read and
	// before the metadata is read again.
	afterReadValue func()
}

// waiterDelivery is what submitManual hands a blocked retriever: its own
// protected copy of the submitted value, or the error that prevented making
// one (an exhausted locked-memory budget). Exactly one field is set.
type waiterDelivery struct {
	buf *secure.Buffer
	err error
}

// Option configures a CredentialService at construction time.
type Option func(*CredentialService)

// WithAuditLogger attaches a compliance-grade audit logger so credential
// mutations leave an audit trail. A nil logger disables emission, so the
// option is safe to apply unconditionally.
func WithAuditLogger(logger audit.AuditLogger) Option {
	return func(s *CredentialService) {
		s.audit = logger
	}
}

// NewCredentialService creates a new CredentialService with the given
// configuration, optional store, and logger.
//
// If cfg is nil or cfg.Strategy is empty, the manual strategy is used. The
// barrier strategy keeps its records in store; a nil store leaves the service
// unbound until BindStore attaches one, and every barrier-strategy call fails
// with ErrStoreUnavailable until then. The manual strategy keeps no records.
// The logger must not be nil.
//
// A barrier-strategy service built over a *seal.StorageBarrier without
// WithLegacyStore takes that barrier as its legacy store too: the previous
// layout (credentials/<name>) only ever lived in a seal barrier, so the
// service migrates the barrier's old records in place, onto the __sys:
// prefixes, before its first operation. The two key sets do not overlap.
func NewCredentialService(cfg *Config, store Store, logger *slog.Logger, opts ...Option) (*CredentialService, error) {
	if logger == nil {
		return nil, ErrNilLogger
	}

	strategy := StrategyManual
	if cfg != nil && cfg.Strategy != "" {
		strategy = cfg.Strategy
	}

	if !validStrategies[strategy] {
		return nil, ErrInvalidStrategy
	}
	if isTypedNilStore(store) {
		return nil, ErrNilBarrier
	}

	s := &CredentialService{
		store:       newBoundStore(nil),
		strategy:    strategy,
		logger:      logger,
		manualCreds: make(map[string]*secure.Secret),
		waiters:     make(map[string][]chan waiterDelivery),
		now:         time.Now,
		sealGate:    &sealedFormatGate{},
		deliverer:   &dataKeyDeliverer{},

		rotationAttemptTimeout: rotationAttemptTimeout,
	}
	for _, opt := range opts {
		opt(s)
	}
	if err := s.resolveBackend(cfg); err != nil {
		return nil, err
	}
	opened, err := s.openStore(store)
	if err != nil {
		return nil, err
	}
	if opened != nil {
		if err := s.store.bind(s.sealStore(opened)); err != nil {
			return nil, err
		}
	}
	if strategy == StrategyBarrier && s.legacy == nil {
		if barrier, ok := store.(*seal.StorageBarrier); ok && barrier != nil {
			s.legacy = barrier
		}
	}
	return s, nil
}

// isTypedNilStore reports whether st is a non-nil interface holding a nil
// pointer, such as (*seal.StorageBarrier)(nil). Such a store passes an
// st == nil check yet panics on first use, so NewCredentialService and
// BindStore refuse it with ErrNilBarrier before binding.
func isTypedNilStore(st Store) bool {
	return isTypedNil(st)
}

// isTypedNil reports whether v is a non-nil interface holding a nil pointer,
// map, slice, func or channel: such a value passes a == nil check but panics
// on its first method call.
func isTypedNil(v any) bool {
	if v == nil {
		return false
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan, reflect.Interface:
		return rv.IsNil()
	default:
		return false
	}
}

// ForTenant returns a barrier-strategy CredentialService over a tenant's
// home store that shares s's logger, audit logger, rotation value source and
// clock, so a tenant's scheduled rotations draw from the same source. It is
// how a tenant's named-credential store is derived from the node-wide one:
// the same versioned rotation API, persisted in the tenant's home store — on a
// cluster a Raft group of the tenant's own whose PutIfAbsent and
// CompareAndSwap decide once for every node, encrypted under the tenant's
// key — so a policy, claim or version written through one node is the same
// record on every node. legacy is the tenant barrier on this node: its
// records under the old credentials/ layout move into home first
// (MigrateLegacy), once per barrier for s, and that migration's error is
// returned. tenantID is the tenant's id: the backend opens home under it
// (Backend.Open), so a remote backend keeps the tenant's records apart from
// every other tenant's. It returns ErrForTenantSystem for the system tenant
// (whose service is s itself), ErrNilStore when home is nil and
// ErrNilBarrier when legacy is nil.
// ErrForTenantSystem is returned by ForTenant for the system tenant: the
// system service is the node-wide one, not one derived for a tenant.
var ErrForTenantSystem = errors.New("credentials: ForTenant derives a tenant's service; the system tenant's is the node-wide service")

// WithTenant makes the service keep the records of the tenant tenantID:
// every store it binds is opened through its backend under that id
// (Backend.Open). The default is the system tenant.
func WithTenant(tenantID string) Option {
	return func(s *CredentialService) { s.tenant = tenantID }
}

func (s *CredentialService) ForTenant(ctx context.Context, tenantID string, home Store, legacy *seal.StorageBarrier) (*CredentialService, error) {
	out, err := s.deriveTenant(tenantID, home, legacy)
	if err != nil {
		return nil, err
	}
	if err := out.MigrateLegacy(ctx); err != nil {
		return nil, err
	}
	return out, nil
}

// deriveTenant builds the service ForTenant returns without running its
// migration: the derived service migrates before its first operation
// (ensureMigrated), after that operation's own checks, so a call the
// strategy, the lifecycle gate or input validation refuses writes nothing
// to an unmigrated tenant (TenantStore). A barrier s has already migrated
// with no conflict left is not migrated again; a migration the derived
// service finishes with no conflict records its barrier in s.
func (s *CredentialService) deriveTenant(tenantID string, home Store, legacy *seal.StorageBarrier) (*CredentialService, error) {
	if tenantid.IsSystem(tenantID) {
		return nil, ErrForTenantSystem
	}
	if home == nil {
		return nil, ErrNilStore
	}
	// A nil *StorageBarrier passed on as a Store would bind as a non-nil
	// interface, so it is refused here rather than left unbound.
	if legacy == nil {
		return nil, ErrNilBarrier
	}
	out, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, home, s.logger,
		WithAuditLogger(s.auditLogger()), WithRotationValueSource(s.rotationSource),
		WithLegacyStore(legacy), withBackend(s.backend), WithKeyWrapper(s.keyWrapper),
		WithPreviousKeyWrapper(s.previousWrapper), WithReplicaID(s.replicaID), WithTenant(tenantID))
	if err != nil {
		return nil, err
	}
	out.now = s.now
	out.rotationAttemptTimeout = s.rotationAttemptTimeout
	out.sealGate = s.sealGate
	out.deliverer = s.deliverer
	if _, done := s.migratedBarriers.Load(legacy); done {
		out.migrated = true
		return out, nil
	}
	// A barrier with an unresolved conflict migrates again in each derived
	// service, so every one lists and resolves it.
	out.onMigrated = func() { s.migratedBarriers.Store(legacy, struct{}{}) }
	return out, nil
}

// SetAuditLogger attaches (or replaces) the compliance audit logger after
// construction. It exists for wiring paths where the service is built before
// the daemon's compliance logger is available (e.g. the seal subsystem). A
// nil logger disables emission. Safe to call once during boot before the
// service handles requests.
func (s *CredentialService) SetAuditLogger(logger audit.AuditLogger) {
	s.mu.Lock()
	s.audit = logger
	s.mu.Unlock()
}

// auditLogger returns the configured audit logger under mu.
func (s *CredentialService) auditLogger() audit.AuditLogger {
	s.mu.RLock()
	l := s.audit
	s.mu.RUnlock()
	return l
}

// emitAudit records a successful credential mutation. It captures the acting
// identity (Subject + TenantID) from the request context and is a no-op when
// no audit logger is configured. Emission is best-effort per the AuditLogger
// contract and never affects the mutation outcome.
func (s *CredentialService) emitAudit(ctx context.Context, action, name string, attrs map[string]any) {
	s.emitAuditOutcome(ctx, action, name, audit.OutcomeSuccess, attrs)
}

// emitAuditOutcome emits an audit event with the given outcome.
func (s *CredentialService) emitAuditOutcome(ctx context.Context, action, name, outcome string, attrs map[string]any) {
	logger := s.auditLogger()
	if logger == nil {
		return
	}
	if attrs == nil {
		attrs = map[string]any{}
	}
	attrs["strategy"] = s.strategy
	attrs["backend"] = s.backend.Descriptor().Name
	attrs["custody"] = string(s.custody())
	var actor, tenantID string
	if id := auth.IdentityFromContext(ctx); id != nil {
		actor = id.Subject
		tenantID = id.TenantID
	}
	// Internal callers (the rotation scheduler, retention GC) carry no
	// identity; they bind the tenant they act for on the context, which owns
	// the mutated credential.
	if tenantID == "" {
		if bound, ok := tenant.IDFromContext(ctx); ok {
			tenantID = bound
		}
	}
	audit.EmitBestEffort(ctx, logger, "credentials", audit.AuditEvent{
		Actor:      actor,
		TenantID:   tenantID,
		Resource:   "credential:" + name,
		Action:     action,
		Outcome:    outcome,
		Attributes: attrs,
	})
}

// StoreCredential persists a credential under the given name.
// For the manual strategy, the value is stored in-memory. For the barrier
// strategy, the value is encrypted and stored via the StorageBarrier.
func (s *CredentialService) StoreCredential(ctx context.Context, name string, value []byte) error {
	release, err := s.ensureMigrated(ctx)
	if err != nil {
		return err
	}
	defer release()
	if err := validateName(name); err != nil {
		return err
	}
	if err := validateValue(value); err != nil {
		return err
	}

	switch s.strategy {
	case StrategyManual:
		if err := s.storeManual(ctx, name, value); err != nil {
			return err
		}
	case StrategyBarrier:
		if err := s.storeBarrier(ctx, name, value); err != nil {
			return err
		}
	default:
		return ErrInvalidStrategy
	}

	s.emitAudit(ctx, "store", name, nil)
	return nil
}

// RetrieveCredentialBuffer returns the credential value for the given name in
// protected memory. For the manual strategy, this blocks until the credential
// is submitted or the context is cancelled. For the barrier strategy, the value
// is retrieved and decrypted from the StorageBarrier.
//
// The returned buffer is a fresh copy owned by the caller, who MUST Destroy it
// once done, on every path. The value never exists as a plain []byte inside
// this package: it is copied out only by a caller that chooses to, and the one
// place the stack does so on purpose is the secret-bearing wire DTO of each
// transport (see docs/credentials/architecture.md, "Protected-memory
// boundary").
func (s *CredentialService) RetrieveCredentialBuffer(ctx context.Context, name string) (*secure.Buffer, error) {
	release, err := s.ensureMigrated(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	return s.retrieveCredentialBuffer(ctx, name)
}

// retrieveCredentialBuffer is RetrieveCredentialBuffer for a caller that
// is already admitted.
func (s *CredentialService) retrieveCredentialBuffer(ctx context.Context, name string) (*secure.Buffer, error) {
	if err := validateName(name); err != nil {
		return nil, err
	}

	switch s.strategy {
	case StrategyManual:
		return s.retrieveManual(ctx, name)
	case StrategyBarrier:
		return s.retrieveBarrier(ctx, name)
	default:
		return nil, ErrInvalidStrategy
	}
}

// SubmitCredential submits a credential for the manual strategy. Waiters
// blocking on RetrieveCredentialBuffer are notified and receive a copy of the
// value. For the barrier strategy, this delegates to StoreCredential.
func (s *CredentialService) SubmitCredential(ctx context.Context, name string, value []byte) error {
	if err := validateName(name); err != nil {
		return err
	}
	if err := validateValue(value); err != nil {
		return err
	}

	if s.strategy != StrategyManual {
		return s.StoreCredential(ctx, name, value)
	}

	if err := s.submitManual(ctx, name, value); err != nil {
		return err
	}
	s.emitAudit(ctx, "submit", name, nil)
	return nil
}

// DeleteCredential removes the credential with the given name.
// For the manual strategy, the credential bytes are securely wiped
// before removal. For the barrier strategy, the key is deleted from
// the StorageBarrier.
func (s *CredentialService) DeleteCredential(ctx context.Context, name string) error {
	release, err := s.ensureMigrated(ctx)
	if err != nil {
		return err
	}
	defer release()
	if err := validateName(name); err != nil {
		return err
	}

	switch s.strategy {
	case StrategyManual:
		if err := s.deleteManual(name); err != nil {
			return err
		}
	case StrategyBarrier:
		if err := s.deleteBarrierAll(ctx, name); err != nil {
			return err
		}
	default:
		return ErrInvalidStrategy
	}

	s.emitAudit(ctx, "delete", name, nil)
	return nil
}

// Strategy returns the active credential strategy name.
func (s *CredentialService) Strategy() string {
	return s.strategy
}

// AutoUnsealAvailable reports whether the credential strategy supports
// automatic unseal. The manual strategy requires human interaction and
// returns false; the barrier strategy returns true.
func (s *CredentialService) AutoUnsealAvailable() bool {
	return s.strategy != StrategyManual
}

// newSecretCopy seals a copy of value into a go-enclave sealed enclave. The
// caller's value is left intact (a throwaway copy is what NewSecret wipes).
func newSecretCopy(ctx context.Context, value []byte) (*secure.Secret, error) {
	tmp := make([]byte, len(value))
	copy(tmp, value)
	return secure.NewSecret(ctx, tmp) // wipes tmp
}

// newBufferCopy copies value into a fresh protected Buffer. The caller's value
// is left intact (a throwaway copy is what NewBufferFromBytes wipes).
func newBufferCopy(value []byte) (*secure.Buffer, error) {
	tmp := make([]byte, len(value))
	copy(tmp, value)
	return secure.NewBufferFromBytes(tmp) // wipes tmp
}

// bufferFromHeap moves a plaintext slice that a lower layer (the storage
// barrier's decrypt) allocated into a protected Buffer and wipes the slice, so
// the heap copy lives only as long as this call.
func bufferFromHeap(value []byte) (*secure.Buffer, error) {
	return secure.NewBufferFromBytes(value) // wipes value
}

// storeManual seals a credential into an in-memory go-enclave sealed enclave
// as its next version. Any prior enclave for the same name is destroyed: the
// replaced version keeps no copy.
func (s *CredentialService) storeManual(ctx context.Context, name string, value []byte) error {
	sec, err := newSecretCopy(ctx, value)
	if err != nil {
		return err
	}

	s.mu.Lock()
	old, exists := s.manualCreds[name]
	meta := s.manualMeta[name]
	// The stored value is the next version, numbered as a rotation numbers
	// it: an untracked existing value is version 1, and a first store is
	// version 1 with no record. The replaced enclave is destroyed: no
	// copy of it is kept.
	if exists || meta != nil {
		s.ensureManualVersionStore()
		if meta == nil {
			meta = &credentialMeta{CurrentVersion: 1}
		}
		_, meta.CurrentVersion = rotationVersions(meta.CurrentVersion, exists)
		s.manualMeta[name] = meta
	}
	if old != nil {
		old.Destroy()
	}
	s.manualCreds[name] = sec
	s.mu.Unlock()

	s.logger.Debug("credential stored",
		slog.String("name", name),
		slog.String("strategy", StrategyManual))

	return nil
}

// retrieveManual retrieves a credential from the in-memory map. If the
// credential has not yet been submitted, a waiter channel is registered
// and the call blocks until the credential is submitted or the context
// is cancelled.
func (s *CredentialService) retrieveManual(ctx context.Context, name string) (*secure.Buffer, error) {
	// Fast path: credential already exists. Open the enclave into a fresh
	// protected buffer while holding the read lock.
	if out, ok, err := s.openManual(ctx, name); ok {
		return out, err
	}
	if s.testHooks.afterManualMiss != nil {
		s.testHooks.afterManualMiss()
	}

	// Slow path: register a waiter and block.
	ch := make(chan waiterDelivery, 1)

	s.waitersMu.Lock()
	s.waiters[name] = append(s.waiters[name], ch)
	s.waitersMu.Unlock()
	if s.testHooks.afterWaiterRegistered != nil {
		s.testHooks.afterWaiterRegistered()
	}

	// Re-check after registering. A submit that stored the credential
	// between the fast-path miss and the registration above has already
	// notified the waiters that existed then, so this one would never be
	// woken. A submit that stores after this check finds the waiter
	// registered, because submitManual stores before it notifies.
	if out, ok, err := s.openManual(ctx, name); ok {
		// Deregister, then drop any copy a submit delivered in the
		// meantime: removeWaiter and the delivery both run under
		// waitersMu, so once it returns no further delivery can arrive.
		s.removeWaiter(name, ch)
		select {
		case d := <-ch:
			d.buf.Destroy()
		default:
		}
		return out, err
	}

	s.logger.Debug("waiting for credential submission",
		slog.String("name", name))

	select {
	case d := <-ch:
		// The delivered buffer is this waiter's own protected copy; the caller
		// keeps it.
		return d.buf, d.err
	case <-ctx.Done():
		// Deregister this waiter so a later submit does not copy the credential
		// into an abandoned buffered channel. If submit already raced and
		// delivered, drain and destroy the buffered protected copy.
		s.removeWaiter(name, ch)
		select {
		case d := <-ch:
			d.buf.Destroy()
		default:
		}
		return nil, ctx.Err()
	}
}

// openManual opens the stored manual credential name into a fresh protected
// buffer under the read lock. ok reports whether the credential exists.
func (s *CredentialService) openManual(ctx context.Context, name string) (out *secure.Buffer, ok bool, err error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	sec, ok := s.manualCreds[name]
	if !ok {
		return nil, false, nil
	}
	out, err = sec.Open(ctx)
	return out, true, err
}

// removeWaiter removes a single waiter channel from the pending-waiters list
// for name. Used when a waiting retrieve is cancelled before a submit arrives.
func (s *CredentialService) removeWaiter(name string, ch chan waiterDelivery) {
	s.waitersMu.Lock()
	defer s.waitersMu.Unlock()
	waiters := s.waiters[name]
	for i, w := range waiters {
		if w == ch {
			s.waiters[name] = append(waiters[:i], waiters[i+1:]...)
			break
		}
	}
	if len(s.waiters[name]) == 0 {
		delete(s.waiters, name)
	}
}

// retrieveBarrier reads the credential from the barrier store; only a store
// that answers "no such key" yields ErrCredentialNotFound, because a caller
// told "not found" for a store it could not read would treat a live
// credential as absent.
func (s *CredentialService) retrieveBarrier(ctx context.Context, name string) (*secure.Buffer, error) {
	if err := s.refuseCurrentRead(ctx, name); err != nil {
		return nil, err
	}
	data, err := s.store.Get(ctx, credentialPrefix+name)
	if err != nil {
		return nil, readFailure("retrieve", err, ErrCredentialNotFound)
	}
	return bufferFromHeap(data)
}

// submitManual submits a credential to the in-memory map and notifies
// all registered waiters. Returns ErrCredentialAlreadySubmitted if the
// credential has already been stored.
func (s *CredentialService) submitManual(ctx context.Context, name string, value []byte) error {
	sec, err := newSecretCopy(ctx, value)
	if err != nil {
		return err
	}

	s.mu.Lock()
	if _, exists := s.manualCreds[name]; exists {
		s.mu.Unlock()
		sec.Destroy()
		return ErrCredentialAlreadySubmitted
	}
	s.manualCreds[name] = sec
	s.mu.Unlock()

	// Notify waiters while holding waitersMu so a concurrent cancellation
	// (removeWaiter) cannot interleave with the send. The waiter channels are
	// buffered (cap 1), so the sends never block.
	s.waitersMu.Lock()
	waiters := s.waiters[name]
	delete(s.waiters, name)
	for _, ch := range waiters {
		buf, copyErr := newBufferCopy(value)
		ch <- waiterDelivery{buf: buf, err: copyErr}
		close(ch)
	}
	s.waitersMu.Unlock()

	s.logger.Debug("credential submitted",
		slog.String("name", name),
		slog.Int("waiters_notified", len(waiters)))

	return nil
}

// deleteManual removes a credential and all of its non-current grace versions,
// destroying every backing go-enclave sealed enclave.
func (s *CredentialService) deleteManual(name string) error {
	s.mu.Lock()
	sec, ok := s.manualCreds[name]
	if !ok {
		s.mu.Unlock()
		return ErrCredentialNotFound
	}
	sec.Destroy()
	delete(s.manualCreds, name)

	// Destroy any grace-period version enclaves and drop the metadata sidecar
	// so the contract "delete removes all non-current versions" holds.
	for _, vsec := range s.manualVersions[name] {
		vsec.Destroy()
	}
	delete(s.manualVersions, name)
	delete(s.manualMeta, name)
	s.mu.Unlock()

	s.logger.Debug("credential deleted",
		slog.String("name", name),
		slog.String("strategy", StrategyManual))

	return nil
}

// validateName checks that the credential name is non-empty after trimming.
func validateName(name string) error {
	if strings.TrimSpace(name) == "" {
		return ErrEmptyCredentialName
	}
	return nil
}

// validateValue checks that the credential value is non-nil and non-empty.
func validateValue(value []byte) error {
	if len(value) == 0 {
		return ErrEmptyCredentialValue
	}
	return nil
}
