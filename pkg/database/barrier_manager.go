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

package database

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// DatabaseBarrierManager manages per-database encryption barriers. Each
// database with barrier encryption enabled gets its own barrier, providing
// cryptographic isolation between databases.
//
// The barriers live in a registry of the manager's own, keyed by the
// database's tenant and name (barrierKey), never in the seal subsystem's
// tenant registry: a database named like a tenant would otherwise resolve to
// that tenant's barrier, so sealing or reading the status of one's own
// database would seal or describe another tenant's barrier. Two tenants may
// each hold a database of one name, and each has a barrier of its own.
type DatabaseBarrierManager struct {
	logger   *slog.Logger
	registry *seal.BarrierRegistry

	// holderMu guards holderDeps, which SetHolderDeps may set after
	// construction.
	holderMu   sync.Mutex
	holderDeps *ceremony.HolderDeps
	// holders is the holder authority of every Shamir database barrier,
	// keyed by barrierKey.
	holders *ceremony.ScopedCeremonyRegistry
	// auditTrail is the compliance trail every database barrier records its
	// events on, keyed by the database's tenant (WithBarrierAuditTrail).
	auditTrail audit.AuditLogger
	// strategies resolves a barrier mode to a sealing strategy before the
	// built-in passphrase default (WithBarrierStrategyRegistry). Nil resolves
	// only the built-in modes.
	strategies seal.StrategyRegistry
	// keyProvider releases the key of a barrier whose configuration names a
	// key reference, to this node, nodeID (WithBarrierKeyProvider). Never nil.
	keyProvider seal.BarrierKeyProvider
	nodeID      string

	// keyedMu guards keyed, the barriers with a key reference by barrierKey.
	keyedMu sync.Mutex
	keyed   map[string]*keyedBarrier
	// owners orders each barrier's owner seals and unseals, and ownerSeals is
	// the node's system store that records them (owner_seal.go).
	owners     ownerLocks
	ownerSeals seal.StorageBackend
	// nodeSealed is set from a whole-node seal until the node barrier opens:
	// no barrier is opened unattended in between.
	nodeSealed atomic.Bool
	// refuses is the cluster seal's verdict (SetUnsealGate), nil without one.
	refuses atomic.Pointer[func(dbName, tenantID string) bool]
	// now is the clock of the unattended unseals.
	now func() time.Time
}

// BarrierManagerOption configures a DatabaseBarrierManager.
type BarrierManagerOption func(*DatabaseBarrierManager)

// WithBarrierStrategyRegistry makes the registry the place a database barrier's
// mode is resolved to a sealing strategy, the seam the system and tenant
// barriers already have: a composer registers a hardware strategy under a name
// (go-xkms: tpm2, pkcs11, a cloud KMS) and a database whose barrier mode names
// it is sealed by that device. A mode the registry does not hold falls back to
// the built-in strategy for passphrase, and is refused with
// UnsupportedBarrierStrategyError for any other. Shamir is not resolved here:
// its custody is the holder authority. Nil keeps the built-in modes only.
func WithBarrierStrategyRegistry(reg seal.StrategyRegistry) BarrierManagerOption {
	return func(m *DatabaseBarrierManager) { m.strategies = reg }
}

// WithBarrierKeyProvider makes provider the place the key of a barrier whose
// configuration names a key reference comes from, asked as node nodeID. Nil
// keeps the software provider over the strategy registry, which honors no key
// reference (seal.NewBarrierKeyProvider).
func WithBarrierKeyProvider(provider seal.BarrierKeyProvider, nodeID string) BarrierManagerOption {
	return func(m *DatabaseBarrierManager) { m.keyProvider, m.nodeID = provider, nodeID }
}

// strategyFor resolves mode, with the empty mode meaning passphrase, to the
// sealing strategy of a database barrier.
func (m *DatabaseBarrierManager) strategyFor(dbName, mode string) (seal.SealingStrategy, error) {
	if mode == "" {
		mode = BarrierModePassphrase
	}
	if m.strategies != nil {
		if factory, err := m.strategies.LookupFactory(seal.StrategyID(mode)); err == nil {
			strategy, ferr := factory()
			if ferr != nil {
				return nil, &BarrierCreateError{Name: dbName, Err: ferr}
			}
			return strategy, nil
		}
	}
	if mode == BarrierModePassphrase {
		// NewDeferredSoftwareStrategy defers passphrase binding to each
		// Seal/Unseal call (it reads Credentials.Secret at call time instead of
		// baking a passphrase into the strategy at construction), matching the
		// canonical software/passphrase factory in pkg/seal/strategy_registry.go.
		// A bound strategy (seal.NewSoftwareStrategy(creds.Secret)) would ignore
		// the creds argument passed to every later UnsealDatabase call in favor
		// of whatever passphrase happened to be given here at create time, which
		// would make wrong-secret unseal attempts succeed for the lifetime of the
		// process and RegisterBarrier's re-open path unable to unseal at all
		// (it has no real passphrase to bind at Open time).
		return seal.NewDeferredSoftwareStrategy(), nil
	}
	return nil, &UnsupportedBarrierStrategyError{Mode: mode}
}

// SupportsMode reports whether a database barrier can be created in mode: one
// of the built-in modes, or a strategy the registry holds.
func (m *DatabaseBarrierManager) SupportsMode(mode string) bool {
	if mode == "" || mode == BarrierModePassphrase || mode == BarrierModeShamir {
		return true
	}
	if m.strategies == nil {
		return false
	}
	_, err := m.strategies.LookupFactory(seal.StrategyID(mode))
	return err == nil
}

// WithBarrierAuditTrail records the events of every database barrier the
// manager builds -- initialize, unseal, seal, quorum-complete and the rest --
// on sink, the node's compliance trail, keyed by the database's tenant and
// naming the database (seal.NewComplianceAuditLogger). Nil records nothing.
func WithBarrierAuditTrail(sink audit.AuditLogger) BarrierManagerOption {
	return func(m *DatabaseBarrierManager) { m.auditTrail = sink }
}

// NewDatabaseBarrierManager creates a DatabaseBarrierManager whose barriers
// live in a registry of its own over system, the node's system barrier.
func NewDatabaseBarrierManager(logger *slog.Logger, system *seal.StorageBarrier, opts ...BarrierManagerOption) (*DatabaseBarrierManager, error) {
	registry, err := seal.NewBarrierRegistry(logger, system)
	if err != nil {
		return nil, err
	}
	m := &DatabaseBarrierManager{
		logger:   logger,
		registry: registry,
		holders:  ceremony.NewScopedCeremonyRegistry(),

		keyed:      make(map[string]*keyedBarrier),
		ownerSeals: system,
		now:        time.Now,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(m)
		}
	}
	if m.keyProvider == nil {
		m.keyProvider = seal.NewBarrierKeyProvider(m.strategies)
	}
	registry.Attach(seal.WithTenantUnsealGate(m.staysSealed))
	system.OnUnsealed(m.nodeUnsealed)
	return m, nil
}

// barrierKey is the registry and holder key of dbName's barrier in tenantID:
// the database's tenant, then its name, so two tenants holding one name hold
// two barriers. A tenant ID never contains a '/' (the tenant package refuses
// one), so the first '/' splits the key back (splitBarrierKey).
func barrierKey(dbName, tenantID string) string {
	return tenantid.Normalize(tenantID) + "/" + dbName
}

// splitBarrierKey returns the database name and tenant barrierKey joined.
func splitBarrierKey(key string) (dbName, tenantID string) {
	tenantID, dbName, _ = strings.Cut(key, "/")
	return dbName, tenantID
}

// barrierConfig is the BarrierConfig of dbName's barrier in tenantID: its
// root-key path, and its trail on the compliance audit.
func (m *DatabaseBarrierManager) barrierConfig(dbName, tenantID string) seal.BarrierConfig {
	cfg := seal.BarrierConfig{
		RootKeyPath: "db/" + dbName + "/root-key",
		AuditLogger: seal.NewComplianceAuditLogger(m.auditTrail, tenantID, seal.DatabaseBarrierAuditName(tenantID, dbName)),
	}
	// A database barrier drains its stores within the node's
	// seal.drain_timeout: the system barrier's resolved bound.
	if system := m.registry.SystemBarrier(); system != nil {
		cfg.SealDrainTimeout = system.Config().SealDrainTimeout
	}
	return cfg
}

// EnsureBarrier creates and initializes an encryption barrier for the
// named database when cfg.Enabled is true. The barrier is registered as
// a tenant in the underlying registry and immediately initialized with
// the provided credentials.
//
// If cfg is nil or cfg.Enabled is false, the method returns nil without
// creating a barrier.
//
// A shamir barrier is registered but not initialized: it takes no
// credentials, and its share holders are enrolled and its custody
// initialized afterwards (InitializeShamir). tenantID is the database's
// tenant, in which its holders' certificates are issued.
//
// A barrier with a key reference takes no credentials: its key is released by
// the key provider (WithBarrierKeyProvider), and one supplied is refused with
// *ProviderBarrierKeyRefusedError. A key reference with a built-in strategy,
// Shamir included, is refused with *seal.KeyRefNotHonoredError. Neither
// refusal registers a barrier or makes a key.
func (m *DatabaseBarrierManager) EnsureBarrier(
	ctx context.Context,
	dbName, tenantID string,
	cfg *DatabaseBarrierConfig,
	storage seal.StorageBackend,
	creds seal.Credentials,
) error {
	if cfg == nil || !cfg.Enabled {
		return nil
	}
	if err := checkBarrierKeyRef(dbName, tenantID, cfg); err != nil {
		return err
	}
	if isShamir(cfg) {
		if creds.Secret != nil {
			return &ShamirSecretNotAllowedError{Name: dbName}
		}
		return m.registerShamir(ctx, dbName, tenantID, cfg, storage)
	}
	if cfg.KeyRef != "" {
		if creds.Secret != nil {
			return &ProviderBarrierKeyRefusedError{Name: dbName}
		}
		return m.ensureKeyed(ctx, dbName, tenantID, cfg, storage)
	}
	strategy, err := m.strategyFor(dbName, cfg.Mode)
	if err != nil {
		return err
	}

	barrierCfg := m.barrierConfig(dbName, tenantID)
	key := barrierKey(dbName, tenantID)

	_, err = m.registry.RegisterTenant(ctx, key, storage, barrierCfg, strategy)
	if err != nil {
		return &BarrierCreateError{Name: dbName, Err: err}
	}

	if err := m.registry.InitializeTenant(ctx, key, creds); err != nil {
		return &BarrierCreateError{Name: dbName, Err: err}
	}

	m.logger.Info("database barrier initialized",
		slog.String("tenant", tenantid.Normalize(tenantID)),
		slog.String("database", dbName))

	return nil
}

// RegisterBarrier registers a barrier for the named database without
// initializing it. This is used by Manager.Open for databases that
// already have barrier metadata on disk — the barrier starts sealed
// and must be explicitly unsealed via UnsealDatabase.
//
// A barrier with a key reference is registered without asking the key
// provider, which may be down: the database opens sealed, and the unattended
// unseal opens it (Manager.UnsealUnattended). A key reference with a built-in
// strategy is refused as EnsureBarrier refuses it.
//
// Returns nil if cfg is nil or not enabled.
func (m *DatabaseBarrierManager) RegisterBarrier(
	dbName, tenantID string,
	cfg *DatabaseBarrierConfig,
	storage seal.StorageBackend,
) error {
	if cfg == nil || !cfg.Enabled {
		return nil
	}
	if err := checkBarrierKeyRef(dbName, tenantID, cfg); err != nil {
		return err
	}
	if cfg.KeyRef != "" {
		_, err := m.registerKeyed(context.Background(), dbName, tenantID, cfg, storage)
		return err
	}
	if isShamir(cfg) {
		// A shamir barrier reopens under its holders' authority, sealed;
		// a quorum of them unseals it.
		return m.registerShamir(context.Background(), dbName, tenantID, cfg, storage)
	}

	// RegisterBarrier never has the real passphrase (the database is only
	// being re-opened, not created), so a passphrase strategy must read
	// Credentials.Secret from the later UnsealDatabase call rather than binding
	// one now; strategyFor returns that deferred strategy.
	strategy, err := m.strategyFor(dbName, cfg.Mode)
	if err != nil {
		return err
	}

	barrierCfg := m.barrierConfig(dbName, tenantID)

	// RegisterBarrier always supplies a real backend, so the pool path
	// is never engaged here. context.Background is sufficient because
	// RegisterTenant only consults ctx on the pool path.
	_, err = m.registry.RegisterTenant(context.Background(), barrierKey(dbName, tenantID), storage, barrierCfg, strategy)
	if err != nil {
		return &BarrierCreateError{Name: dbName, Err: err}
	}

	m.logger.Info("database barrier registered (sealed)",
		slog.String("tenant", tenantid.Normalize(tenantID)),
		slog.String("database", dbName))

	return nil
}

// checkBarrierKeyRef refuses a key reference named with a strategy that is
// bound to none -- passphrase, Shamir and the other built-in ones -- before
// either is dispatched on: ignored, it would leave the owner with a barrier
// the reference does not protect.
func checkBarrierKeyRef(dbName, tenantID string, cfg *DatabaseBarrierConfig) error {
	barrier := string(clusterseal.DatabaseBarrier(tenantid.Normalize(tenantID), dbName))
	return seal.CheckKeyRef(barrier, seal.StrategyID(barrierMode(cfg)), cfg.KeyRef)
}

// registerKeyed registers, sealed, the barrier of a configuration that names
// a key reference. The provider is not asked.
func (m *DatabaseBarrierManager) registerKeyed(ctx context.Context, dbName, tenantID string, cfg *DatabaseBarrierConfig, storage seal.StorageBackend) (*keyedBarrier, error) {
	k := &keyedBarrier{name: dbName, tenantID: tenantID, strategy: seal.StrategyID(barrierMode(cfg)), keyRef: cfg.KeyRef}
	key := barrierKey(dbName, tenantID)
	if _, err := m.registry.RegisterTenant(ctx, key, storage, m.barrierConfig(dbName, tenantID), &providerStrategy{mgr: m, barrier: k}); err != nil {
		return nil, &BarrierCreateError{Name: dbName, Err: err}
	}
	m.keyedMu.Lock()
	m.keyed[key] = k
	m.keyedMu.Unlock()
	m.logger.Info("database barrier with a key reference registered (sealed)",
		slog.String("tenant", tenantid.Normalize(tenantID)),
		slog.String("database", dbName))
	return k, nil
}

// ensureKeyed creates the barrier of a configuration that names a key
// reference: the provider releases the strategy that seals its new root key.
// A create that fails leaves no barrier.
func (m *DatabaseBarrierManager) ensureKeyed(ctx context.Context, dbName, tenantID string, cfg *DatabaseBarrierConfig, storage seal.StorageBackend) error {
	// A record a dropped database of this name left would keep the new one
	// sealed after its first restart.
	if err := m.forgetOwnerSeal(ctx, dbName, tenantID); err != nil {
		return &BarrierCreateError{Name: dbName, Err: err}
	}
	k, err := m.registerKeyed(ctx, dbName, tenantID, cfg, storage)
	if err != nil {
		return err
	}
	attempt := k.ask(m.now())
	strategy, err := m.releaseKey(ctx, k, attempt)
	if err == nil {
		if err = m.registry.InitializeTenantWithStrategy(ctx, barrierKey(dbName, tenantID), strategy, seal.Credentials{}); err != nil {
			err = m.keyUseFailure(k, attempt, err)
		}
	}
	if err != nil {
		if rerr := m.RemoveBarrier(dbName, tenantID); rerr != nil {
			m.logger.Warn("database barrier of a failed create was not removed",
				slog.String("database", dbName), slog.Any("error", rerr))
		}
		return &BarrierCreateError{Name: dbName, Err: err}
	}
	m.logger.Info("database barrier initialized by its key provider",
		slog.String("tenant", tenantid.Normalize(tenantID)),
		slog.String("database", dbName))
	return nil
}

// releaseKey asks the key provider for the strategy that seals k's key on
// this node, as the request attempt, and records how it ended. The strategy
// is the one the barrier's configuration names, keeps the key in protected
// memory and takes no credential from a caller; anything else is refused. An
// answer that is none of the provider outcomes is returned as it is and
// recorded nowhere.
func (m *DatabaseBarrierManager) releaseKey(ctx context.Context, k *keyedBarrier, attempt keyAttempt) (seal.SealingStrategy, error) {
	req := seal.BarrierKeyRequest{
		Barrier:    k.barrier(),
		NodeID:     m.nodeID,
		StrategyID: k.strategy,
		KeyRef:     k.keyRef,
		Epoch:      1,
	}
	resolved, err := m.keyProvider.BarrierStrategy(ctx, req)
	if err != nil {
		return nil, m.keyUseFailure(k, attempt, err)
	}
	if resolved.Strategy == nil {
		return nil, &UnsupportedBarrierStrategyError{Mode: string(k.strategy)}
	}
	if err := resolved.CheckProtected(req); err != nil {
		return nil, err
	}
	if resolved.Strategy.ID() != k.strategy || resolved.Credential != seal.CredentialNone {
		k.answer(attempt, seal.BarrierKeyRefused, seal.CustodyNone)
		return nil, &seal.KeyRefNotHonoredError{Barrier: req.Barrier, Strategy: k.strategy}
	}
	k.answer(attempt, seal.BarrierKeyReleased, resolved.Custody)
	return resolved.Strategy, nil
}

// barrier is the name the provider knows k by: "database/<tenant>/<database>".
func (k *keyedBarrier) barrier() string {
	return string(clusterseal.DatabaseBarrier(tenantid.Normalize(k.tenantID), k.name))
}

// keyUseFailure is what a caller sees of err, which the provider answered, or
// the strategy it released answered in use. A refusal or an unavailable
// provider is recorded for the request attempt and becomes a fresh error
// naming only the outcome and the barrier: the provider's reason and the
// cause of an outage go to this node's log. Any other failure is returned as
// it is.
func (m *DatabaseBarrierManager) keyUseFailure(k *keyedBarrier, attempt keyAttempt, err error) error {
	outcome, ok := seal.BarrierKeyOutcomeOf(err)
	if !ok {
		return err
	}
	k.answer(attempt, outcome, seal.CustodyNone)
	barrier := k.barrier()
	var refused *seal.BarrierKeyRefusedError
	if errors.As(err, &refused) {
		m.logger.Warn("database barrier key release refused",
			slog.String("barrier", barrier), slog.String("reason", refused.Reason), slog.Any("error", err))
		return &seal.BarrierKeyRefusedError{Barrier: barrier}
	}
	var cause error
	var down *seal.BarrierKeyUnavailableError
	if errors.As(err, &down) {
		cause = down.Err
	}
	m.logger.Warn("database barrier key provider unavailable",
		slog.String("barrier", barrier), slog.Any("error", err), slog.Any("cause", cause))
	return &seal.BarrierKeyUnavailableError{Barrier: barrier}
}

// GetBarrier returns the BarrierEncryptor for the named database of tenantID.
// The returned encryptor wraps the EpochBarrier from the StorageBarrier,
// providing Encrypt/Decrypt/IsSealed for transparent data encryption, and
// exposes the StorageBarrier's quiesce gate, so a BarrierBackend over it
// holds a lease the database seal drains.
// Returns nil if the database is not registered in the barrier registry.
func (m *DatabaseBarrierManager) GetBarrier(dbName, tenantID string) BarrierEncryptor {
	tb, err := m.registry.GetTenant(barrierKey(dbName, tenantID))
	if err != nil {
		return nil
	}
	sb := tb.Barrier()
	return gatedEncryptor{BarrierEncryptor: sb.EpochBarrier(), gate: sb.Quiesce()}
}

// gatedEncryptor is a database barrier's encryptor together with its
// StorageBarrier's quiesce gate.
type gatedEncryptor struct {
	BarrierEncryptor
	gate *quiesce.Gate
}

// Quiesce returns the gate the database barrier's seal closes and drains.
func (g gatedEncryptor) Quiesce() *quiesce.Gate { return g.gate }

// SealDatabase seals the encryption barrier for the named database of
// tenantID, blocking all further encrypted storage operations until the
// barrier is unsealed.
func (m *DatabaseBarrierManager) SealDatabase(dbName, tenantID string) error {
	// A Shamir barrier is sealed by a quorum of its holders, never by one
	// caller, as the system barrier is.
	if m.RequiresQuorum(dbName, tenantID) {
		return &BarrierSealError{Name: dbName, Err: seal.ErrShamirBarrierRequiresQuorum}
	}
	return m.SealAuthorized(dbName, tenantID)
}

// SealAll seals every database barrier this manager holds -- the database
// half of a whole-node seal -- leaving the shared system barrier to the
// node's own registry. It records, under the registry's lock, the
// system-managed database barriers it moves from unsealed to sealed as the
// node seal's to bring back when the system barrier unseals; an
// owner-managed (passphrase) or Shamir barrier is never brought back, and a
// barrier already sealed -- by its owner, its quorum or its cluster seal
// record -- stays the way it was sealed (seal.BarrierRegistry.SealTenants).
//
// Until the node barrier opens again no barrier is opened unattended.
func (m *DatabaseBarrierManager) SealAll() error {
	m.nodeSealed.Store(true)
	return m.registry.SealTenants()
}

// SetUnsealGate makes the node unseal leave sealed every database for which
// refuses reports true -- the composer passes the cluster seal's verdict on
// the database's record -- as seal.WithTenantUnsealGate does for tenants.
// refuses is asked with the database's name and tenant. A database its owner
// sealed on this node stays sealed whatever refuses reports.
func (m *DatabaseBarrierManager) SetUnsealGate(refuses func(dbName, tenantID string) bool) {
	m.refuses.Store(&refuses)
}

// UnsealRefused reports whether the node unseal would leave the named
// database of tenantID sealed because the unseal gate refuses it
// (SetUnsealGate) or its owner sealed it on this node.
func (m *DatabaseBarrierManager) UnsealRefused(dbName, tenantID string) bool {
	return m.registry.TenantUnsealRefused(barrierKey(dbName, tenantID))
}

// PendingUnseals returns the databases the last node seal sealed whose
// unseal with the node barrier has not succeeded, each with the error of its
// last attempt (seal.BarrierRegistry.PendingTenantUnseals), keyed by
// "<tenant>/<database>".
func (m *DatabaseBarrierManager) PendingUnseals() map[string]error {
	return m.registry.PendingTenantUnseals()
}

// RequiresQuorum reports whether the barrier of tenantID's dbName is sealed
// only by a quorum of its share holders (a Shamir barrier), not by one
// caller.
func (m *DatabaseBarrierManager) RequiresQuorum(dbName, tenantID string) bool {
	_, ok := m.holders.Get(barrierKey(dbName, tenantID))
	return ok
}

// SealAuthorized seals the barrier of tenantID's dbName whatever its
// strategy. Its callers carry the authority themselves: a completed holder
// quorum, or the cluster seal record a node enforces. A single caller seals
// through SealDatabase.
func (m *DatabaseBarrierManager) SealAuthorized(dbName, tenantID string) error {
	if err := m.registry.SealTenant(barrierKey(dbName, tenantID)); err != nil {
		return &BarrierSealError{Name: dbName, Err: err}
	}
	m.logger.Info("database barrier sealed",
		slog.String("tenant", tenantid.Normalize(tenantID)),
		slog.String("database", dbName))
	return nil
}

// UnsealDatabase unseals the encryption barrier for the named database of
// tenantID, restoring access to its encrypted storage, and removes its
// owner-seal record: the caller holds the owner's authority. If the record
// cannot be removed the barrier is sealed again and the call fails.
//
// A barrier with a key reference is opened by asking the key provider again;
// it takes no credential, and one supplied is refused with
// *ProviderBarrierKeyRefusedError, the barrier untouched.
func (m *DatabaseBarrierManager) UnsealDatabase(
	ctx context.Context,
	dbName, tenantID string,
	creds seal.Credentials,
) error {
	key := barrierKey(dbName, tenantID)
	unseal := func() error { return m.registry.UnsealTenant(ctx, key, creds) }
	k := m.keyedBarrierOf(key)
	if k != nil {
		if creds.Secret != nil {
			return &ProviderBarrierKeyRefusedError{Name: dbName}
		}
		if st, err := m.registry.TenantStatus(key); err == nil && !st.Sealed {
			return &BarrierUnsealError{Name: dbName, Err: seal.ErrAlreadyUnsealed}
		}
		// Asked before the owner lock is taken: a provider that does not
		// answer never holds up a seal.
		attempt := k.ask(m.now())
		strategy, err := m.releaseKey(ctx, k, attempt)
		if err != nil {
			return &BarrierUnsealError{Name: dbName, Err: err}
		}
		unseal = func() error {
			if err := m.registry.UnsealTenantWithStrategy(ctx, key, strategy, seal.Credentials{}); err != nil {
				return m.keyUseFailure(k, attempt, err)
			}
			return nil
		}
	}
	defer m.owners.lock(key)()
	if err := unseal(); err != nil {
		return &BarrierUnsealError{Name: dbName, Err: err}
	}
	if err := m.clearOwnerSeal(ctx, key); err != nil {
		return &BarrierUnsealError{Name: dbName, Err: err}
	}
	if k != nil {
		k.retryNow()
	}
	m.logger.Info("database barrier unsealed",
		slog.String("tenant", tenantid.Normalize(tenantID)),
		slog.String("database", dbName))
	return nil
}

// BarrierStatus is a database barrier's status.
type BarrierStatus struct {
	*seal.BarrierStatus
	// KeyProvider is how this node's last request to the key provider ended,
	// nil for a barrier with no key reference and until the first request. Its
	// outcome is "owner-seal-unreadable" while the barrier stays sealed
	// because the record of its owner's seal cannot be read.
	KeyProvider *tenant.BarrierKeyProviderStatus `json:"key_provider,omitempty"`
}

// BarrierStatus returns the current status of the encryption barrier
// for the named database of tenantID.
func (m *DatabaseBarrierManager) BarrierStatus(dbName, tenantID string) (*BarrierStatus, error) {
	key := barrierKey(dbName, tenantID)
	st, err := m.registry.TenantStatus(key)
	if err != nil {
		return nil, err
	}
	out := &BarrierStatus{BarrierStatus: st}
	k := m.keyedBarrierOf(key)
	if k == nil {
		return out, nil
	}
	out.KeyProvider = k.status()
	// On a sealed node no record can be read, and the node's own status says
	// why.
	if !st.Sealed || m.registry.SystemBarrier().IsSealed() {
		return out, nil
	}
	if _, err := m.ownerSealed(context.Background(), key); err != nil {
		if out.KeyProvider == nil {
			out.KeyProvider = &tenant.BarrierKeyProviderStatus{}
		}
		out.KeyProvider.Outcome = ownerSealUnreadable
	}
	return out, nil
}

// RemoveBarrier seals and removes the encryption barrier for the named
// database of tenantID. The barrier is closed and unregistered from the
// registry.
func (m *DatabaseBarrierManager) RemoveBarrier(dbName, tenantID string) error {
	key := barrierKey(dbName, tenantID)
	// A Shamir barrier's holder authority goes with it: every envelope still
	// held for its holders and every pending challenge is destroyed.
	m.holders.Delete(key)
	m.keyedMu.Lock()
	delete(m.keyed, key)
	m.keyedMu.Unlock()
	if err := m.registry.RemoveTenant(key); err != nil {
		return err
	}
	m.logger.Info("database barrier removed",
		slog.String("tenant", tenantid.Normalize(tenantID)),
		slog.String("database", dbName))
	return nil
}

// providerStrategy is the strategy a barrier with a key reference is
// registered with. Its ID is the configured mode, known without the provider,
// which it asks only to unseal: a node opens its databases while the provider
// is down.
type providerStrategy struct {
	mgr     *DatabaseBarrierManager
	barrier *keyedBarrier
	// released is the strategy of the last release through this one.
	released atomic.Pointer[seal.SealingStrategy]
}

// ID implements seal.SealingStrategy.
func (p *providerStrategy) ID() seal.StrategyID { return p.barrier.strategy }

// Available implements seal.SealingStrategy. Whether the provider answers is
// known only when it is asked.
func (p *providerStrategy) Available() bool { return true }

// HardwareBacked implements seal.SealingStrategy: the key is wrapped outside
// this node, by the device or service the reference names.
func (p *providerStrategy) HardwareBacked() bool { return true }

// SealRootKey implements seal.SealingStrategy. A key is made only under a
// strategy the provider released, never under this one.
func (p *providerStrategy) SealRootKey(context.Context, []byte, seal.Credentials) (*seal.SealedRootKey, error) {
	return nil, &seal.KeyRefNotHonoredError{Barrier: p.barrier.barrier(), Strategy: p.barrier.strategy}
}

// UnsealRootKey implements seal.SealingStrategy.
func (p *providerStrategy) UnsealRootKey(ctx context.Context, sealed *seal.SealedRootKey, _ seal.Credentials) ([]byte, error) {
	attempt := p.barrier.ask(p.mgr.now())
	strategy, err := p.mgr.releaseKey(ctx, p.barrier, attempt)
	if err != nil {
		return nil, err
	}
	key, err := strategy.UnsealRootKey(ctx, sealed, seal.Credentials{})
	if err != nil {
		return nil, p.mgr.keyUseFailure(p.barrier, attempt, err)
	}
	p.released.Store(&strategy)
	return key, nil
}

// BarrierEncryptor implements seal.SealingStrategy with that of the strategy
// UnsealRootKey was released.
func (p *providerStrategy) BarrierEncryptor(ctx context.Context, rootKey []byte) (seal.SymmetricEncrypter, error) {
	strategy := p.released.Load()
	if strategy == nil {
		return nil, nil
	}
	return (*strategy).BarrierEncryptor(ctx, rootKey)
}

// Close implements seal.SealingStrategy. The released strategy is the
// provider's.
func (p *providerStrategy) Close() error { return nil }

// ---------------------------------------------------------------------------
// Typed errors
// ---------------------------------------------------------------------------

// ProviderBarrierKeyRefusedError is returned when a key or passphrase is
// supplied for a database barrier whose configuration names a key reference:
// its key comes from the key provider alone.
type ProviderBarrierKeyRefusedError struct {
	// Name is the database.
	Name string
}

// Error returns a human-readable description.
func (e *ProviderBarrierKeyRefusedError) Error() string {
	return fmt.Sprintf("database: the barrier of database %s is unsealed by its key provider and takes no key",
		strconv.Quote(e.Name))
}

// BarrierCreateError is returned when creating or initializing a database
// barrier fails.
type BarrierCreateError struct {
	Name string
	Err  error
}

// Error returns a human-readable description of the barrier creation failure.
func (e *BarrierCreateError) Error() string {
	return fmt.Sprintf("database: failed to create barrier for database %s: %s",
		strconv.Quote(e.Name), e.Err.Error())
}

// Unwrap returns the underlying error for use with errors.Is and errors.As.
func (e *BarrierCreateError) Unwrap() error {
	return e.Err
}

// BarrierSealError is returned when sealing a database barrier fails.
type BarrierSealError struct {
	Name string
	Err  error
}

// Error returns a human-readable description of the barrier seal failure.
func (e *BarrierSealError) Error() string {
	return fmt.Sprintf("database: failed to seal barrier for database %s: %s",
		strconv.Quote(e.Name), e.Err.Error())
}

// Unwrap returns the underlying error for use with errors.Is and errors.As.
func (e *BarrierSealError) Unwrap() error {
	return e.Err
}

// BarrierUnsealError is returned when unsealing a database barrier fails.
type BarrierUnsealError struct {
	Name string
	Err  error
}

// Error returns a human-readable description of the barrier unseal failure.
func (e *BarrierUnsealError) Error() string {
	return fmt.Sprintf("database: failed to unseal barrier for database %s: %s",
		strconv.Quote(e.Name), e.Err.Error())
}

// Unwrap returns the underlying error for use with errors.Is and errors.As.
func (e *BarrierUnsealError) Unwrap() error {
	return e.Err
}
