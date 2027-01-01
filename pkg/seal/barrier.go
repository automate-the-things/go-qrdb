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

package seal

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	quicraftseal "github.com/jeremyhahn/go-quicraft/pkg/seal"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// stateSealed and stateUnsealed are the two possible states for the barrier.
const (
	stateSealed   int32 = 0
	stateUnsealed int32 = 1
)

// metadataPathSuffix is appended to the configured RootKeyPath to form the
// storage key under which non-secret barrier metadata (e.g. the
// initialization timestamp) is persisted. It must be a SIBLING of the root key
// (a "." suffix), never a child ("/meta"): a child key nests metadata under the
// root key's own value path, which a filesystem-backed KV cannot represent
// (the same path would be both a file holding the root key and a directory
// holding the metadata). The metadata blob is stored in plaintext alongside the
// sealed root key envelope; it carries no key material.
const metadataPathSuffix = ".meta"

// barrierMetadata is the non-secret, persisted barrier metadata. It is
// serialised as plaintext JSON to the metadata path so that warm-boot
// callers can recover state (notably InitializedAt) that is not embedded in
// the sealed root key envelope.
type barrierMetadata struct {
	// InitializedAt is the UTC timestamp at which the barrier was first
	// initialized. Zero means never initialized.
	InitializedAt time.Time `json:"initialized_at"`
}

// metadataPath returns the storage key for the barrier's persisted metadata.
func (b *StorageBarrier) metadataPath() string {
	return b.config.RootKeyPath + metadataPathSuffix
}

// persistMetadata writes the barrier metadata blob to the underlying backend
// in plaintext. The metadata contains no secret material.
func (b *StorageBarrier) persistMetadata(ctx context.Context, meta barrierMetadata) error {
	blob, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	return b.base.Put(ctx, b.metadataPath(), blob)
}

// persistMissingMetadata writes the barrier metadata blob unless the store
// already holds one, so it never replaces the time an initializer recorded.
func (b *StorageBarrier) persistMissingMetadata(ctx context.Context, meta barrierMetadata) error {
	blob, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	_, err = b.base.PutIfAbsent(ctx, b.metadataPath(), blob)
	return err
}

// loadInitializedAt reads the persisted initialization timestamp from the
// metadata blob, returning the zero time when no metadata is present. A
// missing metadata blob (ErrSecretNotFound or a nil value from backends that
// signal "missing" that way) is not an error: pre-metadata barriers simply
// have no persisted timestamp.
func (b *StorageBarrier) loadInitializedAt(ctx context.Context) (time.Time, error) {
	blob, err := b.base.Get(ctx, b.metadataPath())
	if err != nil {
		if errors.Is(err, ErrSecretNotFound) {
			return time.Time{}, nil
		}
		return time.Time{}, err
	}
	if blob == nil {
		return time.Time{}, nil
	}
	var meta barrierMetadata
	if jsonErr := json.Unmarshal(blob, &meta); jsonErr != nil {
		return time.Time{}, jsonErr
	}
	return meta.InitializedAt, nil
}

// persistedRootKeyBlob reads the persisted root-key blob, returning
// ErrNotInitialized when none exists. A missing blob reads as
// ErrSecretNotFound from MemoryBackend but as (nil, nil) from PebbleStorage
// via StorageAdapter; both are a barrier that was never initialized, not a
// corrupt one.
func (b *StorageBarrier) persistedRootKeyBlob(ctx context.Context) ([]byte, error) {
	blob, err := b.base.Get(ctx, b.config.RootKeyPath)
	if err != nil {
		if errors.Is(err, ErrSecretNotFound) {
			return nil, ErrNotInitialized
		}
		return nil, err
	}
	if blob == nil {
		return nil, ErrNotInitialized
	}
	return blob, nil
}

// Compile-time interface check.
var (
	_ StorageBackend        = (*StorageBarrier)(nil)
	_ kvstore.FencedCreator = (*StorageBarrier)(nil)
	_ guardedBatchBackend   = (*StorageBarrier)(nil)
)

// StorageBarrier wraps a StorageBackend with transparent authenticated
// encryption. All values are encrypted before being written to the
// underlying backend and decrypted on read. Keys remain in plaintext.
//
// Encryption is delegated to go-quicraft's EpochBarrier, which provides
// algorithm-agile AEAD with epoch-based key rotation, HKDF DEK derivation,
// and AEAD safety tracking (nonce reuse detection, byte limits).
//
// Hardware-backed strategies (TPM2, PKCS#11, cloud KMS) are supported
// through the EpochBarrier's hardware encryptor delegation.
//
// The barrier lifecycle is:
//  1. Initialize: generate root key, seal with best strategy, obtain encryptor
//  2. Unseal: load sealed root key, unseal, obtain encryptor
//  3. Seal: release encryptor, block further operations
type StorageBarrier struct {
	logger    *slog.Logger
	base      StorageBackend
	barrier   *quicraftseal.Barrier
	config    BarrierConfig
	prefOrder []StrategyID

	// shamirMu guards config.Shamir -- both the pointer itself (SetShamirConfig
	// reassigns it) and the ShamirConfig it points to (redistribute's rekey
	// path mutates Threshold/TotalShares on it in place). A tenant barrier
	// reconfigured to Shamir after `tenant create` (ReconfigureTenantShamir)
	// calls SetShamirConfig from the tenant service while a concurrent
	// Status() poll, quorum TTL lookup, or InitializeShamir read config.Shamir
	// with no lock of its own -- a genuine data race, not just a logical one,
	// caught by `go test -race`. All access MUST go through
	// shamirConfig/SetShamirConfig/updateShamirConfig below, never the field
	// directly, matching the existing strategiesMu convention for strategies.
	shamirMu sync.RWMutex

	// strategiesMu guards strategies. The map is mutated after construction by
	// ChangePassword, Rekey, updateSealedShamirParams, and
	// AdoptMigratedRootKey, while Status/Unseal/bestStrategy/Strategies/
	// ShamirStrategy used to read it with no lock of their own — a Status()
	// poll concurrent with any of those mutating operations is a genuine
	// concurrent map read/write (fatal, not just a race). All access to
	// strategies MUST go through the strategyByID/setStrategy accessors below,
	// or take strategiesMu directly (as Strategies() and bestStrategy() do for
	// a whole-map read); the field itself must never be read or written
	// directly outside of NewStorageBarrier (which owns it exclusively before
	// the barrier is published to any other goroutine).
	strategiesMu sync.RWMutex
	strategies   map[StrategyID]SealingStrategy

	// unsealedObservers run each time the barrier unseals (OnUnsealed).
	unsealedMu        sync.Mutex
	unsealedObservers []func(context.Context)

	// sealingObservers run once, synchronously, at the start of each call to
	// Seal, before the EpochBarrier zeroes the root key (OnSealing). A
	// failing observer is folded into Seal's returned error but never
	// prevents the wipe: see notifySealing.
	sealingMu        sync.Mutex
	sealingObservers []func(context.Context) error
	// sealing is, under sealingMu, the seal that has taken the observers
	// and not yet sealed the barrier, or nil. A Seal called while one runs
	// joins it -- waits for it and returns its error -- rather than running
	// the observers again after the first has wiped the key, so overlapping
	// callers make one transition; onSealingUnlessBegun refuses an observer
	// while it is set, since that seal would no longer call it.
	sealing *sealTransition

	// state: 0 = sealed, 1 = unsealed
	state atomic.Int32

	// quiesce admits the encrypted stores' flushes, durable writes and
	// compactions while unsealed; Seal closes and drains it before the
	// EpochBarrier zeroes the key, and an unseal reopens it.
	quiesce quiesce.Gate

	// activeStrategy is the strategy ID that sealed the root key.
	activeStrategy atomic.Value

	// persistedStrategyCache holds the strategy ID initializationRecord read
	// together with the metadata, for sealed-but-initialized barriers that
	// have not yet unsealed. atomic.Value stores StrategyID.
	persistedStrategyCache atomic.Value

	// initializedAt records when the barrier was first initialized. Used by
	// callers (notably the GUI's connection manager) to distinguish a never-
	// initialized barrier from a sealed-but-initialized one. atomic.Value
	// stores time.Time. Zero value means this process holds no time: the
	// barrier was never initialized, or its metadata is absent or unread.
	initializedAt atomic.Value

	// uninitializedRead is set when a read of the persisted root key and
	// metadata found neither, so InitializedCached can say "not initialized"
	// from memory; a non-zero initializedAt overrides it.
	uninitializedRead atomic.Bool

	// rolledBack is set once an initialization has failed and been rolled
	// back. The epoch barrier cannot return to uninitialized within the
	// process, so every later initialization answers ErrRestartRequired.
	rolledBack atomic.Bool

	// recordMu orders the withdrawal of a stored Shamir root key
	// (undoShamirKey) with what initializationRecord remembers: withdrawing
	// counts the withdrawals under way and withdrawals those ever begun, so a
	// read that spans any part of one remembers nothing.
	recordMu    sync.Mutex
	withdrawing int
	withdrawals uint64

	// distributor seals both key domains' shares to their holders (init,
	// recovery-key generation, rekey). Set via SetCeremonyDistributor.
	distributor CeremonyDistributor

	// epochPins is the set of epochs (uint64 -> struct{}) this barrier holds
	// one in-flight pin on, so that a WAL purge never drops a DEK its own
	// long-lived ciphertext still needs (see epoch_pins.go).
	epochPins sync.Map

	// rootKeyRewrap is held by every read-modify-write of the root-key blob
	// outside the state persister, from its read through its write to the
	// live barrier's adoption of what it wrote: ChangePassword,
	// recordShamirParams and AdoptMigratedRootKey. The state persister
	// go-quicraft calls from Rotate, PurgeEpochsBefore and its backoff write,
	// and a second ChangePassword, refuse with ErrRootKeyWriteInProgress
	// rather than wait while it is held. The persister holds the
	// EpochBarrier's write lock, and a holder adopting its state needs that
	// lock, so waiting there would deadlock; failing the persister instead is
	// go-quicraft's documented "nothing committed" path. recordShamirParams
	// and AdoptMigratedRootKey hold no barrier lock when they take it, so
	// they wait for it rather than refuse: each runs after shares or a
	// migrated keyspace are already committed. An unseal waits for it too and
	// holds it from its read of the blob through its adoption and the persist
	// Barrier.Unseal makes (see lockRootKeyForUnseal): an unseal that read the
	// blob a passphrase change was replacing and adopted it after the change
	// would have its persister write the revoked wrapper back. Lock order is
	// rootKeyRewrap, then the EpochBarrier's lock, for every holder; the
	// persister, the one path entered with the EpochBarrier's lock held,
	// never waits for rootKeyRewrap. Shared by pointer with the persister
	// closure built before the barrier.
	rootKeyRewrap *sync.Mutex

	// rootKeyAdopted is set once AdoptMigratedRootKey has written a migration
	// target's root key over this barrier's. This barrier's live state then
	// wraps a key the canonical blob no longer names, so the persister
	// refuses every later write of it with ErrRootKeyAdopted. Shared by
	// pointer with the persister closure, which reads it only while holding
	// rootKeyRewrap.
	rootKeyAdopted *atomic.Bool

	// id identifies this barrier within the process (see barrierIDs). Set
	// before the barrier is returned and never changed; never zero.
	id uint64

	// reopenedFrom is the id of the barrier whose canonical root-key blob
	// ReopenKeyed opened this one over, before that barrier adopted another
	// key: this barrier holds that barrier's own root key. An id rather than
	// a pointer, so a reopened barrier does not keep its source alive. Set
	// before the barrier is returned and never changed; zero for every other
	// barrier.
	reopenedFrom uint64

	// adoptedTarget is the id of the migration target whose root key
	// AdoptMigratedRootKey wrote over this barrier's; zero before any
	// adoption. Written only while rootKeyRewrap is held. A later adoption
	// of any other target is refused with ErrRootKeyAdopted: it would put a
	// superseded key back over the barrier that now serves the migrated one.
	adoptedTarget atomic.Uint64

	// recoverySlotHeld, when set, runs in GenerateRecoveryKeys once it holds
	// the recovery domain's redistribution slot, before it writes the
	// recovery keys. A test seam only: nil in production.
	recoverySlotHeld func()

	// rootKeyPersisting, when it points at a non-nil func, runs as the state
	// persister is entered, before it takes rootKeyRewrap. A test seam only:
	// it points at nil in production. Shared by pointer with the persister
	// closure.
	rootKeyPersisting *func()

	// rootKeyWritten, when set, runs between a guarded read-modify-write's
	// write of the root-key blob and the live barrier's adoption of the new
	// state. A test seam only: nil in production.
	rootKeyWritten func()

	// rootKeyUnsealing is set while an unseal holding rootKeyRewrap is inside
	// the EpochBarrier's Unseal, whose state persister then writes under the
	// unseal's hold of rootKeyRewrap instead of refusing for it. Shared by
	// pointer with the persister closure.
	rootKeyUnsealing *atomic.Bool

	// rootKeyUnsealWaiting, when set, runs when an unseal finds rootKeyRewrap
	// held, before it waits for it. A test seam only: nil in production.
	rootKeyUnsealWaiting func()

	// guardPlaintextDropped, when set, is handed each decrypted copy a
	// guarded write compared, once it has been wiped. A test seam only:
	// nil in production.
	guardPlaintextDropped func([]byte)

	// quorumState holds the share-holder quorum rounds and the holder
	// verifier (see quorum.go).
	quorumState
}

// NewStorageBarrier creates a new StorageBarrier that encrypts all values
// stored in base. At least one SealingStrategy must be provided.
//
// The EpochBarrier is configured with the deployment ID from the BarrierConfig.
// If DeploymentID is 0, the default epoch barrier config is used.
// barrierIDs numbers the barriers NewStorageBarrier makes in this process
// (StorageBarrier.id); the first is 1, so zero means "no barrier".
var barrierIDs atomic.Uint64

func NewStorageBarrier(
	logger *slog.Logger,
	base StorageBackend,
	config BarrierConfig,
	strategies ...SealingStrategy,
) (*StorageBarrier, error) {
	if len(strategies) == 0 {
		return nil, ErrNoAvailableStrategy
	}

	stratMap := make(map[StrategyID]SealingStrategy, len(strategies))
	for _, s := range strategies {
		stratMap[s.ID()] = s
	}

	// Strategy selection is explicit: the caller's PreferenceOrder is the
	// ordered candidate list. There is no implicit default preference order.
	prefOrder := config.PreferenceOrder

	epochConfig := quicraftseal.DefaultBarrierConfig(config.DeploymentID)
	if config.InvocationLimit != 0 {
		epochConfig.InvocationLimit = config.InvocationLimit
	}
	if config.RotationThreshold != 0 {
		epochConfig.RotationThreshold = config.RotationThreshold
	}
	if config.InvocationCounter != nil {
		epochConfig.InvocationCounter = config.InvocationCounter
	}
	if config.NonceTrackerProvider != nil {
		epochConfig.NonceTrackerProvider = config.NonceTrackerProvider
	}
	if config.AEADProvider != nil {
		epochConfig.AEADProvider = config.AEADProvider
	}

	// Epoch rotation must be durable BEFORE it takes effect. quicraft
	// activates a new epoch only after this persister returns nil, and
	// fails closed with ErrNoStatePersister when none is configured —
	// without it, every write made under the new epoch would be
	// permanently undecryptable after a restart, because the reloaded
	// blob would still name the old epoch and derive only its DEK.
	//
	// Custody of the blob is ours, not the consensus layer's: this writes
	// the canonical root-key record through the RAW base store, exactly as
	// Rekey and Migrate do. It must never route through the StorageBarrier
	// itself — the persister runs with the quicraft barrier lock held and
	// must not re-enter it, and the root-key blob is by definition the one
	// value that cannot be barrier-encrypted.
	rootKeyRewrap := new(sync.Mutex)
	rootKeyAdopted := new(atomic.Bool)
	rootKeyPersisting := new(func())
	rootKeyUnsealing := new(atomic.Bool)
	epochConfig.StatePersister = func(sealed *quicraftseal.SealedRootKey) error {
		if sealed == nil {
			return ErrNilSealedData
		}
		if hook := *rootKeyPersisting; hook != nil {
			hook()
		}
		// See StorageBarrier.rootKeyRewrap: a clone of the live state written
		// while a passphrase change is mid-flight would restore the revoked
		// wrapper, and blocking here would deadlock against its adoption.
		// An unseal holds rootKeyRewrap across the Barrier.Unseal that called
		// this, so its own persist proceeds under that hold.
		if rootKeyRewrap.TryLock() {
			defer rootKeyRewrap.Unlock()
		} else if !rootKeyUnsealing.Load() {
			return ErrRootKeyWriteInProgress
		}
		// Read only under rootKeyRewrap, which AdoptMigratedRootKey holds
		// across its write and the flag: read before the lock, an adoption
		// completing in between would let this write the pre-migration key
		// back over the migrated one.
		if rootKeyAdopted.Load() {
			return ErrRootKeyAdopted
		}
		blob, err := json.Marshal(sealed)
		if err != nil {
			return err
		}
		return base.Put(context.Background(), config.RootKeyPath, blob)
	}

	// The epoch config is assembled at runtime from the caller's BarrierConfig,
	// so an invalid algorithm (or a non-FIPS cipher under FIPS mode) is an
	// operator error to report, not a programmer error to panic on.
	epochBarrier, err := quicraftseal.NewBarrier(epochConfig)
	if err != nil {
		return nil, err
	}

	b := &StorageBarrier{
		id:                barrierIDs.Add(1),
		logger:            logger,
		base:              base,
		barrier:           epochBarrier,
		rootKeyRewrap:     rootKeyRewrap,
		rootKeyAdopted:    rootKeyAdopted,
		rootKeyPersisting: rootKeyPersisting,
		rootKeyUnsealing:  rootKeyUnsealing,
		config:            config,
		strategies:        stratMap,
		prefOrder:         prefOrder,
		quorumState:       quorumState{rounds: newQuorumRounds()},
	}
	// Start sealed (state = 0 is zero value).
	return b, nil
}

// Initialize generates a new root key, seals it with the best available
// strategy, stores the sealed blob in the backend, and transitions the
// barrier to the unsealed state via the EpochBarrier.
//
// This must be called exactly once for a new barrier. Subsequent calls
// return ErrAlreadyInitialized.
func (b *StorageBarrier) Initialize(ctx context.Context, creds Credentials) error {
	exists, err := b.base.Exists(ctx, b.config.RootKeyPath)
	if err != nil {
		return err
	}
	if exists {
		return ErrAlreadyInitialized
	}

	strategy, err := b.bestStrategy()
	if err != nil {
		emitAudit(b.config.AuditLogger, "initialize", "barrier", b.config.RootKeyPath,
			"deny", map[string]string{"error": err.Error()})
		return err
	}
	if err := refuseCredentialShamirInit(strategy); err != nil {
		return err
	}
	return b.initializeWithStrategy(ctx, strategy, creds)
}

// refuseCredentialShamirInit refuses to initialize a Shamir barrier through a
// credential entry point: it would have no wrapped key and no roster, and so
// could never be unsealed once sealed. InitializeShamir is the only way in.
func refuseCredentialShamirInit(strategy SealingStrategy) error {
	if strategy.ID() == StrategyShamir {
		return ErrShamirInitializeRequiresHolders
	}
	return nil
}

// initializeShamirKey initializes b under its registered Shamir strategy and
// leaves it unsealed with a fresh root key, ready for the caller to
// distribute. Only the holder paths (InitializeShamir and the encryption
// migration's Shamir mint) call it, and each distributes before returning.
func (b *StorageBarrier) initializeShamirKey(ctx context.Context) error {
	strategy := b.ShamirStrategy()
	if strategy == nil {
		return ErrShamirNotConfigured
	}
	exists, err := b.base.Exists(ctx, b.config.RootKeyPath)
	if err != nil {
		return err
	}
	if exists {
		return ErrAlreadyInitialized
	}
	return b.initializeWithStrategy(ctx, strategy, Credentials{})
}

// InitializeWithStrategy initializes the barrier using EXACTLY the supplied
// strategy, bypassing best-strategy preference selection. The strategy is
// registered under its ID (replacing any registration the barrier was
// constructed with under that ID) so a later Unseal resolves the persisted
// blob's strategy in-process. Like Initialize, it refuses an
// already-initialized barrier with ErrAlreadyInitialized.
//
// This is the seam that honors a tenant admin's explicit strategy choice at
// barrier init on a node where the barrier shell was pre-registered with
// the node's default strategy set (see
// tenant.TenantService.TenantBarrierInitWithStrategy) — without it the
// requested strategy was silently ignored and initialization ran against
// whatever the shell happened to carry.
func (b *StorageBarrier) InitializeWithStrategy(ctx context.Context, strategy SealingStrategy, creds Credentials) error {
	if strategy == nil {
		return ErrNoStrategySpecified
	}
	if err := refuseCredentialShamirInit(strategy); err != nil {
		return err
	}
	exists, err := b.base.Exists(ctx, b.config.RootKeyPath)
	if err != nil {
		return err
	}
	if exists {
		return ErrAlreadyInitialized
	}
	b.setStrategy(strategy.ID(), strategy)
	return b.initializeWithStrategy(ctx, strategy, creds)
}

// initializeWithStrategy is the shared initialization core: it delegates to
// the EpochBarrier with the chosen strategy, persists the sealed root key
// blob under an existence CAS and the metadata after it, and transitions to
// unsealed. Callers have already verified the barrier is uninitialized and
// chosen the strategy.
//
// On an error the barrier is sealed and holds no key (discardEpochKey), so it
// can be tried again in this process. When the root key was not stored, the
// next initialization is a fresh one. When it was -- the metadata write failed,
// or the store kept the root key and still reported an error -- the next
// initialization answers ErrAlreadyInitialized and Unseal opens the barrier
// with the same credentials. Such a stored root key is not deleted here:
// another barrier over the same store may already have unsealed with it. The
// exception is a Shamir root key, which no credentials open and no holder has
// a share of yet: undoShamirKey withdraws it.
func (b *StorageBarrier) initializeWithStrategy(ctx context.Context, strategy SealingStrategy, creds Credentials) error {
	if b.rolledBack.Load() {
		return ErrRestartRequired
	}
	// Delegate initialization to the EpochBarrier. It generates the root
	// key, derives the initial DEK, and seals the root key via the strategy.
	if err := b.barrier.Initialize(ctx, strategy, creds); err != nil {
		emitAudit(b.config.AuditLogger, "initialize", "barrier", b.config.RootKeyPath,
			"deny", map[string]string{"error": err.Error(), "strategy": string(strategy.ID())})
		return err
	}

	// Persist the sealed root key blob with an atomic compare-and-set on key
	// existence. The Exists fast-path above is advisory only; this CAS is the
	// authoritative guard against two concurrent initializers each generating
	// a root key and the second silently overwriting the first.
	sealed := b.barrier.SealedRootKeyData()
	blob, err := json.Marshal(sealed)
	if err != nil {
		b.discardEpochKey()
		return err
	}
	stored, err := b.base.PutIfAbsent(ctx, b.config.RootKeyPath, blob)
	if err != nil {
		// The store may have kept the root key all the same.
		b.uninitializedRead.Store(false)
		b.discardEpochKey()
		if strategy.ID() == StrategyShamir {
			return b.undoShamirKey(ctx, blob, false, err)
		}
		return err
	}
	if !stored {
		// Another initializer won the race. Discard this call's root key and
		// DEKs — the loser must not come up unsealed with a root key that was
		// never persisted.
		b.discardEpochKey()
		emitAudit(b.config.AuditLogger, "initialize", "barrier", b.config.RootKeyPath,
			"deny", map[string]string{"error": ErrAlreadyInitialized.Error(), "strategy": string(strategy.ID())})
		return ErrAlreadyInitialized
	}

	// The root key is stored, so the barrier is initialized from here on,
	// whatever happens to the metadata.
	b.activeStrategy.Store(strategy.ID())
	initAt := time.Now().UTC()
	b.initializedAt.Store(initAt)

	// Persist the initialization timestamp so that a warm-booted barrier
	// (a fresh StorageBarrier constructed over the same store) reports a
	// non-zero InitializedAt without having to unseal first. It is written
	// before the transition to unsealed, so a failed write never leaves the
	// barrier open behind an error.
	if err := b.persistMetadata(ctx, barrierMetadata{InitializedAt: initAt}); err != nil {
		b.discardEpochKey()
		emitAudit(b.config.AuditLogger, "initialize", "barrier", b.config.RootKeyPath,
			"deny", map[string]string{"error": err.Error(), "strategy": string(strategy.ID())})
		if strategy.ID() == StrategyShamir {
			return b.undoShamirKey(ctx, blob, true, err)
		}
		return err
	}

	// Transition to unsealed.
	b.markUnsealed()
	b.notifyUnsealed(ctx)

	emitAudit(b.config.AuditLogger, "initialize", "barrier", b.config.RootKeyPath,
		"allow", map[string]string{"strategy": string(strategy.ID())})

	b.logger.Info("barrier initialized",
		slog.String("strategy", string(strategy.ID())),
		slog.Bool("hardware_backed", strategy.HardwareBacked()))

	return nil
}

// discardEpochKey drops the root key and DEKs of an initialization that did
// not complete and returns the epoch barrier to uninitialized, so that this
// process can initialize it again or unseal it from the stored root key.
func (b *StorageBarrier) discardEpochKey() {
	if err := b.barrier.Seal(); err != nil {
		b.logger.Error("failed to seal epoch barrier after a failed initialization",
			slog.String("error", err.Error()))
	}
	if err := b.barrier.Reset(); err != nil {
		b.logger.Error("failed to reset epoch barrier after a failed initialization",
			slog.String("error", err.Error()))
	}
}

// Unseal loads the sealed root key blob from the backend, unseals it
// with the matching strategy via the EpochBarrier, and transitions
// the barrier to the unsealed state.
func (b *StorageBarrier) Unseal(ctx context.Context, creds Credentials) error {
	return b.unseal(ctx, nil, creds)
}

// UnsealWithStrategy unseals the barrier with exactly strategy rather than
// whichever strategy the barrier has registered under the persisted root
// key's strategy ID. It refuses a root key sealed by a different strategy
// with *UnsealStrategyMismatchError, and on success registers strategy under
// its ID, replacing any registration the barrier was constructed with, so a
// later rotation or reseal uses the strategy that unsealed it.
//
// This is the reattach seam for a tenant barrier whose strategy a key
// provider resolved at init (see tenant.TenantService.TenantBarrierUnseal):
// the shell a node registers on restart carries the node's default strategy
// set, which may lack that strategy or hold a differently configured one
// under the same ID.
func (b *StorageBarrier) UnsealWithStrategy(ctx context.Context, strategy SealingStrategy, creds Credentials) error {
	if strategy == nil {
		return ErrNoStrategySpecified
	}
	return b.unseal(ctx, strategy, creds)
}

// unseal is the shared unseal core. A nil chosen strategy resolves the
// persisted root key's strategy from the barrier's registrations; a non-nil
// one must be the strategy the root key names.
func (b *StorageBarrier) unseal(ctx context.Context, chosen SealingStrategy, creds Credentials) error {
	if b.state.Load() == stateUnsealed {
		return ErrAlreadyUnsealed
	}

	// The blob's read, its adoption and the persist Barrier.Unseal makes
	// are one operation against every root-key rewrite (see rootKeyRewrap).
	release := b.lockRootKeyForUnseal()
	defer release()
	if b.state.Load() == stateUnsealed {
		return ErrAlreadyUnsealed
	}

	blob, err := b.persistedRootKeyBlob(ctx)
	if err != nil {
		return err
	}

	var sealed SealedRootKey
	if err := json.Unmarshal(blob, &sealed); err != nil {
		return ErrCorruptRootKey
	}

	// A migration that committed a new root key and stopped before it
	// deleted the recovery keys it replaced left a marker; resolve it before
	// this unseal's persist can rewrite the canonical blob. A failure leaves
	// the keys unusable (recoveryKeysReplaced) and does not stop the unseal.
	if serr := b.settleRecoveryDeletionLocked(ctx); serr != nil {
		b.logger.Warn("could not settle a pending recovery-key deletion; the replaced recovery keys stay unusable",
			"path", b.config.RootKeyPath, "error", serr.Error())
	}

	strategy := chosen
	switch {
	case chosen == nil:
		registered, ok := b.strategyByID(sealed.Strategy)
		if !ok {
			emitAudit(b.config.AuditLogger, "unseal", "barrier", b.config.RootKeyPath,
				"deny", map[string]string{"error": ErrStrategyNotFound.Error(), "strategy": string(sealed.Strategy)})
			return ErrStrategyNotFound
		}
		strategy = registered
	case chosen.ID() != sealed.Strategy:
		mismatch := &UnsealStrategyMismatchError{Sealed: sealed.Strategy, Requested: chosen.ID()}
		emitAudit(b.config.AuditLogger, "unseal", "barrier", b.config.RootKeyPath,
			"deny", map[string]string{"error": mismatch.Error(), "strategy": string(sealed.Strategy)})
		return mismatch
	}

	// Load the sealed root key data into the EpochBarrier for unseal.
	if err := b.barrier.SetSealedRootKey(&sealed); err != nil {
		return err
	}

	// Pin every epoch the blob knows before unsealing, so no purge can run
	// against them first (see epoch_pins.go).
	b.pinKnownEpochs(&sealed)

	// Delegate unseal to the EpochBarrier.
	if err := b.unsealEpochBarrier(ctx, strategy, creds); err != nil {
		emitAudit(b.config.AuditLogger, "unseal", "barrier", b.config.RootKeyPath,
			"deny", map[string]string{"error": err.Error(), "strategy": string(sealed.Strategy)})
		return err
	}
	release()

	if chosen != nil {
		b.setStrategy(sealed.Strategy, chosen)
	}
	b.activeStrategy.Store(sealed.Strategy)
	b.markUnsealed()
	b.notifyUnsealed(ctx)
	// Recover the initialization timestamp. The original timestamp is
	// persisted in the barrier metadata (not in the sealed root key blob),
	// so a warm-booted barrier reports the real InitializedAt.
	b.restoreInitializedAt(ctx)

	// Seed the invocation counter with the number of encrypted entries
	// in the current epoch. Each stored key represents one encrypt invocation.
	if ic := b.barrier.InvocationCounter(); ic != nil && ic.IsEnabled() {
		count, countErr := b.countCurrentEntries(ctx)
		if countErr != nil {
			b.logger.Warn("failed to count entries for invocation counter seeding",
				slog.String("error", countErr.Error()))
		} else if count > 0 {
			ic.Seed(count)
			b.logger.Info("seeded invocation counter",
				slog.Int64("count", count),
				slog.Float64("usage_pct", ic.GetUsagePercentage()))
		}
	}

	emitAudit(b.config.AuditLogger, "unseal", "barrier", b.config.RootKeyPath,
		"allow", map[string]string{"strategy": string(sealed.Strategy)})

	b.logger.Info("barrier unsealed",
		slog.String("strategy", string(sealed.Strategy)))

	return nil
}

// lockRootKeyForUnseal takes rootKeyRewrap for an unseal, waiting for a
// rewrite in flight to finish, and returns its idempotent release. The unseal
// holds no EpochBarrier lock when it takes it, so waiting is safe; it then
// reads the blob only after the rewrite has written and adopted its own.
func (b *StorageBarrier) lockRootKeyForUnseal() func() {
	if !b.rootKeyRewrap.TryLock() {
		if hook := b.rootKeyUnsealWaiting; hook != nil {
			hook()
		}
		b.rootKeyRewrap.Lock()
	}
	return sync.OnceFunc(b.rootKeyRewrap.Unlock)
}

// unsealEpochBarrier runs the EpochBarrier's Unseal for an unseal holding
// rootKeyRewrap, marking the hold so the state persister that Unseal calls
// writes under it rather than refusing.
func (b *StorageBarrier) unsealEpochBarrier(ctx context.Context, strategy SealingStrategy, creds Credentials) error {
	b.rootKeyUnsealing.Store(true)
	defer b.rootKeyUnsealing.Store(false)
	return b.barrier.Unseal(ctx, strategy, creds)
}

// restoreInitializedAt populates the in-memory initialization timestamp on an
// unseal. It prefers the persisted metadata timestamp (the real
// initialization time). When the store holds none, because the initialization
// failed to write it or predates it, the time this process initialized the
// barrier or else the current time stands in, and is persisted so that the
// barrier reports the same time after a restart, before it is unsealed again.
// Metadata that cannot be read may hold the real time, so nothing is recorded
// or written over it, and Status reports the failed read. The unseal
// succeeded, so a failure here is only logged: the next unseal tries again.
func (b *StorageBarrier) restoreInitializedAt(ctx context.Context) {
	persisted, err := b.loadInitializedAt(ctx)
	if err != nil {
		b.logger.Warn("failed to load persisted barrier metadata on unseal",
			slog.String("error", err.Error()))
		return
	}
	if !persisted.IsZero() {
		b.initializedAt.Store(persisted)
		return
	}
	initAt := b.rememberedInitializedAt()
	if initAt.IsZero() {
		initAt = time.Now().UTC()
		b.initializedAt.Store(initAt)
	}
	if err := b.persistMissingMetadata(ctx, barrierMetadata{InitializedAt: initAt}); err != nil {
		b.logger.Warn("failed to persist missing barrier metadata on unseal",
			slog.String("error", err.Error()))
	}
}

// strategyByID returns the registered strategy for id and whether it was
// found. Safe for concurrent use with setStrategy and any other reader.
func (b *StorageBarrier) strategyByID(id StrategyID) (SealingStrategy, bool) {
	b.strategiesMu.RLock()
	defer b.strategiesMu.RUnlock()
	s, ok := b.strategies[id]
	return s, ok
}

// setStrategy registers (or replaces) the strategy under id. Safe for
// concurrent use with strategyByID and any other reader.
func (b *StorageBarrier) setStrategy(id StrategyID, s SealingStrategy) {
	b.strategiesMu.Lock()
	defer b.strategiesMu.Unlock()
	b.strategies[id] = s
}

// ShamirStrategy returns the registered ShamirStrategy or nil if not
// registered. This accessor allows callers to inspect the Shamir
// configuration and manage shares.
func (b *StorageBarrier) ShamirStrategy() *ShamirStrategy {
	s, ok := b.strategyByID(StrategyShamir)
	if !ok {
		return nil
	}
	shamirStrat, ok := s.(*ShamirStrategy)
	if !ok {
		return nil
	}
	return shamirStrat
}

// GetMasterKey returns a copy of the root key from the EpochBarrier.
// The barrier must be unsealed.
//
// For hardware-backed strategies where the key never leaves hardware,
// the EpochBarrier returns an error.
//
// ctx is the real caller context, not context.Background(): a hardware-backed
// EpochBarrier may reach a key provider that blocks, and ctx bounds that call.
func (b *StorageBarrier) GetMasterKey(ctx context.Context) ([]byte, error) {
	if b.IsSealed() {
		return nil, ErrSealed
	}
	return b.barrier.RootKey(ctx)
}

// VerifyCredentials reports whether creds unseals the SAME root key this
// barrier currently holds unsealed in memory, without changing the
// barrier's state in any way. An already-unsealed barrier says nothing by
// itself about whether a credential just supplied is the right one -- a
// caller that treats "already unsealed" as a reason to skip checking creds
// can report operational under a secret that does not actually open the
// barrier (go-qrdb#548 review, item 1). This is the entry point that check
// belongs behind.
//
// It loads the persisted sealed root key blob -- the exact record Unseal
// reads -- unseals a CANDIDATE root key from it under creds, and compares
// the candidate against the live root key in constant time. The candidate
// is always wiped before return; it never replaces the live key or alters
// barrier state.
//
// Returns ErrSealed if the barrier is not currently unsealed (there is
// nothing live to compare against), ErrNotInitialized or ErrCorruptRootKey
// if the persisted blob is missing or unreadable, ErrStrategyNotFound if
// the persisted strategy is not registered, ErrCredentialMismatch if creds
// does not unseal the matching key (including when the strategy itself
// refuses creds outright: ErrDecryptionFailed, ErrInvalidCredentials or an
// invalid passphrase), an *UnsealError (errors.Is ErrUnsealFailed) wrapping
// the strategy's error when UnsealRootKey fails for any other reason (an
// enclave or hardware open failure is not a wrong credential), or any error
// encountered loading the persisted blob.
func (b *StorageBarrier) VerifyCredentials(ctx context.Context, creds Credentials) error {
	if b.IsSealed() {
		return ErrSealed
	}

	blob, err := b.persistedRootKeyBlob(ctx)
	if err != nil {
		return err
	}

	var sealed SealedRootKey
	if err := json.Unmarshal(blob, &sealed); err != nil {
		return ErrCorruptRootKey
	}

	strategy, ok := b.strategyByID(sealed.Strategy)
	if !ok {
		return ErrStrategyNotFound
	}

	live, err := b.barrier.RootKey(ctx)
	if err != nil {
		return err
	}
	defer secure.Wipe(live)
	return openedToLiveKey(ctx, strategy, &sealed, creds, live)
}

// Encryptor returns nil for the refactored barrier. Encryption is now
// delegated entirely to the EpochBarrier and is not directly accessible.
// Callers that need direct encryption should use the Encrypt/Decrypt
// methods on the StorageBarrier itself.
func (b *StorageBarrier) Encryptor() (SymmetricEncrypter, error) {
	if b.IsSealed() {
		return nil, ErrSealed
	}
	return nil, ErrEncryptorNotAvailable
}

// Seal transitions the barrier to sealed state and seals the EpochBarrier.
// All subsequent storage operations will return ErrSealed until Unseal
// is called again. Seal is idempotent.
//
// Before the key leaves memory, Seal quiesces the encrypted stores over the
// barrier (see Quiesce): it refuses their new flushes, durable writes and
// compactions, then waits up to BarrierConfig.SealDrainTimeout for the
// admitted ones to finish. When the wait runs out it seals anyway and
// returns a *quiesce.DrainTimeoutError naming the stores still in flight. A
// non-nil error never means the barrier is unsealed: IsSealed is true.
func (b *StorageBarrier) Seal() error {
	if b.state.Load() == stateSealed {
		return nil // already sealed, idempotent
	}

	// A seal already running is joined, not repeated: its observers have
	// been taken, and a second run of them would find the key wiped.
	b.sealingMu.Lock()
	if t := b.sealing; t != nil {
		b.sealingMu.Unlock()
		<-t.done
		return t.err
	}
	if b.state.Load() == stateSealed {
		// A seal ended between the check above and the lock.
		b.sealingMu.Unlock()
		return nil
	}
	t := &sealTransition{done: make(chan struct{})}
	b.sealing = t
	observers := slices.Clone(b.sealingObservers)
	b.sealingMu.Unlock()
	t.err = b.seal(observers)
	b.sealingMu.Lock()
	b.sealing = nil
	b.sealingMu.Unlock()
	close(t.done)
	return t.err
}

// sealTransition is one running Seal, which overlapping Seal calls join:
// done closes once the barrier is sealed, and err is then that seal's
// result.
type sealTransition struct {
	done chan struct{}
	err  error
}

// seal runs one seal transition (Seal) with the observers it took.
func (b *StorageBarrier) seal(observers []func(context.Context) error) error {
	// Run the sealing observers (e.g. a VolumeLifecycle locking this node's
	// pool volumes) while the root key is still live, and BEFORE the
	// EpochBarrier zeroes it below. A failing observer is reported to the
	// caller but never blocks the wipe: see notifySealing. They run before
	// the quiesce gate closes, so a store they close still flushes.
	sealingErr := b.notifySealing(context.Background(), observers)

	// Quiesce the encrypted stores: refuse new flushes, durable writes and
	// compactions at once, then wait, bounded, for the admitted ones to
	// finish, so none is in flight when the key leaves memory.
	drainErr := b.quiesceStores()

	// Seal the EpochBarrier (zeroes root key and DEKs).
	_ = b.barrier.Seal()

	b.state.Store(stateSealed)

	// Shares held toward a quorum round do not outlive the unsealed session.
	b.destroyRounds()

	emitAudit(b.config.AuditLogger, "seal", "barrier", b.config.RootKeyPath,
		"allow", nil)

	b.logger.Info("barrier sealed")
	if drainErr == nil {
		return sealingErr
	}
	return errors.Join(sealingErr, drainErr)
}

// quiesceStores closes the quiesce gate and drains it within the configured
// SealDrainTimeout. A drain that runs out does not stop the seal: the
// operator's seal is never vetoed by a store that will not finish. It is
// logged, audited and returned as a *quiesce.DrainTimeoutError naming the
// stores still in flight, so the crash window is reported, not passed over.
func (b *StorageBarrier) quiesceStores() error {
	b.quiesce.Close()
	err := b.quiesce.Drain(b.config.sealDrainTimeout())
	var timeout *quiesce.DrainTimeoutError
	if errors.As(err, &timeout) {
		emitAudit(b.config.AuditLogger, "seal", "barrier", b.config.RootKeyPath,
			"deny", map[string]string{"phase": "drain", "stores": strings.Join(timeout.Stores, ",")})
		b.logger.Error("barrier sealing with stores still in flight",
			slog.Any("stores", timeout.Stores),
			slog.Duration("timeout", timeout.Timeout))
	}
	return err
}

// markUnsealed turns the barrier unsealed and reopens the quiesce gate, in
// that order, so no store is admitted before the key is live.
func (b *StorageBarrier) markUnsealed() {
	b.state.Store(stateUnsealed)
	b.quiesce.Reopen()
}

// Quiesce returns the gate through which the encrypted stores over this
// barrier hold their in-flight work, so Seal can drain it (see
// encfs.FS.Quiesce and the pebble storage's SealWatch).
func (b *StorageBarrier) Quiesce() *quiesce.Gate {
	return &b.quiesce
}

// IsSealed reports whether the barrier is in sealed state.
func (b *StorageBarrier) IsSealed() bool {
	return b.state.Load() == stateSealed
}

// Status returns the current barrier status. It returns an error, and no
// status, when this process does not hold the barrier's initialization record
// in memory and the store's -- the sealed root key and the metadata beside it
// -- cannot be read or parsed: an unreadable barrier is never reported as
// uninitialized.
//
// InitializedAt is reported from the in-memory timestamp when available and
// otherwise recovered from the persisted barrier metadata. This means a
// warm-booted barrier (a fresh StorageBarrier constructed over the same
// store) reports the original initialization timestamp even while still
// sealed, without requiring an unseal first.
//
// Strategy is likewise self-describing while sealed: a fresh StorageBarrier
// constructed over an already-initialized store (daemon restart, or the
// in-process data-plane re-init after enable-encryption) reports the strategy
// recorded in the persisted sealed root-key blob, so status consumers can
// render mode-aware unseal flows before the first unseal. An uninitialized
// barrier still reports an empty strategy, so a non-empty Strategy says the
// barrier is initialized. One whose root key has no metadata beside it reports
// its strategy and a zero InitializedAt until the next unseal records a time.
//
// When the active strategy is Shamir, ShamirThreshold and ShamirTotal reflect
// the scheme that is actually in effect. The in-memory ShamirStrategy is
// preferred (updated by initializeShamirDirect and Rekey); the config values
// are used as the fallback for cold-booted barriers that have not yet unsealed.
func (b *StorageBarrier) Status() (*BarrierStatus, error) {
	id, initializedAt, err := b.initializationRecord(context.Background())
	if err != nil {
		return nil, err
	}
	status := &BarrierStatus{
		Sealed:        b.IsSealed(),
		Strategy:      id,
		InitializedAt: initializedAt,
	}
	if s, exists := b.strategyByID(id); exists {
		status.HardwareBacked = s.HardwareBacked()
	}
	// Populate Shamir scheme fields. The in-memory ShamirStrategy is the
	// most accurate source (it is replaced by initializeShamirDirect and
	// Rekey); fall back to the config for cold-booted / sealed barriers.
	if shamirStrategy := b.ShamirStrategy(); shamirStrategy != nil {
		status.ShamirThreshold = shamirStrategy.Threshold()
		status.ShamirTotal = shamirStrategy.TotalShares()
	} else if cfg := b.shamirConfig(); cfg != nil && cfg.Threshold >= 2 {
		status.ShamirThreshold = cfg.Threshold
		status.ShamirTotal = cfg.TotalShares
	}
	return status, nil
}

// initializationRecord returns the strategy that seals the root key and the
// time the barrier was initialized, each from memory when this process holds
// it and otherwise from the store. No strategy and a zero time is a barrier
// never initialized; a strategy with a zero time is an initialized one with no
// metadata. A record that cannot be read or parsed is an error, and nothing of
// it is remembered. What was read is, so later calls avoid the store; once the
// barrier unseals, activeStrategy takes precedence over the remembered one.
func (b *StorageBarrier) initializationRecord(ctx context.Context) (StrategyID, time.Time, error) {
	withdrawals, settled := b.withdrawalState()
	id, err := b.strategyOrPersisted(ctx)
	if err != nil {
		return "", time.Time{}, err
	}
	initializedAt, err := b.initializedAtOrPersisted(ctx)
	if err != nil {
		return "", time.Time{}, err
	}
	b.recordMu.Lock()
	defer b.recordMu.Unlock()
	if !settled || b.withdrawals != withdrawals {
		// A root key was being withdrawn during the read, which may have
		// found it: the answer is not remembered over the withdrawal.
		return id, initializedAt, nil
	}
	if id != "" {
		b.persistedStrategyCache.Store(id)
	}
	if !initializedAt.IsZero() {
		b.initializedAt.Store(initializedAt)
	}
	if id == "" && initializedAt.IsZero() {
		b.uninitializedRead.Store(true)
	}
	if b.rolledBack.Load() {
		// A rollback forgets the record after it sets rolledBack: what was
		// read before it must not be remembered over that.
		b.persistedStrategyCache.Store(StrategyID(""))
		b.initializedAt.Store(time.Time{})
	}
	return id, initializedAt, nil
}

// withdrawalState returns how many withdrawals of a stored root key have begun
// and whether none of them is still under way.
func (b *StorageBarrier) withdrawalState() (uint64, bool) {
	b.recordMu.Lock()
	defer b.recordMu.Unlock()
	return b.withdrawals, b.withdrawing == 0
}

// beginWithdrawal forgets the remembered strategy and time, and keeps every
// status read from remembering what it finds until the returned func ends the
// withdrawal.
func (b *StorageBarrier) beginWithdrawal() (end func()) {
	b.recordMu.Lock()
	defer b.recordMu.Unlock()
	b.withdrawals++
	b.withdrawing++
	b.activeStrategy.Store(StrategyID(""))
	b.persistedStrategyCache.Store(StrategyID(""))
	b.initializedAt.Store(time.Time{})
	return func() {
		b.recordMu.Lock()
		defer b.recordMu.Unlock()
		b.withdrawing--
	}
}

// rememberedInitializedAt returns the in-memory initialization time, zero when
// this process holds none.
func (b *StorageBarrier) rememberedInitializedAt() time.Time {
	t, _ := b.initializedAt.Load().(time.Time)
	return t
}

// rememberedStrategy returns the strategy initializationRecord last read, ""
// when it has read none.
func (b *StorageBarrier) rememberedStrategy() StrategyID {
	id, _ := b.persistedStrategyCache.Load().(StrategyID)
	return id
}

// initializedAtOrPersisted returns the in-memory initialization timestamp
// when set, falling back to the persisted metadata on a warm boot. Absent
// metadata yields the zero time.
func (b *StorageBarrier) initializedAtOrPersisted(ctx context.Context) (time.Time, error) {
	if t := b.rememberedInitializedAt(); !t.IsZero() {
		return t, nil
	}
	return b.loadInitializedAt(ctx)
}

// strategyOrPersisted returns the in-memory active strategy when set, falling
// back to the strategy recorded in the persisted sealed root-key blob. The
// fallback makes a sealed-but-initialized barrier self-describing before its
// first unseal (daemon restart, or the in-process data-plane re-init after an
// enable-encryption migration), so every status transport reports the real
// keyed strategy instead of an empty string. An uninitialized barrier (no
// persisted root-key blob) yields "", and a blob that names no strategy is
// corrupt.
func (b *StorageBarrier) strategyOrPersisted(ctx context.Context) (StrategyID, error) {
	if id := b.ActiveStrategy(); id != "" {
		return id, nil
	}
	if id := b.rememberedStrategy(); id != "" {
		return id, nil
	}
	blob, err := b.persistedRootKeyBlob(ctx)
	if errors.Is(err, ErrNotInitialized) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	var sealed struct {
		Strategy StrategyID `json:"strategy"`
	}
	if json.Unmarshal(blob, &sealed) != nil || sealed.Strategy == "" {
		return "", ErrCorruptRootKey
	}
	return sealed.Strategy, nil
}

// SetShamirConfig sets or replaces the Shamir configuration on the barrier.
// This allows the servicer layer to configure Shamir parameters from
// transport request DTOs before calling InitializeShamir.
func (b *StorageBarrier) SetShamirConfig(cfg *ShamirConfig) {
	b.shamirMu.Lock()
	defer b.shamirMu.Unlock()
	b.config.Shamir = cfg
}

// shamirConfig returns the barrier's current Shamir configuration, or nil
// if none is set, under shamirMu's read lock. Every reader of
// config.Shamir -- Status, the quorum TTL lookup, InitializeShamir -- goes
// through this instead of the field directly.
func (b *StorageBarrier) shamirConfig() *ShamirConfig {
	b.shamirMu.RLock()
	defer b.shamirMu.RUnlock()
	return b.config.Shamir
}

// updateShamirConfig replaces the barrier's Shamir configuration with a
// NEW value carrying threshold/total and the existing QuorumTTL (any other
// field included), rather than mutating the existing *ShamirConfig's
// fields in place -- shamirConfig's callers dereference the pointer they
// are handed AFTER releasing shamirMu's read lock, so a published
// *ShamirConfig must never change after the fact; only the POINTER may be
// swapped, under the write lock, for a race-free read of either. A no-op
// when no Shamir configuration is set yet.
func (b *StorageBarrier) updateShamirConfig(threshold, total int) {
	b.shamirMu.Lock()
	defer b.shamirMu.Unlock()
	if b.config.Shamir != nil {
		b.config.Shamir = &ShamirConfig{Threshold: threshold, TotalShares: total, QuorumTTL: b.config.Shamir.QuorumTTL}
	}
}

// SetShamirStrategy installs (or replaces) the registered ShamirStrategy on
// the barrier. Paired with SetShamirConfig, this lets the servicer layer
// honor an explicit --strategy shamir choice on a barrier shell that was
// pre-registered with a different strategy (e.g. by tenant create's default
// self-managed registration), exactly like InitializeWithStrategy already
// does for passphrase/none -- see BarrierRegistry.ReconfigureTenantShamir.
func (b *StorageBarrier) SetShamirStrategy(s *ShamirStrategy) {
	b.setStrategy(StrategyShamir, s)
}

// ActiveStrategy returns the strategy ID that is currently protecting
// the root key. Returns empty string if the barrier has not been
// initialized or unsealed.
func (b *StorageBarrier) ActiveStrategy() StrategyID {
	if raw := b.activeStrategy.Load(); raw != nil {
		if id, ok := raw.(StrategyID); ok {
			return id
		}
	}
	return ""
}

// SetCeremonyDistributor installs the ceremony distributor that seals both
// key domains' shares to their enrolled holders.
func (b *StorageBarrier) SetCeremonyDistributor(d CeremonyDistributor) {
	b.distributor = d
}

// CeremonyDistributor returns the ceremony distributor configured for
// system barrier share distribution, or nil if not set.
func (b *StorageBarrier) CeremonyDistributor() CeremonyDistributor {
	return b.distributor
}

// Config returns the barrier's configuration.
func (b *StorageBarrier) Config() BarrierConfig {
	return b.config
}

// EpochBarrier returns the underlying go-quicraft EpochBarrier for
// direct access to epoch-based operations (Rotate, PurgeEpochsBefore, etc).
func (b *StorageBarrier) EpochBarrier() *quicraftseal.Barrier {
	return b.barrier
}

// InvocationCounter returns the barrier's AEAD invocation counter, or nil
// if invocation counting is disabled.
func (b *StorageBarrier) InvocationCounter() InvocationCounter {
	return b.barrier.InvocationCounter()
}

// NonceTracker returns the barrier's nonce reuse detection tracker, or nil
// if nonce tracking is disabled.
func (b *StorageBarrier) NonceTracker() NonceTrackerProvider {
	return b.barrier.NonceTracker()
}

// Strategies returns a copy of the registered sealing strategies.
func (b *StorageBarrier) Strategies() map[StrategyID]SealingStrategy {
	b.strategiesMu.RLock()
	defer b.strategiesMu.RUnlock()
	cp := make(map[StrategyID]SealingStrategy, len(b.strategies))
	for id, s := range b.strategies {
		cp[id] = s
	}
	return cp
}

// Logger returns the barrier's logger.
func (b *StorageBarrier) Logger() *slog.Logger {
	return b.logger
}

// Get retrieves and decrypts the value for the given key. Returns
// ErrSecretNotFound when the underlying backend has no record for the key.
// This normalises across backends that signal "missing" differently:
// MemoryBackend returns ErrSecretNotFound directly, but PebbleStorage (via
// StorageAdapter) returns (nil, nil) which would otherwise propagate into
// Decrypt and surface as a spurious "decryption failed".
func (b *StorageBarrier) Get(ctx context.Context, key string) ([]byte, error) {
	if b.state.Load() != stateUnsealed {
		return nil, ErrSealed
	}
	ciphertext, err := b.base.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	if ciphertext == nil {
		return nil, ErrSecretNotFound
	}
	plaintext, err := b.barrier.Decrypt(nil, ciphertext)
	if err != nil {
		return nil, &GetError{Key: key, Err: err}
	}
	return plaintext, nil
}

// Put encrypts the value and stores it under the given key.
func (b *StorageBarrier) Put(ctx context.Context, key string, value []byte) error {
	if b.state.Load() != stateUnsealed {
		return ErrSealed
	}
	encrypted, err := b.encrypt(value)
	if err != nil {
		return &PutError{Key: key, Err: err}
	}
	return b.base.Put(ctx, key, encrypted)
}

// PutIfAbsent encrypts the value and atomically stores it under the given key
// only if the key does not already exist. The compare-and-set is delegated to
// the base backend, which owns the atomicity for its consistency domain; the
// CAS condition is key existence, so the non-deterministic ciphertext produced
// by each call does not affect the outcome.
func (b *StorageBarrier) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if b.state.Load() != stateUnsealed {
		return false, ErrSealed
	}
	encrypted, err := b.encrypt(value)
	if err != nil {
		return false, &PutError{Key: key, Err: err}
	}
	return b.base.PutIfAbsent(ctx, key, encrypted)
}

// ErrFencedCreateUnsupported is returned when a storage backend cannot create
// a key conditioned on other keys' absence in one atomic step. There is no
// safe fallback: checking the fences and then creating leaves open exactly the
// window the operation exists to close (go-qrdb#484).
var ErrFencedCreateUnsupported = errors.New("seal: storage backend has no fenced create")

// PutIfAllAbsent encrypts the value and stores it under key only when key and
// every fence key are absent, delegating the atomic decision to the base
// backend. As with PutIfAbsent the condition is existence, so the
// non-deterministic ciphertext does not affect the outcome. A base without the
// capability refuses with ErrFencedCreateUnsupported.
func (b *StorageBarrier) PutIfAllAbsent(ctx context.Context, key string, value []byte, fences ...string) (bool, error) {
	if b.state.Load() != stateUnsealed {
		return false, ErrSealed
	}
	fenced, ok := b.base.(kvstore.FencedCreator)
	if !ok {
		return false, ErrFencedCreateUnsupported
	}
	encrypted, err := b.encrypt(value)
	if err != nil {
		return false, &PutError{Key: key, Err: err}
	}
	return fenced.PutIfAllAbsent(ctx, key, encrypted, fences...)
}

// guardedDeleteBackend is the release half of the storage-backend contract:
// a delete conditioned on the value the caller last observed.
//
// Unlike guardedSwapBackend below, this probe can never fail: go-quicraft's
// StorageBackend interface already declares CompareAndDelete with this exact
// signature (alongside PutIfAbsent), so every value satisfying StorageBackend
// already satisfies guardedDeleteBackend. storageBackendImpliesGuardedDelete
// in barrier_guarded_writes_test.go pins that as a compile-time fact. The
// interface, the type assertion at each call site, and
// ErrGuardedDeleteUnsupported are kept anyway — not to guard
// against a gap that exists today, but so this verb keeps reading
// symmetrically with guarded, and so that if a future go-quicraft release
// ever narrows StorageBackend, the loss is caught by a failing test build
// (storageBackendImpliesGuardedDelete) rather than by the probe silently
// starting to fail closed (go-qrdb#552).
type guardedDeleteBackend interface {
	CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error)
}

// guardedSwapBackend is the edit half of the same contract. It is a separate
// interface from guardedDeleteBackend rather than one combined one because
// only ONE of the two is ever actually optional: StorageBackend guarantees
// CompareAndDelete unconditionally (see guardedDeleteBackend above), but says
// nothing about CompareAndSwap. A combined interface would make a type
// assertion fail purely for lack of swap, yet read as though delete were
// missing too.
//
// This probe, unlike guardedDeleteBackend's, is a real discriminator:
// StorageBackend does NOT declare CompareAndSwap, so a backend can
// legitimately fail this assertion and take the ErrGuardedSwapUnsupported
// arm below.
type guardedSwapBackend interface {
	CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error)
}

// ErrGuardedSwapUnsupported is returned when a storage backend offers no
// guarded swap. As with the delete, there is no safe fallback: a read followed
// by an unguarded write silently overwrites a value another caller
// legitimately stored in between, which is the race the guard exists to
// eliminate.
var ErrGuardedSwapUnsupported = errors.New("seal: storage backend has no guarded swap")

// ErrGuardedDeleteUnsupported mirrors ErrGuardedSwapUnsupported for the
// delete verb, but is unreachable today: see guardedDeleteBackend and
// storageBackendImpliesGuardedDelete for why the probe that would return it
// can never fail. It stays defined, and the arm that would return it stays
// in place, purely so the two verbs keep reading symmetrically and so a
// future go-quicraft release that narrows StorageBackend has a sentinel
// already waiting for the arm it would make reachable (go-qrdb#552).
var ErrGuardedDeleteUnsupported = errors.New("seal: storage backend has no guarded delete")

// CompareAndDelete removes key only when the value stored there still
// decrypts to expected.
//
// It guards on the CIPHERTEXT this call read rather than a fresh encryption
// of expected: encryption is randomised, so encrypting the same plaintext
// twice yields different bytes and such a guard would refuse every time.
// Reading the stored ciphertext, decrypting to compare in plaintext, and
// guarding the delete on those exact bytes keeps the guarantee — any write
// landing in between replaces them, so the guard still refuses.
func (b *StorageBarrier) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	if b.state.Load() != stateUnsealed {
		return false, ErrSealed
	}
	stored, err := b.base.Get(ctx, key)
	if err != nil {
		// Absent is an ordinary unchanged outcome, not a failure, and it must
		// read the same way for every atomic verb on this type — see
		// CompareAndSwap for why StorageBackend reports it as an error.
		if errors.Is(err, ErrSecretNotFound) {
			return false, nil
		}
		return false, err
	}
	if stored == nil {
		return false, nil
	}
	if same, gerr := b.storedEquals(key, stored, expected); gerr != nil || !same {
		return false, gerr
	}
	// b.base is typed StorageBackend, which guardedDeleteBackend's doc comment
	// (and storageBackendImpliesGuardedDelete) establishes it always
	// satisfies, so !ok is unreachable here. Kept for symmetry with the
	// genuinely-fallible CompareAndSwap probe below (go-qrdb#552).
	guarded, ok := b.base.(guardedDeleteBackend)
	if !ok {
		return false, ErrGuardedDeleteUnsupported
	}
	return guarded.CompareAndDelete(ctx, key, stored)
}

// CompareAndSwap replaces the key's value with next only when the DECRYPTED
// stored value still equals expected.
//
// Two different values are compared at two different layers, and that is the
// point. The caller's expectation is a plaintext, so it is compared against
// the decrypted value here; the guard handed to the backend is the CIPHERTEXT
// that was read, so the backend compares the exact bytes it holds. Comparing
// ciphertexts against the caller's expectation would never match — the AEAD is
// nonce-randomised, so encrypting the same plaintext twice gives different
// bytes — and comparing plaintexts at the backend would require the backend to
// hold the key.
func (b *StorageBarrier) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	if b.state.Load() != stateUnsealed {
		return false, ErrSealed
	}
	stored, err := b.base.Get(ctx, key)
	if err != nil {
		// A StorageBackend signals a missing key with ErrSecretNotFound, not
		// with (nil, nil) — MemoryBackend and the lifecycle kvSealBackend both
		// do. Propagating it would report "absent" as a failure, when absent
		// is an ordinary unswapped outcome (go-qrdb#56).
		if errors.Is(err, ErrSecretNotFound) {
			return false, nil
		}
		return false, err
	}
	if stored == nil {
		// A swap does not create. See kvstore.AtomicKVStore.CompareAndSwap.
		return false, nil
	}
	if same, gerr := b.storedEquals(key, stored, expected); gerr != nil || !same {
		return false, gerr
	}
	guarded, ok := b.base.(guardedSwapBackend)
	if !ok {
		return false, ErrGuardedSwapUnsupported
	}
	ciphertext, eerr := b.encrypt(next)
	if eerr != nil {
		return false, eerr
	}
	return guarded.CompareAndSwap(ctx, key, stored, ciphertext)
}

// guardedBatchBackend is the batch half of the storage-backend contract:
// several writes applied in one atomic step, only while every guard still
// holds the bytes the caller expects. Like guardedSwapBackend it is a real
// discriminator, since StorageBackend does not declare it; a tenant home store
// needs it to hold the tenant CA, whose key and certificate records are
// written together (kvstore.MultiGuardedBatchKVStore).
type guardedBatchBackend interface {
	PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error)
}

// ErrGuardedBatchUnsupported is returned, wrapped in
// kvstore.GuardedBatchUnsupportedError, when a storage backend cannot apply a
// guarded batch atomically. There is no safe fallback: applying the writes one
// at a time can leave a prefix of them behind, and checking the guards before
// writing reopens the window they exist to close.
var ErrGuardedBatchUnsupported = errors.New("seal: storage backend has no guarded batch")

// GuardedBatchReporter is a store or backend that reports whether it can
// apply a guarded batch. Offering PutAllIfAllUnchanged by type is not enough:
// a barrier always has the method and forwards it to its backend, which may
// have none. Every layer between the caller and the engine reports what the
// layer under it can do, so a consumer that needs the batch (credentials'
// NewKVStore) refuses at construction rather than failing its first write.
type GuardedBatchReporter = kvstore.GuardedBatchReporter

// HasGuardedBatch reports whether s can apply PutAllIfAllUnchanged. A
// GuardedBatchReporter answers for itself; any other s answers by offering
// the method.
func HasGuardedBatch(s any) bool {
	return kvstore.HasGuardedBatch(s)
}

// HasGuardedBatch reports whether the barrier's backend can apply a guarded
// batch: PutAllIfAllUnchanged refuses with ErrGuardedBatchUnsupported when it
// cannot.
func (b *StorageBarrier) HasGuardedBatch() bool {
	return HasGuardedBatch(b.base)
}

// storedEquals reports whether the ciphertext stored at key decrypts to
// expected. The decrypted copy is only compared: it is wiped before
// storedEquals returns, whichever way the comparison goes, so a guarded
// write leaves no plaintext of the value it was guarded on.
func (b *StorageBarrier) storedEquals(key string, stored, expected []byte) (bool, error) {
	plaintext, err := b.barrier.Decrypt(nil, stored)
	if err != nil {
		return false, &GetError{Key: key, Err: err}
	}
	same := bytes.Equal(plaintext, expected)
	secure.Wipe(plaintext)
	if b.guardPlaintextDropped != nil {
		b.guardPlaintextDropped(plaintext)
	}
	return same, nil
}

// PutAllIfAllUnchanged encrypts every write and applies them atomically, only
// while every guard's key still holds its expected PLAINTEXT. A nil
// Guard.Value requires the key to be absent.
//
// It guards the way CompareAndSwap does, for the same reason: each present
// guard key's stored ciphertext is read and decrypted to compare against the
// caller's plaintext, and the guard handed to the backend is that exact
// ciphertext, so a write landing in between still makes the backend refuse.
// A guard that does not hold is an ordinary outcome, (false, nil), decided
// before anything is written. A base without the capability is refused with
// kvstore.GuardedBatchUnsupportedError, which kvstore.ProbeGuardedBatch reads
// as "this store cannot".
func (b *StorageBarrier) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if b.state.Load() != stateUnsealed {
		return false, ErrSealed
	}
	batcher, ok := b.base.(guardedBatchBackend)
	if !ok {
		return false, &kvstore.GuardedBatchUnsupportedError{Err: ErrGuardedBatchUnsupported}
	}
	baseGuards := make([]kvstore.Guard, len(guards))
	for i, g := range guards {
		// Absent reads as ErrSecretNotFound or (nil, nil) depending on the
		// backend; see CompareAndSwap.
		stored, err := b.base.Get(ctx, g.Key)
		if errors.Is(err, ErrSecretNotFound) {
			stored, err = nil, nil
		}
		if err != nil {
			return false, err
		}
		if g.Value == nil {
			if stored != nil {
				return false, nil
			}
			baseGuards[i] = kvstore.Guard{Key: g.Key}
			continue
		}
		if stored == nil {
			return false, nil
		}
		if same, gerr := b.storedEquals(g.Key, stored, g.Value); gerr != nil || !same {
			return false, gerr
		}
		baseGuards[i] = kvstore.Guard{Key: g.Key, Value: stored}
	}
	baseWrites := make([]kvstore.KV, len(writes))
	for i, w := range writes {
		if w.Delete {
			baseWrites[i] = kvstore.KV{Key: w.Key, Delete: true}
			continue
		}
		ciphertext, err := b.encrypt(w.Value)
		if err != nil {
			return false, &PutError{Key: w.Key, Err: err}
		}
		baseWrites[i] = kvstore.KV{Key: w.Key, Value: ciphertext}
	}
	return batcher.PutAllIfAllUnchanged(ctx, baseGuards, baseWrites)
}

// Delete removes the key from storage.
func (b *StorageBarrier) Delete(ctx context.Context, key string) error {
	if b.IsSealed() {
		return ErrSealed
	}
	return b.base.Delete(ctx, key)
}

// List returns all keys matching the given prefix. Keys are not encrypted.
func (b *StorageBarrier) List(ctx context.Context, prefix string) ([]string, error) {
	if b.IsSealed() {
		return nil, ErrSealed
	}
	return b.base.List(ctx, prefix)
}

// Scan iterates over all keys matching the given prefix, decrypts each value,
// and invokes fn for every entry. Iteration stops early if fn returns an error.
func (b *StorageBarrier) Scan(ctx context.Context, prefix string, fn func(key string, value []byte) error) error {
	if b.state.Load() != stateUnsealed {
		return ErrSealed
	}
	return b.base.Scan(ctx, prefix, func(key string, ciphertext []byte) error {
		plaintext, decErr := b.barrier.Decrypt(nil, ciphertext)
		if decErr != nil {
			return &GetError{Key: key, Err: decErr}
		}
		return fn(key, plaintext)
	})
}

// Exists checks if a key exists in storage.
func (b *StorageBarrier) Exists(ctx context.Context, key string) (bool, error) {
	if b.IsSealed() {
		return false, ErrSealed
	}
	return b.base.Exists(ctx, key)
}

// Close seals the barrier and closes the underlying storage backend.
func (b *StorageBarrier) Close() error {
	_ = b.Seal()
	// Seal returns early on an already sealed barrier, which is exactly when
	// an unseal round holds shares.
	b.destroyRounds()
	return b.base.Close()
}

// Encrypt encrypts plaintext under the epoch barrier's current epoch and pins
// that epoch so a WAL purge can never retire the DEK the ciphertext needs (see
// epoch_pins.go). Returns ErrSealed if the barrier is sealed.
func (b *StorageBarrier) Encrypt(plaintext []byte) ([]byte, error) {
	if b.state.Load() != stateUnsealed {
		return nil, ErrSealed
	}
	return b.encrypt(plaintext)
}

// Decrypt decrypts ciphertext using the epoch barrier's master key.
// Returns ErrSealed if the barrier is sealed.
func (b *StorageBarrier) Decrypt(ciphertext []byte) ([]byte, error) {
	if b.state.Load() != stateUnsealed {
		return nil, ErrSealed
	}
	return b.barrier.Decrypt(nil, ciphertext)
}

// bestStrategy selects the sealing strategy. There is NO implicit multi-strategy
// ranking (the former DefaultPreferenceOrder is gone). Selection rules:
//   - If an explicit PreferenceOrder is configured, use the first available
//     strategy in that order.
//   - Otherwise, if exactly ONE strategy is registered, use it — the operator
//     explicitly configured a single strategy at setup, so the choice is
//     unambiguous (not a hidden default).
//   - If multiple strategies are registered with no PreferenceOrder, refuse to
//     guess: return ErrNoStrategySpecified. The caller must specify the order.
func (b *StorageBarrier) bestStrategy() (SealingStrategy, error) {
	b.strategiesMu.RLock()
	defer b.strategiesMu.RUnlock()
	if len(b.prefOrder) > 0 {
		for _, id := range b.prefOrder {
			if s, ok := b.strategies[id]; ok && s.Available() {
				return s, nil
			}
		}
		return nil, ErrNoAvailableStrategy
	}
	if len(b.strategies) == 1 {
		for _, s := range b.strategies {
			if s.Available() {
				return s, nil
			}
			return nil, ErrNoAvailableStrategy
		}
	}
	return nil, ErrNoStrategySpecified
}

// countCurrentEntries counts the number of entries in the base backend by
// listing all keys with an empty prefix. Each key represents one encrypt
// invocation for the purposes of seeding the invocation counter.
func (b *StorageBarrier) countCurrentEntries(ctx context.Context) (int64, error) {
	keys, err := b.base.List(ctx, "")
	if err != nil {
		return 0, err
	}
	return int64(len(keys)), nil
}

// MemoryBackend is a simple in-memory StorageBackend for testing
// and standalone usage.
type MemoryBackend struct {
	mu   sync.RWMutex
	data map[string][]byte
}

// Compile-time interface check.
var (
	_ StorageBackend        = (*MemoryBackend)(nil)
	_ kvstore.FencedCreator = (*MemoryBackend)(nil)
	_ guardedBatchBackend   = (*MemoryBackend)(nil)
)

// NewMemoryBackend returns a new in-memory StorageBackend.
func NewMemoryBackend() *MemoryBackend {
	return &MemoryBackend{
		data: make(map[string][]byte),
	}
}

// Get returns the value for the given key or ErrSecretNotFound.
func (m *MemoryBackend) Get(_ context.Context, key string) ([]byte, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	v, ok := m.data[key]
	if !ok {
		return nil, ErrSecretNotFound
	}
	out := make([]byte, len(v))
	copy(out, v)
	return out, nil
}

// Put stores the value under the given key.
func (m *MemoryBackend) Put(_ context.Context, key string, data []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	stored := make([]byte, len(data))
	copy(stored, data)
	m.data[key] = stored
	return nil
}

// PutIfAbsent atomically stores the value under the given key only if the key
// does not already exist. The single write lock makes the check-then-write
// atomic for this in-process backend.
func (m *MemoryBackend) PutIfAbsent(_ context.Context, key string, data []byte) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.data[key]; ok {
		return false, nil
	}
	stored := make([]byte, len(data))
	copy(stored, data)
	m.data[key] = stored
	return true, nil
}

// PutIfAllAbsent stores the value under key only when key and every fence key
// are absent, under the same lock that makes PutIfAbsent indivisible. See
// kvstore.FencedCreator.
func (m *MemoryBackend) PutIfAllAbsent(_ context.Context, key string, data []byte, fences ...string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.data[key]; ok {
		return false, nil
	}
	for _, f := range fences {
		if _, ok := m.data[f]; ok {
			return false, nil
		}
	}
	stored := make([]byte, len(data))
	copy(stored, data)
	m.data[key] = stored
	return true, nil
}

// CompareAndDelete removes key only when its stored value still equals
// expected, under the same lock that makes PutIfAbsent indivisible.
func (m *MemoryBackend) CompareAndDelete(_ context.Context, key string, expected []byte) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	current, ok := m.data[key]
	if !ok || !bytes.Equal(current, expected) {
		return false, nil
	}
	delete(m.data, key)
	return true, nil
}

// CompareAndSwap replaces the key's value only when it still equals expected.
// An absent key is left absent — a swap is not a create (go-qrdb#56).
func (m *MemoryBackend) CompareAndSwap(_ context.Context, key string, expected, next []byte) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	current, ok := m.data[key]
	if !ok || !bytes.Equal(current, expected) {
		return false, nil
	}
	stored := make([]byte, len(next))
	copy(stored, next)
	m.data[key] = stored
	return true, nil
}

// HasGuardedBatch reports true: the backend applies its batch under one lock.
func (m *MemoryBackend) HasGuardedBatch() bool { return true }

// PutAllIfAllUnchanged applies every write only while every guard holds — a
// nil Guard.Value requires the key to be absent, any other value requires it
// to be present and equal — under the same lock that makes PutIfAbsent
// indivisible.
func (m *MemoryBackend) PutAllIfAllUnchanged(_ context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, g := range guards {
		current, ok := m.data[g.Key]
		if g.Value == nil {
			if ok {
				return false, nil
			}
			continue
		}
		if !ok || !bytes.Equal(current, g.Value) {
			return false, nil
		}
	}
	for _, w := range writes {
		if w.Delete {
			delete(m.data, w.Key)
			continue
		}
		stored := make([]byte, len(w.Value))
		copy(stored, w.Value)
		m.data[w.Key] = stored
	}
	return true, nil
}

// Delete removes the key from storage.
func (m *MemoryBackend) Delete(_ context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.data, key)
	return nil
}

// List returns all keys matching the given prefix.
func (m *MemoryBackend) List(_ context.Context, prefix string) ([]string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var keys []string
	for k := range m.data {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	return keys, nil
}

// Scan iterates over all key-value pairs matching the given prefix and invokes
// fn for each entry. Iteration stops early if fn returns an error.
func (m *MemoryBackend) Scan(_ context.Context, prefix string, fn func(key string, value []byte) error) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for k, v := range m.data {
		if strings.HasPrefix(k, prefix) {
			cp := make([]byte, len(v))
			copy(cp, v)
			if err := fn(k, cp); err != nil {
				return err
			}
		}
	}
	return nil
}

// Exists reports whether the given key exists in storage.
func (m *MemoryBackend) Exists(_ context.Context, key string) (bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	_, ok := m.data[key]
	return ok, nil
}

// Close is a no-op for the in-memory backend.
func (m *MemoryBackend) Close() error {
	return nil
}

// OnUnsealed registers fn to run each time this barrier transitions to
// unsealed -- by credential, Shamir quorum, recovery keys or initialization
// -- with the context of the operation that unsealed it. The barrier
// registry uses it on the system barrier: a system unseal brings back the
// system-managed tenants whose keys the system barrier wraps.
func (b *StorageBarrier) OnUnsealed(fn func(context.Context)) {
	b.unsealedMu.Lock()
	b.unsealedObservers = append(b.unsealedObservers, fn)
	b.unsealedMu.Unlock()
}

// notifyUnsealed runs the OnUnsealed observers.
func (b *StorageBarrier) notifyUnsealed(ctx context.Context) {
	b.unsealedMu.Lock()
	observers := slices.Clone(b.unsealedObservers)
	b.unsealedMu.Unlock()
	for _, fn := range observers {
		fn(ctx)
	}
}

// OnSealing registers fn to run each time this barrier seals -- explicitly
// or through SealAll -- before the EpochBarrier zeroes the root key. The
// barrier registry's VolumeLifecycle uses it on the system barrier to lock
// this node's pool volumes while they can still be told to, after their
// stores have been closed by the rest of the seal path and before this
// barrier's own key material is wiped.
//
// A registered fn that returns an error does not stop the seal: the error
// is folded into Seal's return value (and audited) so the failure is
// visible to the caller and to the cluster-wide seal aggregation in
// pkg/service, but the root key is wiped regardless. Seal always completes.
func (b *StorageBarrier) OnSealing(fn func(context.Context) error) {
	b.sealingMu.Lock()
	b.sealingObservers = append(b.sealingObservers, fn)
	b.sealingMu.Unlock()
}

// onSealingUnlessBegun registers fn as OnSealing does and reports true,
// unless a seal of b has already taken its observers and not yet sealed
// the barrier: that seal would not call fn, so fn is not registered and
// it reports false. A caller that opens something over b once fn is
// registered thus either has fn called by every seal that has not yet
// sealed b, or learns the seal has begun and opens nothing. It is not
// exported: the module reaches it through internal/homecoord only (the
// hook set in this package's init), so it is no part of the public API.
func onSealingUnlessBegun(b *StorageBarrier, fn func(context.Context) error) bool {
	b.sealingMu.Lock()
	defer b.sealingMu.Unlock()
	if b.sealing != nil {
		return false
	}
	b.sealingObservers = append(b.sealingObservers, fn)
	return true
}

// notifySealing runs the OnSealing observers and joins their errors. Each
// failing observer is also audited individually so the record names which
// one failed, since errors.Join's combined message does not preserve that
// by itself for every renderer.
func (b *StorageBarrier) notifySealing(ctx context.Context, observers []func(context.Context) error) error {
	var joined error
	for _, fn := range observers {
		if err := fn(ctx); err != nil {
			emitAudit(b.config.AuditLogger, "seal", "barrier", b.config.RootKeyPath,
				"deny", map[string]string{"error": err.Error(), "phase": "sealing-observer"})
			joined = errors.Join(joined, err)
		}
	}
	return joined
}

// moveObserversTo hands every OnUnsealed and OnSealing observer registered on
// b to next, ahead of any next already holds, and leaves b with none. The
// barrier registry calls it when it replaces the system barrier, so whatever
// was told about the old barrier's seal and unseal (the registry's own
// system-managed tenant unseal, the shard pauser's resume, the volume
// lifecycle's lock and unlock) follows the barrier that now guards the node.
func (b *StorageBarrier) moveObserversTo(next *StorageBarrier) {
	b.unsealedMu.Lock()
	unsealed := b.unsealedObservers
	b.unsealedObservers = nil
	b.unsealedMu.Unlock()
	next.unsealedMu.Lock()
	next.unsealedObservers = append(unsealed, next.unsealedObservers...)
	next.unsealedMu.Unlock()

	b.sealingMu.Lock()
	sealing := b.sealingObservers
	b.sealingObservers = nil
	b.sealingMu.Unlock()
	next.sealingMu.Lock()
	next.sealingObservers = append(sealing, next.sealingObservers...)
	next.sealingMu.Unlock()
}
