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
	"context"
	"encoding/json"
	"errors"
	"fmt"

	quicraftseal "github.com/jeremyhahn/go-quicraft/pkg/seal"

	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// RecoveryKeyResult contains the output of recovery key generation. The
// recovery shares are sealed to the enrolled recovery holders and never
// returned; only the share-set shape is reported.
type RecoveryKeyResult struct {
	ShareCount  int `json:"share_count"`
	Threshold   int `json:"threshold"`
	TotalShares int `json:"total_shares"`

	// NoEncryption is true when the keys were made on a barrier in
	// no-encryption mode (seal strategy none). They wrap a random key, not a
	// root key, so they protect no data: they only authorise a recover
	// ceremony, and the migration that enables encryption deletes them.
	NoEncryption bool `json:"no_encryption,omitempty"`
}

// ErrRecoveryKeysExist is returned by GenerateRecoveryKeys when the barrier
// already has a recovery key. Replacing it (a new threshold, a lost or
// revoked recovery holder) is a rekey of the recovery domain, which needs a
// quorum of the current recovery holders.
var ErrRecoveryKeysExist = errors.New("qrdb/seal: recovery keys already exist; rekey the recovery domain to replace them")

// GenerateRecoveryKeys creates the recovery-key domain: an independent random
// recovery key that wraps the root key in its own blob
// (<RootKeyPath>.recovery.wrapped) bound to the recovery holders' roster,
// split threshold-of-N to those holders. The root key itself is never split.
//
// Because the recovery key is independent of the unseal key, a rekey of either
// domain revokes that domain's earlier shares without touching the other.
//
// The barrier must be unsealed. It is refused with ErrRecoveryKeysExist when
// a recovery key already exists.
//
// The recovery keys wrap the root key in force when they are generated. An
// encryption migration (AdoptMigratedRootKey) installs a new root key and
// deletes them, so after it HasRecoveryKeys is false and they are generated
// again; generation and that adoption hold the recovery domain's
// redistribution slot, so neither sees the other half done, and a generation
// on a barrier whose root key was adopted is refused with ErrRootKeyAdopted:
// this barrier still holds the pre-migration key.
func (b *StorageBarrier) GenerateRecoveryKeys(ctx context.Context, threshold int, policy FactorPolicy) (*RecoveryKeyResult, error) {
	if b.IsSealed() {
		return nil, ErrSealed
	}
	if threshold < 2 {
		return nil, ErrShamirThresholdInvalid
	}
	if b.distributor == nil {
		return nil, ErrCeremonyDistributorNotConfigured
	}
	// The key is read before the recovery domain's redistribution slot is
	// taken: reading the root key may wait for the EpochBarrier lock, and an
	// adoption waits for this slot, so holding the slot across that read
	// would let an adoption made while the EpochBarrier lock is held and this
	// generation wait on each other. The adoption is the only change of this
	// barrier's root key and of its strategy, and it sets rootKeyAdopted
	// while it holds the slot, so the key read here is still the one in
	// force unless that flag is set below.
	if b.rootKeyAdopted.Load() {
		return nil, ErrRootKeyAdopted
	}
	noEncryption := b.ActiveStrategy() == StrategyNone
	rootKey, err := b.recoveryRootKey(ctx, noEncryption)
	if err != nil {
		return nil, err
	}
	defer rootKey.Destroy()

	release, err := b.lockRedistribution(ctx, DomainRecovery)
	if err != nil {
		return nil, err
	}
	defer release()
	if b.rootKeyAdopted.Load() {
		return nil, ErrRootKeyAdopted
	}
	if hook := b.recoverySlotHeld; hook != nil {
		hook()
	}
	// A pending deletion of recovery keys a committed migration replaced
	// must be settled first: left in place, it would delete the keys made
	// here. Settling needs rootKeyRewrap; it is only tried, never waited
	// for, since a holder of it may be waiting for the EpochBarrier lock
	// that a persister adopting into this slot holds. While it is busy and
	// a marker is pending, the generation is refused as retryable.
	if b.rootKeyRewrap.TryLock() {
		serr := b.settleRecoveryDeletionLocked(ctx)
		b.rootKeyRewrap.Unlock()
		if serr != nil {
			return nil, serr
		}
	} else {
		marker, _, perr := b.pendingRecoveryDeletion(ctx)
		if perr != nil {
			return nil, perr
		}
		if marker != nil {
			return nil, ErrRootKeyWriteInProgress
		}
	}
	exists, err := b.base.Exists(ctx, b.wrappedKeyPath(DomainRecovery))
	if err != nil {
		return nil, err
	}
	if exists {
		return nil, ErrRecoveryKeysExist
	}

	params, err := b.redistributeToLocked(ctx, b, DomainRecovery, rootKey, threshold, policy, nil, 0)
	if err != nil {
		return nil, err
	}
	if noEncryption {
		b.logger.Warn("recovery keys generated on a barrier with seal strategy none protect no data: they wrap a random key, authorise only a recover, and are deleted when encryption is enabled")
	}
	return &RecoveryKeyResult{ShareCount: params.ShareCount, Threshold: params.Threshold, TotalShares: params.TotalShares, NoEncryption: noEncryption}, nil
}

// recoveryRootKey returns the key GenerateRecoveryKeys wraps in the recovery
// domain: the barrier's root key or, for a barrier in no-encryption mode, a
// fresh random key of the same size. A no-encryption barrier holds no root
// key at all, fresh or restarted (its RootKey answers ErrNoRootKeyAvailable),
// yet a recover over it still needs a key the quorum reconstructs: it stamps
// the no-encryption sealed blob with that key and unseals through it (see
// stampNoneOriginSealedState), and the no-encryption strategy accepts any
// key, so the random one authenticates the recover exactly as a root key
// would. Those recovery keys open nothing a no-encryption barrier does not
// already serve to anyone; their worth is the recover ceremony, and they last
// only while the barrier stays unencrypted: the migration that encrypts it
// deletes them (AdoptMigratedRootKey). The caller owns the buffer and must
// destroy it.
func (b *StorageBarrier) recoveryRootKey(ctx context.Context, noEncryption bool) (*secure.Buffer, error) {
	if noEncryption {
		return newUnsealKey()
	}
	return b.masterKeyBuffer(ctx)
}

// unsealFromRootKey unseals the EpochBarrier with a root key a completed
// quorum authenticated (by opening a domain's wrapped blob). The strategy
// that sealed the root key cannot reproduce it — a Shamir strategy keeps no
// key material, and a recovery may run without the passphrase — so a
// recovery strategy hands the in-hand key to the EpochBarrier, delegating
// encryptor construction to the sealing strategy. rootKey is consumed.
//
// active is recorded as the barrier's active strategy: StrategyShamir for a
// Shamir unseal, "recovery" for a recovery-key unseal.
func (b *StorageBarrier) unsealFromRootKey(ctx context.Context, rootKey *secure.Buffer, active StrategyID) error {
	if b.state.Load() == stateUnsealed {
		return ErrAlreadyUnsealed
	}
	// One operation against every root-key rewrite, as in unseal.
	release := b.lockRootKeyForUnseal()
	defer release()
	if b.state.Load() == stateUnsealed {
		return ErrAlreadyUnsealed
	}
	blob, err := b.base.Get(ctx, b.config.RootKeyPath)
	if err != nil {
		return err
	}
	var sealed SealedRootKey
	if err := json.Unmarshal(blob, &sealed); err != nil {
		return ErrCorruptRootKey
	}
	delegate, ok := b.strategyByID(sealed.Strategy)
	if !ok {
		return ErrStrategyNotFound
	}
	if err := rootKey.WithBytes(func(key []byte) error {
		return b.stampNoneOriginSealedState(key, &sealed)
	}); err != nil {
		return err
	}
	if err := b.barrier.SetSealedRootKey(&sealed); err != nil {
		return err
	}
	// newRecoveryStrategyFromBuffer consumes rootKey, so the key never
	// passes through an ordinary heap slice; Close destroys the strategy's
	// protected copy, which Barrier.Unseal does not retain.
	recStrat, err := newRecoveryStrategyFn(ctx, rootKey, delegate)
	if err != nil {
		return err
	}
	defer func() { _ = recStrat.Close() }()
	b.pinKnownEpochs(&sealed)
	if err := b.unsealEpochBarrier(ctx, recStrat, Credentials{}); err != nil {
		return err
	}
	release()

	b.activeStrategy.Store(active)
	b.markUnsealed()
	// The other rounds this unseal ends (a recovery round racing an unseal
	// quorum, or the reverse) can never complete: their shares go now.
	b.destroyUnrunnableRounds()
	b.notifyUnsealed(ctx)
	b.restoreInitializedAt(ctx)
	emitAudit(b.config.AuditLogger, "unseal", "barrier", b.config.RootKeyPath,
		"allow", map[string]string{"strategy": string(active)})
	return nil
}

// recoveryStrategy wraps a pre-recovered root key so the EpochBarrier can
// be unsealed without going through the original strategy's KDF. This is
// needed because the original strategy may require credentials (e.g., a
// deferred-passphrase software strategy) that are not available during
// disaster recovery.
type recoveryStrategy struct {
	// rootKey holds the pre-recovered root key in protected memory for the
	// whole barrier-unseal operation, not an ordinary heap []byte. The most
	// sensitive recovery material must live in an mlock'd, guard-paged enclave
	// while the strategy is alive, and be genuinely wiped by Close — a plain
	// slice cleared only at the end left it in collectable memory for the
	// duration (found in review of go-qrdb#46).
	rootKey  *secure.Secret
	delegate SealingStrategy
}

// newRecoveryStrategyFn is indirected so a test can observe the temporary
// strategy unsealFromRootKey builds and assert its protected copy of the root
// key is destroyed; there is no other seam (go-qrdb#46).
var newRecoveryStrategyFn = newRecoveryStrategyFromBuffer

// newRecoveryStrategyFromBuffer builds a recovery strategy around a root key
// already in protected memory. It CONSUMES rootKey -- sealing it into the
// strategy's enclave destroys the buffer -- so the key never passes through an
// ordinary heap slice on the way in.
func newRecoveryStrategyFromBuffer(ctx context.Context, rootKey *secure.Buffer, delegate SealingStrategy) (*recoveryStrategy, error) {
	sec, err := secure.NewSecretFromBuffer(ctx, rootKey)
	if err != nil {
		return nil, &ShamirError{Sentinel: ErrShamirSplitFailed, Op: "protect recovery key", Cause: err}
	}
	return &recoveryStrategy{rootKey: sec, delegate: delegate}, nil
}

func (r *recoveryStrategy) ID() StrategyID       { return StrategyID("recovery") }
func (r *recoveryStrategy) Available() bool      { return true }
func (r *recoveryStrategy) HardwareBacked() bool { return false }
func (r *recoveryStrategy) Close() error         { r.rootKey.Destroy(); return nil }

func (r *recoveryStrategy) SealRootKey(_ context.Context, _ []byte, _ Credentials) (*SealedRootKey, error) {
	return nil, ErrAlreadyInitialized
}

func (r *recoveryStrategy) UnsealRootKey(ctx context.Context, _ *SealedRootKey, _ Credentials) ([]byte, error) {
	// The SealingStrategy contract returns the root key as a caller-owned
	// []byte, which Barrier.Unseal takes ownership of and wipes, so this is the
	// one place the key leaves protected memory — a contract boundary, not a
	// callee handed a copy. secure.CopyOut holds one borrow across the copy and
	// refuses an empty source, so a destroyed enclave fails the unseal instead
	// of silently unsealing with zeros. Destroy runs after the borrow ends: it
	// would deadlock against the buffer's own borrow (go-qrdb#145).
	buf, err := r.rootKey.Open(ctx)
	if err != nil {
		return nil, &ShamirError{Sentinel: ErrShamirCombineFailed, Op: "open recovery key", Cause: err}
	}
	defer buf.Destroy()
	key, err := secure.CopyOut(buf)
	if err != nil {
		return nil, &ShamirError{Sentinel: ErrShamirCombineFailed, Op: "read recovery key", Cause: err}
	}
	return key, nil
}

func (r *recoveryStrategy) BarrierEncryptor(ctx context.Context, rootKey []byte) (SymmetricEncrypter, error) {
	if r.delegate != nil {
		return r.delegate.BarrierEncryptor(ctx, rootKey)
	}
	return nil, nil
}

// DeleteRecoveryKeys removes the recovery-key domain. The recovery shares
// already distributed become useless: their key wraps nothing any more, and
// any round open on them is destroyed with its shares. The barrier must be
// unsealed.
//
// A barrier restored from a recovery keyring (ImportRecoveryKeyring) has no
// other wrap of its root key, so its recovery keys are kept, with
// ErrStrategyMismatch, until its root-key record holds a strategy's wrap.
func (b *StorageBarrier) DeleteRecoveryKeys(ctx context.Context) error {
	if b.IsSealed() {
		return ErrSealed
	}
	// Held from the read of the root-key record through the delete, so the
	// record cannot be replaced in between.
	b.rootKeyRewrap.Lock()
	defer b.rootKeyRewrap.Unlock()
	if b.IsSealed() {
		return ErrSealed
	}
	if err := b.refuseOnlyRecoveryWrap(ctx); err != nil {
		return fmt.Errorf("delete recovery keys: %w", err)
	}
	if err := b.base.Delete(ctx, b.wrappedKeyPath(DomainRecovery)); err != nil && !isSecretNotFound(err) {
		return err
	}
	b.destroyDomainRounds(DomainRecovery)
	return nil
}

// refuseOnlyRecoveryWrap refuses when the recovery wrap is the only one that
// opens the root key: the stored record names a strategy that keeps its wrap
// there, and holds none. A Shamir barrier's wrap is the unseal domain's, and
// a no-encryption barrier has no root key to lose. The caller holds
// rootKeyRewrap.
func (b *StorageBarrier) refuseOnlyRecoveryWrap(ctx context.Context) error {
	raw, err := b.persistedRootKeyBlob(ctx)
	if errors.Is(err, ErrNotInitialized) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("load the root-key record: %w", err)
	}
	var sealed SealedRootKey
	if err := json.Unmarshal(raw, &sealed); err != nil {
		return ErrCorruptRootKey
	}
	if sealed.Strategy == StrategyShamir || sealed.Strategy == StrategyNone || hasStrategyWrap(&sealed) {
		return nil
	}
	return fmt.Errorf("they hold the only wrap of the root key until strategy %q stores one: %w", sealed.Strategy, ErrStrategyMismatch)
}

// HasRecoveryKeys reports whether a recovery-key domain exists.
func (b *StorageBarrier) HasRecoveryKeys(ctx context.Context) (bool, error) {
	replaced, err := b.recoveryKeysReplaced(ctx)
	if err != nil || replaced {
		return false, err
	}
	return b.base.Exists(ctx, b.wrappedKeyPath(DomainRecovery))
}

// itoa converts an int to a string without importing strconv.
func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	if i < 0 {
		return "-" + uitoa(uint(-i))
	}
	return uitoa(uint(i))
}

// uitoa converts an unsigned int to a string.
func uitoa(u uint) string {
	if u == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for u > 0 {
		i--
		buf[i] = byte('0' + u%10)
		u /= 10
	}
	return string(buf[i:])
}

// stampNoneOriginSealedState stamps the metadata MAC onto a sealed
// root-key record that legitimately carries none. quicraft's Initialize
// deliberately leaves a StrategyNone-sealed blob unstamped -- that strategy
// keeps no root key at rest to derive the MAC key from -- but every
// recovery-shaped unseal here runs the full MAC verification with the
// RECONSTRUCTED root key in hand. Stamping with that key upgrades the blob
// to authenticated metadata rather than refusing a state the none strategy
// itself defines as valid. Any other blob -- already stamped, or produced
// by a key-holding strategy -- is left untouched, so a stripped or
// tampered MAC on those still fails closed inside Unseal.
func (b *StorageBarrier) stampNoneOriginSealedState(rootKey []byte, sealed *SealedRootKey) error {
	if sealed == nil || len(sealed.StateMAC) != 0 || sealed.Strategy != StrategyNone {
		return nil
	}
	return quicraftseal.StampSealedStateMACWithRootKey(rootKey, b.config.DeploymentID, sealed)
}
