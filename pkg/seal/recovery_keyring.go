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
	"crypto/hmac"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	quicraftseal "github.com/jeremyhahn/go-quicraft/pkg/seal"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// recoveryKeyringVersion is the layout of a recovery keyring blob.
const recoveryKeyringVersion = 1

// ErrRecoveryKeyringInvalid is returned when a blob passed to
// ImportRecoveryKeyring or ReplaceRecoveryKeyring is not a well-formed
// recovery keyring.
var ErrRecoveryKeyringInvalid = errors.New("qrdb/seal: blob is not a valid recovery keyring")

// ErrRecoveryKeyringReplaceUnsealed refuses ReplaceRecoveryKeyring on an
// unsealed barrier: a barrier its own record opens keeps that record.
var ErrRecoveryKeyringReplaceUnsealed = errors.New("qrdb/seal: a recovery keyring replaces only a sealed barrier's record")

// ErrRecoveryKeyringReplaceConflict refuses ReplaceRecoveryKeyring when the
// barrier's root-key record or recovery wrap changed while the replacement
// was being prepared: nothing is written.
var ErrRecoveryKeyringReplaceConflict = errors.New("qrdb/seal: the barrier's key records changed during the recovery keyring replacement")

// recoveryWrapSize is the size in bytes of a recovery wrap's ciphertext: the
// barrier's 256-bit root key and the 128-bit AES-GCM tag.
const recoveryWrapSize = 32 + 16

// recoveryKeyring is the portable keyring of a barrier whose root key is
// sealed by the node (a system-managed tenant). It carries the root key only
// under the barrier's recovery domain, which the recovery-key holders' shares
// open. Sealed is the barrier's sealed root-key record with the strategy's
// wrap removed, so no wrap under the node's system barrier travels.
type recoveryKeyring struct {
	Version  int             `json:"version"`
	Sealed   json.RawMessage `json:"sealed"`
	Recovery json.RawMessage `json:"recovery"`
}

// ExportRecoveryKeyring returns the barrier's keyring sealed under its
// recovery domain: the sealed root-key record without the sealing strategy's
// wrap, and the recovery-domain wrap of the root key with its holder roster.
// No key material leaves the barrier unwrapped, and neither the strategy's
// wrap nor its metadata is part of the blob.
//
// The barrier must be unsealed (ErrSealed). A barrier without recovery keys
// is refused with ErrHolderRosterMissing, one in no-encryption mode with
// go-quicraft's ErrNoRootKeyAvailable, one whose root key an encryption
// migration replaced with ErrRootKeyAdopted, and a Shamir barrier with ErrImportSealedBlobShamir.
// A stored record the root key does not authenticate is ErrCorruptRootKey: it
// is never given a fresh MAC.
func (b *StorageBarrier) ExportRecoveryKeyring(ctx context.Context) ([]byte, error) {
	if b.rootKeyAdopted.Load() {
		return nil, ErrRootKeyAdopted
	}
	// The key is read before the recovery slot is taken, for the reason
	// GenerateRecoveryKeys gives: holding the slot across this read could
	// deadlock with an adoption.
	rootKey, err := b.masterKeyBuffer(ctx)
	if err != nil {
		return nil, fmt.Errorf("export recovery keyring: read the root key: %w", err)
	}
	defer rootKey.Destroy()

	// An adoption replaces the root key, its record and the recovery wrap
	// while it holds this slot, so the three read here belong together.
	release, err := b.lockRedistribution(ctx, DomainRecovery)
	if err != nil {
		return nil, fmt.Errorf("export recovery keyring: wait for the recovery domain: %w", err)
	}
	defer release()
	if b.rootKeyAdopted.Load() {
		return nil, ErrRootKeyAdopted
	}
	wrapped, _, _, err := b.loadWrapped(ctx, DomainRecovery)
	if err != nil {
		return nil, fmt.Errorf("export recovery keyring: load the recovery wrap: %w", err)
	}
	raw, err := b.persistedRootKeyBlob(ctx)
	if err != nil {
		return nil, fmt.Errorf("export recovery keyring: load the root-key record: %w", err)
	}
	var sealed SealedRootKey
	if err := json.Unmarshal(raw, &sealed); err != nil {
		return nil, ErrCorruptRootKey
	}
	if sealed.Strategy == StrategyShamir {
		return nil, ErrImportSealedBlobShamir
	}
	if err := rootKey.WithBytes(func(key []byte) error {
		return b.restampStripped(key, &sealed)
	}); err != nil {
		return nil, fmt.Errorf("export recovery keyring: authenticate the root-key record: %w", err)
	}
	stripped, err := json.Marshal(&sealed)
	if err != nil {
		return nil, fmt.Errorf("export recovery keyring: encode the root-key record: %w", err)
	}
	recovery, err := json.Marshal(wrapped)
	if err != nil {
		return nil, fmt.Errorf("export recovery keyring: encode the recovery wrap: %w", err)
	}
	return json.Marshal(recoveryKeyring{Version: recoveryKeyringVersion, Sealed: stripped, Recovery: recovery})
}

// restampStripped removes the strategy's wrap from sealed and authenticates
// the result under rootKey, so the recovered root key verifies it at the
// recovery unseal on the restoring node. The state MAC covers the wrap, so
// the record needs a new one; the stored MAC is verified first, since a new
// one over an altered record would make the alteration genuine.
func (b *StorageBarrier) restampStripped(rootKey []byte, sealed *SealedRootKey) error {
	check := *sealed
	check.StateMAC = nil
	if err := quicraftseal.StampSealedStateMACWithRootKey(rootKey, b.config.DeploymentID, &check); err != nil {
		return err
	}
	if len(sealed.StateMAC) == 0 || !hmac.Equal(check.StateMAC, sealed.StateMAC) {
		return ErrCorruptRootKey
	}
	sealed.Ciphertext = nil
	sealed.Nonce = nil
	sealed.HardwarePayload = nil
	sealed.Metadata = nil
	resetUnsealBackoff(sealed)
	sealed.StateMAC = nil
	return quicraftseal.StampSealedStateMACWithRootKey(rootKey, b.config.DeploymentID, sealed)
}

// resetUnsealBackoff clears the failed-unseal backoff state. It belongs to
// the node the record was written on, and the state MAC does not cover it.
func resetUnsealBackoff(sealed *SealedRootKey) {
	sealed.FailedAttempts = 0
	sealed.LastFailedUnixNano = 0
}

// IsRecoveryKeyring reports whether blob is a recovery keyring (as
// ExportRecoveryKeyring writes) rather than a sealed root-key blob. It tells
// the two apart only; ImportRecoveryKeyring validates the content.
func IsRecoveryKeyring(blob []byte) bool {
	var k recoveryKeyring
	return json.Unmarshal(blob, &k) == nil && k.Version == recoveryKeyringVersion &&
		len(k.Sealed) > 0 && len(k.Recovery) > 0
}

// parseRecoveryKeyring validates a recovery keyring (ExportRecoveryKeyring)
// and returns what importing it writes: the root-key record and the
// recovery-domain wrap. The record's MAC can be verified only by the
// recovered root key, so what is checked here is that there is one: a record
// without a MAC, or of the no-encryption strategy, whose missing MAC the
// recovery unseal would supply, is refused.
func parseRecoveryKeyring(blob []byte) (record, recovery []byte, sealed SealedRootKey, err error) {
	var k recoveryKeyring
	if err := json.Unmarshal(blob, &k); err != nil || k.Version != recoveryKeyringVersion {
		return nil, nil, sealed, ErrRecoveryKeyringInvalid
	}
	if err := json.Unmarshal(k.Sealed, &sealed); err != nil {
		return nil, nil, sealed, ErrRecoveryKeyringInvalid
	}
	if sealed.Epoch == 0 || len(sealed.Salt) != 32 || !slices.Contains(sealed.KnownEpochs, sealed.Epoch) {
		return nil, nil, sealed, ErrRecoveryKeyringInvalid
	}
	if sealed.Strategy == StrategyShamir {
		return nil, nil, sealed, ErrImportSealedBlobShamir
	}
	if sealed.Strategy == "" || sealed.Strategy == StrategyNone || len(sealed.StateMAC) == 0 {
		return nil, nil, sealed, ErrRecoveryKeyringInvalid
	}
	if len(sealed.Ciphertext) != 0 || len(sealed.Nonce) != 0 ||
		len(sealed.HardwarePayload) != 0 || len(sealed.Metadata) != 0 {
		return nil, nil, sealed, ErrRecoveryKeyringInvalid
	}
	resetUnsealBackoff(&sealed)

	var wrapped wrappedRootKey
	if err := json.Unmarshal(k.Recovery, &wrapped); err != nil ||
		wrapped.Version != wrappedRootKeyVersion || len(wrapped.Roster) == 0 ||
		wrapped.Algorithm != byte(AlgAES256GCM) ||
		len(wrapped.Nonce) != AlgAES256GCM.NonceSize() || len(wrapped.Ciphertext) != recoveryWrapSize {
		return nil, nil, sealed, ErrRecoveryKeyringInvalid
	}
	roster, _, err := decodeRoster(wrapped.Roster)
	if err != nil {
		return nil, nil, sealed, fmt.Errorf("recovery keyring roster: %w", err)
	}
	if roster.Domain != DomainRecovery {
		return nil, nil, sealed, ErrRecoveryKeyringInvalid
	}
	if record, err = json.Marshal(&sealed); err != nil {
		return nil, nil, sealed, fmt.Errorf("encode the root-key record: %w", err)
	}
	if recovery, err = json.Marshal(&wrapped); err != nil {
		return nil, nil, sealed, fmt.Errorf("encode the recovery wrap: %w", err)
	}
	return record, recovery, sealed, nil
}

// ImportRecoveryKeyring initializes this barrier from a recovery keyring
// (ExportRecoveryKeyring). The barrier stays sealed: its sealed record holds
// no strategy wrap, so only a recovery quorum of the holders' shares
// (OpRecover in DomainRecovery) unseals it.
//
// The record, the recovery wrap and the barrier's metadata are written in one
// guarded batch, so a refusal or a failure leaves none of them. A storage
// backend that cannot apply one is refused with
// kvstore.GuardedBatchUnsupportedError. It returns ErrAlreadyInitialized when
// the barrier already holds a root key, a recovery wrap, or the marker of an
// unfinished recovery-key deletion, which would delete the imported wrap.
func (b *StorageBarrier) ImportRecoveryKeyring(ctx context.Context, blob []byte) error {
	sealed, err := b.importRecoveryKeyring(ctx, blob)
	if err != nil {
		b.Audit("import-recovery-keyring", "deny", map[string]string{"error": err.Error()})
		return err
	}
	b.Audit("import-recovery-keyring", "allow", map[string]string{"strategy": string(sealed.Strategy)})
	b.logger.Info("barrier recovery keyring imported (unseals with the recovery shares)",
		slog.String("strategy", string(sealed.Strategy)),
		slog.Uint64("epoch", sealed.Epoch))
	return nil
}

func (b *StorageBarrier) importRecoveryKeyring(ctx context.Context, blob []byte) (SealedRootKey, error) {
	if blob == nil {
		return SealedRootKey{}, ErrImportSealedBlobNil
	}
	record, recovery, sealed, err := parseRecoveryKeyring(blob)
	if err != nil {
		return sealed, err
	}
	batch, ok := b.base.(guardedBatchBackend)
	if !ok || !b.HasGuardedBatch() {
		return sealed, &kvstore.GuardedBatchUnsupportedError{Err: ErrGuardedBatchUnsupported}
	}
	initAt := time.Now().UTC()
	meta, err := json.Marshal(barrierMetadata{InitializedAt: initAt})
	if err != nil {
		return sealed, fmt.Errorf("import recovery keyring: encode the barrier metadata: %w", err)
	}
	// A guard without a value requires its key to be absent.
	stored, err := batch.PutAllIfAllUnchanged(ctx,
		[]kvstore.Guard{
			{Key: b.config.RootKeyPath},
			{Key: b.wrappedKeyPath(DomainRecovery)},
			{Key: b.recoveryDeletionPendingPath()},
		},
		[]kvstore.KV{
			{Key: b.config.RootKeyPath, Value: record},
			{Key: b.wrappedKeyPath(DomainRecovery), Value: recovery},
			{Key: b.metadataPath(), Value: meta},
		})
	if err != nil {
		return sealed, fmt.Errorf("import recovery keyring: write the key records: %w", err)
	}
	if !stored {
		return sealed, ErrAlreadyInitialized
	}
	b.initializedAt.Store(initAt)
	return sealed, nil
}

// ReplaceRecoveryKeyring installs a recovery keyring (ExportRecoveryKeyring)
// over the key records a sealed barrier already holds, for a node whose own
// record is stale: the data it serves was written under the keyring's root
// key. The barrier stays sealed, and only a recovery quorum of the keyring's
// holders (OpRecover in DomainRecovery) unseals it.
//
// The replaced root key's records go in the same guarded batch that writes
// the new ones: the root-key record, the recovery wrap, the unseal wrap, the
// metadata, and the marker of an unfinished recovery-key deletion, which
// would delete the new wrap. A refusal therefore leaves the old set complete.
// After a storage error the stored set is the old one or the new one, never a
// mix, and repeating the call is safe.
//
// It returns ErrStrategyNotFound when the keyring names a strategy that is not
// registered on the barrier, which the recovery quorum could not unseal with,
// ErrRecoveryKeyringReplaceUnsealed when the barrier is unsealed,
// ErrRootKeyAdopted when the record belongs to the barrier of a committed
// encryption migration, ErrRecoveryKeyringReplaceConflict when another writer
// changed the records, and kvstore.GuardedBatchUnsupportedError when the
// storage backend cannot apply a guarded batch.
//
// A barrier that was unsealed earlier in this process still holds the epoch
// and load generation of its old record, and go-quicraft refuses a record
// that is behind the one or ahead of the other. Open a new barrier over the
// storage in that case.
func (b *StorageBarrier) ReplaceRecoveryKeyring(ctx context.Context, blob []byte) error {
	return b.replaceRecoveryKeyringOver(ctx, blob, nil)
}

// replaceRecoveryKeyringOver is ReplaceRecoveryKeyring bound to the root-key
// record a failed unseal of this barrier saw (unseal): a record stored since
// then, where there was none included, is ErrRecoveryKeyringReplaceConflict
// and stays. A nil seen binds it to the record stored now.
func (b *StorageBarrier) replaceRecoveryKeyringOver(ctx context.Context, blob []byte, seen *kvstore.Guard) error {
	sealed, err := b.replaceRecoveryKeyring(ctx, blob, seen)
	if err != nil {
		b.Audit("replace-recovery-keyring", "deny", map[string]string{"error": err.Error()})
		return err
	}
	b.Audit("replace-recovery-keyring", "allow", map[string]string{"strategy": string(sealed.Strategy)})
	b.logger.Info("barrier recovery keyring replaced (unseals with the recovery shares)",
		slog.String("strategy", string(sealed.Strategy)),
		slog.Uint64("epoch", sealed.Epoch))
	return nil
}

func (b *StorageBarrier) replaceRecoveryKeyring(ctx context.Context, blob []byte, seen *kvstore.Guard) (SealedRootKey, error) {
	record, recovery, sealed, err := parseRecoveryKeyring(blob)
	if err != nil {
		return sealed, err
	}
	// The recovery unseal builds the barrier's encryptor with the strategy the
	// record names.
	if _, ok := b.strategyByID(sealed.Strategy); !ok {
		return sealed, fmt.Errorf("replace recovery keyring: strategy %q: %w", sealed.Strategy, ErrStrategyNotFound)
	}
	batch, ok := b.base.(guardedBatchBackend)
	if !ok || !b.HasGuardedBatch() {
		return sealed, &kvstore.GuardedBatchUnsupportedError{Err: ErrGuardedBatchUnsupported}
	}

	// The recovery slot, then the rewrite lock: the order an adoption takes
	// them in. An unseal holds the rewrite lock from its read of the record
	// until the epoch barrier is open, so none runs across the write below.
	release, err := b.lockRedistribution(ctx, DomainRecovery)
	if err != nil {
		return sealed, fmt.Errorf("replace recovery keyring: wait for the recovery domain: %w", err)
	}
	defer release()
	b.rootKeyRewrap.Lock()
	defer b.rootKeyRewrap.Unlock()
	// An unseal opens the epoch barrier, lets go of the lock and only then
	// marks this barrier unsealed: both are asked.
	if !b.IsSealed() || !b.barrier.IsSealed() {
		return sealed, ErrRecoveryKeyringReplaceUnsealed
	}
	if b.rootKeyAdopted.Load() {
		return sealed, ErrRootKeyAdopted
	}

	guards := make([]kvstore.Guard, 0, 2)
	for _, key := range []string{b.config.RootKeyPath, b.wrappedKeyPath(DomainRecovery)} {
		guard, err := b.unchangedGuard(ctx, key)
		if err != nil {
			return sealed, fmt.Errorf("replace recovery keyring: read the key record %q: %w", key, err)
		}
		guards = append(guards, guard)
	}
	if seen != nil {
		guards[0] = *seen
	}
	initAt := time.Now().UTC()
	meta, err := json.Marshal(barrierMetadata{InitializedAt: initAt})
	if err != nil {
		return sealed, fmt.Errorf("replace recovery keyring: encode the barrier metadata: %w", err)
	}
	swapped, err := batch.PutAllIfAllUnchanged(ctx, guards, []kvstore.KV{
		{Key: b.config.RootKeyPath, Value: record},
		{Key: b.wrappedKeyPath(DomainRecovery), Value: recovery},
		{Key: b.metadataPath(), Value: meta},
		{Key: b.wrappedKeyPath(DomainUnseal), Delete: true},
		{Key: b.recoveryDeletionPendingPath(), Delete: true},
	})
	if err == nil && !swapped {
		return sealed, ErrRecoveryKeyringReplaceConflict
	}
	// The store kept the old records, so what this barrier remembers of them
	// and a running recovery round stay good.
	if errors.Is(err, kvstore.ErrNotApplied) {
		return sealed, fmt.Errorf("replace recovery keyring: write the key records: %w", err)
	}
	// After any other error the batch may still have been applied, so what
	// this barrier remembers of the old record goes either way: status reads
	// the strategy and the initialization from storage again, and shares of
	// the old key are destroyed.
	b.activeStrategy.Store(StrategyID(""))
	b.persistedStrategyCache.Store(StrategyID(""))
	b.initializedAt.Store(time.Time{})
	b.uninitializedRead.Store(false)
	b.destroyRounds()
	if err != nil {
		return sealed, fmt.Errorf("replace recovery keyring: write the key records: %w", err)
	}
	b.initializedAt.Store(initAt)
	return sealed, nil
}

// unchangedGuard returns the guard that holds while key is stored as it is
// now, absent included.
func (b *StorageBarrier) unchangedGuard(ctx context.Context, key string) (kvstore.Guard, error) {
	value, err := b.base.Get(ctx, key)
	if isSecretNotFound(err) {
		return kvstore.Guard{Key: key}, nil
	}
	if err != nil {
		return kvstore.Guard{}, err
	}
	return kvstore.Guard{Key: key, Value: value}, nil
}
