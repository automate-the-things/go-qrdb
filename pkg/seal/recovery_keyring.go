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
// ImportRecoveryKeyring is not a well-formed recovery keyring, or is one of a
// barrier with another root key path or deployment id.
var ErrRecoveryKeyringInvalid = errors.New("qrdb/seal: blob is not a valid recovery keyring")

// recoveryKeyring is the portable keyring of a barrier whose root key is
// sealed by the node (a system-managed tenant). It carries the root key only
// under the barrier's recovery domain, which the recovery-key holders' shares
// open. Sealed is the barrier's sealed root-key record with the strategy's
// wrap removed, so no wrap under the node's system barrier travels.
//
// RootKeyPath and DeploymentID are the exporting barrier's. The recovery
// wrap is bound to the first and the record's MAC to the second, so only a
// barrier configured with both can open the keyring. They let the import
// refuse any other barrier; the wrap and the MAC are what authenticate them.
type recoveryKeyring struct {
	Version      int             `json:"version"`
	RootKeyPath  string          `json:"root_key_path"`
	DeploymentID uint64          `json:"deployment_id"`
	Sealed       json.RawMessage `json:"sealed"`
	Recovery     json.RawMessage `json:"recovery"`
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
// is never given a fresh MAC. A stored recovery wrap no key could open is
// ErrWrappedRootKeyCorrupt.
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
	if err := wrapped.checkFormat(); err != nil {
		return nil, fmt.Errorf("export recovery keyring: check the recovery wrap: %w", err)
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
	return json.Marshal(recoveryKeyring{
		Version:      recoveryKeyringVersion,
		RootKeyPath:  b.config.RootKeyPath,
		DeploymentID: b.config.DeploymentID,
		Sealed:       stripped,
		Recovery:     recovery,
	})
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

// hasStrategyWrap reports whether sealed holds anything a sealing strategy
// stored to open the root key again. The record of a barrier restored from a
// recovery keyring holds nothing (see restampStripped).
func hasStrategyWrap(sealed *SealedRootKey) bool {
	return len(sealed.Ciphertext) != 0 || len(sealed.Nonce) != 0 ||
		len(sealed.HardwarePayload) != 0 || len(sealed.Metadata) != 0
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
// recovery unseal would supply, is refused. So is a keyring exported under
// another root key path or deployment id than b's: it would never open here.
func (b *StorageBarrier) parseRecoveryKeyring(blob []byte) (record, recovery []byte, sealed SealedRootKey, err error) {
	var k recoveryKeyring
	if err := json.Unmarshal(blob, &k); err != nil || k.Version != recoveryKeyringVersion {
		return nil, nil, sealed, ErrRecoveryKeyringInvalid
	}
	if k.RootKeyPath != b.config.RootKeyPath || k.DeploymentID != b.config.DeploymentID {
		return nil, nil, sealed, fmt.Errorf("the keyring's root key path or deployment id is not this barrier's: %w", ErrRecoveryKeyringInvalid)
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
	if hasStrategyWrap(&sealed) {
		return nil, nil, sealed, ErrRecoveryKeyringInvalid
	}
	resetUnsealBackoff(&sealed)

	var wrapped wrappedRootKey
	if err := json.Unmarshal(k.Recovery, &wrapped); err != nil ||
		len(wrapped.Roster) == 0 || wrapped.checkFormat() != nil {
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
// The barrier must be sealed (ErrAlreadyUnsealed): one that still holds an
// earlier root key in memory would go on serving it. The strategy the keyring
// names must be registered (ErrStrategyNotFound), since the recovery unseal
// needs it. The import runs alone against every other change of the root-key
// record and of the recovery wrap.
//
// The record, the recovery wrap and the barrier's metadata are written in one
// guarded batch, so a refusal or a failure leaves none of them. A storage
// backend that cannot apply one is refused with
// kvstore.GuardedBatchUnsupportedError. It returns ErrAlreadyInitialized when
// the barrier already holds a root key, a wrap of either domain, or the marker of an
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
	record, recovery, sealed, err := b.parseRecoveryKeyring(blob)
	if err != nil {
		return sealed, err
	}
	batch, ok := b.base.(guardedBatchBackend)
	if !ok || !b.HasGuardedBatch() {
		return sealed, &kvstore.GuardedBatchUnsupportedError{Err: ErrGuardedBatchUnsupported}
	}
	// The recovery domain's slot and then rootKeyRewrap, the order an
	// adoption takes them in. Under them no rotation can still be persisting
	// a key this barrier held, and none can start on a sealed epoch barrier.
	// The epoch barrier is asked too: an initialization fills it before the
	// barrier reads as unsealed.
	release, err := b.lockRedistribution(ctx, DomainRecovery)
	if err != nil {
		return sealed, fmt.Errorf("import recovery keyring: wait for the recovery domain: %w", err)
	}
	defer release()
	b.rootKeyRewrap.Lock()
	defer b.rootKeyRewrap.Unlock()
	if !b.IsSealed() || !b.barrier.IsSealed() {
		return sealed, ErrAlreadyUnsealed
	}
	if _, ok := b.strategyByID(sealed.Strategy); !ok {
		return sealed, ErrStrategyNotFound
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
			{Key: b.wrappedKeyPath(DomainUnseal)},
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
