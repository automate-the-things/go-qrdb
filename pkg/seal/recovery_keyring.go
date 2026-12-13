package seal

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	quicraftseal "github.com/jeremyhahn/go-quicraft/pkg/seal"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// recoveryKeyringVersion is the layout of a recovery keyring blob.
const recoveryKeyringVersion = 1

// ErrRecoveryKeyringInvalid is returned when a blob passed to
// ImportRecoveryKeyring is not a well-formed recovery keyring.
var ErrRecoveryKeyringInvalid = errors.New("qrdb/seal: blob is not a valid recovery keyring")

// recoveryKeyring is the portable keyring of a barrier whose root key is
// sealed by the node (a system-managed tenant, plan 1777 F18, option (b)).
// It carries the root key only under the barrier's recovery domain, which
// the recovery-key holders' shares open. Sealed is the barrier's sealed
// root-key record with the strategy's wrap removed, so no wrap under the
// node's system barrier travels.
type recoveryKeyring struct {
	Version  int             `json:"version"`
	Sealed   json.RawMessage `json:"sealed"`
	Recovery json.RawMessage `json:"recovery"`
}

// ExportRecoveryKeyring returns the barrier's keyring sealed under its
// recovery domain: the sealed root-key record without the sealing
// strategy's wrap (salt, epochs and strategy name only), and the
// recovery-domain wrap of the root key with its holder roster. It returns
// ErrHolderRosterMissing when the barrier has no recovery keys. No key
// material leaves the barrier unwrapped, and the strategy's wrap is never
// part of the blob.
func (b *StorageBarrier) ExportRecoveryKeyring(ctx context.Context) ([]byte, error) {
	if _, _, _, err := b.loadWrapped(ctx, DomainRecovery); err != nil {
		return nil, err
	}
	recovery, err := b.base.Get(ctx, b.wrappedKeyPath(DomainRecovery))
	if err != nil {
		return nil, err
	}
	raw, err := b.base.Get(ctx, b.config.RootKeyPath)
	if err != nil {
		return nil, err
	}
	var sealed SealedRootKey
	if err := json.Unmarshal(raw, &sealed); err != nil {
		return nil, ErrCorruptRootKey
	}
	if sealed.Strategy == StrategyShamir {
		return nil, ErrImportSealedBlobShamir
	}
	stripStrategyWrap(&sealed)
	// The state MAC covers the strategy's wrap, so the stripped record is
	// authenticated afresh under the root key: the recovered root key
	// verifies it at the recovery unseal on the restoring node.
	sealed.StateMAC = nil
	rootKey, err := b.masterKeyBuffer(ctx)
	if err != nil {
		return nil, err
	}
	defer rootKey.Destroy()
	if err := rootKey.WithBytes(func(key []byte) error {
		return quicraftseal.StampSealedStateMACWithRootKey(key, b.config.DeploymentID, &sealed)
	}); err != nil {
		return nil, err
	}
	stripped, err := json.Marshal(&sealed)
	if err != nil {
		return nil, err
	}
	return json.Marshal(recoveryKeyring{Version: recoveryKeyringVersion, Sealed: stripped, Recovery: recovery})
}

// stripStrategyWrap removes every field of sealed that holds the sealing
// strategy's wrap of the root key, and the failed-unseal backoff state.
func stripStrategyWrap(sealed *SealedRootKey) {
	sealed.Ciphertext = nil
	sealed.Nonce = nil
	sealed.HardwarePayload = nil
	sealed.FailedAttempts = 0
	sealed.LastFailedUnixNano = 0
}

// IsRecoveryKeyring reports whether blob is a recovery keyring (as
// ExportRecoveryKeyring writes) rather than a sealed root-key blob.
func IsRecoveryKeyring(blob []byte) bool {
	var k recoveryKeyring
	return json.Unmarshal(blob, &k) == nil && k.Version == recoveryKeyringVersion &&
		len(k.Sealed) > 0 && len(k.Recovery) > 0
}

// parseRecoveryKeyring validates a recovery keyring (ExportRecoveryKeyring)
// and returns what importing it writes: the root-key record, stripped of any
// strategy wrap, and the recovery-domain wrap.
func parseRecoveryKeyring(blob []byte) (record, recovery []byte, sealed SealedRootKey, err error) {
	var k recoveryKeyring
	if err := json.Unmarshal(blob, &k); err != nil || k.Version != recoveryKeyringVersion {
		return nil, nil, sealed, ErrRecoveryKeyringInvalid
	}
	if err := json.Unmarshal(k.Sealed, &sealed); err != nil {
		return nil, nil, sealed, ErrRecoveryKeyringInvalid
	}
	if sealed.Epoch == 0 || len(sealed.Salt) != 32 || !containsEpoch(sealed.KnownEpochs, sealed.Epoch) {
		return nil, nil, sealed, ErrRecoveryKeyringInvalid
	}
	if sealed.Strategy == StrategyShamir {
		return nil, nil, sealed, ErrImportSealedBlobShamir
	}
	// The record never carries a strategy wrap, whatever the blob says.
	stripStrategyWrap(&sealed)
	var wrapped wrappedRootKey
	if err := json.Unmarshal(k.Recovery, &wrapped); err != nil ||
		wrapped.Version != wrappedRootKeyVersion || len(wrapped.Roster) == 0 {
		return nil, nil, sealed, ErrRecoveryKeyringInvalid
	}
	roster, _, err := decodeRoster(wrapped.Roster)
	if err != nil {
		return nil, nil, sealed, err
	}
	if roster.Domain != DomainRecovery {
		return nil, nil, sealed, ErrRecoveryKeyringInvalid
	}
	record, err = json.Marshal(&sealed)
	if err != nil {
		return nil, nil, sealed, err
	}
	return record, k.Recovery, sealed, nil
}

// ImportRecoveryKeyring initializes this barrier from a recovery keyring
// (ExportRecoveryKeyring). The barrier stays sealed: its sealed record holds
// no strategy wrap, so only a recovery quorum of the holders' shares
// (OpRecover in DomainRecovery) unseals it. It returns ErrAlreadyInitialized
// when the barrier already holds a root key, and persists nothing on any
// refusal.
func (b *StorageBarrier) ImportRecoveryKeyring(ctx context.Context, blob []byte) error {
	if blob == nil {
		return ErrImportSealedBlobNil
	}
	record, recovery, sealed, err := parseRecoveryKeyring(blob)
	if err != nil {
		return err
	}
	k := recoveryKeyring{Recovery: recovery}

	for _, path := range []string{b.config.RootKeyPath, b.wrappedKeyPath(DomainRecovery)} {
		exists, err := b.base.Exists(ctx, path)
		if err != nil {
			return err
		}
		if exists {
			return ErrAlreadyInitialized
		}
	}
	stored, err := b.base.PutIfAbsent(ctx, b.wrappedKeyPath(DomainRecovery), k.Recovery)
	if err != nil {
		return err
	}
	if !stored {
		return ErrAlreadyInitialized
	}
	stored, err = b.base.PutIfAbsent(ctx, b.config.RootKeyPath, record)
	if err != nil || !stored {
		_ = b.base.Delete(ctx, b.wrappedKeyPath(DomainRecovery))
		if err == nil {
			err = ErrAlreadyInitialized
		}
		return err
	}

	initAt := time.Now().UTC()
	b.initializedAt.Store(initAt)
	if err := b.persistMetadata(ctx, barrierMetadata{InitializedAt: initAt}); err != nil {
		emitAudit(b.config.AuditLogger, "import-recovery-keyring", "barrier", b.config.RootKeyPath,
			"deny", map[string]string{"error": err.Error()})
		return err
	}
	emitAudit(b.config.AuditLogger, "import-recovery-keyring", "barrier", b.config.RootKeyPath,
		"allow", map[string]string{"strategy": string(sealed.Strategy)})
	b.logger.Info("barrier recovery keyring imported (unseals with the recovery shares)",
		slog.String("strategy", string(sealed.Strategy)),
		slog.Uint64("epoch", sealed.Epoch))
	return nil
}

// ErrRecoveryKeyringReplaceUnsealed refuses ReplaceRecoveryKeyring on an
// unsealed barrier: a barrier its own record opens keeps that record.
var ErrRecoveryKeyringReplaceUnsealed = errors.New("qrdb/seal: a recovery keyring replaces only a sealed barrier's record")

// ErrRecoveryKeyringReplaceConflict refuses ReplaceRecoveryKeyring when the
// barrier's root-key record or recovery wrap changed while the replacement
// was being prepared: nothing is written.
var ErrRecoveryKeyringReplaceConflict = errors.New("qrdb/seal: the barrier's key records changed during the recovery keyring replacement")

// ReplaceRecoveryKeyring installs a carried recovery keyring over a sealed
// barrier's stale record: the raft boot restore's path for a volume tenant
// whose pool kept a record sealed under a system barrier the wiped node no
// longer has (plan 1777 F18, part 3). It replaces only the root-key record
// and the recovery-domain wrap, exactly as ImportRecoveryKeyring writes them
// on an empty barrier, and the barrier stays sealed until a recovery quorum
// opens it. Nothing is wrapped under the operator or system key.
//
// The replacement is validated before anything is written, and both
// records are written in one guarded batch over the stale ones: there is no
// point at which the barrier holds neither the old records nor the new, so
// a process failure or a cancelled context leaves one complete set.
func (b *StorageBarrier) ReplaceRecoveryKeyring(ctx context.Context, blob []byte) error {
	if !b.IsSealed() {
		return ErrRecoveryKeyringReplaceUnsealed
	}
	if !IsRecoveryKeyring(blob) {
		return ErrRecoveryKeyringInvalid
	}
	record, recovery, sealed, err := parseRecoveryKeyring(blob)
	if err != nil {
		return err
	}
	batch, ok := b.base.(guardedBatchBackend)
	if !ok {
		return &kvstore.GuardedBatchUnsupportedError{Err: ErrGuardedBatchUnsupported}
	}
	writes := []kvstore.KV{
		{Key: b.config.RootKeyPath, Value: record},
		{Key: b.wrappedKeyPath(DomainRecovery), Value: recovery},
	}
	guards := make([]kvstore.Guard, 0, len(writes))
	for _, w := range writes {
		exists, err := b.base.Exists(ctx, w.Key)
		if err != nil {
			return err
		}
		g := kvstore.Guard{Key: w.Key}
		if exists {
			if g.Value, err = b.base.Get(ctx, w.Key); err != nil {
				return err
			}
		}
		guards = append(guards, g)
	}
	swapped, err := batch.PutAllIfAllUnchanged(ctx, guards, writes)
	if err != nil {
		return err
	}
	if !swapped {
		return ErrRecoveryKeyringReplaceConflict
	}
	initAt := time.Now().UTC()
	b.initializedAt.Store(initAt)
	if err := b.persistMetadata(ctx, barrierMetadata{InitializedAt: initAt}); err != nil {
		emitAudit(b.config.AuditLogger, "replace-recovery-keyring", "barrier", b.config.RootKeyPath,
			"deny", map[string]string{"error": err.Error()})
		return err
	}
	emitAudit(b.config.AuditLogger, "replace-recovery-keyring", "barrier", b.config.RootKeyPath,
		"allow", map[string]string{"replaced": "stale-record", "strategy": string(sealed.Strategy)})
	return nil
}

func containsEpoch(epochs []uint64, epoch uint64) bool {
	for _, ep := range epochs {
		if ep == epoch {
			return true
		}
	}
	return false
}
