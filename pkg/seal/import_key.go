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
	"log/slog"
	"time"
)

// ExportSealedBlob returns the raw sealed root-key blob persisted at
// RootKeyPath. The blob is a JSON-encoded SealedRootKey that was produced
// during Initialize (or a prior import) and is already encrypted by the
// tenant's own sealing strategy. It is safe to ship verbatim to follower
// replicas for self-managed import via ImportSealedBlob.
//
// The barrier does NOT need to be unsealed: the blob is at-rest ciphertext
// sealed by the tenant's strategy, so no plaintext key material is exposed by
// this call.
//
// Returns ErrNotInitialized when no root-key blob has been persisted yet.
func (b *StorageBarrier) ExportSealedBlob(ctx context.Context) ([]byte, error) {
	blob, err := b.persistedRootKeyBlob(ctx)
	if err != nil {
		return nil, err
	}
	return blob, nil
}

// ImportSealedBlob initializes this replica barrier with a portable sealed
// root key blob produced by the leader under the tenant's OWN sealing
// strategy (node-independent). The blob is persisted verbatim via PutIfAbsent;
// the barrier remains sealed. The tenant unseals this replica later using
// their own credential.
//
// ImportSealedBlob does NOT unseal the barrier. Callers must invoke Unseal
// separately once the tenant's credential is available.
//
// Returns ErrAlreadyInitialized (idempotent) if a root key blob already
// exists at RootKeyPath, and ErrImportSealedBlobShamir, persisting nothing,
// for a Shamir blob: that key is bound to its node's own wrapped-key and
// holder-roster records, so a replica keys itself through ArmShamir. An
// owner-key blob is refused the same way with *OwnerKeyCeremonyRequiredError:
// it carries none of the owner's wraps, so nothing would open the replica.
func (b *StorageBarrier) ImportSealedBlob(ctx context.Context, blob []byte) error {
	if blob == nil {
		return ErrImportSealedBlobNil
	}

	// Pre-validate structural soundness before writing to storage.
	// SetSealedRootKey performs the same checks on Unseal; validating here
	// surfaces corruption at import time rather than at the next boot.
	var sealed SealedRootKey
	if err := json.Unmarshal(blob, &sealed); err != nil {
		return ErrImportSealedBlobInvalid
	}
	if sealed.Epoch == 0 || len(sealed.Salt) != 32 {
		return ErrImportSealedBlobInvalid
	}
	epochFound := false
	for _, ep := range sealed.KnownEpochs {
		if ep == sealed.Epoch {
			epochFound = true
			break
		}
	}
	if !epochFound {
		return ErrImportSealedBlobInvalid
	}
	if sealed.Strategy == StrategyShamir {
		return ErrImportSealedBlobShamir
	}
	if sealed.Strategy == StrategyOwnerKey {
		return &OwnerKeyCeremonyRequiredError{}
	}

	exists, err := b.base.Exists(ctx, b.config.RootKeyPath)
	if err != nil {
		return err
	}
	if exists {
		return ErrAlreadyInitialized
	}

	stored, err := b.base.PutIfAbsent(ctx, b.config.RootKeyPath, blob)
	if err != nil {
		return err
	}
	if !stored {
		return ErrAlreadyInitialized
	}

	initAt := time.Now().UTC()
	b.initializedAt.Store(initAt)

	if err := b.persistMetadata(ctx, barrierMetadata{InitializedAt: initAt}); err != nil {
		emitAudit(b.config.AuditLogger, "import-sealed-blob", "barrier", b.config.RootKeyPath,
			"deny", map[string]string{"error": err.Error()})
		return err
	}

	emitAudit(b.config.AuditLogger, "import-sealed-blob", "barrier", b.config.RootKeyPath,
		"allow", map[string]string{"strategy": string(sealed.Strategy)})

	b.logger.Info("barrier sealed blob imported (replica unseals later)",
		slog.String("strategy", string(sealed.Strategy)),
		slog.Uint64("epoch", sealed.Epoch))

	return nil
}
