// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"context"
	"errors"
	"log/slog"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/service/backupsink"
)

// restoreShardFromBackup performs an OFFLINE, one-shot disaster-recovery
// restore of shardCfg.ShardID from a durable backup, before the shard is
// ever exposed to client traffic this boot.
//
// # Why offline
//
// *quicraft.Host.ImportSnapshot refuses two things, both deliberate Raft
// safety invariants (go-quicraft/pkg/host.go): it refuses to import into a
// shard that is currently RUNNING, and it refuses an artifact whose index
// does not ADVANCE the shard's recorded snapshot. A live, in-place restore
// therefore requires stopping the target shard first — but on this daemon's
// default single-shard deployment the same shard hosts the system tenant's
// auth/user data, so stopping it while the server is serving requests takes
// down authentication for every subsequent admin call, including the one
// that would restart it (see test/integration/backup_cli_test.go's header
// for the empirically confirmed deadlock). Performing the restore BEFORE any
// API listener opens — while nothing has authenticated and nothing is
// mid-request — sidesteps that deadlock entirely without weakening either
// quicraft invariant.
//
// # Sequence
//
//  1. Verify the backup's checksum (fail closed on a corrupt/incomplete
//     artifact before touching the shard at all).
//  2. Bootstrap the shard normally (StartShard). A shard the host has never
//     started has no LogDB bootstrap record, and ImportSnapshot refuses an
//     unrecorded shard (ErrShardNotFound) exactly like a running one — this
//     also covers the true "brand new / totally lost node" disaster-recovery
//     case, where the on-disk LogDB is itself empty.
//  3. Stop it (ImportSnapshot's "not running" precondition).
//  4. Import the backup artifact for this shard. An artifact that does not
//     advance the shard's already-recorded snapshot (logdb.ErrSnapshotOutOfDate,
//     e.g. a repeated invocation of this same flag against an
//     already-restored shard) is treated as an idempotent no-op — the shard
//     already carries the data this restore would have produced — rather
//     than a fatal error, so a stale --restore-backup-id left on an operator
//     script does not wedge the next boot. Any other import failure aborts
//     the boot rather than start the shard from a half-imported or corrupt
//     state.
//  5. Start the shard again, now recovering the imported (or, in the
//     idempotent-skip case, already-restored) state, and hand control back to
//     the normal boot sequence.
func restoreShardFromBackup(ctx context.Context, f *startFlags, host *quicraft.Host, createFn sm.CreateFunc, shardCfg quicraftconfig.Config, complianceAudit audit.AuditLogger, auditPolicy audit.FailurePolicy) (err error) {
	backupStore, err := openBackupStore(f)
	if err != nil {
		return &RestoreBackupError{Phase: "open-backup-store", BackupID: f.restoreBackupID, ShardID: shardCfg.ShardID, Err: err}
	}
	if backupStore == nil {
		return &RestoreBackupSourceRequiredError{}
	}
	defer func() { _ = backupStore.Close() }()

	sink := backupsink.New(backupStore)
	provider := service.NewHostShardSnapshotProvider(newHostAdapter(host))
	// The compliance audit trail is already open by the time boot reaches
	// here (start.go opens it before the seal subsystem); threading it
	// and this node's audit failure posture through means a plaintext
	// restore on THIS path is recorded exactly like the live daemon's own
	// RestoreBackup/DecryptBackupShard calls, instead of silently having
	// no audit logger at all (go-qrdb security review,
	// backup-encrypt-default #B5).
	backupOpts := []service.BackupServiceOption{
		service.WithBackupSink(sink),
		service.WithKeyDir(f.backupKeyDir),
		service.WithAuditLogger(complianceAudit),
		service.WithAuditFailurePolicy(auditPolicy),
	}
	// Shared with this daemon's live BuildServices call (start.go) so an
	// embedder's injected key-wrap provider is honored on the offline
	// restore path too, not only the live one (go-qrdb security review,
	// backup-encrypt-default #B6).
	if keyWrapInjection.registry != nil {
		backupOpts = append(backupOpts, service.WithKeyWrapRegistry(keyWrapInjection.registry))
	}
	if keyWrapInjection.provider != nil {
		backupOpts = append(backupOpts, service.WithKeyWrapProvider(keyWrapInjection.provider))
	}
	backupSvc, err := service.NewBackupService(provider, backupOpts...)
	if err != nil {
		return &RestoreBackupError{Phase: "open-backup-store", BackupID: f.restoreBackupID, ShardID: shardCfg.ShardID, Err: err}
	}
	// NewBackupService always returns *service.BackupService; the type
	// assertion only reaches DecryptBackupShard, a capability outside the
	// BackupServicer interface (see that method's own doc comment for why).
	bs, ok := backupSvc.(*service.BackupService)
	if !ok {
		return &RestoreBackupError{Phase: "open-backup-store", BackupID: f.restoreBackupID, ShardID: shardCfg.ShardID, Err: &RestoreBackupServiceTypeError{}}
	}
	// This one-shot service is discarded once this function returns;
	// release its cached "software" key-wrap provider's *os.Root (if the
	// default registry ever resolved one) rather than leaking it for the
	// remaining life of this boot.
	defer func() { _ = bs.Close() }()

	slog.Info("offline restore: verifying backup", "backup_id", f.restoreBackupID, "shard_id", shardCfg.ShardID)
	verifyResult, err := backupSvc.VerifyBackup(ctx, f.restoreBackupID)
	if err != nil {
		return &RestoreBackupError{Phase: "verify", BackupID: f.restoreBackupID, ShardID: shardCfg.ShardID, Err: err}
	}
	if !verifyResult.Valid {
		return &RestoreBackupVerifyError{BackupID: f.restoreBackupID, Result: *verifyResult}
	}

	// The backup's own stored state decides whether this is a plaintext
	// restore -- never the operator's flag alone, and never inferred: a
	// plaintext restore proceeds only when BOTH the backup's own
	// BackupInfo.Encryption says "none" AND the operator passed
	// --allow-plaintext-restore. Fetched before DecryptBackupShard: the
	// gate (and, on success, the settle registered below) must bracket
	// the WHOLE remaining sequence -- decrypt, bootstrap, stop, import,
	// restart -- not merely the decrypt step DecryptBackupShard itself
	// performs (go-qrdb security review, backup-encrypt-default round 4,
	// B5 offline).
	info, err := backupSvc.GetBackup(ctx, f.restoreBackupID)
	if err != nil {
		return &RestoreBackupError{Phase: "metadata", BackupID: f.restoreBackupID, ShardID: shardCfg.ShardID, Err: err}
	}
	if info.Encryption == service.EncryptionNone {
		if !f.allowPlaintextRestore {
			return &RestoreBackupError{
				Phase:    "decrypt",
				BackupID: f.restoreBackupID,
				ShardID:  shardCfg.ShardID,
				Err:      &service.BackupPlaintextRestoreNotAllowedError{BackupID: f.restoreBackupID},
			}
		}
		if gateErr := bs.GatePlaintextRestore(ctx, f.restoreBackupID, info.Destination); gateErr != nil {
			return &RestoreBackupError{Phase: "decrypt", BackupID: f.restoreBackupID, ShardID: shardCfg.ShardID, Err: gateErr}
		}
		defer func() {
			bs.SettlePlaintextRestore(ctx, f.restoreBackupID, info.Destination, err)
		}()
	}

	// DecryptBackupShard resolves and unwraps the backup's envelope (a
	// no-op for an EncryptionNone backup) and returns this shard's
	// plaintext -- reading shard bytes any other way here would import
	// ciphertext directly for an encrypted backup. allowPlaintext here is
	// NOT the raw operator flag: it is gated on the SAME info.Encryption
	// read used just above to decide whether to gate/audit at all. If the
	// backup's stored state changes between that GetBackup and this call
	// -- e.g. a plaintext downgrade written to the artifact after this
	// function already observed "encrypted" -- passing the raw flag
	// unconditionally would let DecryptBackupShard's own, independent
	// re-read of the backup accept the now-plaintext shard with
	// allowPlaintext=true even though the gate/settle above never ran
	// for it (that branch was skipped entirely). Passing the gated value
	// instead means a backup that was NOT observed as plaintext here
	// never reaches DecryptBackupShard with permission to treat one as
	// plaintext, closing that TOCTOU window.
	data, err := bs.DecryptBackupShard(ctx, f.restoreBackupID, shardCfg.ShardID, f.restoreDecryptionKeyRef,
		f.allowPlaintextRestore && info.Encryption == service.EncryptionNone)
	if err != nil {
		// Only a shard genuinely absent from the artifact is reported as
		// "shard not in artifact" -- every other failure (a wrong key, a
		// tampered shard or manifest, a metadata/artifact mismatch, an
		// unregistered provider) is a decrypt-phase failure and is
		// reported as such, not collapsed into the same generic message
		// (go-qrdb security review, backup-encrypt-default; previously
		// every non-*BackupDecryptionFailedError here, including these,
		// was mapped to "shard not in artifact").
		var notFound *service.BackupShardNotFoundError
		if errors.As(err, &notFound) {
			return &RestoreBackupShardNotInArtifactError{BackupID: f.restoreBackupID, ShardID: shardCfg.ShardID}
		}
		return &RestoreBackupError{Phase: "decrypt", BackupID: f.restoreBackupID, ShardID: shardCfg.ShardID, Err: err}
	}
	// The backup's carried tenant recovery keyrings (plan 1777 F18, part
	// 3), read from its authenticated manifest once the shard decrypted
	// (so a wrong key is reported as the decrypt failure it is). They are
	// handed to the boot only once this backup's shard import succeeded
	// (below); the tenant barrier registry installs them over the pool's
	// stale records once it exists.
	carried, err := bs.CarriedTenantKeyrings(ctx, f.restoreBackupID, f.restoreDecryptionKeyRef)
	if err != nil {
		return &RestoreBackupError{Phase: "read-tenant-keyrings", BackupID: f.restoreBackupID, ShardID: shardCfg.ShardID, Err: err}
	}

	slog.Info("offline restore: bootstrapping shard before import", "backup_id", f.restoreBackupID, "shard_id", shardCfg.ShardID)
	if err := startShard(ctx, f, host, createFn, shardCfg); err != nil {
		return &RestoreBackupError{Phase: "bootstrap", BackupID: f.restoreBackupID, ShardID: shardCfg.ShardID, Err: err}
	}
	if err := host.StopShard(shardCfg.ShardID); err != nil {
		return &RestoreBackupError{Phase: "stop", BackupID: f.restoreBackupID, ShardID: shardCfg.ShardID, Err: err}
	}

	slog.Info("offline restore: importing backup artifact", "backup_id", f.restoreBackupID, "shard_id", shardCfg.ShardID, "bytes", len(data))
	if err := provider.RestoreShard(ctx, shardCfg.ShardID, data); err != nil {
		if !errors.Is(err, logdb.ErrSnapshotOutOfDate) {
			return &RestoreBackupError{Phase: "import", BackupID: f.restoreBackupID, ShardID: shardCfg.ShardID, Err: err}
		}
		// The shard keeps its newer state, so the backup's older recovery
		// keyrings are not offered to the tenant barrier registry: only the
		// import that took this backup's data hands its keyrings over.
		slog.Warn("offline restore: backup does not advance the shard's already-recorded snapshot; "+
			"treating as already applied and starting from the existing state without its carried keyrings",
			"backup_id", f.restoreBackupID, "shard_id", shardCfg.ShardID)
	} else {
		for _, k := range carried {
			if k.AutoUnseal && len(k.Keyring) > 0 {
				if f.carriedKeyrings == nil {
					f.carriedKeyrings = make(map[string][]byte, len(carried))
				}
				f.carriedKeyrings[k.TenantID] = k.Keyring
			}
		}
	}

	slog.Info("offline restore: starting shard from restored state", "backup_id", f.restoreBackupID, "shard_id", shardCfg.ShardID)
	if err := startShard(ctx, f, host, createFn, shardCfg); err != nil {
		return &RestoreBackupError{Phase: "restart", BackupID: f.restoreBackupID, ShardID: shardCfg.ShardID, Err: err}
	}

	slog.Info("offline restore: complete", "backup_id", f.restoreBackupID, "shard_id", shardCfg.ShardID)
	return nil
}

// restoreStandaloneFromBackup performs the OFFLINE full restore of a
// standalone backup onto this fresh standalone node, before any listener
// opens: it verifies the backup, then restores every unit and the audit
// trail prefix through units. A raft backup is refused with
// *service.BackupRunModeMismatchError, a unit that already holds a record
// with *service.RestoreTargetNotEmptyError, and --allow-plaintext-restore
// with *service.BackupAddressingModeError: standalone has no plaintext path.
func restoreStandaloneFromBackup(ctx context.Context, f *startFlags, units service.StandaloneUnitProvider, part service.RestorePart, complianceAudit audit.AuditLogger, auditPolicy audit.FailurePolicy) error {
	if f.allowPlaintextRestore {
		return &RestoreBackupError{Phase: "decrypt", BackupID: f.restoreBackupID,
			Err: &service.BackupAddressingModeError{Field: "allow_plaintext_restore", Mode: service.BackupRunModeStandalone}}
	}
	backupStore, err := openBackupStore(f)
	if err != nil {
		return &RestoreBackupError{Phase: "open-backup-store", BackupID: f.restoreBackupID, Err: err}
	}
	if backupStore == nil {
		return &RestoreBackupSourceRequiredError{}
	}
	defer func() { _ = backupStore.Close() }()

	backupOpts := []service.BackupServiceOption{
		service.WithStandaloneUnits(units),
		service.WithBackupSink(backupsink.New(backupStore)),
		service.WithKeyDir(f.backupKeyDir),
		service.WithAuditLogger(complianceAudit),
		service.WithAuditFailurePolicy(auditPolicy),
	}
	if keyWrapInjection.registry != nil {
		backupOpts = append(backupOpts, service.WithKeyWrapRegistry(keyWrapInjection.registry))
	}
	if keyWrapInjection.provider != nil {
		backupOpts = append(backupOpts, service.WithKeyWrapProvider(keyWrapInjection.provider))
	}
	backupSvc, err := service.NewBackupService(nil, backupOpts...)
	if err != nil {
		return &RestoreBackupError{Phase: "open-backup-store", BackupID: f.restoreBackupID, Err: err}
	}
	if bs, ok := backupSvc.(*service.BackupService); ok {
		defer func() { _ = bs.Close() }()
	}

	slog.Info("offline standalone restore: verifying backup", "backup_id", f.restoreBackupID)
	verifyResult, err := verifyStandaloneBackup(ctx, backupSvc, f.restoreBackupID, f.restoreDecryptionKeyRef)
	if err != nil {
		return &RestoreBackupError{Phase: "verify", BackupID: f.restoreBackupID, Err: err}
	}
	if !verifyResult.Valid {
		return &RestoreBackupVerifyError{BackupID: f.restoreBackupID, Result: *verifyResult}
	}
	if _, err := backupSvc.RestoreBackup(ctx, service.RestoreOptions{
		BackupID:         f.restoreBackupID,
		DecryptionKeyRef: f.restoreDecryptionKeyRef,
		Part:             part,
	}); err != nil {
		return &RestoreBackupError{Phase: "import", BackupID: f.restoreBackupID, Err: err}
	}
	slog.Info("offline standalone restore: part complete", "backup_id", f.restoreBackupID, "part", int(part))
	return nil
}

// verifyStandaloneBackup verifies the backup a boot restore is about to import
// under the same key reference the import uses: --restore-decryption-key-file
// overrides the reference the backup records for both, so a recovery node that
// holds the backup key under another name verifies and restores alike.
func verifyStandaloneBackup(ctx context.Context, backupSvc service.BackupServicer, id, keyRef string) (*service.VerifyResult, error) {
	if bs, ok := backupSvc.(*service.BackupService); ok {
		return bs.VerifyBackupWithKeyRef(ctx, id, keyRef)
	}
	return backupSvc.VerifyBackup(ctx, id)
}
