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
	// Verifying opens the backup's manifest, so it takes the same key
	// reference the decryption below does.
	verifyResult, err := bs.VerifyBackupWithKeyRef(ctx, f.restoreBackupID, f.restoreDecryptionKeyRef)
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

	slog.Info("offline restore: bootstrapping shard before import", "backup_id", f.restoreBackupID, "shard_id", shardCfg.ShardID)
	if err := startShard(ctx, f, host, createFn, shardCfg); err != nil {
		return &RestoreBackupError{Phase: "bootstrap", BackupID: f.restoreBackupID, ShardID: shardCfg.ShardID, Err: err}
	}
	if err := host.StopShard(shardCfg.ShardID); err != nil {
		return &RestoreBackupError{Phase: "stop", BackupID: f.restoreBackupID, ShardID: shardCfg.ShardID, Err: err}
	}

	slog.Info("offline restore: importing backup artifact", "backup_id", f.restoreBackupID, "shard_id", shardCfg.ShardID, "bytes", len(data))
	if err := provider.RestoreShard(ctx, shardCfg.ShardID, data); err != nil {
		if errors.Is(err, logdb.ErrSnapshotOutOfDate) {
			slog.Warn("offline restore: backup does not advance the shard's already-recorded snapshot; "+
				"treating as already applied and starting from the existing state",
				"backup_id", f.restoreBackupID, "shard_id", shardCfg.ShardID)
		} else {
			return &RestoreBackupError{Phase: "import", BackupID: f.restoreBackupID, ShardID: shardCfg.ShardID, Err: err}
		}
	}

	slog.Info("offline restore: starting shard from restored state", "backup_id", f.restoreBackupID, "shard_id", shardCfg.ShardID)
	if err := startShard(ctx, f, host, createFn, shardCfg); err != nil {
		return &RestoreBackupError{Phase: "restart", BackupID: f.restoreBackupID, ShardID: shardCfg.ShardID, Err: err}
	}

	slog.Info("offline restore: complete", "backup_id", f.restoreBackupID, "shard_id", shardCfg.ShardID)
	return nil
}

// restoreStandaloneFromBackup performs an OFFLINE, one-shot restore of part
// of a standalone node from a durable backup, before any listener opens this
// boot. units is the node's own unit set; it must reach the stores the node
// goes on to serve from.
//
// The backup is verified first. RestoreBackup then authenticates every unit
// and the audit trail, whatever part is asked for, and checks that every
// target is empty, before the first write. A restore refused by either leaves
// the node as it was.
//
// A failure is a *RestoreBackupError that names the phase:
//
//   - "open-backup-store": the backup repository cannot be opened.
//   - "open-backup-service": the key-wrap configuration is refused.
//   - "verify": the backup cannot be read or verified. A backup that is read
//     and found invalid is a *RestoreBackupVerifyError instead.
//   - "decrypt": the backup cannot be opened as a whole standalone node: its
//     key is missing or wrong, its contents do not authenticate, or it is a
//     raft or partial backup. Nothing was written.
//   - "import": a target already holds data, or a write failed.
//
// A standalone backup is always encrypted, so --allow-plaintext-restore has
// nothing to allow and is refused at the "decrypt" phase.
func restoreStandaloneFromBackup(ctx context.Context, f *startFlags, units service.StandaloneUnitProvider, part service.RestorePart, complianceAudit audit.AuditLogger, auditPolicy audit.FailurePolicy) error {
	fail := func(phase string, err error) error {
		return &RestoreBackupError{Phase: phase, BackupID: f.restoreBackupID, Err: err}
	}
	if f.allowPlaintextRestore {
		return fail("decrypt", &service.BackupAddressingModeError{Field: "allow_plaintext_restore", Mode: service.BackupRunModeStandalone})
	}
	backupStore, err := openBackupStore(f)
	if err != nil {
		return fail("open-backup-store", err)
	}
	if backupStore == nil {
		return &RestoreBackupSourceRequiredError{}
	}
	defer func() { _ = backupStore.Close() }()

	target := &restoreTargetUnits{StandaloneUnitProvider: units}
	backupOpts := []service.BackupServiceOption{
		service.WithStandaloneUnits(target),
		service.WithBackupSink(backupsink.New(backupStore)),
		service.WithKeyDir(f.backupKeyDir),
		service.WithAuditLogger(complianceAudit),
		service.WithAuditFailurePolicy(auditPolicy),
	}
	// An embedder's injected key-wrap provider is honored here as on the
	// shard restore and the live service.
	if keyWrapInjection.registry != nil {
		backupOpts = append(backupOpts, service.WithKeyWrapRegistry(keyWrapInjection.registry))
	}
	if keyWrapInjection.provider != nil {
		backupOpts = append(backupOpts, service.WithKeyWrapProvider(keyWrapInjection.provider))
	}
	backupSvc, err := service.NewBackupService(nil, backupOpts...)
	if err != nil {
		return fail("open-backup-service", err)
	}
	// This one-shot service is discarded on return: release its cached
	// "software" key-wrap provider's *os.Root.
	if bs, ok := backupSvc.(*service.BackupService); ok {
		defer func() { _ = bs.Close() }()
	}

	slog.Info("offline standalone restore: verifying backup", "backup_id", f.restoreBackupID)
	verifyResult, err := verifyStandaloneBackup(ctx, backupSvc, f.restoreBackupID, f.restoreDecryptionKeyRef)
	if err != nil {
		return fail("verify", err)
	}
	if !verifyResult.Valid {
		return &RestoreBackupVerifyError{BackupID: f.restoreBackupID, Result: *verifyResult}
	}

	if _, err := backupSvc.RestoreBackup(ctx, service.RestoreOptions{
		BackupID:         f.restoreBackupID,
		DecryptionKeyRef: f.restoreDecryptionKeyRef,
		Part:             part,
	}); err != nil {
		if !target.reached {
			return fail("decrypt", err)
		}
		return fail("import", err)
	}
	slog.Info("offline standalone restore: part complete", "backup_id", f.restoreBackupID, "part", int(part))
	return nil
}

// restoreTargetUnits is the unit set a boot restore imports into. It records
// whether the restore got as far as the target: the backup service checks the
// targets only once the whole backup is open and authenticated, so a failure
// before that is the backup's, and one after it the target's.
type restoreTargetUnits struct {
	service.StandaloneUnitProvider
	reached bool
}

// CheckRestoreTargets records that the backup is open, then checks.
func (u *restoreTargetUnits) CheckRestoreTargets(ctx context.Context, units []service.BackupUnit, withAudit bool) error {
	u.reached = true
	return u.StandaloneUnitProvider.CheckRestoreTargets(ctx, units, withAudit)
}

// verifyStandaloneBackup verifies the backup id. A service that can verify
// under a key reference does so under keyRef, the operator's override: the
// reference recorded in the backup may name nothing on a recovery node. Any
// other service verifies without it, and the restore still authenticates the
// backup under keyRef before it writes.
func verifyStandaloneBackup(ctx context.Context, backupSvc service.BackupServicer, id, keyRef string) (*service.VerifyResult, error) {
	if v, ok := backupSvc.(interface {
		VerifyBackupWithKeyRef(ctx context.Context, id, keyRef string) (*service.VerifyResult, error)
	}); ok {
		return v.VerifyBackupWithKeyRef(ctx, id, keyRef)
	}
	return backupSvc.VerifyBackup(ctx, id)
}
