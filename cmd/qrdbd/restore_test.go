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
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/internal/netport"
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/service/backupsink"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/file"
)

// TestRestoreShardFromBackup_RequiresBackupDir verifies that
// restoreShardFromBackup refuses --restore-backup-id when --backup-dir is
// unset, before touching the host at all (the function's very first check),
// so passing a nil host/createFn here is safe.
func TestRestoreShardFromBackup_RequiresBackupDir(t *testing.T) {
	f := &startFlags{restoreBackupID: "some-backup-id"}

	err := restoreShardFromBackup(context.Background(), f, nil, nil, quicraftconfig.Config{}, nil, audit.FailClosed)
	if err == nil {
		t.Fatal("restoreShardFromBackup: expected an error when --backup-dir is unset, got nil")
	}
	var srcErr *RestoreBackupSourceRequiredError
	if !errors.As(err, &srcErr) {
		t.Fatalf("restoreShardFromBackup: err = %v (%T), want *RestoreBackupSourceRequiredError", err, err)
	}
}

// TestRestoreShardFromBackup_MissingBackupFailsVerify verifies that a
// --restore-backup-id naming a backup that does not exist in the
// --backup-dir repository fails during the pre-restore verify step (before
// any shard bootstrap/stop/import), surfacing a wrapped RestoreBackupError
// rather than silently proceeding.
func TestRestoreShardFromBackup_MissingBackupFailsVerify(t *testing.T) {
	f := &startFlags{
		backupDir:       t.TempDir(),
		restoreBackupID: "does-not-exist",
	}

	err := restoreShardFromBackup(context.Background(), f, nil, nil, quicraftconfig.Config{ShardID: 1}, nil, audit.FailClosed)
	if err == nil {
		t.Fatal("restoreShardFromBackup: expected an error for an unknown backup ID, got nil")
	}
	var restoreErr *RestoreBackupError
	if !errors.As(err, &restoreErr) {
		t.Fatalf("restoreShardFromBackup: err = %v (%T), want *RestoreBackupError", err, err)
	}
	if restoreErr.Phase != "verify" {
		t.Fatalf("restoreShardFromBackup: Phase = %q, want %q", restoreErr.Phase, "verify")
	}
}

// TestRestoreShardFromBackup_UnopenableBackupDir: a --backup-dir naming a
// regular file cannot hold a backup repository, and the restore fails at
// opening it, before any verify or shard work.
func TestRestoreShardFromBackup_UnopenableBackupDir(t *testing.T) {
	notADir := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(notADir, []byte("x"), 0o600); err != nil {
		t.Fatalf("writing the file: %v", err)
	}
	f := &startFlags{backupDir: notADir, restoreBackupID: "some-backup-id"}

	err := restoreShardFromBackup(context.Background(), f, nil, nil, quicraftconfig.Config{ShardID: 1}, nil, audit.FailClosed)
	var restoreErr *RestoreBackupError
	if !errors.As(err, &restoreErr) {
		t.Fatalf("restoreShardFromBackup: err = %v (%T), want *RestoreBackupError", err, err)
	}
	if restoreErr.Phase != "open-backup-store" {
		t.Fatalf("restoreShardFromBackup: Phase = %q, want %q", restoreErr.Phase, "open-backup-store")
	}
}

// fixtureSnapshotProvider is a minimal service.ShardSnapshotProvider used
// only to seed a real, encrypted backup into a file-backed sink for
// TestRestoreShardFromBackup_DecryptFailureIsNotMisreportedAsShardMissing.
type fixtureSnapshotProvider struct {
	shardID uint64
	data    []byte
}

func (p *fixtureSnapshotProvider) AvailableShards(context.Context) ([]uint64, error) {
	return []uint64{p.shardID}, nil
}

func (p *fixtureSnapshotProvider) SnapshotShard(_ context.Context, shardID uint64) ([]byte, error) {
	if shardID != p.shardID {
		return nil, errors.New("unknown shard")
	}
	return p.data, nil
}

func (p *fixtureSnapshotProvider) RestoreShard(context.Context, uint64, []byte) error {
	return nil
}

// seedPlaintextBackup writes a plaintext backup with the given ID into a
// file-backed sink at dir, holding data as shardID's payload.
func seedPlaintextBackup(t *testing.T, dir, backupID string, shardID uint64, data []byte) {
	t.Helper()
	store, err := file.New(dir)
	if err != nil {
		t.Fatalf("file.New: %v", err)
	}
	defer func() { _ = store.Close() }()
	svc, err := service.NewBackupService(&fixtureSnapshotProvider{shardID: shardID, data: data},
		service.WithBackupSink(backupsink.New(store)),
		service.WithIDGenerator(func() string { return backupID }),
	)
	if err != nil {
		t.Fatalf("NewBackupService: %v", err)
	}
	if _, err := svc.CreateBackup(context.Background(), service.BackupOptions{
		Destination: "test-fixture-plaintext",
		Encryption:  service.EncryptionNone,
		ShardIDs:    []uint64{shardID},
	}); err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
}

// TestRunStart_OfflineRestoreRefusesANonSnapshotArtifact drives the boot-time
// restore against a real host: the system shard is bootstrapped and stopped,
// and an artifact whose payload is not a snapshot fails the import, ending
// the boot before anything serves.
func TestRunStart_OfflineRestoreRefusesANonSnapshotArtifact(t *testing.T) {
	p, err := drawDaemonPorts()
	if err != nil {
		t.Fatalf("draw ports: %v", err)
	}
	f := fullStartFlags(t.TempDir(), p)
	f.backupDir = t.TempDir()
	f.restoreBackupID = "fixture-backup"
	f.allowPlaintextRestore = true
	seedPlaintextBackup(t, f.backupDir, f.restoreBackupID, shard.ShardKV, []byte("not-a-snapshot"))

	err = runStartUntilExit(t, f)
	var restoreErr *RestoreBackupError
	if !errors.As(err, &restoreErr) {
		t.Fatalf("runStart = %v (%T), want *RestoreBackupError", err, err)
	}
	if restoreErr.Phase != "import" || restoreErr.ShardID != shard.ShardKV {
		t.Fatalf("RestoreBackupError = phase %q shard %d, want phase %q shard %d", restoreErr.Phase, restoreErr.ShardID, "import", shard.ShardKV)
	}
}

// TestRestoreShardFromBackup_DecryptFailureIsNotMisreportedAsShardMissing
// proves a decrypt-phase failure OTHER than a genuinely missing shard --
// here, a tampered authenticated manifest (*service.
// BackupManifestInvalidError), which leaves the shard's own checksum
// untouched so pre-restore verification still passes -- surfaces as a
// *RestoreBackupError with Phase "decrypt", never the generic
// *RestoreBackupShardNotInArtifactError. Before this fix
// (cmd/qrdbd/restore.go:116, go-qrdb security review,
// backup-encrypt-default) EVERY DecryptBackupShard error other than
// *service.BackupDecryptionFailedError -- including this one -- was
// mapped to "shard not in artifact", even though the shard is genuinely
// present and merely failed authentication for an unrelated reason.
func TestRestoreShardFromBackup_DecryptFailureIsNotMisreportedAsShardMissing(t *testing.T) {
	backupDir := t.TempDir()
	keyDir := t.TempDir()
	const keyName = "backup.key"
	key := make([]byte, 32)
	for i := range key {
		key[i] = byte(i)
	}
	if err := os.WriteFile(filepath.Join(keyDir, keyName), key, 0o600); err != nil {
		t.Fatalf("writing key file: %v", err)
	}

	backupStore, err := file.New(backupDir)
	if err != nil {
		t.Fatalf("file.New: %v", err)
	}
	defer func() { _ = backupStore.Close() }()

	sink := backupsink.New(backupStore)
	const shardID = uint64(1)
	provider := &fixtureSnapshotProvider{shardID: shardID, data: []byte("shard-plaintext")}
	backupSvc, err := service.NewBackupService(provider,
		service.WithBackupSink(sink),
		service.WithKeyDir(keyDir),
		service.WithIDGenerator(func() string { return "fixture-backup" }),
	)
	if err != nil {
		t.Fatalf("NewBackupService: %v", err)
	}
	if _, err := backupSvc.CreateBackup(context.Background(), service.BackupOptions{
		Destination: "test-fixture",
		KeyRef:      keyName,
		ShardIDs:    []uint64{shardID},
	}); err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	// A wrong --restore-decryption-key-file on an intact backup: VerifyBackup
	// authenticates the sealed manifest with the backup's own key reference
	// and passes, so the failure this test exercises is reached strictly at
	// the decrypt phase, for a shard genuinely present in the artifact.
	const wrongKeyName = "wrong.key"
	wrongKey := make([]byte, 32)
	for i := range wrongKey {
		wrongKey[i] = byte(0xFF - i)
	}
	if err := os.WriteFile(filepath.Join(keyDir, wrongKeyName), wrongKey, 0o600); err != nil {
		t.Fatalf("writing wrong key file: %v", err)
	}
	ctx := context.Background()

	f := &startFlags{
		backupDir:               backupDir,
		restoreBackupID:         "fixture-backup",
		backupKeyDir:            keyDir,
		restoreDecryptionKeyRef: wrongKeyName,
	}

	err = restoreShardFromBackup(ctx, f, nil, nil, quicraftconfig.Config{ShardID: shardID}, nil, audit.FailClosed)
	if err == nil {
		t.Fatal("restoreShardFromBackup: expected an error, got nil")
	}

	var notInArtifact *RestoreBackupShardNotInArtifactError
	if errors.As(err, &notInArtifact) {
		t.Fatalf("restoreShardFromBackup: err = %v, want a decrypt-phase *RestoreBackupError, NOT "+
			"*RestoreBackupShardNotInArtifactError -- the shard is genuinely present in the artifact", err)
	}
	var restoreErr *RestoreBackupError
	if !errors.As(err, &restoreErr) {
		t.Fatalf("restoreShardFromBackup: err = %v (%T), want *RestoreBackupError", err, err)
	}
	if restoreErr.Phase != "decrypt" {
		t.Fatalf("restoreShardFromBackup: Phase = %q, want %q", restoreErr.Phase, "decrypt")
	}

	// A tampered sealed manifest (shard payload and checksum untouched) is
	// refused before the decrypt phase: every node's VerifyBackup now
	// authenticates the manifest (#1777), so it is a verify failure, and
	// still never "shard not in artifact".
	info, err := sink.ReadInfo(ctx, "fixture-backup")
	if err != nil {
		t.Fatalf("ReadInfo: %v", err)
	}
	shards, err := sink.ReadShards(ctx, "fixture-backup")
	if err != nil {
		t.Fatalf("ReadShards: %v", err)
	}
	envelope, err := sink.ReadEnvelope(ctx, "fixture-backup")
	if err != nil {
		t.Fatalf("ReadEnvelope: %v", err)
	}
	envelope.SealedManifest[len(envelope.SealedManifest)-1] ^= 0xFF
	if err := sink.Write(ctx, *info, shards, envelope); err != nil {
		t.Fatalf("Write (re-persisting the tampered manifest): %v", err)
	}
	f.restoreDecryptionKeyRef = ""
	err = restoreShardFromBackup(ctx, f, nil, nil, quicraftconfig.Config{ShardID: shardID}, nil, audit.FailClosed)
	var verifyErr *RestoreBackupVerifyError
	if !errors.As(err, &verifyErr) {
		t.Fatalf("restoreShardFromBackup (tampered manifest): err = %v (%T), want *RestoreBackupVerifyError", err, err)
	}
	if errors.As(err, &notInArtifact) {
		t.Fatalf("restoreShardFromBackup (tampered manifest): err = %v, NOT *RestoreBackupShardNotInArtifactError", err)
	}
}

// TestRestoreShardFromBackup_PlaintextRestoreAudited proves the offline,
// boot-time disaster-recovery restore path (restoreShardFromBackup) wires
// the compliance audit trail into the BackupService it builds, so a
// plaintext ("none") backup's restore is recorded through
// DecryptBackupShard's own gate+settle audit exactly like the live
// daemon's RestoreBackup/DecryptBackupShard calls are.
//
// Before this fix, restoreShardFromBackup built its BackupService with
// WithBackupSink/WithKeyDir and the key-wrap injection options but never
// WithAuditLogger/WithAuditFailurePolicy, although start.go already has
// the compliance trail open at this point in boot (it opens before the
// seal subsystem, and restoreShardFromBackup runs inside initializeNode,
// called after that) -- so a plaintext offline restore left NO audit
// record at all, unlike every other path into DecryptBackupShard.
func TestRestoreShardFromBackup_PlaintextRestoreAudited(t *testing.T) {
	backupDir := t.TempDir()
	backupStore, err := file.New(backupDir)
	if err != nil {
		t.Fatalf("file.New: %v", err)
	}
	defer func() { _ = backupStore.Close() }()

	sink := backupsink.New(backupStore)
	const shardID = uint64(1)
	provider := &fixtureSnapshotProvider{shardID: shardID, data: []byte("plaintext-shard")}
	seedSvc, err := service.NewBackupService(provider,
		service.WithBackupSink(sink),
		service.WithIDGenerator(func() string { return "fixture-backup" }),
	)
	if err != nil {
		t.Fatalf("NewBackupService: %v", err)
	}
	if _, err := seedSvc.CreateBackup(context.Background(), service.BackupOptions{
		Destination: "test-fixture-plaintext",
		Encryption:  service.EncryptionNone,
		ShardIDs:    []uint64{shardID},
	}); err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	ring := audit.NewRingBuffer(0)
	f := &startFlags{
		backupDir:             backupDir,
		restoreBackupID:       "fixture-backup",
		allowPlaintextRestore: true,
	}

	// restoreShardFromBackup itself fails at the bootstrap phase (a nil
	// host), but the gate (and, via the deferred settle, the WHOLE
	// bracketed sequence's own outcome) now wraps decrypt THROUGH
	// restart, not merely DecryptBackupShard's own decrypt step (go-qrdb
	// security review, backup-encrypt-default round 4, B5 offline) --
	// so the settle record below must carry a FAILURE outcome, not
	// success, even though decrypt itself succeeded.
	err = restoreShardFromBackup(context.Background(), f, nil, nil, quicraftconfig.Config{ShardID: shardID}, ring, audit.FailClosed)
	if err == nil {
		t.Fatal("restoreShardFromBackup: expected an error from the nil host at the bootstrap phase, got nil")
	}
	var restoreErr *RestoreBackupError
	if !errors.As(err, &restoreErr) {
		t.Fatalf("restoreShardFromBackup: err = %v (%T), want *RestoreBackupError", err, err)
	}
	if restoreErr.Phase == "decrypt" {
		t.Fatalf("restoreShardFromBackup failed at the decrypt phase (%v): expected it to get past DecryptBackupShard", restoreErr.Err)
	}

	var restoreEvents []audit.AuditEvent
	for _, ev := range ring.Snapshot() {
		if ev.Action == "backup.restore" {
			restoreEvents = append(restoreEvents, ev)
		}
	}
	if len(restoreEvents) != 2 {
		t.Fatalf("got %d backup.restore audit events on the offline restore path, want exactly 2 (gate + settle)", len(restoreEvents))
	}
	if restoreEvents[0].Outcome != audit.OutcomePermitted {
		t.Fatalf("gate event Outcome = %q, want %q", restoreEvents[0].Outcome, audit.OutcomePermitted)
	}
	// The OUTCOME, not merely the count: the bracketed sequence failed
	// (at bootstrap, a nil host), so the settle record must say so --
	// never OutcomeSuccess for a restore that did not complete.
	if restoreEvents[1].Outcome == audit.OutcomeSuccess {
		t.Fatalf("settle event Outcome = %q, want a failure outcome: the overall restore sequence failed at phase %q", restoreEvents[1].Outcome, restoreErr.Phase)
	}
}

// TestRestoreShardFromBackup_PlaintextRefusedWithoutOptIn proves the
// offline restore path refuses a plaintext backup with a typed error
// when --allow-plaintext-restore is not set, before anything else runs
// (no bootstrap, no audit gate -- nothing happened, so nothing is
// recorded).
func TestRestoreShardFromBackup_PlaintextRefusedWithoutOptIn(t *testing.T) {
	backupDir := t.TempDir()
	backupStore, err := file.New(backupDir)
	if err != nil {
		t.Fatalf("file.New: %v", err)
	}
	defer func() { _ = backupStore.Close() }()

	sink := backupsink.New(backupStore)
	const shardID = uint64(1)
	provider := &fixtureSnapshotProvider{shardID: shardID, data: []byte("plaintext-shard")}
	seedSvc, err := service.NewBackupService(provider,
		service.WithBackupSink(sink),
		service.WithIDGenerator(func() string { return "fixture-backup-no-optin" }),
	)
	if err != nil {
		t.Fatalf("NewBackupService: %v", err)
	}
	if _, err := seedSvc.CreateBackup(context.Background(), service.BackupOptions{
		Destination: "test-fixture-plaintext-no-optin",
		Encryption:  service.EncryptionNone,
		ShardIDs:    []uint64{shardID},
	}); err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	ring := audit.NewRingBuffer(0)
	f := &startFlags{
		backupDir:       backupDir,
		restoreBackupID: "fixture-backup-no-optin",
		// allowPlaintextRestore left false: the default.
	}

	err = restoreShardFromBackup(context.Background(), f, nil, nil, quicraftconfig.Config{ShardID: shardID}, ring, audit.FailClosed)
	if err == nil {
		t.Fatal("restoreShardFromBackup: expected an error for a plaintext backup with no --allow-plaintext-restore")
	}
	var restoreErr *RestoreBackupError
	if !errors.As(err, &restoreErr) {
		t.Fatalf("restoreShardFromBackup: err = %v (%T), want *RestoreBackupError", err, err)
	}
	var notAllowed *service.BackupPlaintextRestoreNotAllowedError
	if !errors.As(restoreErr, &notAllowed) {
		t.Fatalf("restoreShardFromBackup: err = %v, want it to wrap *service.BackupPlaintextRestoreNotAllowedError", err)
	}
	if len(ring.Snapshot()) != 0 {
		t.Fatalf("refused before the gate ran: expected 0 audit events, got %d", len(ring.Snapshot()))
	}
}

// fakeInjectedProvider is a same-shaped keywrap.Provider test double
// standing in for a go-xkms hardware/cloud-KMS provider, proving the
// INJECTION SEAM works -- never a real xkms type (go-qrdb never imports
// go-xkms). It XORs the DEK with a fixed, provider-held byte, which is
// enough to prove THIS instance (not the built-in "software" provider)
// was the one actually invoked.
type fakeInjectedProvider struct {
	id string
}

func (p *fakeInjectedProvider) ProviderID() string { return p.id }

func (p *fakeInjectedProvider) Wrap(_ context.Context, _ string, dek []byte) ([]byte, error) {
	out := make([]byte, len(dek))
	for i, b := range dek {
		out[i] = b ^ 0x5A
	}
	return out, nil
}

func (p *fakeInjectedProvider) Unwrap(_ context.Context, _ string, wrapped []byte) ([]byte, error) {
	out := make([]byte, len(wrapped))
	for i, b := range wrapped {
		out[i] = b ^ 0x5A
	}
	return out, nil
}

// TestRestoreShardFromBackup_UsesInjectedKeyWrapProvider proves the
// offline restore path (restoreShardFromBackup) resolves a backup's
// KeyProviderID through the SAME keyWrapInjection this daemon's live
// BuildServices call reads (start.go), not a hardcoded default registry
// of its own -- before this fix, restore.go built a bare
// service.NewBackupService with no way to receive an injected provider at
// all (go-qrdb security review, backup-encrypt-default #B6).
func TestRestoreShardFromBackup_UsesInjectedKeyWrapProvider(t *testing.T) {
	fake := &fakeInjectedProvider{id: "fake-hw"}
	prev := keyWrapInjection
	keyWrapInjection.provider = fake
	t.Cleanup(func() { keyWrapInjection = prev })

	backupDir := t.TempDir()
	backupStore, err := file.New(backupDir)
	if err != nil {
		t.Fatalf("file.New: %v", err)
	}
	defer func() { _ = backupStore.Close() }()

	sink := backupsink.New(backupStore)
	const shardID = uint64(1)
	plaintext := []byte("shard-plaintext-via-injected-provider")
	provider := &fixtureSnapshotProvider{shardID: shardID, data: plaintext}

	// Seed the backup with the SAME injected provider directly (standing
	// in for what the live daemon's BuildServices call would have done
	// with the identical keyWrapInjection.provider).
	seedSvc, err := service.NewBackupService(provider,
		service.WithBackupSink(sink),
		service.WithKeyWrapProvider(fake),
		service.WithIDGenerator(func() string { return "fixture-backup" }),
	)
	if err != nil {
		t.Fatalf("NewBackupService: %v", err)
	}
	if _, err := seedSvc.CreateBackup(context.Background(), service.BackupOptions{
		Destination:   "test-fixture-injected",
		KeyProviderID: "fake-hw",
		KeyRef:        "irrelevant-to-the-fake",
		ShardIDs:      []uint64{shardID},
	}); err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	f := &startFlags{
		backupDir:       backupDir,
		restoreBackupID: "fixture-backup",
	}

	// restoreShardFromBackup itself only reaches the point of returning
	// the decrypted shard bytes before touching a (nil, in this test)
	// quicraft.Host; capture that by making SnapshotShard's returned
	// bytes distinguishable and asserting the offline path got past
	// decrypt successfully to the bootstrap phase (where the nil host
	// finally surfaces), rather than failing at "decrypt" -- which is
	// exactly what happens if the fake provider is NOT resolved.
	err = restoreShardFromBackup(context.Background(), f, nil, nil, quicraftconfig.Config{ShardID: shardID}, nil, audit.FailClosed)
	if err == nil {
		t.Fatal("restoreShardFromBackup: expected an error from the nil host at the bootstrap phase, got nil")
	}
	var restoreErr *RestoreBackupError
	if !errors.As(err, &restoreErr) {
		t.Fatalf("restoreShardFromBackup: err = %v (%T), want *RestoreBackupError", err, err)
	}
	if restoreErr.Phase == "decrypt" {
		t.Fatalf("restoreShardFromBackup failed at the decrypt phase (%v): the injected fake provider was not used", restoreErr.Err)
	}
}

// TestRestoreShardFromBackup_UsesInjectedKeyWrapRegistry is the registry half
// of TestRestoreShardFromBackup_UsesInjectedKeyWrapProvider: an embedder that
// injects a keywrap.Registry, rather than a single provider, has the offline
// restore resolve the backup's KeyProviderID through that registry too.
func TestRestoreShardFromBackup_UsesInjectedKeyWrapRegistry(t *testing.T) {
	fake := &fakeInjectedProvider{id: "fake-hw"}
	reg := keywrap.NewRegistry()
	if err := reg.Register("fake-hw", func() (keywrap.Provider, error) { return fake, nil }); err != nil {
		t.Fatalf("Register: %v", err)
	}
	prev := keyWrapInjection
	keyWrapInjection.registry = reg
	t.Cleanup(func() { keyWrapInjection = prev })

	backupDir := t.TempDir()
	backupStore, err := file.New(backupDir)
	if err != nil {
		t.Fatalf("file.New: %v", err)
	}
	defer func() { _ = backupStore.Close() }()

	const shardID = uint64(1)
	seedSvc, err := service.NewBackupService(&fixtureSnapshotProvider{shardID: shardID, data: []byte("shard-plaintext-via-injected-registry")},
		service.WithBackupSink(backupsink.New(backupStore)),
		service.WithKeyWrapRegistry(reg),
		service.WithIDGenerator(func() string { return "fixture-backup" }),
	)
	if err != nil {
		t.Fatalf("NewBackupService: %v", err)
	}
	if _, err := seedSvc.CreateBackup(context.Background(), service.BackupOptions{
		Destination:   "test-fixture-injected-registry",
		KeyProviderID: "fake-hw",
		KeyRef:        "irrelevant-to-the-fake",
		ShardIDs:      []uint64{shardID},
	}); err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	f := &startFlags{backupDir: backupDir, restoreBackupID: "fixture-backup"}
	err = restoreShardFromBackup(context.Background(), f, nil, nil, quicraftconfig.Config{ShardID: shardID}, nil, audit.FailClosed)
	var restoreErr *RestoreBackupError
	if !errors.As(err, &restoreErr) {
		t.Fatalf("restoreShardFromBackup: err = %v (%T), want *RestoreBackupError from the nil host", err, err)
	}
	if restoreErr.Phase == "decrypt" {
		t.Fatalf("restoreShardFromBackup failed at the decrypt phase (%v): the injected registry was not used", restoreErr.Err)
	}
}

// fixedRaftTenantKeyrings is a service.RaftTenantKeyringSource that returns
// the same keyrings on every backup.
type fixedRaftTenantKeyrings []service.RaftTenantKeyring

func (k fixedRaftTenantKeyrings) RaftTenantKeyrings(context.Context) ([]service.RaftTenantKeyring, error) {
	return k, nil
}

// singleNodeRaftFlags is a transport-less single-replica raft node in a
// fresh data directory, the smallest node initializeNode starts for real.
func singleNodeRaftFlags(t *testing.T) *startFlags {
	t.Helper()
	port, err := netport.FreePortOn(testBindHost, netport.NetworkUDP)
	require.NoError(t, err)
	addr := "127.0.0.1:" + strconv.Itoa(port)
	return &startFlags{
		smType:          "memory",
		discoveryMethod: "static",
		peers:           []string{"1=" + addr},
		dataDir:         t.TempDir(),
		listen:          addr,
		raftAddress:     addr,
		shardID:         1,
		replicaID:       1,
		deploymentID:    1,
		logFormat:       "text",
		logLevel:        "error",
		host:            testBindHost,
	}
}

// raftBootBackupID is the id seedRaftShardBackup gives its backup.
const raftBootBackupID = "raft-boot"

// seedRaftShardBackup snapshots a live single-node raft shard into an
// encrypted backup in a fresh backup directory and returns that directory
// and the key directory holding the backup's key. A non-nil keyrings makes
// the backup carry them in its sealed manifest, as a raft node's backup
// carries its system-managed volume tenants' recovery keyrings.
func seedRaftShardBackup(t *testing.T, keyrings []service.RaftTenantKeyring) (backupDir, keyDir string) {
	t.Helper()
	ctx := context.Background()
	backupDir, keyDir = t.TempDir(), t.TempDir()
	const keyName = "backup.key"
	require.NoError(t, os.WriteFile(filepath.Join(keyDir, keyName), bytes.Repeat([]byte{0x5a}, 32), 0o600))

	src := singleNodeRaftFlags(t)
	host, err := initializeNode(ctx, src, nil, nil, audit.FailClosed)
	require.NoError(t, err)
	defer func() { _ = host.Close() }()

	store, err := file.New(backupDir)
	require.NoError(t, err)
	defer func() { _ = store.Close() }()
	opts := []service.BackupServiceOption{
		service.WithBackupSink(backupsink.New(store)),
		service.WithKeyDir(keyDir),
		service.WithIDGenerator(func() string { return raftBootBackupID }),
	}
	if keyrings != nil {
		opts = append(opts, service.WithRaftTenantKeyrings(fixedRaftTenantKeyrings(keyrings)))
	}
	// A shard that has applied nothing yet has no snapshot to export: wait
	// until it elected itself and a snapshot of it can be taken.
	provider := service.NewHostShardSnapshotProvider(newHostAdapter(host))
	require.Eventually(t, func() bool {
		_, err := provider.SnapshotShard(ctx, src.shardID)
		return err == nil
	}, 30*time.Second, 20*time.Millisecond, "the seeded shard never produced a snapshot")
	svc, err := service.NewBackupService(provider, opts...)
	require.NoError(t, err)
	if bs, ok := svc.(*service.BackupService); ok {
		defer func() { _ = bs.Close() }()
	}
	info, err := svc.CreateBackup(ctx, service.BackupOptions{
		Destination: raftBootBackupID,
		KeyRef:      keyName,
		ShardIDs:    []uint64{src.shardID},
	})
	require.NoError(t, err)
	require.NotEqual(t, service.EncryptionNone, info.Encryption, "the seeded backup must be encrypted to carry a manifest")
	return backupDir, keyDir
}

// restoreRaftBoot restores backupDir's raft backup into dataDir (a fresh
// directory when empty) as a single-node raft node through initializeNode,
// the raft boot restore path, and returns the flags the restore filled in.
func restoreRaftBoot(t *testing.T, backupDir, keyDir, dataDir string) *startFlags {
	t.Helper()
	f := singleNodeRaftFlags(t)
	if dataDir != "" {
		f.dataDir = dataDir
	}
	f.backupDir, f.backupKeyDir, f.restoreBackupID = backupDir, keyDir, raftBootBackupID
	host, err := initializeNode(context.Background(), f, nil, nil, audit.FailClosed)
	require.NoError(t, err, "the raft boot restore of a valid encrypted backup must complete")
	require.NoError(t, host.Close())
	return f
}

// Booting the same restore again onto the data directory it already
// restored is not an error: the backup does not advance the shard's
// recorded snapshot, so the import is taken as already applied and the
// shard starts from its existing state. That state may be newer than the
// backup, so its keyrings are not handed over again: only the import that
// took the backup's data offers them (the first boot installed them).
func TestRestoreShardFromBackup_RerunOnRestoredDataDir(t *testing.T) {
	auto := service.RaftTenantKeyring{TenantID: "auto", AutoUnseal: true, Keyring: []byte(`{"version":1,"tenant":"auto"}`)}
	backupDir, keyDir := seedRaftShardBackup(t, []service.RaftTenantKeyring{auto})
	first := restoreRaftBoot(t, backupDir, keyDir, "")
	require.Equal(t, map[string][]byte{auto.TenantID: auto.Keyring}, first.carriedKeyrings)
	again := restoreRaftBoot(t, backupDir, keyDir, first.dataDir)
	require.Nil(t, again.carriedKeyrings, "a stale import offered the backup's keyrings")
}

// A raft boot restore hands the backup's carried recovery keyrings to the
// rest of the boot: by the time the restored shard is running (and so
// before runStart builds the tenant barrier registry that re-attaches the
// volume tenants), f.carriedKeyrings holds the keyring of every
// system-managed tenant the backup carries, and nothing else. A
// passphrase-held tenant's keyring and an empty keyring are not installed.
func TestRestoreShardFromBackup_CarriedKeyringsHandedToBoot(t *testing.T) {
	auto := service.RaftTenantKeyring{TenantID: "auto", AutoUnseal: true, Keyring: []byte(`{"version":1,"tenant":"auto"}`)}
	held := service.RaftTenantKeyring{TenantID: "held", AutoUnseal: false, Keyring: []byte(`{"version":1,"tenant":"held"}`)}
	empty := service.RaftTenantKeyring{TenantID: "empty", AutoUnseal: true}
	backupDir, keyDir := seedRaftShardBackup(t, []service.RaftTenantKeyring{auto, held, empty})

	f := restoreRaftBoot(t, backupDir, keyDir, "")
	require.Equal(t, map[string][]byte{auto.TenantID: auto.Keyring}, f.carriedKeyrings)
}

// A raft backup that carries no keyrings leaves f.carriedKeyrings nil, so
// runStart installs nothing in the tenant barrier registry and a volume
// tenant stays sealed for its holders.
func TestRestoreShardFromBackup_NoCarriedKeyringsInstallsNothing(t *testing.T) {
	t.Run("no keyring source", func(t *testing.T) {
		backupDir, keyDir := seedRaftShardBackup(t, nil)
		f := restoreRaftBoot(t, backupDir, keyDir, "")
		require.Nil(t, f.carriedKeyrings)
	})
	t.Run("only passphrase-held tenants", func(t *testing.T) {
		backupDir, keyDir := seedRaftShardBackup(t, []service.RaftTenantKeyring{
			{TenantID: "held", Keyring: []byte(`{"version":1}`)},
		})
		f := restoreRaftBoot(t, backupDir, keyDir, "")
		require.Nil(t, f.carriedKeyrings)
	})
}

// The offline bootstrap of a boot restore onto an empty data directory
// refuses each bad input with its typed error, naming the flag at fault,
// before it builds the seal-window node (none of these cases reaches it:
// the sub is nil).
func TestBootstrapOffline_RefusesBadInputsBeforeTheCeremony(t *testing.T) {
	dir := t.TempDir()
	write := func(name, content string) string {
		path := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
		return path
	}
	bundle, err := generateCATLS()
	require.NoError(t, err)
	cert := write("admin.pem", string(bundle.CertPEM))
	pin := write("pin", "123456\n")
	empty := write("empty", "")
	notCert := write("not-cert.pem", "not a certificate\n")

	flags := func(strategy string, mutate func(f *startFlags)) *startFlags {
		f := &startFlags{
			restoreBackupID:       "boot",
			sealConfig:            qrdbconfig.SealConfig{Enabled: true, Strategy: strategy},
			unsealCredentialsFile: pin,
			restoreAdminCertFile:  cert,
			restoreSOPINFile:      pin,
			restoreUserPINFile:    pin,
		}
		if mutate != nil {
			mutate(f)
		}
		return f
	}
	ctx := context.Background()

	t.Run("shamir strategy", func(t *testing.T) {
		_, err := bootstrapOffline(ctx, flags(string(seal.StrategyShamir), nil), nil, nil, nil, nil, nil)
		var strategyErr *BootRestoreBootstrapStrategyError
		require.ErrorAs(t, err, &strategyErr)
		require.Equal(t, string(seal.StrategyShamir), strategyErr.Strategy)
		require.Contains(t, err.Error(), `"shamir"`)
	})

	t.Run("none strategy needs no unseal secret but still the admin certificate", func(t *testing.T) {
		_, err := bootstrapOffline(ctx, flags(string(seal.StrategyNone), func(f *startFlags) {
			f.unsealCredentialsFile = ""
			f.restoreAdminCertFile = ""
		}), nil, nil, nil, nil, nil)
		var required *BootRestoreBootstrapFlagRequiredError
		require.ErrorAs(t, err, &required)
		require.Equal(t, flagRestoreAdminCertFile, required.Flag)
	})

	for _, tc := range []struct {
		name   string
		mutate func(f *startFlags)
		flag   string
	}{
		{"unreadable admin certificate", func(f *startFlags) { f.restoreAdminCertFile = filepath.Join(dir, "missing") }, flagRestoreAdminCertFile},
		{"admin certificate not PEM", func(f *startFlags) { f.restoreAdminCertFile = notCert }, flagRestoreAdminCertFile},
		{"empty SO PIN", func(f *startFlags) { f.restoreSOPINFile = empty }, flagRestoreSOPINFile},
		{"empty user PIN", func(f *startFlags) { f.restoreUserPINFile = empty }, flagRestoreUserPINFile},
		{"empty unseal credentials", func(f *startFlags) { f.unsealCredentialsFile = empty }, flagUnsealCredentialsFile},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := bootstrapOffline(ctx, flags("", tc.mutate), nil, nil, nil, nil, nil)
			var bootErr *BootRestoreBootstrapError
			require.ErrorAs(t, err, &bootErr)
			require.Equal(t, tc.flag, bootErr.Flag)
			require.Error(t, errors.Unwrap(bootErr))
			require.Contains(t, err.Error(), tc.flag)
		})
	}
}

// A refused bootstrap ceremony is reported against the flag whose input it
// rejected, and against none when the cause is not one of them.
func TestBootstrapRefusedFlag(t *testing.T) {
	cause := errors.New("bad certificate")
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"admin certificate", &ceremony.AdminCredentialRejectedError{Cause: cause}, flagRestoreAdminCertFile},
		{"SO PIN", ceremony.ErrInvalidSOPIN, flagRestoreSOPINFile},
		{"user PIN", ceremony.ErrInvalidUserPIN, flagRestoreUserPINFile},
		{"other", cause, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, bootstrapRefusedFlag(tc.err))
		})
	}
}

// BootRestoreBootstrapError names the flag when there is one, and
// unwraps to its cause either way; OfflineUnsealError names the source.
func TestBootRestoreOfflineErrors(t *testing.T) {
	cause := errors.New("cause")
	withFlag := &BootRestoreBootstrapError{Flag: flagRestoreSOPINFile, Err: cause}
	require.Equal(t, "boot restore offline bootstrap: "+flagRestoreSOPINFile+": cause", withFlag.Error())
	require.ErrorIs(t, withFlag, cause)

	noFlag := &BootRestoreBootstrapError{Err: errBootstrapLeftSealed}
	require.Equal(t, "boot restore offline bootstrap: "+errBootstrapLeftSealed.Error(), noFlag.Error())
	require.ErrorIs(t, noFlag, errBootstrapLeftSealed)

	unseal := &OfflineUnsealError{Source: "stdin", Err: cause}
	require.Contains(t, unseal.Error(), "from stdin: cause")
	require.ErrorIs(t, unseal, cause)
}

// readRestoreAdminCert accepts one PEM certificate and refuses everything
// else: a missing file, a directory, an oversized file, a non-certificate
// PEM block, and a CERTIFICATE block that does not parse.
func TestReadRestoreAdminCert(t *testing.T) {
	dir := t.TempDir()
	write := func(name string, content []byte) string {
		path := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(path, content, 0o600))
		return path
	}
	bundle, err := generateCATLS()
	require.NoError(t, err)

	got, err := readRestoreAdminCert(write("ok.pem", bundle.CertPEM))
	require.NoError(t, err)
	require.Equal(t, bundle.CertPEM, got)

	_, err = readRestoreAdminCert(filepath.Join(dir, "missing"))
	require.ErrorIs(t, err, os.ErrNotExist)

	_, err = readRestoreAdminCert(t.TempDir())
	require.Error(t, err, "a directory is not a certificate file")

	_, err = readRestoreAdminCert(write("big.pem", bytes.Repeat([]byte("x"), maxRestoreAdminCertBytes+1)))
	require.ErrorContains(t, err, strconv.Itoa(maxRestoreAdminCertBytes))

	_, err = readRestoreAdminCert(write("note.pem", []byte("-----BEGIN NOTE-----\nAAAA\n-----END NOTE-----\n")))
	require.ErrorIs(t, err, errNoAdminCertificate)

	_, err = readRestoreAdminCert(write("bad.pem", []byte("-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n")))
	require.Error(t, err)
	require.NotErrorIs(t, err, errNoAdminCertificate)
}

// readUnsealCredentials refuses a directory: the read fails, and no
// partial secret is returned.
func TestReadUnsealCredentials_DirectoryRefused(t *testing.T) {
	got, err := readUnsealCredentials(t.TempDir())
	require.Error(t, err)
	require.Nil(t, got)
}
