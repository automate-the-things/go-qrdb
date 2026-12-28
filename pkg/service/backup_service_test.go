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

package service

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/cert/certtest"
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/lock"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

// sharedKeyDir is the one directory every test's software-provider key
// files live in for this test binary's run (TestMain creates/removes it).
// SoftwareProvider confines every key file to ONE configured directory
// (go-qrdb security review, backup-encrypt-default #B4): KeyRef and
// DecryptionKeyRef are now bare file NAMES inside it, never paths, so
// every test in this file shares the directory via mustNewBackupService's
// automatic WithKeyDir rather than minting its own.
var sharedKeyDir string

// TestMain creates sharedKeyDir once for this package's test binary and
// removes it on exit. Safe to own here: this is pkg/service's only
// TestMain, and every other test file's behavior is unaffected by it.
func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "qrdb-backup-keytest-")
	if err != nil {
		panic(err)
	}
	sharedKeyDir = dir
	code := m.Run()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}

// mustNewBackupService calls NewBackupService, failing t on error, and
// always applies WithKeyDir(sharedKeyDir) in addition to opts (applied
// first, so an opts entry that supplies its own WithKeyWrapRegistry/
// WithKeyWrapProvider is unaffected -- WithKeyDir only matters to the
// DEFAULT registry's lazily-constructed "software" provider).
func mustNewBackupService(t *testing.T, provider ShardSnapshotProvider, opts ...BackupServiceOption) BackupServicer {
	t.Helper()
	allOpts := make([]BackupServiceOption, 0, len(opts)+1)
	allOpts = append(allOpts, WithKeyDir(sharedKeyDir))
	allOpts = append(allOpts, opts...)
	svc, err := NewBackupService(provider, allOpts...)
	if err != nil {
		t.Fatalf("NewBackupService: %v", err)
	}
	return svc
}

// writeTestKeyFile writes a fresh 32-byte key file into sharedKeyDir and
// returns its bare NAME, suitable for use as BackupOptions.KeyRef /
// RestoreOptions.DecryptionKeyRef against the "software" keywrap provider
// (go-qrdb security review, backup-encrypt-default #B4: KeyRef is a name
// inside the configured key directory, never a path).
func writeTestKeyFile(t *testing.T, fill byte) string {
	t.Helper()
	name := "key-" + strconv.Itoa(int(fill)) + ".key"
	data := make([]byte, 32)
	for i := range data {
		data[i] = fill + byte(i)
	}
	if err := os.WriteFile(filepath.Join(sharedKeyDir, name), data, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	return name
}

// ---------------------------------------------------------------------------
// Mock snapshot provider
// ---------------------------------------------------------------------------

type mockSnapshotProvider struct {
	shards        map[uint64][]byte
	restoreErr    error
	restoreErrFor map[uint64]error // per-shard override, checked before restoreErr
	snapshotErr   error
	availableErr  error
	restoreCalls  atomic.Int32
}

func newMockSnapshotProvider() *mockSnapshotProvider {
	return &mockSnapshotProvider{
		shards: map[uint64][]byte{
			1: []byte("shard-1-data"),
			2: []byte("shard-2-data"),
			3: []byte("shard-3-data"),
		},
	}
}

func (m *mockSnapshotProvider) AvailableShards(_ context.Context) ([]uint64, error) {
	if m.availableErr != nil {
		return nil, m.availableErr
	}
	ids := make([]uint64, 0, len(m.shards))
	for id := range m.shards {
		ids = append(ids, id)
	}
	return ids, nil
}

func (m *mockSnapshotProvider) SnapshotShard(_ context.Context, shardID uint64) ([]byte, error) {
	if m.snapshotErr != nil {
		return nil, m.snapshotErr
	}
	data, ok := m.shards[shardID]
	if !ok {
		return nil, errors.New("shard not found")
	}
	return data, nil
}

func (m *mockSnapshotProvider) RestoreShard(_ context.Context, shardID uint64, _ []byte) error {
	m.restoreCalls.Add(1)
	if err, ok := m.restoreErrFor[shardID]; ok {
		return err
	}
	return m.restoreErr
}

// mockOnlineSnapshotProvider extends mockSnapshotProvider with
// OnlineShardRestorer, so BackupService.RestoreBackup's per-shard loop
// prefers RestoreShardOnline over the plain RestoreShard.
type mockOnlineSnapshotProvider struct {
	mockSnapshotProvider
	onlineErr   error
	onlineCalls atomic.Int32
}

func newMockOnlineSnapshotProvider() *mockOnlineSnapshotProvider {
	return &mockOnlineSnapshotProvider{mockSnapshotProvider: *newMockSnapshotProvider()}
}

func (m *mockOnlineSnapshotProvider) RestoreShardOnline(_ context.Context, _ uint64, _ []byte) error {
	m.onlineCalls.Add(1)
	return m.onlineErr
}

var _ OnlineShardRestorer = (*mockOnlineSnapshotProvider)(nil)

// ---------------------------------------------------------------------------
// CreateBackup tests
// ---------------------------------------------------------------------------

func TestBackupService_CreateBackup_Success(t *testing.T) {
	provider := newMockSnapshotProvider()
	idCounter := 0
	svc := mustNewBackupService(t, provider, WithIDGenerator(func() string {
		idCounter++
		return "backup-" + string(rune('0'+idCounter))
	}))

	ctx := context.Background()
	info, err := svc.CreateBackup(ctx, BackupOptions{
		Destination: "/backups/daily",
		Encryption:  EncryptionNone,
		Metadata:    map[string]string{"env": "test"},
	})
	if err != nil {
		t.Fatalf("CreateBackup returned error: %v", err)
	}
	if info.ID == "" {
		t.Fatal("expected non-empty backup ID")
	}
	if info.Status != BackupStatusComplete {
		t.Fatalf("expected status complete, got %s", info.Status)
	}
	if info.ShardCount != 3 {
		t.Fatalf("expected 3 shards, got %d", info.ShardCount)
	}
	if info.Size == 0 {
		t.Fatal("expected non-zero backup size")
	}
	if info.Checksum == "" {
		t.Fatal("expected non-empty checksum")
	}
	if info.Destination != "/backups/daily" {
		t.Fatalf("expected destination /backups/daily, got %s", info.Destination)
	}
	if info.Compression != CompressionNone {
		t.Fatalf("expected compression none, got %s", info.Compression)
	}
	if info.Encryption != EncryptionNone {
		t.Fatalf("expected encryption none, got %s", info.Encryption)
	}
	if info.Metadata["env"] != "test" {
		t.Fatalf("expected metadata env=test, got %s", info.Metadata["env"])
	}
	if info.Duration == 0 {
		t.Fatal("expected non-zero duration")
	}
}

func TestBackupService_CreateBackup_EmptyDestination(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)

	ctx := context.Background()
	_, err := svc.CreateBackup(ctx, BackupOptions{})
	if err == nil {
		t.Fatal("expected error for empty destination")
	}
	var empty *BackupEmptyDestinationError
	if !errors.As(err, &empty) {
		t.Fatalf("expected BackupEmptyDestinationError, got %T: %v", err, err)
	}
}

func TestBackupService_CreateBackup_InvalidCompression(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)

	ctx := context.Background()
	_, err := svc.CreateBackup(ctx, BackupOptions{
		Destination: "/backups/test",
		Compression: "bogus",
	})
	if err == nil {
		t.Fatal("expected error for invalid compression")
	}
	var invalidComp *BackupInvalidCompressionError
	if !errors.As(err, &invalidComp) {
		t.Fatalf("expected BackupInvalidCompressionError, got %T: %v", err, err)
	}
}

func TestBackupService_CreateBackup_InvalidEncryption(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)

	ctx := context.Background()
	_, err := svc.CreateBackup(ctx, BackupOptions{
		Destination: "/backups/test",
		Encryption:  "bogus",
	})
	if err == nil {
		t.Fatal("expected error for invalid encryption")
	}
	var invalidEnc *BackupInvalidEncryptionError
	if !errors.As(err, &invalidEnc) {
		t.Fatalf("expected BackupInvalidEncryptionError, got %T: %v", err, err)
	}
}

func TestBackupService_CreateBackup_EncryptionWithoutKey(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)

	ctx := context.Background()
	_, err := svc.CreateBackup(ctx, BackupOptions{
		Destination: "/backups/test",
		Encryption:  EncryptionAES256,
	})
	if err == nil {
		t.Fatal("expected error for encryption without key")
	}
	var keyRequired *BackupEncryptionKeyRequiredError
	if !errors.As(err, &keyRequired) {
		t.Fatalf("expected BackupEncryptionKeyRequiredError, got %T: %v", err, err)
	}
}

// TestBackupService_CreateBackup_DefaultEncryptionWithoutKey is the
// OWNER-RULING conformance scenario "default with no key is refused":
// BackupOptions.Encryption left entirely EMPTY (never asked for encryption
// at all) and no key supplied must be refused with the typed error that
// names BOTH ways out, distinct from BackupEncryptionKeyRequiredError
// (which fires only when aes256 was named explicitly).
func TestBackupService_CreateBackup_DefaultEncryptionWithoutKey(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)

	ctx := context.Background()
	_, err := svc.CreateBackup(ctx, BackupOptions{
		Destination: "/backups/test",
	})
	if err == nil {
		t.Fatal("expected error for the default encryption with no key")
	}
	var required *BackupEncryptionRequiredError
	if !errors.As(err, &required) {
		t.Fatalf("expected BackupEncryptionRequiredError, got %T: %v", err, err)
	}
}

func TestBackupService_CreateBackup_WithEncryption(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)
	keyPath := writeTestKeyFile(t, 0x01)

	ctx := context.Background()
	info, err := svc.CreateBackup(ctx, BackupOptions{
		Destination: "/backups/encrypted",
		Encryption:  EncryptionAES256,
		KeyRef:      keyPath,
	})
	if err != nil {
		t.Fatalf("CreateBackup with encryption returned error: %v", err)
	}
	if info.Encryption != EncryptionAES256 {
		t.Fatalf("expected encryption aes256, got %s", info.Encryption)
	}
	if info.KeyProviderID != keywrap.SoftwareProviderID {
		t.Fatalf("KeyProviderID = %q, want %q", info.KeyProviderID, keywrap.SoftwareProviderID)
	}
}

// TestBackupService_CreateBackup_DefaultEncryptionWithKeyRestores is the
// OWNER-RULING conformance scenario "default with a key produces an
// encrypted backup that restores": BackupOptions.Encryption left entirely
// EMPTY (the default applies) with a key supplied succeeds, records
// EncryptionAES256 (not merely "not none"), and the backup restores
// automatically -- RestoreOptions needs no key at all, because the
// envelope stores the key reference used at create time and the service
// resolves it itself.
func TestBackupService_CreateBackup_DefaultEncryptionWithKeyRestores(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)
	ctx := context.Background()
	keyPath := writeTestKeyFile(t, 0x02)

	created, err := svc.CreateBackup(ctx, BackupOptions{
		Destination: "/backups/default-encrypted",
		KeyRef:      keyPath,
	})
	if err != nil {
		t.Fatalf("CreateBackup with the default encryption and a key: %v", err)
	}
	if created.Encryption != EncryptionAES256 {
		t.Fatalf("Encryption = %q, want %q: the default must resolve to aes256, not merely survive validation", created.Encryption, EncryptionAES256)
	}

	// Restoring with no override at all succeeds: the envelope's own
	// stored key reference is used automatically.
	result, err := svc.RestoreBackup(ctx, RestoreOptions{BackupID: created.ID})
	if err != nil {
		t.Fatalf("RestoreBackup using the stored key reference: %v", err)
	}
	if result.ShardsRestored == 0 {
		t.Fatal("RestoreBackup restored 0 shards, want the backup's full shard set")
	}
}

func TestBackupService_CreateBackup_WithCompression(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)

	ctx := context.Background()
	info, err := svc.CreateBackup(ctx, BackupOptions{
		Destination: "/backups/compressed",
		Compression: CompressionZstd,
		Encryption:  EncryptionNone,
	})
	if err != nil {
		t.Fatalf("CreateBackup with compression returned error: %v", err)
	}
	if info.Compression != CompressionZstd {
		t.Fatalf("expected compression zstd, got %s", info.Compression)
	}
}

func TestBackupService_CreateBackup_SpecificShards(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)

	ctx := context.Background()
	info, err := svc.CreateBackup(ctx, BackupOptions{
		Destination: "/backups/partial",
		ShardIDs:    []uint64{1, 3},
		Encryption:  EncryptionNone,
	})
	if err != nil {
		t.Fatalf("CreateBackup with specific shards returned error: %v", err)
	}
	if info.ShardCount != 2 {
		t.Fatalf("expected 2 shards, got %d", info.ShardCount)
	}
}

func TestBackupService_CreateBackup_SnapshotError(t *testing.T) {
	provider := newMockSnapshotProvider()
	provider.snapshotErr = errors.New("snapshot failed")
	svc := mustNewBackupService(t, provider)

	ctx := context.Background()
	info, err := svc.CreateBackup(ctx, BackupOptions{
		Destination: "/backups/fail",
		Encryption:  EncryptionNone,
	})
	if err == nil {
		t.Fatal("expected error when snapshot fails")
	}
	var createErr *BackupCreateError
	if !errors.As(err, &createErr) {
		t.Fatalf("expected BackupCreateError, got %T: %v", err, err)
	}
	if info.Status != BackupStatusFailed {
		t.Fatalf("expected status failed, got %s", info.Status)
	}
}

func TestBackupService_CreateBackup_AvailableShardsError(t *testing.T) {
	provider := newMockSnapshotProvider()
	provider.availableErr = errors.New("cannot list shards")
	svc := mustNewBackupService(t, provider)

	ctx := context.Background()
	info, err := svc.CreateBackup(ctx, BackupOptions{
		Destination: "/backups/fail",
		Encryption:  EncryptionNone,
	})
	if err == nil {
		t.Fatal("expected error when AvailableShards fails")
	}
	var createErr *BackupCreateError
	if !errors.As(err, &createErr) {
		t.Fatalf("expected BackupCreateError, got %T: %v", err, err)
	}
	if info.Status != BackupStatusFailed {
		t.Fatalf("expected status failed, got %s", info.Status)
	}
}

func TestBackupService_CreateBackup_CanceledContext(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	info, err := svc.CreateBackup(ctx, BackupOptions{
		Destination: "/backups/canceled",
		Encryption:  EncryptionNone,
	})
	if err == nil {
		t.Fatal("expected error for canceled context")
	}
	var createErr *BackupCreateError
	if !errors.As(err, &createErr) {
		t.Fatalf("expected BackupCreateError, got %T: %v", err, err)
	}
	if info.Status != BackupStatusFailed {
		t.Fatalf("expected status failed, got %s", info.Status)
	}
}

// ---------------------------------------------------------------------------
// ListBackups tests
// ---------------------------------------------------------------------------

func TestBackupService_ListBackups_Empty(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)

	ctx := context.Background()
	backups, err := svc.ListBackups(ctx)
	if err != nil {
		t.Fatalf("ListBackups returned error: %v", err)
	}
	if len(backups) != 0 {
		t.Fatalf("expected 0 backups, got %d", len(backups))
	}
}

func TestBackupService_ListBackups_Ordered(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)

	ctx := context.Background()

	_, err := svc.CreateBackup(ctx, BackupOptions{Destination: "/backups/first", Encryption: EncryptionNone})
	if err != nil {
		t.Fatalf("first CreateBackup returned error: %v", err)
	}
	_, err = svc.CreateBackup(ctx, BackupOptions{Destination: "/backups/second", Encryption: EncryptionNone})
	if err != nil {
		t.Fatalf("second CreateBackup returned error: %v", err)
	}

	backups, err := svc.ListBackups(ctx)
	if err != nil {
		t.Fatalf("ListBackups returned error: %v", err)
	}
	if len(backups) != 2 {
		t.Fatalf("expected 2 backups, got %d", len(backups))
	}

	// Newest first.
	if backups[0].Timestamp.Before(backups[1].Timestamp) {
		t.Fatal("expected backups ordered newest first")
	}
}

// ---------------------------------------------------------------------------
// GetBackup tests
// ---------------------------------------------------------------------------

func TestBackupService_GetBackup_Success(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)

	ctx := context.Background()
	created, err := svc.CreateBackup(ctx, BackupOptions{Destination: "/backups/test", Encryption: EncryptionNone})
	if err != nil {
		t.Fatalf("CreateBackup returned error: %v", err)
	}

	info, err := svc.GetBackup(ctx, created.ID)
	if err != nil {
		t.Fatalf("GetBackup returned error: %v", err)
	}
	if info.ID != created.ID {
		t.Fatalf("expected ID %s, got %s", created.ID, info.ID)
	}
}

func TestBackupService_GetBackup_NotFound(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)

	ctx := context.Background()
	_, err := svc.GetBackup(ctx, "nonexistent")
	if err == nil {
		t.Fatal("expected error for nonexistent backup")
	}
	var notFound *BackupNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("expected BackupNotFoundError, got %T: %v", err, err)
	}
}

func TestBackupService_GetBackup_EmptyID(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)

	ctx := context.Background()
	_, err := svc.GetBackup(ctx, "")
	if err == nil {
		t.Fatal("expected error for empty ID")
	}
	var emptyID *BackupEmptyIDError
	if !errors.As(err, &emptyID) {
		t.Fatalf("expected BackupEmptyIDError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// DeleteBackup tests
// ---------------------------------------------------------------------------

func TestBackupService_DeleteBackup_Success(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)

	ctx := context.Background()
	created, err := svc.CreateBackup(ctx, BackupOptions{Destination: "/backups/delete-me", Encryption: EncryptionNone})
	if err != nil {
		t.Fatalf("CreateBackup returned error: %v", err)
	}

	err = svc.DeleteBackup(ctx, created.ID)
	if err != nil {
		t.Fatalf("DeleteBackup returned error: %v", err)
	}

	_, err = svc.GetBackup(ctx, created.ID)
	var notFound *BackupNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("expected BackupNotFoundError after delete, got %T: %v", err, err)
	}
}

func TestBackupService_DeleteBackup_NotFound(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)

	ctx := context.Background()
	err := svc.DeleteBackup(ctx, "nonexistent")
	if err == nil {
		t.Fatal("expected error for nonexistent backup")
	}
	var notFound *BackupNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("expected BackupNotFoundError, got %T: %v", err, err)
	}
}

func TestBackupService_DeleteBackup_EmptyID(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)

	ctx := context.Background()
	err := svc.DeleteBackup(ctx, "")
	if err == nil {
		t.Fatal("expected error for empty ID")
	}
	var emptyID *BackupEmptyIDError
	if !errors.As(err, &emptyID) {
		t.Fatalf("expected BackupEmptyIDError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// RestoreBackup tests
// ---------------------------------------------------------------------------

func TestBackupService_RestoreBackup_Success(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)

	ctx := context.Background()
	created, err := svc.CreateBackup(ctx, BackupOptions{Destination: "/backups/restore-test", Encryption: EncryptionNone})
	if err != nil {
		t.Fatalf("CreateBackup returned error: %v", err)
	}

	result, err := svc.RestoreBackup(ctx, RestoreOptions{
		BackupID:       created.ID,
		AllowPlaintext: true,
	})
	if err != nil {
		t.Fatalf("RestoreBackup returned error: %v", err)
	}
	if result.BackupID != created.ID {
		t.Fatalf("expected BackupID %s, got %s", created.ID, result.BackupID)
	}
	if result.ShardsRestored != 3 {
		t.Fatalf("expected 3 shards restored, got %d", result.ShardsRestored)
	}
	if len(result.Errors) != 0 {
		t.Fatalf("expected 0 errors, got %d", len(result.Errors))
	}
	if result.Duration == 0 {
		t.Fatal("expected non-zero duration")
	}
}

func TestBackupService_RestoreBackup_TargetShards(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)

	ctx := context.Background()
	created, err := svc.CreateBackup(ctx, BackupOptions{Destination: "/backups/partial-restore", Encryption: EncryptionNone})
	if err != nil {
		t.Fatalf("CreateBackup returned error: %v", err)
	}

	result, err := svc.RestoreBackup(ctx, RestoreOptions{
		BackupID:       created.ID,
		TargetShards:   []uint64{1},
		AllowPlaintext: true,
	})
	if err != nil {
		t.Fatalf("RestoreBackup returned error: %v", err)
	}
	if result.ShardsRestored != 1 {
		t.Fatalf("expected 1 shard restored, got %d", result.ShardsRestored)
	}
}

func TestBackupService_RestoreBackup_NotFound(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)

	ctx := context.Background()
	_, err := svc.RestoreBackup(ctx, RestoreOptions{
		BackupID: "nonexistent",
	})
	if err == nil {
		t.Fatal("expected error for nonexistent backup")
	}
	var notFound *BackupNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("expected BackupNotFoundError, got %T: %v", err, err)
	}
}

func TestBackupService_RestoreBackup_EmptyID(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)

	ctx := context.Background()
	_, err := svc.RestoreBackup(ctx, RestoreOptions{})
	if err == nil {
		t.Fatal("expected error for empty backup ID")
	}
	var emptyID *BackupEmptyIDError
	if !errors.As(err, &emptyID) {
		t.Fatalf("expected BackupEmptyIDError, got %T: %v", err, err)
	}
}

func TestBackupService_RestoreBackup_WithValidation(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)

	ctx := context.Background()
	created, err := svc.CreateBackup(ctx, BackupOptions{Destination: "/backups/validate", Encryption: EncryptionNone})
	if err != nil {
		t.Fatalf("CreateBackup returned error: %v", err)
	}

	result, err := svc.RestoreBackup(ctx, RestoreOptions{
		BackupID:       created.ID,
		ValidateFirst:  true,
		AllowPlaintext: true,
	})
	if err != nil {
		t.Fatalf("RestoreBackup with validation returned error: %v", err)
	}
	if result.ShardsRestored != 3 {
		t.Fatalf("expected 3 shards restored, got %d", result.ShardsRestored)
	}
}

func TestBackupService_RestoreBackup_RestoreError(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)

	ctx := context.Background()
	created, err := svc.CreateBackup(ctx, BackupOptions{Destination: "/backups/restore-fail", Encryption: EncryptionNone})
	if err != nil {
		t.Fatalf("CreateBackup returned error: %v", err)
	}

	provider.restoreErr = errors.New("restore failed")
	result, err := svc.RestoreBackup(ctx, RestoreOptions{
		BackupID:       created.ID,
		AllowPlaintext: true,
	})
	if err != nil {
		t.Fatalf("RestoreBackup should not return error for per-shard failures: %v", err)
	}
	if result.ShardsRestored != 0 {
		t.Fatalf("expected 0 shards restored, got %d", result.ShardsRestored)
	}
	if len(result.Errors) != 3 {
		t.Fatalf("expected 3 shard errors, got %d", len(result.Errors))
	}
}

// TestBackupService_RestoreBackup_PrefersOnlineShardRestorer verifies that
// RestoreBackup calls RestoreShardOnline (not RestoreShard) whenever the
// configured provider implements OnlineShardRestorer.
func TestBackupService_RestoreBackup_PrefersOnlineShardRestorer(t *testing.T) {
	provider := newMockOnlineSnapshotProvider()
	svc := mustNewBackupService(t, provider)

	ctx := context.Background()
	created, err := svc.CreateBackup(ctx, BackupOptions{Destination: "/backups/online", Encryption: EncryptionNone})
	if err != nil {
		t.Fatalf("CreateBackup returned error: %v", err)
	}

	result, err := svc.RestoreBackup(ctx, RestoreOptions{BackupID: created.ID, AllowPlaintext: true})
	if err != nil {
		t.Fatalf("RestoreBackup returned error: %v", err)
	}
	if result.ShardsRestored != 3 {
		t.Fatalf("expected 3 shards restored, got %d", result.ShardsRestored)
	}
	if provider.onlineCalls.Load() != 3 {
		t.Fatalf("expected RestoreShardOnline called 3 times, got %d", provider.onlineCalls.Load())
	}
	if provider.restoreCalls.Load() != 0 {
		t.Fatalf("expected the plain RestoreShard to never be called, got %d calls", provider.restoreCalls.Load())
	}
}

// TestBackupService_RestoreBackup_OnlineShardRestorerError verifies that a
// RestoreShardOnline failure (e.g. one of the guard errors) is embedded as a
// per-shard ShardError rather than aborting the whole restore, matching the
// plain RestoreShard failure-handling contract.
func TestBackupService_RestoreBackup_OnlineShardRestorerError(t *testing.T) {
	provider := newMockOnlineSnapshotProvider()
	provider.onlineErr = &OnlineRestoreSystemShardError{ShardID: 1}
	svc := mustNewBackupService(t, provider)

	ctx := context.Background()
	created, err := svc.CreateBackup(ctx, BackupOptions{Destination: "/backups/online-fail", Encryption: EncryptionNone})
	if err != nil {
		t.Fatalf("CreateBackup returned error: %v", err)
	}

	result, err := svc.RestoreBackup(ctx, RestoreOptions{BackupID: created.ID, AllowPlaintext: true})
	if err != nil {
		t.Fatalf("RestoreBackup should not return a top-level error for per-shard guard failures: %v", err)
	}
	if result.ShardsRestored != 0 {
		t.Fatalf("expected 0 shards restored, got %d", result.ShardsRestored)
	}
	if len(result.Errors) != 3 {
		t.Fatalf("expected 3 shard errors, got %d", len(result.Errors))
	}
	for _, se := range result.Errors {
		if se.Message == "" {
			t.Fatalf("expected a non-empty guard error message for shard %d", se.ShardID)
		}
	}
}

// TestBackupService_RestoreBackup_ShardNotInBackup proves a request for a
// shard this backup never captured is refused as a single, TOP-LEVEL
// *BackupVerificationFailedError wrapping *BackupShardNotFoundError --
// nothing is imported, including shards that WOULD have succeeded had
// they been requested (go-qrdb security review, backup-encrypt-default
// #B1: every target shard is verified before any is imported, so a
// missing one aborts the whole restore rather than reporting a tolerated
// per-shard error).
func TestBackupService_RestoreBackup_ShardNotInBackup(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)

	ctx := context.Background()
	created, err := svc.CreateBackup(ctx, BackupOptions{Destination: "/backups/partial", Encryption: EncryptionNone})
	if err != nil {
		t.Fatalf("CreateBackup returned error: %v", err)
	}

	result, err := svc.RestoreBackup(ctx, RestoreOptions{
		BackupID:       created.ID,
		TargetShards:   []uint64{999},
		AllowPlaintext: true,
	})
	if err == nil {
		t.Fatal("RestoreBackup should return a top-level error for a target shard not in the backup")
	}
	if result != nil {
		t.Fatalf("RestoreBackup should return a nil result alongside a top-level error, got %+v", result)
	}
	var verifyErr *BackupVerificationFailedError
	if !errors.As(err, &verifyErr) {
		t.Fatalf("err = %T, want *BackupVerificationFailedError", err)
	}
	if verifyErr.ShardID != 999 {
		t.Fatalf("verifyErr.ShardID = %d, want 999", verifyErr.ShardID)
	}
	var notFound *BackupShardNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("err = %v, want it to wrap *BackupShardNotFoundError", err)
	}
	if provider.restoreCalls.Load() != 0 {
		t.Error("a refused restore must not have touched any shard")
	}
}

// TestBackupService_RestoreBackup_WrongKeyFileRefused proves a restore
// naming a DecryptionKeyRef override pointing at the WRONG key file is
// refused with the typed, fail-closed *BackupDecryptionFailedError -- not
// silently restoring garbage, and not distinguishing "wrong key" from
// "tampered" in what it returns.
func TestBackupService_RestoreBackup_WrongKeyFileRefused(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)

	ctx := context.Background()
	created, err := svc.CreateBackup(ctx, BackupOptions{
		Destination: "/backups/encrypted",
		Encryption:  EncryptionAES256,
		KeyRef:      writeTestKeyFile(t, 0x10),
	})
	if err != nil {
		t.Fatalf("CreateBackup returned error: %v", err)
	}

	_, err = svc.RestoreBackup(ctx, RestoreOptions{
		BackupID:         created.ID,
		DecryptionKeyRef: writeTestKeyFile(t, 0x20), // a DIFFERENT 32-byte key
	})
	if err == nil {
		t.Fatal("expected error when the wrong key file is supplied")
	}
	var decFailed *BackupDecryptionFailedError
	if !errors.As(err, &decFailed) {
		t.Fatalf("expected BackupDecryptionFailedError, got %T: %v", err, err)
	}
}

// TestBackupService_RestoreBackup_UnregisteredProviderRefused proves a
// backup whose envelope names a KeyProviderID this node's registry does
// not have registered is refused with *BackupDecryptionFailedError, the
// same typed error an Unwrap failure gets -- an environment/deployment
// problem, not a wrong-key one, but given the same fail-closed refusal
// rather than a distinguishable one.
func TestBackupService_RestoreBackup_UnregisteredProviderRefused(t *testing.T) {
	provider := newMockSnapshotProvider()

	registry := keywrap.NewRegistry() // deliberately empty -- no "software"
	svc := mustNewBackupService(t, provider, WithKeyWrapRegistry(registry))

	ctx := context.Background()
	_, err := svc.CreateBackup(ctx, BackupOptions{
		Destination: "/backups/no-provider",
		Encryption:  EncryptionAES256,
		KeyRef:      writeTestKeyFile(t, 0x30),
	})
	if err == nil {
		t.Fatal("expected error when the registry has no provider registered")
	}
	var decFailed *BackupDecryptionFailedError
	if !errors.As(err, &decFailed) {
		t.Fatalf("expected BackupDecryptionFailedError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// VerifyBackup tests
// ---------------------------------------------------------------------------

func TestBackupService_VerifyBackup_Success(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)

	ctx := context.Background()
	created, err := svc.CreateBackup(ctx, BackupOptions{Destination: "/backups/verify", Encryption: EncryptionNone})
	if err != nil {
		t.Fatalf("CreateBackup returned error: %v", err)
	}

	result, err := svc.VerifyBackup(ctx, created.ID)
	if err != nil {
		t.Fatalf("VerifyBackup returned error: %v", err)
	}
	if !result.Valid {
		t.Fatal("expected valid backup")
	}
	if !result.ChecksumMatch {
		t.Fatal("expected checksum match")
	}
	if result.ExpectedChecksum != result.ActualChecksum {
		t.Fatalf("expected checksums to match: %s vs %s",
			result.ExpectedChecksum, result.ActualChecksum)
	}
	if len(result.Errors) != 0 {
		t.Fatalf("expected 0 errors, got %d: %v", len(result.Errors), result.Errors)
	}
}

func TestBackupService_VerifyBackup_NotFound(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)

	ctx := context.Background()
	_, err := svc.VerifyBackup(ctx, "nonexistent")
	if err == nil {
		t.Fatal("expected error for nonexistent backup")
	}
	var notFound *BackupNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("expected BackupNotFoundError, got %T: %v", err, err)
	}
}

func TestBackupService_VerifyBackup_EmptyID(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)

	ctx := context.Background()
	_, err := svc.VerifyBackup(ctx, "")
	if err == nil {
		t.Fatal("expected error for empty ID")
	}
	var emptyID *BackupEmptyIDError
	if !errors.As(err, &emptyID) {
		t.Fatalf("expected BackupEmptyIDError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// Error message tests
// ---------------------------------------------------------------------------

func TestBackupErrors_Messages(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		expected string
	}{
		{
			name:     "BackupNotFoundError",
			err:      &BackupNotFoundError{ID: "abc123"},
			expected: "service: backup not found: abc123",
		},
		{
			name:     "BackupEmptyDestinationError",
			err:      &BackupEmptyDestinationError{},
			expected: "service: backup destination must not be empty",
		},
		{
			name:     "BackupEmptyIDError",
			err:      &BackupEmptyIDError{},
			expected: "service: backup ID must not be empty",
		},
		{
			name:     "BackupEncryptionKeyRequiredError",
			err:      &BackupEncryptionKeyRequiredError{},
			expected: "service: encryption key is required when encryption is enabled",
		},
		{
			name:     "BackupDecryptionFailedError",
			err:      &BackupDecryptionFailedError{BackupID: "abc", Err: errors.New("wrong key")},
			expected: "service: backup decryption failed for abc: wrong key",
		},
		{
			name:     "BackupCreateError",
			err:      &BackupCreateError{Err: errors.New("disk full")},
			expected: "service: backup creation failed: disk full",
		},
		{
			name:     "BackupRestoreError",
			err:      &BackupRestoreError{BackupID: "abc", Err: errors.New("corrupted")},
			expected: "service: backup restore failed for abc: corrupted",
		},
		{
			name:     "BackupChecksumMismatchError",
			err:      &BackupChecksumMismatchError{Expected: "aaa", Actual: "bbb"},
			expected: "service: backup checksum mismatch: expected aaa, got bbb",
		},
		{
			name:     "BackupInvalidCompressionError",
			err:      &BackupInvalidCompressionError{Compression: "lz77"},
			expected: "service: invalid backup compression type: lz77",
		},
		{
			name:     "BackupInvalidEncryptionError",
			err:      &BackupInvalidEncryptionError{Encryption: "rot13"},
			expected: "service: invalid backup encryption type: rot13",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.err.Error(); got != tt.expected {
				t.Fatalf("expected %q, got %q", tt.expected, got)
			}
		})
	}
}

func TestBackupErrors_Unwrap(t *testing.T) {
	inner := errors.New("inner error")

	tests := []struct {
		name string
		err  error
	}{
		{name: "BackupCreateError", err: &BackupCreateError{Err: inner}},
		{name: "BackupRestoreError", err: &BackupRestoreError{BackupID: "x", Err: inner}},
		{name: "BackupDecryptionFailedError", err: &BackupDecryptionFailedError{BackupID: "x", Err: inner}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !errors.Is(tt.err, inner) {
				t.Fatalf("expected Unwrap to return inner error")
			}
		})
	}
}

// ---------------------------------------------------------------------------
// SetShardRestarter tests
// ---------------------------------------------------------------------------

// TestSetShardRestarter_EnablesOnlineRestoreOnHostBackedProvider proves the
// end-to-end late-binding wiring path the daemon and SDK node builders use:
// NewBackupService(NewHostShardSnapshotProvider(host)) is constructed first
// (as it is at lifecycle.BuildServices time, before the IsolationRaft
// factory exists), and SetShardRestarter is called afterward once the
// restarter exists — exactly mirroring cmd/qrdbd/start.go and
// sdk/go/node/node.go.
func TestSetShardRestarter_EnablesOnlineRestoreOnHostBackedProvider(t *testing.T) {
	host := newMockSnapshotHost()
	provider := NewHostShardSnapshotProvider(host)
	svc := mustNewBackupService(t, provider)

	restarter := &fakeShardRestarter{}
	SetShardRestarter(svc, restarter)

	ctx := context.Background()

	// A direct RestoreShardOnline call (as RestoreBackup would make once a
	// backup exists) must now route through the wired restarter.
	online, ok := provider.(OnlineShardRestorer)
	if !ok {
		t.Fatal("expected the host-backed provider to implement OnlineShardRestorer")
	}
	if err := online.RestoreShardOnline(ctx, 1000, []byte("data")); err != nil {
		t.Fatalf("RestoreShardOnline returned error: %v", err)
	}
	if restarter.stopCalls.Load() != 1 || restarter.restartCalls.Load() != 1 {
		t.Fatalf("expected the wired restarter to be used (stop=%d, restart=%d)",
			restarter.stopCalls.Load(), restarter.restartCalls.Load())
	}
}

// TestSetShardRestarter_NoopForNonBackupService verifies SetShardRestarter
// tolerates a BackupServicer implementation other than *BackupService (e.g.
// a test double) without panicking.
func TestSetShardRestarter_NoopForNonBackupService(t *testing.T) {
	var svc BackupServicer = &noopBackupServicer{}
	SetShardRestarter(svc, &fakeShardRestarter{})
}

// TestSetShardRestarter_NoopForNonHostBackedProvider verifies
// SetShardRestarter tolerates a *BackupService whose provider is not the
// host-backed hostShardSnapshotProvider (e.g. mockSnapshotProvider in tests).
func TestSetShardRestarter_NoopForNonHostBackedProvider(t *testing.T) {
	svc := mustNewBackupService(t, newMockSnapshotProvider())
	SetShardRestarter(svc, &fakeShardRestarter{})
}

// TestSetShardRestarter_NilRestarterIsNoop verifies a nil restarter never
// clears an already-wired one.
func TestSetShardRestarter_NilRestarterIsNoop(t *testing.T) {
	host := newMockSnapshotHost()
	provider := NewHostShardSnapshotProvider(host)
	svc := mustNewBackupService(t, provider)

	restarter := &fakeShardRestarter{}
	SetShardRestarter(svc, restarter)
	SetShardRestarter(svc, nil)

	online := provider.(OnlineShardRestorer)
	if err := online.RestoreShardOnline(context.Background(), 1000, []byte("data")); err != nil {
		t.Fatalf("RestoreShardOnline returned error: %v", err)
	}
	if restarter.stopCalls.Load() != 1 {
		t.Fatalf("expected the previously wired restarter to remain wired after a nil SetShardRestarter call, got %d stop calls", restarter.stopCalls.Load())
	}
}

// noopBackupServicer is a minimal BackupServicer double (not *BackupService)
// used to prove SetShardRestarter degrades to a no-op rather than panicking.
type noopBackupServicer struct{}

func (*noopBackupServicer) CreateBackup(context.Context, BackupOptions) (*BackupInfo, error) {
	return nil, nil
}
func (*noopBackupServicer) ListBackups(context.Context) ([]BackupInfo, error) { return nil, nil }
func (*noopBackupServicer) GetBackup(context.Context, string) (*BackupInfo, error) {
	return nil, nil
}
func (*noopBackupServicer) DeleteBackup(context.Context, string) error { return nil }
func (*noopBackupServicer) RestoreBackup(context.Context, RestoreOptions) (*RestoreResult, error) {
	return nil, nil
}
func (*noopBackupServicer) VerifyBackup(context.Context, string) (*VerifyResult, error) {
	return nil, nil
}

var _ BackupServicer = (*noopBackupServicer)(nil)

// ---------------------------------------------------------------------------
// Explicit-plaintext warn/audit (OWNER-RULING conformance scenario 3)
// ---------------------------------------------------------------------------

// TestBackupService_CreateBackup_ExplicitNoneAudits is the OWNER-RULING
// conformance scenario "explicit none produces plaintext and warns or
// audits": an explicit EncryptionNone choice must leave an audit record
// when an audit logger is configured, distinct from the WARN log line
// every such backup also gets regardless (that line is exercised
// incidentally by every other EncryptionNone test in this file; this one
// isolates the audit trail specifically).
func TestBackupService_CreateBackup_ExplicitNoneAudits(t *testing.T) {
	ring := audit.NewRingBuffer(0)
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider, WithAuditLogger(ring))

	ctx := context.Background()
	info, err := svc.CreateBackup(ctx, BackupOptions{
		Destination: "/backups/plaintext-audited",
		Encryption:  EncryptionNone,
	})
	if err != nil {
		t.Fatalf("CreateBackup with explicit EncryptionNone: %v", err)
	}

	// Two records, in order: a GATING "permitted" record BEFORE the backup
	// ran, then a post-hoc "success" record carrying the real outcome
	// (go-qrdb security review, backup-encrypt-default #B5) -- never a
	// single "success" record emitted before the backup had actually
	// happened.
	events := ring.Snapshot()
	if len(events) != 2 {
		t.Fatalf("audit log has %d events, want exactly 2 (gate + settle) for the one explicit-plaintext backup", len(events))
	}
	gate, settle := events[0], events[1]
	for _, ev := range []audit.AuditEvent{gate, settle} {
		if ev.Action != "backup.create" {
			t.Fatalf("audit event Action = %q, want %q", ev.Action, "backup.create")
		}
		// The audit record is emitted AFTER the backup has its ID and
		// carries it (go-qrdb security review, backup-encrypt-default
		// #B5) -- the resource names the backup, not merely its
		// destination.
		if ev.Resource != "backup:"+info.ID {
			t.Fatalf("audit event Resource = %q, want %q", ev.Resource, "backup:"+info.ID)
		}
		if plaintext, _ := ev.Attributes["plaintext"].(bool); !plaintext {
			t.Fatalf("audit event Attributes[plaintext] = %v, want true", ev.Attributes["plaintext"])
		}
		if encAttr, _ := ev.Attributes["encryption"].(string); encAttr != string(EncryptionNone) {
			t.Fatalf("audit event Attributes[encryption] = %v, want %q", ev.Attributes["encryption"], EncryptionNone)
		}
		if dest, _ := ev.Attributes["destination"].(string); dest != info.Destination {
			t.Fatalf("audit event Attributes[destination] = %v, want %q", ev.Attributes["destination"], info.Destination)
		}
	}
	if gate.Outcome != audit.OutcomePermitted {
		t.Fatalf("gate event Outcome = %q, want %q", gate.Outcome, audit.OutcomePermitted)
	}
	if settle.Outcome != audit.OutcomeSuccess {
		t.Fatalf("settle event Outcome = %q, want %q", settle.Outcome, audit.OutcomeSuccess)
	}
}

// TestBackupService_CreateBackup_EncryptedDoesNotAudit proves the audit
// record is specific to the explicit-plaintext choice: a backup using the
// default (encrypted) path must not emit one.
func TestBackupService_CreateBackup_EncryptedDoesNotAudit(t *testing.T) {
	ring := audit.NewRingBuffer(0)
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider, WithAuditLogger(ring))

	ctx := context.Background()
	if _, err := svc.CreateBackup(ctx, BackupOptions{
		Destination: "/backups/encrypted-not-audited",
		KeyRef:      writeTestKeyFile(t, 0x40),
	}); err != nil {
		t.Fatalf("CreateBackup with the default encryption and a key: %v", err)
	}

	if events := ring.Snapshot(); len(events) != 0 {
		t.Fatalf("audit log has %d events for an encrypted backup, want 0", len(events))
	}
}

// TestBackupService_CreateBackup_ExplicitNoneWithoutAuditLoggerStillSucceeds
// proves a nil audit logger (the default when WithAuditLogger is never
// applied) disables emission without affecting the backup itself -- the
// audit trail is an addition, never a precondition, for a surface with no
// compliance logger configured.
func TestBackupService_CreateBackup_ExplicitNoneWithoutAuditLoggerStillSucceeds(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)

	if _, err := svc.CreateBackup(context.Background(), BackupOptions{
		Destination: "/backups/plaintext-no-logger",
		Encryption:  EncryptionNone,
	}); err != nil {
		t.Fatalf("CreateBackup with explicit EncryptionNone and no audit logger configured: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Envelope encryption: the backup is actually encrypted, not merely labeled
// ---------------------------------------------------------------------------

// knownPlaintextFixtures are the shard payloads mockSnapshotProvider
// returns (see newMockSnapshotProvider): the "not the plaintext" assertions
// below check for their absence in stored bytes.
var knownPlaintextFixtures = [][]byte{
	[]byte("shard-1-data"),
	[]byte("shard-2-data"),
	[]byte("shard-3-data"),
}

// storedShardBytes reads a backup's raw stored shard bytes directly out of
// BackupService's in-memory registry, bypassing RestoreBackup entirely --
// exactly what "read the sink/registry's raw stored bytes directly" in
// docs/key-wrapping/engineering.md's test strategy calls for.
func storedShardBytes(t *testing.T, svc BackupServicer, id string) map[uint64][]byte {
	t.Helper()
	bs, ok := svc.(*BackupService)
	if !ok {
		t.Fatal("storedShardBytes: svc is not *BackupService")
	}
	bs.mu.RLock()
	entry, ok := bs.backups[id]
	bs.mu.RUnlock()
	if !ok {
		t.Fatalf("storedShardBytes: no entry for %q", id)
	}
	return entry.shards
}

// TestBackupService_EncryptedBackup_StoredBytesAreNotPlaintext proves an
// aes256 backup's persisted shard bytes are genuine ciphertext: none of the
// known plaintext fixtures mockSnapshotProvider hands CreateBackup appear
// anywhere in what is actually stored.
func TestBackupService_EncryptedBackup_StoredBytesAreNotPlaintext(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)
	ctx := context.Background()

	created, err := svc.CreateBackup(ctx, BackupOptions{
		Destination: "/backups/ciphertext-check",
		KeyRef:      writeTestKeyFile(t, 0x50),
	})
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	shards := storedShardBytes(t, svc, created.ID)
	if len(shards) == 0 {
		t.Fatal("expected at least one stored shard")
	}
	for shardID, stored := range shards {
		for _, fixture := range knownPlaintextFixtures {
			if bytes.Contains(stored, fixture) {
				t.Fatalf("shard %d's stored bytes contain the known plaintext fixture %q -- the backup was not actually encrypted", shardID, fixture)
			}
		}
	}

	// And it restores correctly with the matching key file.
	result, err := svc.RestoreBackup(ctx, RestoreOptions{BackupID: created.ID})
	if err != nil {
		t.Fatalf("RestoreBackup: %v", err)
	}
	if result.ShardsRestored != len(shards) {
		t.Fatalf("ShardsRestored = %d, want %d", result.ShardsRestored, len(shards))
	}
}

// TestBackupService_PlaintextBackup_StoredBytesArePlaintext is the negative
// control for the assertion above: an explicit EncryptionNone backup's
// stored bytes ARE exactly the plaintext fixtures, proving the "not the
// plaintext" check above is meaningful rather than vacuous.
func TestBackupService_PlaintextBackup_StoredBytesArePlaintext(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)
	ctx := context.Background()

	created, err := svc.CreateBackup(ctx, BackupOptions{
		Destination: "/backups/plaintext-check",
		Encryption:  EncryptionNone,
	})
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	shards := storedShardBytes(t, svc, created.ID)
	for shardID, stored := range shards {
		found := false
		for _, fixture := range knownPlaintextFixtures {
			if bytes.Equal(stored, fixture) {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("shard %d's stored bytes are not one of the known plaintext fixtures: %q", shardID, stored)
		}
	}
}

// TestBackupService_RestoreBackup_TamperedCiphertextGivesTypedError proves
// a single-bit flip in a stored shard's ciphertext is detected and the
// WHOLE restore aborts with a typed top-level error BEFORE any shard is
// imported -- not a per-shard ShardError that leaves every other shard
// already imported, which is exactly the defect go-qrdb's security review
// found here (backup-encrypt-default #B1): "a tampered shard 2 still
// leaves shard 1 imported with no top-level error."
func TestBackupService_RestoreBackup_TamperedCiphertextGivesTypedError(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)
	ctx := context.Background()

	created, err := svc.CreateBackup(ctx, BackupOptions{
		Destination: "/backups/tamper-check",
		KeyRef:      writeTestKeyFile(t, 0x60),
	})
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	shards := storedShardBytes(t, svc, created.ID)
	var tamperedShard uint64
	for id := range shards {
		tamperedShard = id
		break
	}
	shards[tamperedShard][len(shards[tamperedShard])-1] ^= 0xFF

	result, err := svc.RestoreBackup(ctx, RestoreOptions{BackupID: created.ID})
	if err == nil {
		t.Fatal("RestoreBackup should return a top-level error for a tampered shard")
	}
	if result != nil {
		t.Fatalf("RestoreBackup should return a nil result alongside a top-level error, got %+v", result)
	}
	var verifyErr *BackupVerificationFailedError
	if !errors.As(err, &verifyErr) {
		t.Fatalf("err = %T, want *BackupVerificationFailedError", err)
	}
	if verifyErr.ShardID != tamperedShard {
		t.Fatalf("verifyErr.ShardID = %d, want %d", verifyErr.ShardID, tamperedShard)
	}
	var integrityErr *BackupShardIntegrityError
	if !errors.As(err, &integrityErr) {
		t.Fatalf("err = %v, want it to wrap *BackupShardIntegrityError (not keywrap.UnwrapFailedError -- a shard tamper is not a wrong-KEK failure)", err)
	}
	if provider.restoreCalls.Load() != 0 {
		t.Fatal("a tampered shard must leave NOTHING imported, including shards that would otherwise have succeeded")
	}
}

// TestBackupService_RestoreBackup_UnregisteredProviderAtRestoreRefused
// proves a backup whose envelope names a provider this node's registry no
// longer has registered (e.g. an embedder removed it between create and
// restore) is refused with *BackupDecryptionFailedError at RESTORE time,
// before any shard is touched.
func TestBackupService_RestoreBackup_UnregisteredProviderAtRestoreRefused(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)
	ctx := context.Background()

	created, err := svc.CreateBackup(ctx, BackupOptions{
		Destination: "/backups/provider-removed",
		KeyRef:      writeTestKeyFile(t, 0x70),
	})
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	// Simulate the provider having been removed from the registry between
	// create and restore by mutating the stored envelope's ProviderID.
	bs := svc.(*BackupService)
	bs.mu.Lock()
	bs.backups[created.ID].envelope.ProviderID = "no-longer-registered"
	bs.mu.Unlock()

	_, err = svc.RestoreBackup(ctx, RestoreOptions{BackupID: created.ID})
	if err == nil {
		t.Fatal("expected error when the envelope names an unregistered provider")
	}
	var decFailed *BackupDecryptionFailedError
	if !errors.As(err, &decFailed) {
		t.Fatalf("expected BackupDecryptionFailedError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// Fake KEK provider: key rotation, unwrap with an old key ID
// ---------------------------------------------------------------------------

// fakeKeyWrapProvider is a same-shaped keywrap.Provider test double: it
// treats keyRef itself as the KEK material (XOR), appending a 4-byte
// checksum of keyRef so Unwrap can detect a mismatched keyRef
// deterministically, mirroring go-xkms's own hardware providers without
// needing real key custody for this test.
type fakeKeyWrapProvider struct {
	id string
}

func (p *fakeKeyWrapProvider) ProviderID() string { return p.id }

func (p *fakeKeyWrapProvider) Wrap(_ context.Context, keyRef string, dek []byte) ([]byte, error) {
	wrapped := xorWithKeyRef(keyRef, dek)
	sum := keyRefChecksum(keyRef)
	return append(wrapped, sum[:]...), nil
}

func (p *fakeKeyWrapProvider) Unwrap(_ context.Context, keyRef string, wrapped []byte) ([]byte, error) {
	if len(wrapped) < 4 {
		return nil, &keywrap.UnwrapFailedError{}
	}
	data, tag := wrapped[:len(wrapped)-4], wrapped[len(wrapped)-4:]
	want := keyRefChecksum(keyRef)
	if !bytes.Equal(tag, want[:]) {
		return nil, &keywrap.UnwrapFailedError{}
	}
	return xorWithKeyRef(keyRef, data), nil
}

func keyRefChecksum(keyRef string) [4]byte {
	var sum [4]byte
	for i := 0; i < len(keyRef); i++ {
		sum[i%4] ^= keyRef[i]
	}
	return sum
}

func xorWithKeyRef(keyRef string, data []byte) []byte {
	out := make([]byte, len(data))
	for i, b := range data {
		out[i] = b ^ keyRef[i%len(keyRef)]
	}
	return out
}

var _ keywrap.Provider = (*fakeKeyWrapProvider)(nil)

// TestBackupService_FakeProvider_KeyRotation_OldKeyIDStillUnwraps proves
// that rotating which key reference NEW backups use does not break
// restoring an OLDER backup: each backup's own envelope pins the key
// reference it was wrapped under, so an old backup restores under its own
// (now "rotated away from") key reference even after a newer one has
// become the one new backups use.
func TestBackupService_FakeProvider_KeyRotation_OldKeyIDStillUnwraps(t *testing.T) {
	provider := newMockSnapshotProvider()
	fake := &fakeKeyWrapProvider{id: "fake-hsm"}
	svc := mustNewBackupService(t, provider, WithKeyWrapProvider(fake))
	ctx := context.Background()

	old, err := svc.CreateBackup(ctx, BackupOptions{
		Destination:   "/backups/rotation-old",
		KeyProviderID: "fake-hsm",
		KeyRef:        "key-id-v1",
	})
	if err != nil {
		t.Fatalf("CreateBackup (v1): %v", err)
	}

	// "Rotate": new backups now use a different key id.
	current, err := svc.CreateBackup(ctx, BackupOptions{
		Destination:   "/backups/rotation-current",
		KeyProviderID: "fake-hsm",
		KeyRef:        "key-id-v2",
	})
	if err != nil {
		t.Fatalf("CreateBackup (v2): %v", err)
	}

	// The OLD backup still restores under its OWN (now-superseded) key id --
	// nothing about creating the v2 backup touched it.
	oldResult, err := svc.RestoreBackup(ctx, RestoreOptions{BackupID: old.ID})
	if err != nil {
		t.Fatalf("RestoreBackup (v1, old key id): %v", err)
	}
	if oldResult.ShardsRestored == 0 {
		t.Fatal("expected the old backup to restore under its own key id")
	}

	currentResult, err := svc.RestoreBackup(ctx, RestoreOptions{BackupID: current.ID})
	if err != nil {
		t.Fatalf("RestoreBackup (v2, current key id): %v", err)
	}
	if currentResult.ShardsRestored == 0 {
		t.Fatal("expected the current backup to restore under its own key id")
	}

	// ListBackups confirms KeyProviderID on BackupInfo matches for both --
	// the service layer never special-cases "software" anywhere in its own
	// logic; a non-"software" provider round-trips through create, list,
	// and restore identically.
	list, err := svc.ListBackups(ctx)
	if err != nil {
		t.Fatalf("ListBackups: %v", err)
	}
	seen := map[string]string{}
	for _, info := range list {
		seen[info.ID] = info.KeyProviderID
	}
	if seen[old.ID] != "fake-hsm" {
		t.Fatalf("ListBackups KeyProviderID for %q = %q, want %q", old.ID, seen[old.ID], "fake-hsm")
	}
	if seen[current.ID] != "fake-hsm" {
		t.Fatalf("ListBackups KeyProviderID for %q = %q, want %q", current.ID, seen[current.ID], "fake-hsm")
	}
}

// TestBackupService_FakeProvider_WrongKeyIDRefused proves the fake
// provider's own Unwrap failure (a keyRef mismatch) surfaces as
// *BackupDecryptionFailedError through the service layer, the same as the
// software provider's.
func TestBackupService_FakeProvider_WrongKeyIDRefused(t *testing.T) {
	provider := newMockSnapshotProvider()
	fake := &fakeKeyWrapProvider{id: "fake-hsm"}
	svc := mustNewBackupService(t, provider, WithKeyWrapProvider(fake))
	ctx := context.Background()

	created, err := svc.CreateBackup(ctx, BackupOptions{
		Destination:   "/backups/wrong-key-id",
		KeyProviderID: "fake-hsm",
		KeyRef:        "key-id-v1",
	})
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	_, err = svc.RestoreBackup(ctx, RestoreOptions{
		BackupID:         created.ID,
		DecryptionKeyRef: "key-id-WRONG",
	})
	if err == nil {
		t.Fatal("expected error for the wrong key id")
	}
	var decFailed *BackupDecryptionFailedError
	if !errors.As(err, &decFailed) {
		t.Fatalf("expected BackupDecryptionFailedError, got %T: %v", err, err)
	}
}

// TestBackupService_WithKeyWrapRegistry_ReplacesDefault proves
// WithKeyWrapRegistry installs the supplied registry wholesale (not merged
// with the default), matching its doc comment: a registry with no
// "software" entry means a plain KeyRef-only aes256 request (which
// defaults KeyProviderID to "software") fails to resolve a provider.
func TestBackupService_WithKeyWrapRegistry_ReplacesDefault(t *testing.T) {
	provider := newMockSnapshotProvider()
	registry := keywrap.NewRegistry()
	fake := &fakeKeyWrapProvider{id: "only-this-one"}
	if err := registry.Register("only-this-one", func() (keywrap.Provider, error) { return fake, nil }); err != nil {
		t.Fatalf("Register: %v", err)
	}
	svc := mustNewBackupService(t, provider, WithKeyWrapRegistry(registry))
	ctx := context.Background()

	// The default provider id ("software") is NOT in this registry.
	_, err := svc.CreateBackup(ctx, BackupOptions{
		Destination: "/backups/replaced-registry",
		KeyRef:      "some-key-ref",
	})
	if err == nil {
		t.Fatal("expected error: the default registry's \"software\" provider was replaced wholesale")
	}
	var decFailed *BackupDecryptionFailedError
	if !errors.As(err, &decFailed) {
		t.Fatalf("expected BackupDecryptionFailedError, got %T: %v", err, err)
	}

	// But the explicitly-named provider in the replacement registry works.
	created, err := svc.CreateBackup(ctx, BackupOptions{
		Destination:   "/backups/replaced-registry-named",
		KeyProviderID: "only-this-one",
		KeyRef:        "some-key-ref",
	})
	if err != nil {
		t.Fatalf("CreateBackup naming the replacement registry's own provider: %v", err)
	}
	if created.KeyProviderID != "only-this-one" {
		t.Fatalf("KeyProviderID = %q, want %q", created.KeyProviderID, "only-this-one")
	}
}

// ---------------------------------------------------------------------------
// DecryptBackupShard: the offline-restore (qrdbd boot-time) seam
// ---------------------------------------------------------------------------

// TestBackupService_DecryptBackupShard_EncryptedRoundTrips proves
// DecryptBackupShard returns the exact plaintext RestoreBackup itself
// would apply -- the seam cmd/qrdbd/restore.go's offline disaster-recovery
// boot path uses instead of reading raw (ciphertext, for an encrypted
// backup) shard bytes directly.
func TestBackupService_DecryptBackupShard_EncryptedRoundTrips(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)
	ctx := context.Background()
	keyPath := writeTestKeyFile(t, 0x90)

	created, err := svc.CreateBackup(ctx, BackupOptions{Destination: "/backups/offline-restore", KeyRef: keyPath})
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	bs := svc.(*BackupService)
	for shardID, plaintext := range provider.shards {
		got, err := bs.DecryptBackupShard(ctx, created.ID, shardID, "", false)
		if err != nil {
			t.Fatalf("DecryptBackupShard(shard %d): %v", shardID, err)
		}
		if string(got) != string(plaintext) {
			t.Fatalf("DecryptBackupShard(shard %d) = %q, want %q", shardID, got, plaintext)
		}
	}
}

// TestBackupService_DecryptBackupShard_PlaintextBackupRefusedWithoutOptIn
// proves an EncryptionNone backup's shard is refused with
// *BackupPlaintextRestoreNotAllowedError when allowPlaintext is false --
// the caller's explicit opt-in, mirroring RestoreOptions.AllowPlaintext
// (go-qrdb security review, backup-encrypt-default round 4).
func TestBackupService_DecryptBackupShard_PlaintextBackupRefusedWithoutOptIn(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)
	ctx := context.Background()

	created, err := svc.CreateBackup(ctx, BackupOptions{Destination: "/backups/offline-restore-plain-refused", Encryption: EncryptionNone})
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	bs := svc.(*BackupService)
	var anyShard uint64
	for id := range provider.shards {
		anyShard = id
		break
	}
	_, err = bs.DecryptBackupShard(ctx, created.ID, anyShard, "", false)
	var notAllowed *BackupPlaintextRestoreNotAllowedError
	if !errors.As(err, &notAllowed) {
		t.Fatalf("DecryptBackupShard without opt-in: err = %T, want *BackupPlaintextRestoreNotAllowedError: %v", err, err)
	}
}

// TestBackupService_DecryptBackupShard_PlaintextBackupPassesThrough proves
// an EncryptionNone backup's shard comes back unchanged -- no envelope, no
// decryption attempted -- once the caller opts in with allowPlaintext.
func TestBackupService_DecryptBackupShard_PlaintextBackupPassesThrough(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)
	ctx := context.Background()

	created, err := svc.CreateBackup(ctx, BackupOptions{Destination: "/backups/offline-restore-plain", Encryption: EncryptionNone})
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	bs := svc.(*BackupService)
	for shardID, plaintext := range provider.shards {
		got, err := bs.DecryptBackupShard(ctx, created.ID, shardID, "", true)
		if err != nil {
			t.Fatalf("DecryptBackupShard(shard %d): %v", shardID, err)
		}
		if string(got) != string(plaintext) {
			t.Fatalf("DecryptBackupShard(shard %d) = %q, want %q", shardID, got, plaintext)
		}
	}
}

// TestBackupService_DecryptBackupShard_WrongKeyRefused proves a wrong
// DecryptBackupShard override gives *BackupDecryptionFailedError, matching
// RestoreBackup's own refusal for the same condition.
func TestBackupService_DecryptBackupShard_WrongKeyRefused(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)
	ctx := context.Background()

	created, err := svc.CreateBackup(ctx, BackupOptions{Destination: "/backups/offline-wrong-key", KeyRef: writeTestKeyFile(t, 0xA0)})
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	bs := svc.(*BackupService)
	var shardID uint64
	for id := range provider.shards {
		shardID = id
		break
	}

	_, err = bs.DecryptBackupShard(ctx, created.ID, shardID, writeTestKeyFile(t, 0xB0), false)
	var decFailed *BackupDecryptionFailedError
	if !errors.As(err, &decFailed) {
		t.Fatalf("expected BackupDecryptionFailedError, got %T: %v", err, err)
	}
}

// TestBackupService_DecryptBackupShard_EmptyIDRefused proves the same
// empty-ID guard every other id-taking method has.
func TestBackupService_DecryptBackupShard_EmptyIDRefused(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)
	bs := svc.(*BackupService)

	_, err := bs.DecryptBackupShard(context.Background(), "", 1, "", false)
	var emptyID *BackupEmptyIDError
	if !errors.As(err, &emptyID) {
		t.Fatalf("expected BackupEmptyIDError, got %T: %v", err, err)
	}
}

// TestBackupService_DecryptBackupShard_UnknownShardRefused proves a shard
// ID not present in the backup's own artifact is refused rather than
// returning a zero-value plaintext.
func TestBackupService_DecryptBackupShard_UnknownShardRefused(t *testing.T) {
	provider := newMockSnapshotProvider()
	svc := mustNewBackupService(t, provider)
	ctx := context.Background()

	created, err := svc.CreateBackup(ctx, BackupOptions{Destination: "/backups/offline-unknown-shard", Encryption: EncryptionNone})
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	bs := svc.(*BackupService)
	_, err = bs.DecryptBackupShard(ctx, created.ID, 99999, "", true)
	if err == nil {
		t.Fatal("expected error for an unknown shard ID")
	}
}

// memTenantSource is an in-memory TenantDatabaseSource.
type memTenantSource struct {
	dbs     map[string]map[string][]byte // tenant -> database -> snapshot
	listErr error
	snapErr error
}

func (m *memTenantSource) ListTenantDatabases(_ context.Context, tenantID string) ([]string, error) {
	if m.listErr != nil {
		return nil, m.listErr
	}
	names := make([]string, 0, len(m.dbs[tenantID]))
	for name := range m.dbs[tenantID] {
		names = append(names, name)
	}
	return names, nil
}

func (m *memTenantSource) SnapshotTenantDatabase(_ context.Context, tenantID, database string) ([]byte, error) {
	if m.snapErr != nil {
		return nil, m.snapErr
	}
	return append([]byte(nil), m.dbs[tenantID][database]...), nil
}

// memTenantTarget is an in-memory TenantImportTarget that records every write.
type memTenantTarget struct {
	created   map[string]tenant.IsolationType
	names     map[string]string
	dbs       map[string]map[string][]byte
	writes    int
	createErr error
	// failOnRestore makes the n-th RestoreTenantDatabase call (1-based)
	// fail with restoreErr; 0 never fails.
	failOnRestore int
	restoreErr    error
	restores      int
	dropErr       error
	drops         int
	dropped       []string
}

func newMemTenantTarget() *memTenantTarget {
	return &memTenantTarget{
		created: map[string]tenant.IsolationType{},
		names:   map[string]string{},
		dbs:     map[string]map[string][]byte{},
	}
}

// CreateImportedTenant creates the tenant, runs restore before it is
// published and, like the tenant service's undo, removes the tenant again
// when restore fails.
func (m *memTenantTarget) CreateImportedTenant(ctx context.Context, tenantID, name string, iso tenant.IsolationType, _ *OnboardTenantRequest, restore, _ func(context.Context) error) (*OnboardTenantResult, error) {
	m.writes++
	if m.createErr != nil {
		return nil, m.createErr
	}
	m.created[tenantID] = iso
	m.names[tenantID] = name
	m.dbs[tenantID] = map[string][]byte{}
	if err := restore(ctx); err != nil {
		delete(m.created, tenantID)
		delete(m.names, tenantID)
		delete(m.dbs, tenantID)
		return nil, err
	}
	return &OnboardTenantResult{}, nil
}

func (m *memTenantTarget) RestoreTenantDatabase(_ context.Context, tenantID, database string, data []byte) error {
	m.writes++
	m.restores++
	if m.failOnRestore != 0 && m.restores == m.failOnRestore {
		return m.restoreErr
	}
	m.dbs[tenantID][database] = append([]byte(nil), data...)
	return nil
}

func (m *memTenantTarget) DropImportedDatabases(_ context.Context, tenantID string, databases []string) error {
	m.drops++
	m.dropped = append(m.dropped, databases...)
	if m.dropErr != nil {
		return m.dropErr
	}
	for _, name := range databases {
		delete(m.dbs[tenantID], name)
	}
	return nil
}

func tenantExportFixture() *memTenantSource {
	return &memTenantSource{dbs: map[string]map[string][]byte{
		"acme": {
			"orders":  []byte("order-1,order-2,order-3"),
			"users":   []byte("alice;bob"),
			"metrics": bytes.Repeat([]byte{0xAB}, 64),
		},
		"other": {"secret": []byte("not acme's")},
	}}
}

func newTenantExportService(t *testing.T) *BackupService {
	t.Helper()
	signer := testTenantBundleSigner(t)
	return mustNewBackupService(t, nil, WithTenantBundleSigning(signer, [][]byte{signer.PublicKey()})).(*BackupService)
}

var (
	testTenantSignerOnce sync.Once
	testTenantSigner     *TenantBundleSigner
	errTestTenantSigner  error
)

// testTenantBundleSigner is the signing key of the test deployment that
// exports and imports, generated once per test binary.
func testTenantBundleSigner(t *testing.T) *TenantBundleSigner {
	t.Helper()
	testTenantSignerOnce.Do(func() { testTenantSigner, errTestTenantSigner = GenerateTenantBundleSigner() })
	if errTestTenantSigner != nil {
		t.Fatalf("GenerateTenantBundleSigner: %v", errTestTenantSigner)
	}
	return testTenantSigner
}

func exportAcme(t *testing.T, keyRef string) *TenantExportResult {
	t.Helper()
	res, err := newTenantExportService(t).ExportTenant(context.Background(), tenantExportFixture(), ExportTenantOptions{
		TenantID: "acme", TenantName: "Acme Corp", Isolation: tenant.IsolationPrefix, KeyRef: keyRef,
	})
	if err != nil {
		t.Fatalf("ExportTenant: %v", err)
	}
	return res
}

func TestTenantExportImport_EqualContentOnEveryRung(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xC1)
	res := exportAcme(t, keyRef)
	if want := []string{"metrics", "orders", "users"}; len(res.Databases) != 3 || res.Databases[0] != want[0] || res.Databases[2] != want[2] {
		t.Fatalf("exported databases = %v, want %v", res.Databases, want)
	}
	if bytes.Contains(res.Bundle, []byte("alice;bob")) || bytes.Contains(res.Bundle, []byte("order-1")) {
		t.Fatal("bundle carries database content in plaintext")
	}
	src := tenantExportFixture()
	for _, iso := range []tenant.IsolationType{tenant.IsolationPrefix, tenant.IsolationBarrier, tenant.IsolationVolume, tenant.IsolationRaft} {
		t.Run(string(iso), func(t *testing.T) {
			dst := newMemTenantTarget()
			// A fresh service: the importing deployment shares only the KEK.
			got, err := newTenantExportService(t).ImportTenant(context.Background(), dst, ImportTenantOptions{Bundle: res.Bundle, Isolation: iso})
			if err != nil {
				t.Fatalf("ImportTenant: %v", err)
			}
			if got.TenantID != "acme" || got.Isolation != iso || got.BundleID != res.BundleID || len(got.Databases) != 3 {
				t.Fatalf("result = %+v", got)
			}
			if dst.created["acme"] != iso || dst.names["acme"] != "Acme Corp" {
				t.Fatalf("tenant created as %q/%q, want %q/Acme Corp", dst.created["acme"], dst.names["acme"], iso)
			}
			if len(dst.dbs["acme"]) != len(src.dbs["acme"]) {
				t.Fatalf("imported %d databases, want %d", len(dst.dbs["acme"]), len(src.dbs["acme"]))
			}
			for name, want := range src.dbs["acme"] {
				if !bytes.Equal(dst.dbs["acme"][name], want) {
					t.Fatalf("database %s = %q, want %q", name, dst.dbs["acme"][name], want)
				}
			}
			if _, leaked := dst.dbs["other"]; leaked {
				t.Fatal("another tenant's database was imported")
			}
		})
	}
}

func TestTenantExportImport_EmptyTenantRoundTrips(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xC2)
	res, err := newTenantExportService(t).ExportTenant(context.Background(), &memTenantSource{}, ExportTenantOptions{TenantID: "empty", KeyRef: keyRef})
	if err != nil {
		t.Fatalf("ExportTenant: %v", err)
	}
	dst := newMemTenantTarget()
	if _, err := newTenantExportService(t).ImportTenant(context.Background(), dst, ImportTenantOptions{Bundle: res.Bundle, Isolation: tenant.IsolationRaft}); err != nil {
		t.Fatalf("ImportTenant: %v", err)
	}
	if dst.created["empty"] != tenant.IsolationRaft || len(dst.dbs["empty"]) != 0 {
		t.Fatalf("empty tenant import = %+v", dst)
	}
}

// isTenantBundleRefusal reports whether err is one of the typed refusals a
// damaged bundle can produce.
func isTenantBundleRefusal(err error) bool {
	var (
		malformed *TenantBundleMalformedError
		version   *TenantBundleVersionError
		tampered  *TenantBundleTamperedError
		signature *TenantBundleSignatureError
		unwrap    *BackupDecryptionFailedError
		lookup    *BackupKeyDirNotConfiguredError
	)
	return errors.As(err, &malformed) || errors.As(err, &version) || errors.As(err, &tampered) ||
		errors.As(err, &signature) || errors.As(err, &unwrap) || errors.As(err, &lookup)
}

func TestTenantImport_RefusesEveryFlippedByteAndWritesNothing(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xC3)
	res := exportAcme(t, keyRef)
	svc := newTenantExportService(t)
	for i := range res.Bundle {
		bad := append([]byte(nil), res.Bundle...)
		bad[i] ^= 0x01
		dst := newMemTenantTarget()
		_, err := svc.ImportTenant(context.Background(), dst, ImportTenantOptions{Bundle: bad, Isolation: tenant.IsolationPrefix})
		if err == nil {
			t.Fatalf("byte %d flipped: import accepted", i)
		}
		if !isTenantBundleRefusal(err) {
			t.Fatalf("byte %d flipped: untyped refusal %T: %v", i, err, err)
		}
		if dst.writes != 0 {
			t.Fatalf("byte %d flipped: %d writes before the refusal", i, dst.writes)
		}
	}
}

func TestTenantImport_RefusesEveryTruncation(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xC4)
	res := exportAcme(t, keyRef)
	svc := newTenantExportService(t)
	for n := 0; n < len(res.Bundle); n++ {
		dst := newMemTenantTarget()
		_, err := svc.ImportTenant(context.Background(), dst, ImportTenantOptions{Bundle: res.Bundle[:n], Isolation: tenant.IsolationPrefix})
		var malformed *TenantBundleMalformedError
		if !errors.As(err, &malformed) {
			t.Fatalf("truncated to %d bytes: err = %v, want *TenantBundleMalformedError", n, err)
		}
		if dst.writes != 0 {
			t.Fatalf("truncated to %d bytes: %d writes", n, dst.writes)
		}
	}
	extended := append(append([]byte(nil), res.Bundle...), 0)
	_, err := svc.ImportTenant(context.Background(), newMemTenantTarget(), ImportTenantOptions{Bundle: extended, Isolation: tenant.IsolationPrefix})
	var malformed *TenantBundleMalformedError
	if !errors.As(err, &malformed) {
		t.Fatalf("trailing byte: err = %v, want *TenantBundleMalformedError", err)
	}
}

// TestTenantImport_RefusesTamperedManifestSignatureAndDatabase flips one
// byte of the sealed manifest body, of its AEAD tag (the signature) and of
// a database payload, and swaps two databases' payloads: each is
// *TenantBundleTamperedError and writes nothing.
func TestTenantImport_RefusesTamperedManifestSignatureAndDatabase(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xC5)
	res := exportAcme(t, keyRef)
	svc := newTenantExportService(t)
	cases := map[string]func(b *TenantBundle){
		"manifest":  func(b *TenantBundle) { b.SealedManifest[len(b.SealedManifest)/2] ^= 0x80 },
		"signature": func(b *TenantBundle) { b.SealedManifest[len(b.SealedManifest)-1] ^= 0x01 },
		"database":  func(b *TenantBundle) { b.Databases[1].Stored[20] ^= 0x01 },
		"swapped": func(b *TenantBundle) {
			b.Databases[0].Stored, b.Databases[1].Stored = b.Databases[1].Stored, b.Databases[0].Stored
		},
		"renamed tenant": func(b *TenantBundle) { b.TenantID = "mallory" },
		"dropped database": func(b *TenantBundle) {
			b.Databases = b.Databases[:2]
		},
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			b, err := DecodeTenantBundle(res.Bundle)
			if err != nil {
				t.Fatalf("DecodeTenantBundle: %v", err)
			}
			mutate(b)
			dst := newMemTenantTarget()
			_, err = svc.ImportTenant(context.Background(), dst, ImportTenantOptions{Bundle: mustEncodeTenantBundle(t, b), Isolation: tenant.IsolationVolume})
			// A change to a signed field fails the signature first; a
			// change to a database payload fails its digest.
			var tampered *TenantBundleTamperedError
			var sigErr *TenantBundleSignatureError
			if !errors.As(err, &tampered) && (!errors.As(err, &sigErr) || sigErr.Reason != TenantBundleBadSignature) {
				t.Fatalf("err = %v, want *TenantBundleTamperedError or a bad-signature *TenantBundleSignatureError", err)
			}
			if dst.writes != 0 {
				t.Fatalf("%d writes before the refusal", dst.writes)
			}
		})
	}
}

func TestTenantImport_RefusesUnknownFormatVersion(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xC6)
	b, err := DecodeTenantBundle(exportAcme(t, keyRef).Bundle)
	if err != nil {
		t.Fatalf("DecodeTenantBundle: %v", err)
	}
	b.FormatVersion = 99
	_, err = newTenantExportService(t).ImportTenant(context.Background(), newMemTenantTarget(), ImportTenantOptions{Bundle: mustEncodeTenantBundle(t, b), Isolation: tenant.IsolationPrefix})
	var version *TenantBundleVersionError
	if !errors.As(err, &version) || version.FormatVersion != 99 {
		t.Fatalf("err = %v, want *TenantBundleVersionError(99)", err)
	}
}

func TestTenantImport_KeyRefOverrideAndWrongKey(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xC7)
	res := exportAcme(t, keyRef)
	svc := newTenantExportService(t)

	wrong := writeTestKeyFile(t, 0xC8)
	dst := newMemTenantTarget()
	_, err := svc.ImportTenant(context.Background(), dst, ImportTenantOptions{Bundle: res.Bundle, Isolation: tenant.IsolationPrefix, DecryptionKeyRef: wrong})
	var unwrap *BackupDecryptionFailedError
	if !errors.As(err, &unwrap) || dst.writes != 0 {
		t.Fatalf("wrong key: err = %v writes = %d, want *BackupDecryptionFailedError and no writes", err, dst.writes)
	}

	// The same KEK under another name on the importing deployment.
	kek, err := os.ReadFile(filepath.Join(sharedKeyDir, keyRef))
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	renamed := "tenant-export-renamed.key"
	if err := os.WriteFile(filepath.Join(sharedKeyDir, renamed), kek, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if _, err := svc.ImportTenant(context.Background(), newMemTenantTarget(), ImportTenantOptions{Bundle: res.Bundle, Isolation: tenant.IsolationPrefix, DecryptionKeyRef: renamed}); err != nil {
		t.Fatalf("renamed key: %v", err)
	}
}

func TestTenantImport_RefusesUnknownIsolationRung(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xC9)
	res := exportAcme(t, keyRef)
	for _, iso := range []tenant.IsolationType{"", "shared", "PREFIX"} {
		dst := newMemTenantTarget()
		_, err := newTenantExportService(t).ImportTenant(context.Background(), dst, ImportTenantOptions{Bundle: res.Bundle, Isolation: iso})
		var rung *TenantImportIsolationError
		if !errors.As(err, &rung) || dst.writes != 0 {
			t.Fatalf("rung %q: err = %v writes = %d", iso, err, dst.writes)
		}
	}
}

func TestTenantExport_Refusals(t *testing.T) {
	svc := newTenantExportService(t)
	ctx := context.Background()
	var noTenant *TenantExportEmptyTenantError
	if _, err := svc.ExportTenant(ctx, tenantExportFixture(), ExportTenantOptions{KeyRef: "k"}); !errors.As(err, &noTenant) {
		t.Fatalf("no tenant: err = %v", err)
	}
	var noKey *TenantExportKeyRequiredError
	if _, err := svc.ExportTenant(ctx, tenantExportFixture(), ExportTenantOptions{TenantID: "acme"}); !errors.As(err, &noKey) {
		t.Fatalf("no key: err = %v", err)
	}
	keyRef := writeTestKeyFile(t, 0xCA)
	boom := errors.New("store unavailable")
	for name, src := range map[string]*memTenantSource{
		"list":     {listErr: boom},
		"snapshot": {dbs: tenantExportFixture().dbs, snapErr: boom},
	} {
		_, err := svc.ExportTenant(ctx, src, ExportTenantOptions{TenantID: "acme", KeyRef: keyRef})
		var exportErr *TenantExportError
		if !errors.As(err, &exportErr) || !errors.Is(err, boom) {
			t.Fatalf("%s: err = %v, want *TenantExportError wrapping the store error", name, err)
		}
	}
}

func TestTenantImport_TargetFailureIsTyped(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xCB)
	res := exportAcme(t, keyRef)
	boom := errors.New("tenant exists")
	dst := newMemTenantTarget()
	dst.createErr = boom
	_, err := newTenantExportService(t).ImportTenant(context.Background(), dst, ImportTenantOptions{Bundle: res.Bundle, Isolation: tenant.IsolationBarrier})
	var importErr *TenantImportError
	if !errors.As(err, &importErr) || !errors.Is(err, boom) || importErr.TenantID != "acme" {
		t.Fatalf("err = %v, want *TenantImportError wrapping the target error", err)
	}
}

// TestTenantImport_FailedImportLeavesNothingBehind fails the target on the
// second database: afterwards neither the tenant nor the first database
// exists, and a retry of the same bundle succeeds.
func TestTenantImport_FailedImportLeavesNothingBehind(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xCC)
	res := exportAcme(t, keyRef)
	svc := newTenantExportService(t)
	boom := errors.New("disk full")
	dst := newMemTenantTarget()
	dst.failOnRestore = 2
	dst.restoreErr = boom

	_, err := svc.ImportTenant(context.Background(), dst, ImportTenantOptions{Bundle: res.Bundle, Isolation: tenant.IsolationBarrier})
	var importErr *TenantImportError
	if !errors.As(err, &importErr) || !errors.Is(err, boom) || importErr.Database != res.Databases[1] {
		t.Fatalf("err = %v, want *TenantImportError for database %q wrapping the target error", err, res.Databases[1])
	}
	if dst.drops != 1 || !slices.Equal(dst.dropped, res.Databases[:1]) {
		t.Fatalf("DropImportedDatabases called %d times with %v, want once with %v", dst.drops, dst.dropped, res.Databases[:1])
	}
	if _, ok := dst.created["acme"]; ok {
		t.Fatal("tenant acme remains after the failed import")
	}
	if _, ok := dst.dbs["acme"]; ok {
		t.Fatalf("databases of acme remain after the failed import: %v", dst.dbs["acme"])
	}

	dst.failOnRestore = 0
	got, err := svc.ImportTenant(context.Background(), dst, ImportTenantOptions{Bundle: res.Bundle, Isolation: tenant.IsolationBarrier})
	if err != nil {
		t.Fatalf("retry ImportTenant: %v", err)
	}
	if len(got.Databases) != len(res.Databases) {
		t.Fatalf("retry imported %v, want %v", got.Databases, res.Databases)
	}
	want := tenantExportFixture().dbs["acme"]
	for name, data := range want {
		if !bytes.Equal(dst.dbs["acme"][name], data) {
			t.Fatalf("database %q after retry = %q, want %q", name, dst.dbs["acme"][name], data)
		}
	}
}

// TestTenantImport_RollbackFailureIsReported keeps the rollback's own
// failure visible next to the failure that triggered it.
func TestTenantImport_RollbackFailureIsReported(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xCD)
	res := exportAcme(t, keyRef)
	boom := errors.New("disk full")
	stuck := errors.New("tenant busy")
	dst := newMemTenantTarget()
	dst.failOnRestore = 1
	dst.restoreErr = boom
	dst.dropErr = stuck

	_, err := newTenantExportService(t).ImportTenant(context.Background(), dst, ImportTenantOptions{Bundle: res.Bundle, Isolation: tenant.IsolationRaft})
	var rbErr *TenantImportRollbackError
	if !errors.Is(err, boom) || !errors.As(err, &rbErr) || !errors.Is(err, stuck) || rbErr.TenantID != "acme" {
		t.Fatalf("err = %v, want the target error joined with *TenantImportRollbackError", err)
	}
}

// TestTenantBundleSignature_TrustedSignerImports exports on one deployment
// and imports on another that trusts the exporter's public key.
func TestTenantBundleSignature_TrustedSignerImports(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xD1)
	res := exportAcme(t, keyRef)
	exporter := testTenantBundleSigner(t)
	importer := mustNewBackupService(t, nil, WithTenantBundleSigning(nil, [][]byte{exporter.PublicKey()})).(*BackupService)
	dst := newMemTenantTarget()
	if _, err := importer.ImportTenant(context.Background(), dst, ImportTenantOptions{Bundle: res.Bundle, Isolation: tenant.IsolationVolume}); err != nil {
		t.Fatalf("ImportTenant: %v", err)
	}
	if len(dst.dbs["acme"]) != len(res.Databases) {
		t.Fatalf("imported %d databases, want %d", len(dst.dbs["acme"]), len(res.Databases))
	}
}

// TestTenantBundleSignature_Refusals covers every way a bundle's signature
// is refused; none of them writes anything.
func TestTenantBundleSignature_Refusals(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xD2)
	exporter := testTenantBundleSigner(t)
	other, err := GenerateTenantBundleSigner()
	if err != nil {
		t.Fatalf("GenerateTenantBundleSigner: %v", err)
	}
	untrusted, err := mustNewBackupService(t, nil, WithTenantBundleSigning(other, [][]byte{exporter.PublicKey()})).(*BackupService).
		ExportTenant(context.Background(), tenantExportFixture(), ExportTenantOptions{TenantID: "acme", KeyRef: keyRef})
	if err != nil {
		t.Fatalf("ExportTenant (untrusted signer): %v", err)
	}
	trusted := exportAcme(t, keyRef)
	mutate := func(src []byte, f func(b *TenantBundle)) []byte {
		b, err := DecodeTenantBundle(src)
		if err != nil {
			t.Fatalf("DecodeTenantBundle: %v", err)
		}
		f(b)
		return mustEncodeTenantBundle(t, b)
	}
	importer := newTenantExportService(t)
	cases := []struct {
		name   string
		svc    *BackupService
		bundle []byte
		reason string
	}{
		{"untrusted signer", importer, untrusted.Bundle, TenantBundleUntrustedSigner},
		{"signer key swapped for a trusted one", importer, mutate(untrusted.Bundle, func(b *TenantBundle) { b.SignerPublicKey = exporter.PublicKey() }), TenantBundleBadSignature},
		{"flipped signature byte", importer, mutate(trusted.Bundle, func(b *TenantBundle) { b.Signature[len(b.Signature)/3] ^= 0x01 }), TenantBundleBadSignature},
		{"flipped Ed25519 byte", importer, mutate(trusted.Bundle, func(b *TenantBundle) { b.Signature[len(b.Signature)-1] ^= 0x01 }), TenantBundleBadSignature},
		{"truncated signature", importer, mutate(trusted.Bundle, func(b *TenantBundle) { b.Signature = b.Signature[:10] }), TenantBundleBadSignature},
		{"no signature", importer, mutate(trusted.Bundle, func(b *TenantBundle) { b.Signature = nil }), TenantBundleUnsigned},
		{"no signer", importer, mutate(trusted.Bundle, func(b *TenantBundle) { b.SignerPublicKey = nil }), TenantBundleUnsigned},
		{"empty trust set", mustNewBackupService(t, nil, WithTenantBundleSigning(exporter, nil)).(*BackupService), trusted.Bundle, TenantBundleUntrustedSigner},
		{"no signing configured", mustNewBackupService(t, nil).(*BackupService), trusted.Bundle, TenantBundleUntrustedSigner},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dst := newMemTenantTarget()
			_, err := tc.svc.ImportTenant(context.Background(), dst, ImportTenantOptions{Bundle: tc.bundle, Isolation: tenant.IsolationPrefix})
			var sigErr *TenantBundleSignatureError
			if !errors.As(err, &sigErr) || sigErr.Reason != tc.reason {
				t.Fatalf("err = %v, want *TenantBundleSignatureError %q", err, tc.reason)
			}
			if dst.writes != 0 {
				t.Fatalf("%d writes before the refusal", dst.writes)
			}
		})
	}
}

// TestTenantExport_RefusesWithoutSigningKey: a deployment with no signing
// key configured exports nothing.
func TestTenantExport_RefusesWithoutSigningKey(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xD3)
	_, err := mustNewBackupService(t, nil).(*BackupService).ExportTenant(context.Background(), tenantExportFixture(), ExportTenantOptions{TenantID: "acme", KeyRef: keyRef})
	var want *TenantExportSigningKeyRequiredError
	if !errors.As(err, &want) {
		t.Fatalf("err = %v, want *TenantExportSigningKeyRequiredError", err)
	}
}

// TestLoadTenantBundleSigning reads the signing key and trust set from the
// key directory and refuses paths and malformed keys.
func TestLoadTenantBundleSigning(t *testing.T) {
	dir := t.TempDir()
	signer, err := GenerateTenantBundleSigner()
	if err != nil {
		t.Fatalf("GenerateTenantBundleSigner: %v", err)
	}
	write := func(name string, data []byte) {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
	}
	write("bundle-signing.key", signer.MarshalSigningKey())
	write("peer.pub", signer.PublicKey())
	write("short.key", []byte("not a key"))

	got, trust, err := LoadTenantBundleSigning(dir, "bundle-signing.key", []string{"peer.pub"})
	if err != nil {
		t.Fatalf("LoadTenantBundleSigning: %v", err)
	}
	if !bytes.Equal(got.PublicKey(), signer.PublicKey()) || len(trust) != 1 || !bytes.Equal(trust[0], signer.PublicKey()) {
		t.Fatal("loaded signer or trust set does not match the files")
	}
	if s, tr, err := LoadTenantBundleSigning("", "", nil); s != nil || tr != nil || err != nil {
		t.Fatalf("unconfigured: got %v %v %v, want nothing", s != nil, tr, err)
	}
	cases := map[string]struct {
		signing string
		trust   []string
	}{
		"path":            {"../bundle-signing.key", nil},
		"missing":         {"absent.key", nil},
		"short key":       {"short.key", nil},
		"bad trusted key": {"", []string{"short.key"}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, _, err := LoadTenantBundleSigning(dir, tc.signing, tc.trust)
			var keyErr *TenantBundleKeyError
			if !errors.As(err, &keyErr) {
				t.Fatalf("err = %v, want *TenantBundleKeyError", err)
			}
		})
	}
	var noDir *BackupKeyDirNotConfiguredError
	if _, _, err := LoadTenantBundleSigning("", "bundle-signing.key", nil); !errors.As(err, &noDir) {
		t.Fatalf("no key dir: err = %v, want *BackupKeyDirNotConfiguredError", err)
	}
}

// TestTenantImport_CancelledImportRollsBack cancels the context after the
// first database: the rollback still runs.
func TestTenantImport_CancelledImportRollsBack(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xCE)
	res := exportAcme(t, keyRef)
	ctx, cancel := context.WithCancel(context.Background())
	dst := &cancellingTarget{memTenantTarget: newMemTenantTarget(), cancel: cancel}

	_, err := newTenantExportService(t).ImportTenant(ctx, dst, ImportTenantOptions{Bundle: res.Bundle, Isolation: tenant.IsolationPrefix})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if dst.drops != 1 || len(dst.dropped) != 1 || len(dst.created) != 0 || len(dst.dbs) != 0 {
		t.Fatalf("after cancel: drops=%d dropped=%v created=%v dbs=%d, want the import undone", dst.drops, dst.dropped, dst.created, len(dst.dbs))
	}
}

// cancellingTarget cancels the import's context after its first restore.
type cancellingTarget struct {
	*memTenantTarget
	cancel context.CancelFunc
}

func (c *cancellingTarget) RestoreTenantDatabase(ctx context.Context, tenantID, database string, data []byte) error {
	err := c.memTenantTarget.RestoreTenantDatabase(ctx, tenantID, database, data)
	c.cancel()
	return err
}

// countingDatabaseViews counts every data-plane view a store resolves:
// a non-zero count means the export reached the tenant's data.
type countingDatabaseViews struct {
	*fakeDatabaseViews
	resolved atomic.Int32
}

func (v *countingDatabaseViews) MVCCService(tenantID, db string) (MVCCKVServicer, error) {
	v.resolved.Add(1)
	return v.fakeDatabaseViews.MVCCService(tenantID, db)
}

func (v *countingDatabaseViews) KVService(tenantID, db string) (KVServicer, error) {
	v.resolved.Add(1)
	return v.fakeDatabaseViews.KVService(tenantID, db)
}

// writeTenantKeyFile writes the tenant's own key-encryption key: the key
// the tenant's DEK keyring wraps under, named by the tenant ID.
func writeTenantKeyFile(t *testing.T, tenantID string) string {
	t.Helper()
	data := make([]byte, 32)
	for i := range data {
		data[i] = 0xA0 + byte(i)
	}
	path := filepath.Join(sharedKeyDir, tenantID)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	t.Cleanup(func() { _ = os.Remove(path) })
	return tenantID
}

// tenantDEKDirKEK writes the tenant's own key-encryption key into a DEK
// key directory of its own, under the tenant ID as the backup-directory
// key writeTenantKeyFile writes is, but with different bytes, and returns
// that directory's provider and the store binding that resolves it
// through a keyring whose current version wraps under it.
func tenantDEKDirKEK(t *testing.T, tenantID string) (*keywrap.SoftwareProvider, func(ctx context.Context, tenantID string) (keywrap.Provider, string, error)) {
	t.Helper()
	dir := t.TempDir()
	data := make([]byte, 32)
	for i := range data {
		data[i] = 0x31 + byte(i)
	}
	if err := os.WriteFile(filepath.Join(dir, tenantID), data, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	provider, err := keywrap.NewSoftwareProvider(dir)
	if err != nil {
		t.Fatalf("NewSoftwareProvider: %v", err)
	}
	t.Cleanup(func() { _ = provider.Close() })
	registry := keywrap.NewRegistry()
	if err := registry.Register(keywrap.SoftwareProviderID, func() (keywrap.Provider, error) { return provider, nil }); err != nil {
		t.Fatalf("Register: %v", err)
	}
	status := func(_ context.Context, id string) (*dek.Status, error) {
		return &dek.Status{TenantID: id, Current: 1, Versions: []dek.VersionInfo{{Version: 1, ProviderID: keywrap.SoftwareProviderID, KeyRef: id}}}, nil
	}
	return provider, tenantKeyringKEK(status, registry)
}

// strictExport exports tenant acme, on isolation under the given cluster
// floor and tenant policy, sealed under keyRef, by a store whose DEK
// keyring binding is kek (nil: none). It returns the export's answer and
// how many data-plane views the store resolved.
func strictExport(t *testing.T, isolation tenant.IsolationType, floor tenant.ClusterIsolationPolicy, policy tenant.TenantIsolationPolicy, keyRef string, kek func(ctx context.Context, tenantID string) (keywrap.Provider, string, error)) (*TenantExportResult, int32, error) {
	t.Helper()
	views := &countingDatabaseViews{fakeDatabaseViews: newFakeDatabaseViews()}
	views.raft["acme"] = isolation == tenant.IsolationRaft
	putThroughView(t, views.fakeDatabaseViews, "acme", "orders", map[string]string{"o/1": "widget"})
	mgr := newTransferManager(t)
	seedTransferDatabase(t, mgr, "acme", "orders", nil)
	tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: isolation, IsolationPolicy: policy})
	tenants.floor = floor
	exporter := newTenantExportService(t)
	store := NewTenantTransferStore(mgr, tenants)
	store.kek = kek
	SetTenantTransferStore(exporter, store, store)
	SetTenantTransferViews(exporter, views)
	res, err := exporter.ExportTenantBundle(context.Background(), ExportTenantOptions{TenantID: "acme", KeyRef: keyRef})
	return res, views.resolved.Load(), err
}

// TestTenantTransferStore_StrictTenantExportRefusesOperatorKey proves a
// strict tenant's export (DS-11434: its backup stays under the tenant's
// key, never an operator's) refuses a bundle key that is not the
// tenant's own, before any of its data is read, whichever setting made
// the tenant strict.
func TestTenantTransferStore_StrictTenantExportRefusesOperatorKey(t *testing.T) {
	operatorKey := writeTestKeyFile(t, 0xE7)
	for _, tc := range []struct {
		name      string
		isolation tenant.IsolationType
		floor     tenant.ClusterIsolationPolicy
		policy    tenant.TenantIsolationPolicy
	}{
		{name: "tenant policy strict", isolation: tenant.IsolationBarrier, floor: tenant.ClusterIsolationPolicyOperatorAccess, policy: tenant.TenantIsolationPolicyStrict},
		{name: "cluster floor strict", isolation: tenant.IsolationRaft, floor: tenant.ClusterIsolationPolicyStrict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, kek := tenantDEKDirKEK(t, "acme")
			_, resolved, err := strictExport(t, tc.isolation, tc.floor, tc.policy, operatorKey, kek)
			var refused *TenantExportStrictKeyError
			if !errors.As(err, &refused) {
				t.Fatalf("export err = %v, want *TenantExportStrictKeyError", err)
			}
			if refused.TenantID != "acme" {
				t.Fatalf("refusal names tenant %q, want acme", refused.TenantID)
			}
			if strings.Contains(err.Error(), operatorKey) {
				t.Fatalf("refusal %q repeats the key reference it was given", err)
			}
			if resolved != 0 {
				t.Fatalf("the refused export resolved %d data-plane views; it must read nothing", resolved)
			}
		})
	}
}

// TestTenantTransferStore_StrictTenantExportUnderTenantKey proves a
// strict tenant's export is sealed under the key its DEK keyring wraps
// under (the DEK key directory's), never under the backup key directory's
// key file of the same name, and carries its data.
func TestTenantTransferStore_StrictTenantExportUnderTenantKey(t *testing.T) {
	keyRef := writeTenantKeyFile(t, "acme")
	dekDir, kek := tenantDEKDirKEK(t, "acme")
	res, _, err := strictExport(t, tenant.IsolationBarrier, tenant.ClusterIsolationPolicyStrict, tenant.TenantIsolationPolicyInherit, keyRef, kek)
	if err != nil {
		t.Fatalf("export under the tenant's key: %v", err)
	}
	if got := res.Databases; len(got) != 1 || got[0] != "orders" {
		t.Fatalf("exported databases = %v, want [orders]", got)
	}
	bundle, err := DecodeTenantBundle(res.Bundle)
	if err != nil {
		t.Fatalf("DecodeTenantBundle: %v", err)
	}
	if bundle.KeyRef != "acme" {
		t.Fatalf("bundle sealed under %q, want the tenant's key acme", bundle.KeyRef)
	}
	if _, err := dekDir.Unwrap(context.Background(), "acme", bundle.WrappedDEK); err != nil {
		t.Fatalf("the bundle does not open under the tenant's DEK-directory key: %v", err)
	}
	backupDir, err := keywrap.NewSoftwareProvider(sharedKeyDir)
	if err != nil {
		t.Fatalf("NewSoftwareProvider: %v", err)
	}
	t.Cleanup(func() { _ = backupDir.Close() })
	if _, err := backupDir.Unwrap(context.Background(), "acme", bundle.WrappedDEK); err == nil {
		t.Fatal("the bundle opens under the backup-directory key of the tenant's name; it must be sealed only under the tenant's DEK-keyring key")
	}
}

// tenantKeyringKEK resolves a tenant's current key-encryption key as
// dek.Keyring.CurrentKeyWrap does: status reports the keyring, and the
// current version's provider ID is looked up in registry.
func tenantKeyringKEK(status func(ctx context.Context, tenantID string) (*dek.Status, error), registry keywrap.Registry) func(ctx context.Context, tenantID string) (keywrap.Provider, string, error) {
	return func(ctx context.Context, tenantID string) (keywrap.Provider, string, error) {
		st, err := status(ctx, tenantID)
		if err != nil {
			return nil, "", err
		}
		for _, v := range st.Versions {
			if v.Version == st.Current && v.RetiredAt == nil && v.ProviderID != "" && v.KeyRef != "" {
				provider, err := keywrap.Lookup(registry, v.ProviderID)
				return provider, v.KeyRef, err
			}
		}
		return nil, "", &dek.UnknownVersionError{TenantID: tenantID, Version: st.Current}
	}
}

// registryKeyring is a DEK provider that resolves its current key through
// registry, as the software dek.Keyring does; every other dek.Provider
// method is unused here.
type registryKeyring struct {
	dek.Provider
	status   func(ctx context.Context, tenantID string) (*dek.Status, error)
	registry keywrap.Registry
}

func (k registryKeyring) CurrentKeyWrap(ctx context.Context, tenantID string) (keywrap.Provider, string, error) {
	if k.registry == nil {
		return nil, "", &dek.KeyringUnavailableError{TenantID: tenantID, Err: errors.New("no key-wrap registry")}
	}
	return tenantKeyringKEK(k.status, k.registry)(ctx, tenantID)
}

// TestWithTenantDEKKeyring_StrictExportUnderTheNodeKeyring proves the
// option the lifecycle passes binds the store to the node's DEK service:
// a strict tenant's export through it is sealed under the key the
// tenant's keyring wraps under, and a DEK service over a provider naming
// no key-wrap registry leaves the store refusing it.
func TestWithTenantDEKKeyring_StrictExportUnderTheNodeKeyring(t *testing.T) {
	dir := t.TempDir()
	data := make([]byte, 32)
	for i := range data {
		data[i] = 0x51 + byte(i)
	}
	if err := os.WriteFile(filepath.Join(dir, "acme"), data, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	provider, err := keywrap.NewSoftwareProvider(dir)
	if err != nil {
		t.Fatalf("NewSoftwareProvider: %v", err)
	}
	t.Cleanup(func() { _ = provider.Close() })
	registry := keywrap.NewRegistry()
	if err := registry.Register(keywrap.SoftwareProviderID, func() (keywrap.Provider, error) { return provider, nil }); err != nil {
		t.Fatalf("Register: %v", err)
	}
	status := func(_ context.Context, id string) (*dek.Status, error) {
		return &dek.Status{TenantID: id, Current: 1, Versions: []dek.VersionInfo{{Version: 1, ProviderID: keywrap.SoftwareProviderID, KeyRef: id}}}, nil
	}
	bound := func(t *testing.T, p dek.Provider) *TenantTransferStore {
		t.Helper()
		svc, err := NewDEKService(p)
		if err != nil {
			t.Fatalf("NewDEKService: %v", err)
		}
		return NewTenantTransferStore(newTransferManager(t), newFakeTransferTenants(), WithTenantDEKKeyring(svc))
	}

	store := bound(t, registryKeyring{status: status, registry: registry})
	res, _, err := strictExport(t, tenant.IsolationBarrier, tenant.ClusterIsolationPolicyStrict, tenant.TenantIsolationPolicyInherit, writeTenantKeyFile(t, "acme"), store.kek)
	if err != nil {
		t.Fatalf("strict export through the bound keyring: %v", err)
	}
	bundle, err := DecodeTenantBundle(res.Bundle)
	if err != nil {
		t.Fatalf("DecodeTenantBundle: %v", err)
	}
	if _, err := provider.Unwrap(context.Background(), "acme", bundle.WrappedDEK); bundle.KeyRef != "acme" || err != nil {
		t.Fatalf("bundle sealed under %q (unwrap: %v), want the tenant keyring's key acme", bundle.KeyRef, err)
	}

	unbound := bound(t, registryKeyring{status: status})
	_, _, err = strictExport(t, tenant.IsolationBarrier, tenant.ClusterIsolationPolicyStrict, tenant.TenantIsolationPolicyInherit, writeTenantKeyFile(t, "acme"), unbound.kek)
	var refused *TenantExportStrictKeyError
	if !errors.As(err, &refused) {
		t.Fatalf("strict export with no key-wrap registry = %v, want *TenantExportStrictKeyError", err)
	}
}

// TestWithTenantDEKKeyring_StrictExportUnderConfiguredKeyRef binds a real
// dek.Keyring whose key reference differs from the tenant ID (as
// server.WithDEKKeyRef configures it): the export under that reference is
// sealed under it, and the tenant ID, which names no keyring key, is
// refused.
func TestWithTenantDEKKeyring_StrictExportUnderConfiguredKeyRef(t *testing.T) {
	ctx := context.Background()
	registry := keywrap.NewRegistry()
	if err := registry.Register(keywrap.SoftwareProviderID, func() (keywrap.Provider, error) {
		return &fakeKeyWrapProvider{id: keywrap.SoftwareProviderID}, nil
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}
	keyring, err := dek.NewKeyring(perTenantStores{}, dek.WithKeyWrapRegistry(registry),
		dek.WithKeyRef(func(tenantID string) string { return "kek-" + tenantID }))
	if err != nil {
		t.Fatalf("NewKeyring: %v", err)
	}
	if _, err := keyring.Encrypt(ctx, "acme", []byte("pt"), nil); err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	svc, err := NewDEKService(keyring)
	if err != nil {
		t.Fatalf("NewDEKService: %v", err)
	}
	store := NewTenantTransferStore(newTransferManager(t), newFakeTransferTenants(), WithTenantDEKKeyring(svc))
	res, _, err := strictExport(t, tenant.IsolationBarrier, tenant.ClusterIsolationPolicyStrict, tenant.TenantIsolationPolicyInherit, "kek-acme", store.kek)
	if err != nil {
		t.Fatalf("strict export under the configured key reference: %v", err)
	}
	bundle, err := DecodeTenantBundle(res.Bundle)
	if err != nil {
		t.Fatalf("DecodeTenantBundle: %v", err)
	}
	if bundle.KeyRef != "kek-acme" {
		t.Fatalf("bundle sealed under %q, want kek-acme", bundle.KeyRef)
	}
	_, _, err = strictExport(t, tenant.IsolationBarrier, tenant.ClusterIsolationPolicyStrict, tenant.TenantIsolationPolicyInherit, "acme", store.kek)
	var refused *TenantExportStrictKeyError
	if !errors.As(err, &refused) {
		t.Fatalf("strict export under the tenant ID = %v, want *TenantExportStrictKeyError", err)
	}
}

// TestTenantTransferStore_StrictExportWithoutKeyringRefused proves a
// strict tenant's export under the tenant's key reference is refused,
// before any data is read, when the store cannot resolve the tenant's
// DEK-keyring key: a backup-directory key file of the tenant's name never
// stands in for it.
func TestTenantTransferStore_StrictExportWithoutKeyringRefused(t *testing.T) {
	keyRef := writeTenantKeyFile(t, "acme")
	_, resolved, err := strictExport(t, tenant.IsolationBarrier, tenant.ClusterIsolationPolicyStrict, tenant.TenantIsolationPolicyInherit, keyRef, nil)
	var refused *TenantExportStrictKeyError
	if !errors.As(err, &refused) {
		t.Fatalf("export err = %v, want *TenantExportStrictKeyError", err)
	}
	if resolved != 0 {
		t.Fatalf("the refused export resolved %d data-plane views; it must read nothing", resolved)
	}
}

// TestTenantTransferStore_NonStrictExportTakesOperatorKey proves the
// rule binds only a strict isolated tenant: an operator-access tenant,
// and a shared (prefix) tenant whatever its policy (the isolation policy
// governs isolated tenants only), export under an operator's key.
func TestTenantTransferStore_NonStrictExportTakesOperatorKey(t *testing.T) {
	operatorKey := writeTestKeyFile(t, 0xE8)
	for _, tc := range []struct {
		name      string
		isolation tenant.IsolationType
		floor     tenant.ClusterIsolationPolicy
		policy    tenant.TenantIsolationPolicy
	}{
		{name: "operator-access barrier", isolation: tenant.IsolationBarrier, floor: tenant.ClusterIsolationPolicyOperatorAccess},
		{name: "unset floor volume", isolation: tenant.IsolationVolume, floor: tenant.ClusterIsolationPolicyUnset},
		{name: "strict prefix", isolation: tenant.IsolationPrefix, floor: tenant.ClusterIsolationPolicyStrict, policy: tenant.TenantIsolationPolicyStrict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := strictExport(t, tc.isolation, tc.floor, tc.policy, operatorKey, nil); err != nil {
				t.Fatalf("export under an operator key: %v", err)
			}
		})
	}
}

// TestTenantTransferStore_StrictExportFailsClosed proves an export whose
// tenant's isolation policy cannot be decided (the cluster floor does not
// read) is refused before any data is read, never let through as
// operator-access.
func TestTenantTransferStore_StrictExportFailsClosed(t *testing.T) {
	views := &countingDatabaseViews{fakeDatabaseViews: newFakeDatabaseViews()}
	mgr := newTransferManager(t)
	seedTransferDatabase(t, mgr, "acme", "orders", nil)
	tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationBarrier})
	tenants.floorErr = errors.New("floor unreadable")
	exporter := newTenantExportService(t)
	store := NewTenantTransferStore(mgr, tenants)
	SetTenantTransferStore(exporter, store, store)
	SetTenantTransferViews(exporter, views)
	_, err := exporter.ExportTenantBundle(context.Background(), ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE9)})
	if err == nil || !strings.Contains(err.Error(), "floor unreadable") {
		t.Fatalf("export err = %v, want the floor read's failure", err)
	}
	if n := views.resolved.Load(); n != 0 {
		t.Fatalf("the refused export resolved %d data-plane views; it must read nothing", n)
	}
}

// mustEncodeTenantBundle encodes b, failing the test on a framing refusal.
func mustEncodeTenantBundle(t *testing.T, b *TenantBundle) []byte {
	t.Helper()
	out, err := EncodeTenantBundle(b)
	if err != nil {
		t.Fatalf("EncodeTenantBundle: %v", err)
	}
	return out
}

// withFieldLimit lowers the length-prefix limit for one test, so the
// refusal is checked without a 4 GiB field.
func withFieldLimit(t *testing.T, limit uint64) {
	t.Helper()
	old := maxLenPrefixedField
	maxLenPrefixedField = limit
	t.Cleanup(func() { maxLenPrefixedField = old })
}

func TestEncodeTenantBundle_RefusesFieldOverTheLimit(t *testing.T) {
	withFieldLimit(t, 8)
	at := &TenantBundle{BundleID: "b", TenantID: "t", Databases: []tenantBundleEntry{{Name: "db", Stored: make([]byte, 8)}}}
	if _, err := EncodeTenantBundle(at); err != nil {
		t.Fatalf("EncodeTenantBundle at the limit: %v", err)
	}
	over := &TenantBundle{BundleID: "b", TenantID: "t", Databases: []tenantBundleEntry{{Name: "db", Stored: make([]byte, 9)}}}
	_, err := EncodeTenantBundle(over)
	var tooLarge *LenPrefixedFieldTooLargeError
	if !errors.As(err, &tooLarge) || tooLarge.Size != 9 {
		t.Fatalf("err = %v, want *LenPrefixedFieldTooLargeError(9)", err)
	}
	manifest := &TenantBundle{BundleID: "b", SealedManifest: make([]byte, 9)}
	if _, err := EncodeTenantBundle(manifest); !errors.As(err, &tooLarge) {
		t.Fatalf("err = %v, want *LenPrefixedFieldTooLargeError for the manifest", err)
	}
}

func TestEncodeTenantDatabaseSnapshot_RefusesFieldOverTheLimit(t *testing.T) {
	withFieldLimit(t, 64)
	if _, err := encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{}, []tenantDatabasePair{{Key: []byte("k"), Value: make([]byte, 64)}}); err != nil {
		t.Fatalf("encode at the limit: %v", err)
	}
	_, err := encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{}, []tenantDatabasePair{{Key: []byte("k"), Value: make([]byte, 65)}})
	var tooLarge *LenPrefixedFieldTooLargeError
	if !errors.As(err, &tooLarge) {
		t.Fatalf("err = %v, want *LenPrefixedFieldTooLargeError", err)
	}
}

func TestDecodeTenantBundle_LengthAtTheBoundary(t *testing.T) {
	b := &TenantBundle{FormatVersion: tenantBundleFormatVersion, BundleID: "b", TenantID: "t", Databases: []tenantBundleEntry{{Name: "db", Stored: []byte("xyz")}}}
	enc := mustEncodeTenantBundle(t, b)
	// The last field's prefix claims one byte more than remains.
	cut := enc[:len(enc)-1]
	var malformed *TenantBundleMalformedError
	if _, err := DecodeTenantBundle(cut); !errors.As(err, &malformed) {
		t.Fatalf("err = %v, want *TenantBundleMalformedError", err)
	}
	// A prefix of 0xFFFFFFFF never wraps the slice bounds.
	huge := append(append([]byte(nil), enc[:len(enc)-7]...), 0xFF, 0xFF, 0xFF, 0xFF, 'x', 'y', 'z')
	if _, err := DecodeTenantBundle(huge); !errors.As(err, &malformed) {
		t.Fatalf("err = %v, want *TenantBundleMalformedError", err)
	}
	got, err := DecodeTenantBundle(enc)
	if err != nil || len(got.Databases) != 1 || string(got.Databases[0].Stored) != "xyz" {
		t.Fatalf("DecodeTenantBundle = %+v, %v", got, err)
	}
}

// wireCapBytes is the smallest of the transports' message caps (gRPC,
// REST, QUIC and MCP all admit 4 MiB): a bundle above it cannot travel as
// one message on any of them.
const wireCapBytes = 4 << 20

// sessionTransfer is an exporting and an importing BackupService over
// real database managers.
type sessionTransfer struct {
	exporter   *BackupService
	importer   *BackupService
	dstMgr     *database.Manager
	dstTenants undoingTransferTenants
	keyRef     string
	bulk       map[string]string
}

// newSessionTransfer seeds tenant acme with a small database and a bulk
// one of incompressible values large enough that its bundle exceeds
// wireCapBytes.
func newSessionTransfer(t *testing.T) *sessionTransfer {
	t.Helper()
	srcMgr := newTransferManager(t)
	seedTransferDatabase(t, srcMgr, "acme", "orders", map[string]string{"o/1": "widget"})
	bulk := make(map[string]string, 80)
	for i := 0; i < 80; i++ {
		v := make([]byte, 64<<10)
		if _, err := rand.Read(v); err != nil {
			t.Fatalf("rand: %v", err)
		}
		bulk[fmt.Sprintf("b/%03d", i)] = string(v)
	}
	seedTransferDatabase(t, srcMgr, "acme", "bulk", bulk)
	srcTenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix})
	exporter := newTenantExportService(t)
	srcStore := NewTenantTransferStore(srcMgr, srcTenants, withBackendViews(srcMgr))
	SetTenantTransferStore(exporter, srcStore, srcStore)

	dstMgr := newTransferManager(t)
	dstTenants := undoingTransferTenants{newFakeTransferTenants()}
	importer := newTenantExportService(t)
	dstStore := NewTenantTransferStore(dstMgr, dstTenants, withBackendViews(dstMgr), fakeTransferOnboarding(dstTenants))
	SetTenantTransferStore(importer, dstStore, dstStore)
	return &sessionTransfer{
		exporter: exporter, importer: importer, dstMgr: dstMgr, dstTenants: dstTenants,
		keyRef: writeTestKeyFile(t, 0xEA), bulk: bulk,
	}
}

// download reads an export transfer to its end, chunk by chunk, failing
// when a chunk is larger than TenantTransferChunkBytes.
func download(t *testing.T, ctx context.Context, svc *BackupService, transferID string, size uint64) []byte {
	t.Helper()
	var out []byte
	for {
		chunk, err := svc.ReadTenantExport(ctx, transferID, uint64(len(out)))
		if err != nil {
			t.Fatalf("ReadTenantExport at %d: %v", len(out), err)
		}
		if len(chunk.Data) > TenantTransferChunkBytes {
			t.Fatalf("export chunk of %d bytes, want at most %d", len(chunk.Data), TenantTransferChunkBytes)
		}
		out = append(out, chunk.Data...)
		if chunk.EOF {
			break
		}
		if len(chunk.Data) == 0 {
			t.Fatalf("empty chunk before the end at %d of %d", len(out), size)
		}
	}
	if uint64(len(out)) != size {
		t.Fatalf("downloaded %d bytes, the export announced %d", len(out), size)
	}
	return out
}

// upload stages bundle in TenantTransferChunkBytes pieces.
func upload(t *testing.T, ctx context.Context, svc *BackupService, transferID string, bundle []byte) {
	t.Helper()
	for seq := uint64(0); len(bundle) > 0; seq++ {
		n := min(len(bundle), TenantTransferChunkBytes)
		if err := svc.AppendTenantImport(ctx, transferID, seq, bundle[:n]); err != nil {
			t.Fatalf("AppendTenantImport seq %d: %v", seq, err)
		}
		bundle = bundle[n:]
	}
}

func sessionAdmin() *OnboardTenantRequest {
	return &OnboardTenantRequest{AdminUsername: "admin", BarrierAutoUnseal: true}
}

// TestTenantTransferSession_RoundTripOverWireCap moves a bundle larger
// than every transport's message cap through an export transfer and an
// import transfer, no piece larger than TenantTransferChunkBytes, and the
// imported tenant holds every pair.
// TestTenantTransferSession_ForwardedExportReadsThroughAnotherNode
// begins a multi-chunk export on node raft-b, as a forwarded
// BeginTenantExport does, and reads every chunk through node raft-a, the
// endpoint the client began on. raft-a refuses each read with the
// refusal of a database held on one node, naming raft-b, which a
// transport's replica forwarding acts on (route below stands in for it),
// so the bundle arrives whole; raft-b serves an ID bound to itself, and
// an unknown ID bound to raft-a is not found there.
func TestTenantTransferSession_ForwardedExportReadsThroughAnotherNode(t *testing.T) {
	ctx := context.Background()
	x := newSessionTransfer(t)
	owner := x.exporter
	owner.transfer.src.(*TenantTransferStore).dbs.(*database.Manager).SetLocalNode("raft-b")
	ingressMgr := newTransferManager(t)
	ingressMgr.SetLocalNode("raft-a")
	ingress := newTenantExportService(t)
	ingressStore := NewTenantTransferStore(ingressMgr, newFakeTransferTenants())
	SetTenantTransferStore(ingress, ingressStore, ingressStore)
	nodes := map[string]*BackupService{"raft-a": ingress, "raft-b": owner}

	exp, err := owner.BeginTenantExport(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: x.keyRef})
	if err != nil {
		t.Fatalf("BeginTenantExport: %v", err)
	}
	if exp.TransferID == "" || exp.Size <= 2*TenantTransferChunkBytes {
		t.Fatalf("export of %d bytes, transfer %q: want a transfer of more than two chunks", exp.Size, exp.TransferID)
	}
	forwards := 0
	var out []byte
	for {
		chunk, err := ingress.ReadTenantExport(ctx, exp.TransferID, uint64(len(out)))
		var refusal *placement.NotAReplicaError
		if errors.As(err, &refusal) {
			if !refusal.LocalBinding() || len(refusal.Replicas) != 1 || refusal.Replicas[0].RaftAddr != "raft-b" {
				t.Fatalf("refusal = %+v, want a local binding naming raft-b", refusal)
			}
			forwards++
			chunk, err = nodes[refusal.Replicas[0].RaftAddr].ReadTenantExport(ctx, exp.TransferID, uint64(len(out)))
		}
		if err != nil {
			t.Fatalf("ReadTenantExport through raft-a at %d: %v", len(out), err)
		}
		out = append(out, chunk.Data...)
		if chunk.EOF {
			break
		}
	}
	if uint64(len(out)) != exp.Size || forwards < 3 {
		t.Fatalf("read %d of %d bytes in %d forwarded reads, want all of them in at least 3", len(out), exp.Size, forwards)
	}
	if _, err := DecodeTenantBundle(out); err != nil {
		t.Fatalf("the bundle read through raft-a does not decode: %v", err)
	}
	var notFound *TenantTransferNotFoundError
	if err := ingress.AbortTenantImport(ctx, "00."+base64.RawURLEncoding.EncodeToString([]byte("raft-a"))); !errors.As(err, &notFound) {
		t.Fatalf("abort of an unknown transfer bound to raft-a = %v, want TenantTransferNotFoundError", err)
	}
}

func TestTenantTransferSession_RoundTripOverWireCap(t *testing.T) {
	ctx := context.Background()
	x := newSessionTransfer(t)

	exp, err := x.exporter.BeginTenantExport(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: x.keyRef})
	if err != nil {
		t.Fatalf("BeginTenantExport: %v", err)
	}
	if exp.TransferID == "" || len(exp.Bundle) != 0 {
		t.Fatalf("export of %d bytes: transfer %q, inline %d bytes; want a transfer and nothing inline", exp.Size, exp.TransferID, len(exp.Bundle))
	}
	if exp.Size <= wireCapBytes {
		t.Fatalf("bundle is %d bytes, want more than %d for this test to mean anything", exp.Size, wireCapBytes)
	}
	bundle := download(t, ctx, x.exporter, exp.TransferID, exp.Size)
	if _, err := DecodeTenantBundle(bundle); err != nil {
		t.Fatalf("downloaded bundle does not decode: %v", err)
	}
	// The final read released the transfer.
	var notFound *TenantTransferNotFoundError
	if _, err := x.exporter.ReadTenantExport(ctx, exp.TransferID, 0); !errors.As(err, &notFound) {
		t.Fatalf("read after the end = %v, want TenantTransferNotFoundError", err)
	}

	id, err := x.importer.BeginTenantImport(ctx, ImportTenantOptions{Isolation: tenant.IsolationPrefix, FirstAdmin: sessionAdmin()})
	if err != nil {
		t.Fatalf("BeginTenantImport: %v", err)
	}
	upload(t, ctx, x.importer, id, bundle)
	if _, err := x.dstTenants.GetTenant(ctx, "acme"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("tenant exists before commit: %v", err)
	}
	res, err := x.importer.CommitTenantImport(ctx, id)
	if err != nil {
		t.Fatalf("CommitTenantImport: %v", err)
	}
	if res.TenantID != "acme" || len(res.Databases) != 2 {
		t.Fatalf("imported = %+v, want acme with two databases", res)
	}
	if got := readTransferDatabase(t, x.dstMgr, "acme", "bulk"); !equalStringMaps(got, x.bulk) {
		t.Fatalf("bulk database: %d pairs imported, want %d equal pairs", len(got), len(x.bulk))
	}
	if _, err := x.importer.CommitTenantImport(ctx, id); !errors.As(err, &notFound) {
		t.Fatalf("second commit = %v, want TenantTransferNotFoundError", err)
	}
}

// TestTenantTransferSession_SmallExportInline: a bundle that fits one
// chunk comes back inline, with no transfer left open.
func TestTenantTransferSession_SmallExportInline(t *testing.T) {
	ctx := context.Background()
	mgr := newTransferManager(t)
	seedTransferDatabase(t, mgr, "acme", "orders", map[string]string{"o/1": "widget"})
	svc := newTenantExportService(t)
	store := NewTenantTransferStore(mgr, newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", IsolationType: tenant.IsolationPrefix}), withBackendViews(mgr))
	SetTenantTransferStore(svc, store, store)
	exp, err := svc.BeginTenantExport(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xEB)})
	if err != nil {
		t.Fatalf("BeginTenantExport: %v", err)
	}
	if exp.TransferID != "" || len(exp.Bundle) == 0 || uint64(len(exp.Bundle)) != exp.Size {
		t.Fatalf("small export: transfer %q, inline %d of %d bytes; want the whole bundle inline", exp.TransferID, len(exp.Bundle), exp.Size)
	}
	if n := svc.openTenantTransfers(); n != 0 {
		t.Fatalf("%d transfers open after an inline export, want 0", n)
	}
}

// TestTenantTransferSession_TamperedChunkNeverPublishes: a bundle whose
// last staged chunk was altered is verified in full at commit and
// refused, and no tenant is created.
func TestTenantTransferSession_TamperedChunkNeverPublishes(t *testing.T) {
	ctx := context.Background()
	x := newSessionTransfer(t)
	exp, err := x.exporter.BeginTenantExport(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: x.keyRef})
	if err != nil {
		t.Fatalf("BeginTenantExport: %v", err)
	}
	bundle := download(t, ctx, x.exporter, exp.TransferID, exp.Size)
	bundle[len(bundle)-1] ^= 0x01

	id, err := x.importer.BeginTenantImport(ctx, ImportTenantOptions{Isolation: tenant.IsolationPrefix, FirstAdmin: sessionAdmin()})
	if err != nil {
		t.Fatalf("BeginTenantImport: %v", err)
	}
	upload(t, ctx, x.importer, id, bundle)
	_, err = x.importer.CommitTenantImport(ctx, id)
	var tampered *TenantBundleTamperedError
	if !errors.As(err, &tampered) {
		t.Fatalf("commit of a tampered bundle = %v, want TenantBundleTamperedError", err)
	}
	if _, err := x.dstTenants.GetTenant(ctx, "acme"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("a refused bundle left its tenant behind: %v", err)
	}
	if names, _ := x.dstMgr.TenantDatabases(ctx, "acme"); len(names) != 0 {
		t.Fatalf("a refused bundle left databases behind: %v", names)
	}
}

// TestTenantTransferSession_AppendSequence: each chunk must be the next
// in sequence; a replay of the last chunk with the same bytes is a no-op,
// anything else is refused and stages nothing.
func TestTenantTransferSession_AppendSequence(t *testing.T) {
	ctx := context.Background()
	svc := newTenantExportService(t)
	mgr := newTransferManager(t)
	store := NewTenantTransferStore(mgr, newFakeTransferTenants(), withBackendViews(mgr))
	SetTenantTransferStore(svc, store, store)
	id, err := svc.BeginTenantImport(ctx, ImportTenantOptions{Isolation: tenant.IsolationPrefix, FirstAdmin: sessionAdmin()})
	if err != nil {
		t.Fatalf("BeginTenantImport: %v", err)
	}
	var seqErr *TenantTransferSequenceError
	if err := svc.AppendTenantImport(ctx, id, 1, []byte("b")); !errors.As(err, &seqErr) {
		t.Fatalf("first append at seq 1 = %v, want TenantTransferSequenceError", err)
	}
	if err := svc.AppendTenantImport(ctx, id, 0, []byte("a")); err != nil {
		t.Fatalf("append seq 0: %v", err)
	}
	if err := svc.AppendTenantImport(ctx, id, 0, []byte("a")); err != nil {
		t.Fatalf("identical replay of seq 0: %v", err)
	}
	if err := svc.AppendTenantImport(ctx, id, 0, []byte("x")); !errors.As(err, &seqErr) {
		t.Fatalf("replay of seq 0 with other bytes = %v, want TenantTransferSequenceError", err)
	}
	if err := svc.AppendTenantImport(ctx, id, 2, []byte("c")); !errors.As(err, &seqErr) {
		t.Fatalf("append skipping seq 1 = %v, want TenantTransferSequenceError", err)
	}
	if err := svc.AppendTenantImport(ctx, id, 1, []byte("b")); err != nil {
		t.Fatalf("append seq 1: %v", err)
	}
	if got := svc.stagedTenantImport(id); !bytes.Equal(got, []byte("ab")) {
		t.Fatalf("staged %q, want %q", got, "ab")
	}
}

// TestTenantTransferSession_Limits: a chunk over TenantTransferChunkBytes
// and an empty chunk are refused; a bundle over the size cap is refused
// and its transfer released; Begin with a bundle inline or an unknown
// rung is refused.
func TestTenantTransferSession_Limits(t *testing.T) {
	ctx := context.Background()
	svc := newTenantExportService(t)
	mgr := newTransferManager(t)
	store := NewTenantTransferStore(mgr, newFakeTransferTenants(), withBackendViews(mgr))
	SetTenantTransferStore(svc, store, store)

	var inline *TenantTransferInlineBundleError
	if _, err := svc.BeginTenantImport(ctx, ImportTenantOptions{Bundle: []byte("x"), Isolation: tenant.IsolationPrefix}); !errors.As(err, &inline) {
		t.Fatalf("Begin with an inline bundle = %v, want TenantTransferInlineBundleError", err)
	}
	var isoErr *TenantImportIsolationError
	if _, err := svc.BeginTenantImport(ctx, ImportTenantOptions{Isolation: "shard"}); !errors.As(err, &isoErr) {
		t.Fatalf("Begin on an unknown rung = %v, want TenantImportIsolationError", err)
	}

	id, err := svc.BeginTenantImport(ctx, ImportTenantOptions{Isolation: tenant.IsolationPrefix, FirstAdmin: sessionAdmin()})
	if err != nil {
		t.Fatalf("BeginTenantImport: %v", err)
	}
	var chunkErr *TenantTransferChunkError
	if err := svc.AppendTenantImport(ctx, id, 0, make([]byte, TenantTransferChunkBytes+1)); !errors.As(err, &chunkErr) {
		t.Fatalf("oversized chunk = %v, want TenantTransferChunkError", err)
	}
	if err := svc.AppendTenantImport(ctx, id, 0, nil); !errors.As(err, &chunkErr) {
		t.Fatalf("empty chunk = %v, want TenantTransferChunkError", err)
	}

	svc.transferMaxBytes = 3
	if err := svc.AppendTenantImport(ctx, id, 0, []byte("ab")); err != nil {
		t.Fatalf("append within the cap: %v", err)
	}
	var tooLarge *TenantTransferTooLargeError
	if err := svc.AppendTenantImport(ctx, id, 1, []byte("cd")); !errors.As(err, &tooLarge) {
		t.Fatalf("append over the cap = %v, want TenantTransferTooLargeError", err)
	}
	var notFound *TenantTransferNotFoundError
	if err := svc.AppendTenantImport(ctx, id, 1, []byte("c")); !errors.As(err, &notFound) {
		t.Fatalf("append after the cap refusal = %v, want TenantTransferNotFoundError", err)
	}
}

// TestTenantTransferSession_OpenLimit: no more than
// TenantTransferMaxOpen transfers are open on a node at once, and an
// abort frees a slot.
func TestTenantTransferSession_OpenLimit(t *testing.T) {
	ctx := context.Background()
	svc := newTenantExportService(t)
	mgr := newTransferManager(t)
	store := NewTenantTransferStore(mgr, newFakeTransferTenants(), withBackendViews(mgr))
	SetTenantTransferStore(svc, store, store)
	var first string
	for i := 0; i < TenantTransferMaxOpen; i++ {
		id, err := svc.BeginTenantImport(ctx, ImportTenantOptions{Isolation: tenant.IsolationPrefix})
		if err != nil {
			t.Fatalf("Begin %d: %v", i, err)
		}
		if i == 0 {
			first = id
		}
	}
	var limit *TenantTransferLimitError
	if _, err := svc.BeginTenantImport(ctx, ImportTenantOptions{Isolation: tenant.IsolationPrefix}); !errors.As(err, &limit) {
		t.Fatalf("Begin over the limit = %v, want TenantTransferLimitError", err)
	}
	if err := svc.AbortTenantImport(ctx, first); err != nil {
		t.Fatalf("AbortTenantImport: %v", err)
	}
	if _, err := svc.BeginTenantImport(ctx, ImportTenantOptions{Isolation: tenant.IsolationPrefix}); err != nil {
		t.Fatalf("Begin after an abort: %v", err)
	}
}

// TestTenantTransferSession_OwnerAndExpiry: a transfer answers only the
// identity that began it, and one idle past TenantTransferIdleTimeout is
// gone.
func TestTenantTransferSession_OwnerAndExpiry(t *testing.T) {
	svc := newTenantExportService(t)
	mgr := newTransferManager(t)
	store := NewTenantTransferStore(mgr, newFakeTransferTenants(), withBackendViews(mgr))
	SetTenantTransferStore(svc, store, store)
	now := time.Unix(1_000_000, 0)
	svc.transferNow = func() time.Time { return now }

	alice := auth.WithIdentity(context.Background(), &auth.Identity{Subject: "alice"})
	bob := auth.WithIdentity(context.Background(), &auth.Identity{Subject: "bob"})
	id, err := svc.BeginTenantImport(alice, ImportTenantOptions{Isolation: tenant.IsolationPrefix})
	if err != nil {
		t.Fatalf("BeginTenantImport: %v", err)
	}
	var notFound *TenantTransferNotFoundError
	if err := svc.AppendTenantImport(bob, id, 0, []byte("a")); !errors.As(err, &notFound) {
		t.Fatalf("append by another identity = %v, want TenantTransferNotFoundError", err)
	}
	if err := svc.AbortTenantImport(bob, id); !errors.As(err, &notFound) {
		t.Fatalf("abort by another identity = %v, want TenantTransferNotFoundError", err)
	}
	if err := svc.AppendTenantImport(alice, id, 0, []byte("a")); err != nil {
		t.Fatalf("append by the owner: %v", err)
	}
	now = now.Add(TenantTransferIdleTimeout + time.Second)
	if err := svc.AppendTenantImport(alice, id, 1, []byte("b")); !errors.As(err, &notFound) {
		t.Fatalf("append after the idle timeout = %v, want TenantTransferNotFoundError", err)
	}
	if n := svc.openTenantTransfers(); n != 0 {
		t.Fatalf("%d transfers open after expiry, want 0", n)
	}
}

// TestTenantTransferSession_ReadOffset: a read past the end is refused,
// and an earlier offset may be read again until the end is reached.
func TestTenantTransferSession_ReadOffset(t *testing.T) {
	ctx := context.Background()
	x := newSessionTransfer(t)
	exp, err := x.exporter.BeginTenantExport(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: x.keyRef})
	if err != nil {
		t.Fatalf("BeginTenantExport: %v", err)
	}
	var offErr *TenantTransferOffsetError
	if _, err := x.exporter.ReadTenantExport(ctx, exp.TransferID, exp.Size+1); !errors.As(err, &offErr) {
		t.Fatalf("read past the end = %v, want TenantTransferOffsetError", err)
	}
	a, err := x.exporter.ReadTenantExport(ctx, exp.TransferID, 0)
	if err != nil {
		t.Fatalf("read 0: %v", err)
	}
	b, err := x.exporter.ReadTenantExport(ctx, exp.TransferID, 0)
	if err != nil {
		t.Fatalf("re-read 0: %v", err)
	}
	if !bytes.Equal(a.Data, b.Data) || a.EOF {
		t.Fatalf("re-read of offset 0 differs or claims the end")
	}
}

// fakeTransferTenants is an in-memory TenantTransferTenants that records
// undone creates.
type fakeTransferTenants struct {
	mu      sync.Mutex
	tenants map[string]*tenant.TenantInfo
	undone  []string
	deleted []string
	noUndo  bool
	// floor is the cluster isolation-policy floor; floorErr fails its
	// read.
	floor    tenant.ClusterIsolationPolicy
	floorErr error
}

func (f *fakeTransferTenants) ClusterIsolationPolicy(context.Context) (tenant.ClusterIsolationPolicy, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.floorErr != nil {
		return "", f.floorErr
	}
	if f.floor == tenant.ClusterIsolationPolicyUnset {
		return tenant.ClusterIsolationPolicyOperatorAccess, nil
	}
	return f.floor, nil
}

func newFakeTransferTenants(infos ...*tenant.TenantInfo) *fakeTransferTenants {
	f := &fakeTransferTenants{tenants: map[string]*tenant.TenantInfo{}}
	for _, info := range infos {
		f.tenants[info.ID] = info
	}
	return f
}

func (f *fakeTransferTenants) GetTenant(_ context.Context, id string) (*tenant.TenantInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	info, ok := f.tenants[id]
	if !ok {
		return nil, tenant.ErrTenantNotFound
	}
	return info, nil
}

func (f *fakeTransferTenants) CreateTenant(_ context.Context, id, name string, iso tenant.IsolationType, _ ...tenant.CreateTenantOption) (*tenant.TenantInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.tenants[id]; ok {
		return nil, errors.New("tenant exists")
	}
	info := &tenant.TenantInfo{ID: id, Name: name, IsolationType: iso}
	f.tenants[id] = info
	return info, nil
}

func (f *fakeTransferTenants) DeleteTenant(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.tenants, id)
	f.deleted = append(f.deleted, id)
	return nil
}

// undoingTransferTenants adds UndoCreateTenant.
type undoingTransferTenants struct{ *fakeTransferTenants }

func (f undoingTransferTenants) UndoCreateTenant(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.tenants, id)
	f.undone = append(f.undone, id)
	return nil
}

func (undoingTransferTenants) UndoAvailable() error { return nil }

func newTransferManager(t *testing.T) *database.Manager {
	t.Helper()
	mgr := databasetest.NewManager(slog.New(slog.NewTextHandler(io.Discard, nil)), t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	return mgr
}

// onboardingFunc adapts a function to a TenantOnboardingServicer.
type onboardingFunc func(ctx context.Context, req *OnboardTenantRequest) (*OnboardTenantResult, error)

func (f onboardingFunc) OnboardTenant(ctx context.Context, req *OnboardTenantRequest) (*OnboardTenantResult, error) {
	return f(ctx, req)
}

// fakeTransferOnboarding creates an imported tenant on tenants with a
// first-admin binder that binds nothing, for the tests that are not about
// the first admin.
func fakeTransferOnboarding(tenants TenantTransferTenants) TenantTransferStoreOption {
	return WithTenantImportOnboarding(func() TenantOnboardingServicer {
		return onboardingFunc(func(ctx context.Context, req *OnboardTenantRequest) (*OnboardTenantResult, error) {
			info, err := tenants.CreateTenant(ctx, req.ID, req.Name, req.IsolationType, tenanttest.FirstAdmin())
			if err != nil {
				return nil, err
			}
			if req.beforeActivate != nil {
				if err := req.beforeActivate(ctx, info); err != nil {
					if u, ok := tenants.(tenantUndoer); ok {
						_ = u.UndoCreateTenant(ctx, req.ID)
					}
					return nil, err
				}
			}
			return &OnboardTenantResult{Tenant: info, Admin: TenantAdminCredential{Username: req.AdminUsername}}, nil
		})
	})
}

func seedTransferDatabase(t *testing.T, mgr *database.Manager, tenantID, name string, kvs map[string]string) {
	t.Helper()
	db, err := mgr.Create(database.DatabaseConfig{TenantID: tenantID, Name: name, Backend: database.BackendMemory})
	if err != nil {
		t.Fatalf("create %s/%s: %v", tenantID, name, err)
	}
	for k, v := range kvs {
		if err := db.Backend().Put(context.Background(), []byte(k), []byte(v)); err != nil {
			t.Fatalf("put %s: %v", k, err)
		}
	}
}

func readTransferDatabase(t *testing.T, mgr *database.Manager, tenantID, name string) map[string]string {
	t.Helper()
	db, err := mgr.GetOwned(name, tenantID)
	if err != nil {
		t.Fatalf("get %s/%s: %v", tenantID, name, err)
	}
	kvs, err := db.Backend().Range(context.Background(), []byte{}, nil, 0)
	if err != nil {
		t.Fatalf("range %s/%s: %v", tenantID, name, err)
	}
	out := make(map[string]string, len(kvs))
	for _, kv := range kvs {
		out[string(kv.Key)] = string(kv.Value)
	}
	return out
}

func equalStringMaps(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if w, ok := b[k]; !ok || w != v {
			return false
		}
	}
	return true
}

// TestTenantTransferStore_ExportImportRoundTrip exports a tenant's real
// databases from one manager and imports them into another: the
// importing side holds the same tenant, the same databases and the same
// pairs.
func TestTenantTransferStore_ExportImportRoundTrip(t *testing.T) {
	ctx := context.Background()
	orders := map[string]string{"o/1": "widget", "o/2": "gadget", "o/\x00bin": "\x00\xff"}
	users := map[string]string{"u/alice": "admin"}

	srcMgr := newTransferManager(t)
	seedTransferDatabase(t, srcMgr, "acme", "orders", orders)
	seedTransferDatabase(t, srcMgr, "acme", "users", users)
	seedTransferDatabase(t, srcMgr, "other", "secret", map[string]string{"k": "not acme's"})
	srcTenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix})
	exporter := newTenantExportService(t)
	srcStore := NewTenantTransferStore(srcMgr, srcTenants, withBackendViews(srcMgr))
	SetTenantTransferStore(exporter, srcStore, srcStore)

	keyRef := writeTestKeyFile(t, 0xE1)
	exported, err := exporter.ExportTenantBundle(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: keyRef})
	if err != nil {
		t.Fatalf("ExportTenantBundle: %v", err)
	}
	if got := exported.Databases; len(got) != 2 || got[0] != "orders" || got[1] != "users" {
		t.Fatalf("exported databases = %v, want [orders users]", got)
	}

	dstMgr := newTransferManager(t)
	dstTenants := undoingTransferTenants{newFakeTransferTenants()}
	importer := newTenantExportService(t)
	dstStore := NewTenantTransferStore(dstMgr, dstTenants, withBackendViews(dstMgr), fakeTransferOnboarding(dstTenants))
	SetTenantTransferStore(importer, dstStore, dstStore)
	imported, err := importer.ImportTenantBundle(ctx, ImportTenantOptions{Bundle: exported.Bundle, Isolation: tenant.IsolationBarrier, FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin", BarrierAutoUnseal: true}})
	if err != nil {
		t.Fatalf("ImportTenantBundle: %v", err)
	}
	if imported.TenantID != "acme" || imported.Isolation != tenant.IsolationBarrier {
		t.Fatalf("imported = %+v, want acme on barrier", imported)
	}
	info, err := dstTenants.GetTenant(ctx, "acme")
	if err != nil || info.Name != "Acme" || info.IsolationType != tenant.IsolationBarrier {
		t.Fatalf("imported tenant = %+v (%v), want Acme on barrier", info, err)
	}
	names, err := dstMgr.TenantDatabases(ctx, "acme")
	if err != nil {
		t.Fatalf("TenantDatabases: %v", err)
	}
	sort.Strings(names)
	if len(names) != 2 || names[0] != "orders" || names[1] != "users" {
		t.Fatalf("imported databases = %v, want [orders users]", names)
	}
	if got := readTransferDatabase(t, dstMgr, "acme", "orders"); !equalStringMaps(got, orders) {
		t.Fatalf("orders = %v, want %v", got, orders)
	}
	if got := readTransferDatabase(t, dstMgr, "acme", "users"); !equalStringMaps(got, users) {
		t.Fatalf("users = %v, want %v", got, users)
	}
	if others, _ := dstMgr.TenantDatabases(ctx, "other"); len(others) != 0 {
		t.Fatalf("another tenant's databases were imported: %v", others)
	}
}

// fakeDatabaseViews is a TenantDatabaseViews over in-memory revisioned
// stores shaped as the server's registry shapes them: every
// prefix-isolated database is a "<tenant>/<db>/" namespace of one shared
// store, and every raft-isolated database is its own store with no
// prefix. Every write takes the next store-global revision, so a read at
// a revision sees the store as it was then; leases expire on expire().
type fakeDatabaseViews struct {
	mu sync.Mutex
	// pageOnly makes Range answer as the production MVCC service does: it
	// pages (WithPage) but ignores WithMaxResultBytes. largestRange is the
	// most keys one Range answered.
	pageOnly     bool
	largestRange int
	raft         map[string]bool // tenant -> served from per-database shards
	stores       map[string]map[string][]fakeVersion
	rev          int64
	compacted    int64
	leases       map[int64]int64 // lease id -> remaining TTL
	granted      map[int64]int64 // lease id -> granted TTL, a KeepAlive's renewal
	nextLease    int64
	// grantsLeft, when positive, is how many more grants succeed; the
	// one after them fails with errFakeGrant.
	grantsLeft int
	revoked    []int64
	// onRevision runs once, unlocked, after CurrentRevision answers: a
	// write a concurrent client makes while a snapshot is being read.
	onRevision func()
}

type fakeVersion struct {
	rev     int64
	value   []byte
	deleted bool
	lease   int64
}

func newFakeDatabaseViews() *fakeDatabaseViews {
	return &fakeDatabaseViews{raft: map[string]bool{}, stores: map[string]map[string][]fakeVersion{}, leases: map[int64]int64{}, granted: map[int64]int64{}, nextLease: 100}
}

func (v *fakeDatabaseViews) view(tenantID, db string) *fakeDatabaseView {
	v.mu.Lock()
	defer v.mu.Unlock()
	store, prefix := "shared", tenant.ComposeNamespace(tenantID, db)
	if v.raft[tenantID] {
		store, prefix = "shard:"+tenantID+"/"+db, ""
	}
	if v.stores[store] == nil {
		v.stores[store] = map[string][]fakeVersion{}
	}
	return &fakeDatabaseView{views: v, store: store, prefix: prefix}
}

func (v *fakeDatabaseViews) MVCCService(tenantID, db string) (MVCCKVServicer, error) {
	if err := v.refuseRaftDefault(tenantID, db); err != nil {
		return nil, err
	}
	return v.view(tenantID, db), nil
}

func (v *fakeDatabaseViews) KVService(tenantID, db string) (KVServicer, error) {
	if err := v.refuseRaftDefault(tenantID, db); err != nil {
		return nil, err
	}
	return v.view(tenantID, db), nil
}

// errFakeRaftDefault is what the server's registry answers for the empty
// database name of a raft-isolated tenant: every database there is its
// own shard, and no shard is placed under the empty name.
var errFakeRaftDefault = errors.New("placement: database name must not be empty")

func (v *fakeDatabaseViews) refuseRaftDefault(tenantID, db string) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.raft[tenantID] && db == "" {
		return errFakeRaftDefault
	}
	return nil
}

func (v *fakeDatabaseViews) LeaseService(string, string) (LeaseServicer, error) {
	return fakeLeases{views: v}, nil
}

// expire ends lease id as its TTL running out would: every key attached
// to it is deleted.
func (v *fakeDatabaseViews) expire(id int64) {
	v.mu.Lock()
	defer v.mu.Unlock()
	delete(v.leases, id)
	for _, keys := range v.stores {
		for k, versions := range keys {
			last := versions[len(versions)-1]
			if !last.deleted && last.lease == id {
				v.rev++
				keys[k] = append(versions, fakeVersion{rev: v.rev, deleted: true})
			}
		}
	}
}

type fakeLeases struct {
	LeaseServicer
	views *fakeDatabaseViews
}

func (l fakeLeases) Grant(_ context.Context, ttl int64) (*lease.Lease, error) {
	l.views.mu.Lock()
	defer l.views.mu.Unlock()
	if l.views.grantsLeft > 0 {
		l.views.grantsLeft--
		if l.views.grantsLeft == 0 {
			l.views.grantsLeft = -1
		}
	} else if l.views.grantsLeft < 0 {
		return nil, errFakeGrant
	}
	l.views.nextLease++
	l.views.leases[l.views.nextLease] = ttl
	l.views.granted[l.views.nextLease] = ttl
	return &lease.Lease{ID: l.views.nextLease, TTL: ttl, GrantedTTL: ttl, RemainingTTL: ttl}, nil
}

var errFakeGrant = errors.New("fake: grant refused")

func (l fakeLeases) Revoke(_ context.Context, id int64) error {
	l.views.mu.Lock()
	defer l.views.mu.Unlock()
	if _, ok := l.views.leases[id]; !ok {
		return &lease.NotFoundError{ID: id}
	}
	delete(l.views.leases, id)
	delete(l.views.granted, id)
	l.views.revoked = append(l.views.revoked, id)
	return nil
}

func (l fakeLeases) KeepAlive(_ context.Context, id int64) (*lease.Lease, error) {
	l.views.mu.Lock()
	defer l.views.mu.Unlock()
	if _, ok := l.views.leases[id]; !ok {
		return nil, &lease.NotFoundError{ID: id}
	}
	l.views.leases[id] = l.views.granted[id]
	return &lease.Lease{ID: id, TTL: l.views.granted[id], GrantedTTL: l.views.granted[id], RemainingTTL: l.views.granted[id]}, nil
}

func (l fakeLeases) Leases(context.Context) ([]*lease.Lease, error) {
	l.views.mu.Lock()
	defer l.views.mu.Unlock()
	out := make([]*lease.Lease, 0, len(l.views.leases))
	for id, ttl := range l.views.leases {
		out = append(out, &lease.Lease{ID: id, GrantedTTL: l.views.granted[id], RemainingTTL: ttl})
	}
	return out, nil
}

// age runs lease id's clock down to remaining seconds left.
func (v *fakeDatabaseViews) age(id, remaining int64) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.leases[id] = remaining
}

func (l fakeLeases) TimeToLive(_ context.Context, id int64) (*lease.Lease, error) {
	l.views.mu.Lock()
	defer l.views.mu.Unlock()
	ttl, ok := l.views.leases[id]
	if !ok {
		return nil, &lease.NotFoundError{ID: id}
	}
	return &lease.Lease{ID: id, TTL: ttl, GrantedTTL: l.views.granted[id], RemainingTTL: ttl}, nil
}

// fakeDatabaseView is one database's view. Only the calls the transfer
// store makes are implemented; any other panics on the nil embedded
// interface.
type fakeDatabaseView struct {
	MVCCKVServicer
	views  *fakeDatabaseViews
	store  string
	prefix string
}

func (f *fakeDatabaseView) Put(ctx context.Context, key string, value []byte) error {
	_, err := f.PutWithLease(ctx, key, value, 0)
	return err
}

func (f *fakeDatabaseView) PutWithLease(_ context.Context, key string, value []byte, leaseID int64) (*KeyValue, error) {
	f.views.mu.Lock()
	defer f.views.mu.Unlock()
	if _, ok := f.views.leases[leaseID]; leaseID != 0 && !ok {
		return nil, &lease.NotFoundError{ID: leaseID}
	}
	f.views.rev++
	k := f.prefix + key
	f.views.stores[f.store][k] = append(f.views.stores[f.store][k], fakeVersion{rev: f.views.rev, value: append([]byte(nil), value...), lease: leaseID})
	return &KeyValue{Key: []byte(key), Value: value, ModRevision: f.views.rev, LeaseID: leaseID}, nil
}

// at returns key's version as of rev; ok is false when it did not exist.
func (f *fakeDatabaseView) at(k string, rev int64) (fakeVersion, bool) {
	var found fakeVersion
	ok := false
	for _, ver := range f.views.stores[f.store][k] {
		if ver.rev <= rev {
			found, ok = ver, !ver.deleted
		}
	}
	return found, ok
}

func (f *fakeDatabaseView) Get(_ context.Context, key string) ([]byte, error) {
	f.views.mu.Lock()
	defer f.views.mu.Unlock()
	ver, ok := f.at(f.prefix+key, f.views.rev)
	if !ok {
		return nil, &KeyNotFoundError{Key: key}
	}
	return append([]byte(nil), ver.value...), nil
}

func (f *fakeDatabaseView) ListAll(_ context.Context, prefix string) ([]string, error) {
	f.views.mu.Lock()
	defer f.views.mu.Unlock()
	var keys []string
	for k := range f.views.stores[f.store] {
		if _, ok := f.at(k, f.views.rev); ok && strings.HasPrefix(k, f.prefix+prefix) {
			keys = append(keys, k[len(f.prefix):])
		}
	}
	sort.Strings(keys)
	return keys, nil
}

// SnapshotPairs reads the view's keys at the current revision, in one
// locked read: the KV-only export path's point-in-time snapshot.
func (f *fakeDatabaseView) SnapshotPairs(ctx context.Context, prefix string, _ SnapshotLimit) ([]*KeyValue, error) {
	kvs, _, _, err := f.Range(ctx, []byte(prefix), tenantSnapshotKeyEnd)
	return kvs, err
}

func (f *fakeDatabaseView) CurrentRevision(context.Context) (int64, error) {
	f.views.mu.Lock()
	rev, hook := f.views.rev, f.views.onRevision
	f.views.onRevision = nil
	f.views.mu.Unlock()
	if hook != nil {
		hook()
	}
	return rev, nil
}

func (f *fakeDatabaseView) Range(_ context.Context, start, end []byte, opts ...RangeOption) ([]*KeyValue, int64, int64, error) {
	ro := ApplyRangeOptions(opts)
	f.views.mu.Lock()
	defer f.views.mu.Unlock()
	rev := f.views.rev
	if ro.Revision != 0 {
		rev = ro.Revision
	}
	if rev < f.views.compacted {
		return nil, 0, 0, &RevisionCompactedError{Requested: rev, Compacted: f.views.compacted}
	}
	var out []*KeyValue
	for k := range f.views.stores[f.store] {
		if !strings.HasPrefix(k, f.prefix) {
			continue
		}
		rel := k[len(f.prefix):]
		if rel < string(start) || (end == nil && rel != string(start)) || (end != nil && rel >= string(end)) {
			continue
		}
		if ver, ok := f.at(k, rev); ok {
			out = append(out, &KeyValue{Key: []byte(rel), Value: append([]byte(nil), ver.value...), ModRevision: ver.rev, LeaseID: ver.lease})
		}
	}
	sort.Slice(out, func(i, j int) bool { return string(out[i].Key) < string(out[j].Key) })
	// The bound is the real store's: the scan fails at the first key that
	// takes the result past it.
	if ro.Page != nil && ro.Page.Limit > 0 && int64(len(out)) > ro.Page.Limit {
		out = out[:ro.Page.Limit+1]
		out[ro.Page.Limit].Value = nil
	}
	f.views.largestRange = max(f.views.largestRange, len(out))
	if ro.MaxResultBytes > 0 && !f.views.pageOnly {
		var read int64
		for _, kv := range out {
			if read += int64(len(kv.Key) + len(kv.Value)); read > ro.MaxResultBytes {
				return nil, 0, 0, &RangeResultTooLargeError{Limit: ro.MaxResultBytes, Read: read}
			}
		}
	}
	return out, int64(len(out)), rev, nil
}

// TestTenantTransferStore_ExportImportThroughDatabaseViews puts pairs
// through each database's data-plane view, exports, imports into a fresh
// tenant on another node, and reads them back through that node's views,
// for a prefix-isolated and a raft-isolated tenant on either side. The
// databases' own backends hold none of the data, as on a real node; a
// pair seeded only there is not exported.
func TestTenantTransferStore_ExportImportThroughDatabaseViews(t *testing.T) {
	for _, tc := range []struct {
		name     string
		src, dst tenant.IsolationType
	}{
		{name: "prefix to raft", src: tenant.IsolationPrefix, dst: tenant.IsolationRaft},
		{name: "raft to prefix", src: tenant.IsolationRaft, dst: tenant.IsolationPrefix},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			orders := map[string]string{"o/1": "widget", "o/2": "gadget", "o/\x00bin": "\x00\xff"}
			users := map[string]string{"u/alice": "admin"}

			srcViews := newFakeDatabaseViews()
			srcViews.raft["acme"] = tc.src == tenant.IsolationRaft
			srcMgr := newTransferManager(t)
			seedTransferDatabase(t, srcMgr, "acme", "orders", map[string]string{"backend-only": "not served"})
			seedTransferDatabase(t, srcMgr, "acme", "users", nil)
			seedTransferDatabase(t, srcMgr, "other", "orders", nil)
			putThroughView(t, srcViews, "acme", "orders", orders)
			putThroughView(t, srcViews, "acme", "users", users)
			putThroughView(t, srcViews, "other", "orders", map[string]string{"o/1": "not acme's"})

			srcTenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tc.src})
			exporter := newTenantExportService(t)
			srcStore := NewTenantTransferStore(srcMgr, srcTenants, withBackendViews(srcMgr))
			SetTenantTransferStore(exporter, srcStore, srcStore)
			SetTenantTransferViews(exporter, srcViews)
			exported, err := exporter.ExportTenantBundle(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE3)})
			if err != nil {
				t.Fatalf("ExportTenantBundle: %v", err)
			}

			dstViews := newFakeDatabaseViews()
			dstViews.raft["acme"] = tc.dst == tenant.IsolationRaft
			dstMgr := newTransferManager(t)
			dstTenants := undoingTransferTenants{newFakeTransferTenants()}
			importer := newTenantExportService(t)
			provisioned := &recordingProvisioner{mgr: dstMgr}
			dstStore := NewTenantTransferStore(dstMgr, dstTenants, withBackendViews(dstMgr), fakeTransferOnboarding(dstTenants),
				WithTenantDatabaseProvisioner(func() TenantDatabaseProvisioner { return provisioned }))
			dstStore.SetDatabaseViews(dstViews)
			SetTenantTransferStore(importer, dstStore, dstStore)
			if _, err := importer.ImportTenantBundle(ctx, ImportTenantOptions{Bundle: exported.Bundle, Isolation: tc.dst, FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin", BarrierAutoUnseal: tc.dst != tenant.IsolationPrefix}}); err != nil {
				t.Fatalf("ImportTenantBundle: %v", err)
			}

			if got := readThroughView(t, dstViews, "acme", "orders"); !equalStringMaps(got, orders) {
				t.Fatalf("orders = %v, want %v", got, orders)
			}
			if got := readThroughView(t, dstViews, "acme", "users"); !equalStringMaps(got, users) {
				t.Fatalf("users = %v, want %v", got, users)
			}
			if got := readTransferDatabase(t, dstMgr, "acme", "orders"); len(got) != 0 {
				t.Fatalf("the import wrote the backend, not the view: %v", got)
			}
			sort.Strings(provisioned.created)
			if got := provisioned.created; len(got) != 2 || got[0] != "orders" || got[1] != "users" {
				t.Fatalf("databases created through the provisioner = %v, want [orders users]", got)
			}
		})
	}
}

const (
	guardStrictShard   = uint64(1001)
	guardOperatorShard = uint64(1002)
	guardSharedShard   = uint64(1003)
	guardSystemShard   = uint64(1004)
	guardUnknownShard  = uint64(1999)
)

type guardOwners map[uint64]string

func (o guardOwners) ShardTenant(shardID uint64) (string, bool) {
	id, ok := o[shardID]
	return id, ok
}

type guardTenants struct {
	floor     tenant.ClusterIsolationPolicy
	floorErr  error
	tenantErr error
	infos     map[string]*tenant.TenantInfo
}

func (g *guardTenants) ClusterIsolationPolicy(context.Context) (tenant.ClusterIsolationPolicy, error) {
	return g.floor, g.floorErr
}

func (g *guardTenants) GetTenant(_ context.Context, id string) (*tenant.TenantInfo, error) {
	return g.infos[id], g.tenantErr
}

// recordingProvider records the shards a backup captured and restored.
type recordingProvider struct {
	*mockSnapshotProvider
	captured []uint64
	restored []uint64
}

func (p *recordingProvider) SnapshotShard(ctx context.Context, shardID uint64) ([]byte, error) {
	p.captured = append(p.captured, shardID)
	return p.mockSnapshotProvider.SnapshotShard(ctx, shardID)
}

func (p *recordingProvider) RestoreShard(ctx context.Context, shardID uint64, data []byte) error {
	p.restored = append(p.restored, shardID)
	return p.mockSnapshotProvider.RestoreShard(ctx, shardID, data)
}

func newGuardFixture(t *testing.T) (BackupServicer, *recordingProvider, guardOwners, *guardTenants) {
	t.Helper()
	provider := &recordingProvider{mockSnapshotProvider: &mockSnapshotProvider{shards: map[uint64][]byte{
		shard.ShardKV:      []byte("system"),
		guardStrictShard:   []byte("strict"),
		guardOperatorShard: []byte("operator"),
		guardSharedShard:   []byte("shared"),
		guardSystemShard:   []byte("system-db"),
	}}}
	owners := guardOwners{
		guardStrictShard:   "strict.example",
		guardOperatorShard: "operator.example",
		guardSharedShard:   "shared.example",
		guardSystemShard:   tenantid.System,
	}
	tenants := &guardTenants{
		floor: tenant.ClusterIsolationPolicyOperatorAccess,
		infos: map[string]*tenant.TenantInfo{
			"strict.example": {
				ID: "strict.example", IsolationType: tenant.IsolationRaft,
				IsolationPolicy: tenant.TenantIsolationPolicyStrict,
			},
			"operator.example": {ID: "operator.example", IsolationType: tenant.IsolationRaft},
			"shared.example":   {ID: "shared.example", IsolationType: tenant.IsolationPrefix},
		},
	}
	svc, err := NewBackupService(provider)
	if err != nil {
		t.Fatalf("NewBackupService: %v", err)
	}
	return svc, provider, owners, tenants
}

func guardBackup(svc BackupServicer, shardIDs ...uint64) (*BackupInfo, error) {
	return svc.CreateBackup(context.Background(), BackupOptions{
		Destination: "guard", Encryption: EncryptionNone, ShardIDs: shardIDs,
	})
}

func TestPlatformBackupGuard_CreateRefusesStrictTenantShard(t *testing.T) {
	svc, provider, owners, tenants := newGuardFixture(t)
	SetPlatformBackupGuard(svc, owners, tenants)

	_, err := guardBackup(svc, shard.ShardKV, guardStrictShard)
	var strict *BackupStrictTenantError
	if !errors.As(err, &strict) || strict.ShardID != guardStrictShard {
		t.Fatalf("CreateBackup err = %v, want *BackupStrictTenantError for shard %d", err, guardStrictShard)
	}
	if len(provider.captured) != 0 {
		t.Fatalf("a refused backup captured shards %v", provider.captured)
	}
}

func TestPlatformBackupGuard_CreateAdmitsWhatIsNotStrict(t *testing.T) {
	svc, provider, owners, tenants := newGuardFixture(t)
	SetPlatformBackupGuard(svc, owners, tenants)

	want := []uint64{shard.ShardKV, guardOperatorShard, guardSharedShard, guardSystemShard}
	if _, err := guardBackup(svc, slices.Clone(want)...); err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	slices.Sort(want)
	if !slices.Equal(provider.captured, want) {
		t.Fatalf("captured %v, want %v", provider.captured, want)
	}
}

func TestPlatformBackupGuard_AllShardsLeavesStrictTenantOut(t *testing.T) {
	svc, provider, owners, tenants := newGuardFixture(t)
	SetPlatformBackupGuard(svc, owners, tenants)

	info, err := guardBackup(svc)
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	if info.ShardCount != 4 || slices.Contains(provider.captured, guardStrictShard) {
		t.Fatalf("captured %v (count %d), want every shard but %d", provider.captured, info.ShardCount, guardStrictShard)
	}
}

// The strict floor makes an isolated tenant strict whatever its own policy
// says; a shared tenant is not governed by it.
func TestPlatformBackupGuard_StrictFloor(t *testing.T) {
	svc, _, owners, tenants := newGuardFixture(t)
	tenants.floor = tenant.ClusterIsolationPolicyStrict
	SetPlatformBackupGuard(svc, owners, tenants)

	_, err := guardBackup(svc, guardOperatorShard)
	var strict *BackupStrictTenantError
	if !errors.As(err, &strict) {
		t.Fatalf("CreateBackup under a strict floor: err = %v, want *BackupStrictTenantError", err)
	}
	if _, err := guardBackup(svc, guardSharedShard); err != nil {
		t.Fatalf("CreateBackup of a shared tenant's shard: %v", err)
	}
}

// A backup taken before the tenant became strict is not restored into it.
func TestPlatformBackupGuard_RestoreRefusesStrictTenantShard(t *testing.T) {
	svc, provider, owners, tenants := newGuardFixture(t)
	info, err := guardBackup(svc)
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	SetPlatformBackupGuard(svc, owners, tenants)

	for _, targets := range [][]uint64{nil, {guardStrictShard}} {
		_, err = svc.RestoreBackup(context.Background(), RestoreOptions{
			BackupID: info.ID, TargetShards: targets, AllowPlaintext: true,
		})
		var strict *BackupStrictTenantError
		if !errors.As(err, &strict) {
			t.Fatalf("RestoreBackup(%v) err = %v, want *BackupStrictTenantError", targets, err)
		}
	}
	if len(provider.restored) != 0 {
		t.Fatalf("a refused restore imported shards %v", provider.restored)
	}
	if _, err := svc.RestoreBackup(context.Background(), RestoreOptions{
		BackupID: info.ID, TargetShards: []uint64{guardOperatorShard}, AllowPlaintext: true,
	}); err != nil {
		t.Fatalf("RestoreBackup of an operator-access tenant's shard: %v", err)
	}
	if !slices.Equal(provider.restored, []uint64{guardOperatorShard}) {
		t.Fatalf("restored %v, want [%d]", provider.restored, guardOperatorShard)
	}
}

func TestPlatformBackupGuard_FailsClosed(t *testing.T) {
	errRead := errors.New("read failed")
	cases := []struct {
		name    string
		shardID uint64
		mutate  func(*guardTenants)
		unwired bool
		cause   error
	}{
		{name: "unknown owner", shardID: guardUnknownShard, cause: errBackupOwnerUnknown},
		{name: "no policy reader", shardID: guardOperatorShard, unwired: true, cause: errBackupPolicyReaderUnwired},
		{name: "tenant read fails", shardID: guardOperatorShard, mutate: func(g *guardTenants) { g.tenantErr = errRead }, cause: errRead},
		{name: "tenant missing", shardID: guardOperatorShard, mutate: func(g *guardTenants) { g.infos = nil }, cause: tenant.ErrTenantNotFound},
		{name: "floor read fails", shardID: guardOperatorShard, mutate: func(g *guardTenants) { g.floorErr = errRead }, cause: errRead},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc, provider, owners, tenants := newGuardFixture(t)
			if tc.mutate != nil {
				tc.mutate(tenants)
			}
			provider.shards[tc.shardID] = []byte("data")
			if tc.unwired {
				SetPlatformBackupGuard(svc, owners, nil)
			} else {
				SetPlatformBackupGuard(svc, owners, tenants)
			}
			// Named, and as part of a backup of every shard: neither
			// captures it, and the second does not leave it out silently.
			for _, ids := range [][]uint64{{tc.shardID}, nil} {
				_, err := guardBackup(svc, ids...)
				var unresolved *BackupShardOwnerUnresolvedError
				if !errors.As(err, &unresolved) || !errors.Is(err, tc.cause) {
					t.Fatalf("CreateBackup(%v) err = %v, want *BackupShardOwnerUnresolvedError wrapping %v", ids, err, tc.cause)
				}
			}
			if len(provider.captured) != 0 {
				t.Fatalf("a refused backup captured shards %v", provider.captured)
			}
		})
	}
}

func putThroughView(t *testing.T, views *fakeDatabaseViews, tenantID, db string, kvs map[string]string) {
	t.Helper()
	view, err := views.MVCCService(tenantID, db)
	if err != nil {
		t.Fatalf("MVCCService(%s, %s): %v", tenantID, db, err)
	}
	for k, v := range kvs {
		if err := view.Put(context.Background(), k, []byte(v)); err != nil {
			t.Fatalf("put %s: %v", k, err)
		}
	}
}

func readThroughView(t *testing.T, views *fakeDatabaseViews, tenantID, db string) map[string]string {
	t.Helper()
	view, err := views.MVCCService(tenantID, db)
	if err != nil {
		t.Fatalf("MVCCService(%s, %s): %v", tenantID, db, err)
	}
	keys, err := view.ListAll(context.Background(), "")
	if err != nil {
		t.Fatalf("ListAll: %v", err)
	}
	got := make(map[string]string, len(keys))
	for _, k := range keys {
		v, err := view.Get(context.Background(), k)
		if err != nil {
			t.Fatalf("get %s: %v", k, err)
		}
		got[k] = string(v)
	}
	return got
}

// recordingProvisioner is a TenantDatabaseProvisioner over a manager that
// records what it created and dropped.
type recordingProvisioner struct {
	mgr     *database.Manager
	created []string
	dropped []string
}

func (p *recordingProvisioner) CreateForTenant(ctx context.Context, cfg database.DatabaseConfig) (*database.DatabaseInfo, error) {
	if _, err := p.mgr.CreateForTenant(ctx, cfg); err != nil {
		return nil, err
	}
	p.created = append(p.created, cfg.Name)
	return &database.DatabaseInfo{}, nil
}

func (p *recordingProvisioner) DropForTenant(ctx context.Context, name string) error {
	if err := p.mgr.DropForTenant(ctx, name); err != nil {
		return err
	}
	p.dropped = append(p.dropped, name)
	return nil
}

// TestTenantTransferStore_DropImportedDatabasesDropsThroughProvisioner
// drops only the named databases, through the provisioner that created
// them; the tenant's other databases stay.
func TestTenantTransferStore_DropImportedDatabasesDropsThroughProvisioner(t *testing.T) {
	ctx := context.Background()
	mgr := newTransferManager(t)
	tenants := undoingTransferTenants{newFakeTransferTenants()}
	provisioned := &recordingProvisioner{mgr: mgr}
	store := NewTenantTransferStore(mgr, tenants, withBackendViews(mgr), fakeTransferOnboarding(tenants),
		WithTenantDatabaseProvisioner(func() TenantDatabaseProvisioner { return provisioned }))
	if _, err := store.CreateImportedTenant(ctx, "acme", "Acme", tenant.IsolationPrefix, &OnboardTenantRequest{AdminUsername: "admin"}, nil, nil); err != nil {
		t.Fatalf("CreateImportedTenant: %v", err)
	}
	seedTransferDatabase(t, mgr, "acme", "keep", map[string]string{"k": "v"})
	snapshot, err := encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{Backend: database.BackendMemory}, nil)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if err := store.RestoreTenantDatabase(ctx, "acme", "orders", snapshot); err != nil {
		t.Fatalf("RestoreTenantDatabase: %v", err)
	}
	if err := store.DropImportedDatabases(ctx, "acme", []string{"orders"}); err != nil {
		t.Fatalf("DropImportedDatabases: %v", err)
	}
	if len(provisioned.dropped) != 1 || provisioned.dropped[0] != "orders" {
		t.Fatalf("dropped through the provisioner = %v, want [orders]", provisioned.dropped)
	}
	if names, _ := mgr.TenantDatabases(ctx, "acme"); len(names) != 1 || names[0] != "keep" {
		t.Fatalf("databases of acme = %v, want [keep]", names)
	}
}

// TestTenantTransferStore_FailedRestoreUndoesCreate fails the restore run
// inside the create: the create is undone, never deleted, so the same id
// can be imported again.
func TestTenantTransferStore_FailedRestoreUndoesCreate(t *testing.T) {
	ctx := context.Background()
	mgr := newTransferManager(t)
	fake := newFakeTransferTenants()
	tenants := undoingTransferTenants{fake}
	store := NewTenantTransferStore(mgr, tenants, withBackendViews(mgr), fakeTransferOnboarding(tenants))
	boom := errors.New("restore failed")
	_, err := store.CreateImportedTenant(ctx, "acme", "Acme", tenant.IsolationPrefix, &OnboardTenantRequest{AdminUsername: "admin"},
		func(context.Context) error { return boom }, nil)
	if !errors.Is(err, boom) {
		t.Fatalf("CreateImportedTenant = %v, want the restore failure", err)
	}
	if _, err := fake.GetTenant(ctx, "acme"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("tenant left behind (err=%v)", err)
	}
	if len(fake.undone) != 1 || len(fake.deleted) != 0 {
		t.Fatalf("undone=%v deleted=%v, want the create undone", fake.undone, fake.deleted)
	}
	if _, err := store.CreateImportedTenant(ctx, "acme", "Acme", tenant.IsolationPrefix, &OnboardTenantRequest{AdminUsername: "admin"}, nil, nil); err != nil {
		t.Fatalf("second CreateImportedTenant: %v", err)
	}
}

// TestTenantTransferStore_FailedRestoreDropsItsDatabase fails a restore
// after it created its database: the restore drops that database itself.
func TestTenantTransferStore_FailedRestoreDropsItsDatabase(t *testing.T) {
	ctx := context.Background()
	mgr := newTransferManager(t)
	store := NewTenantTransferStore(mgr, newFakeTransferTenants(), withBackendViews(mgr))
	snap, err := encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{Backend: database.BackendMemory, Leases: map[int64]tenantSnapshotLease{7: {Granted: 60, Remaining: 60}}},
		[]tenantDatabasePair{{Key: []byte("k"), Value: []byte("v"), Lease: 7}})
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	// The backend view has no MVCC state machine, so the leased pair is
	// refused after the database was created.
	if err := store.RestoreTenantDatabase(ctx, "acme", "orders", snap); err == nil {
		t.Fatal("RestoreTenantDatabase of a leased pair without an MVCC view succeeded")
	}
	if names, _ := mgr.TenantDatabases(ctx, "acme"); len(names) != 0 {
		t.Fatalf("databases left behind: %v", names)
	}
}

// errTransferAdminRefused is what refusingAdminUsers answers CreateUser with.
var errTransferAdminRefused = errors.New("admin account refused")

// refusingAdminUsers refuses every CreateUser: the first-admin binder of a
// create over it fails.
type refusingAdminUsers struct{ user.UserServicer }

func (refusingAdminUsers) CreateUser(context.Context, *user.CreateUserRequest) (*user.User, error) {
	return nil, errTransferAdminRefused
}

// importTransferFixture exports acme (two databases) from a source store
// and returns the bundle and an importer whose store creates tenants
// through a real tenant-create service over deps.
func importTransferFixture(t *testing.T, deps TenantOnboardingDeps) ([]byte, *BackupService, *database.Manager) {
	t.Helper()
	// The tenant-undo feature is active on a one-node roster, so an undone
	// create leaves the id free to be created again: an import refuses a
	// target whose undo would retire it.
	undo := deps.Tenants.(tenant.UndoWiring)
	undo.SetTenantUndoGate(func() error { return nil })
	undo.SetUndoCleanupRoster("node-1", func(context.Context) ([]string, error) { return []string{"node-1"}, nil })
	srcMgr := newTransferManager(t)
	seedTransferDatabase(t, srcMgr, "acme", "orders", map[string]string{"o/1": "widget"})
	seedTransferDatabase(t, srcMgr, "acme", "users", map[string]string{"u/alice": "admin"})
	srcTenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix})
	exporter := newTenantExportService(t)
	srcStore := NewTenantTransferStore(srcMgr, srcTenants, withBackendViews(srcMgr))
	SetTenantTransferStore(exporter, srcStore, srcStore)
	exported, err := exporter.ExportTenantBundle(context.Background(), ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE2)})
	if err != nil {
		t.Fatalf("ExportTenantBundle: %v", err)
	}

	onboarding := NewTenantOnboardingService(deps)
	dstMgr := newTransferManager(t)
	importer := newTenantExportService(t)
	dstStore := NewTenantTransferStore(dstMgr, deps.Tenants, withBackendViews(dstMgr),
		WithTenantImportOnboarding(func() TenantOnboardingServicer { return onboarding }))
	SetTenantTransferStore(importer, dstStore, dstStore)
	return exported.Bundle, importer, dstMgr
}

// TestTenantTransferStore_ImportBindsFirstAdmin imports a tenant through
// the tenant-create service: the import's first admin is bound, with the
// certificate a create answers, and the tenant is active with its data.
func TestTenantTransferStore_ImportBindsFirstAdmin(t *testing.T) {
	ctx := context.Background()
	deps := newOnboardingDeps(t)
	bundle, importer, dstMgr := importTransferFixture(t, deps)
	_, csrPEM, err := certtest.NewCSR("imported-admin")
	if err != nil {
		t.Fatal(err)
	}

	imported, err := importer.ImportTenantBundle(ctx, ImportTenantOptions{
		Bundle:    bundle,
		Isolation: tenant.IsolationPrefix,
		// The request's id, name and rung are the import's, not these.
		FirstAdmin: &OnboardTenantRequest{ID: "other", Name: "Other", IsolationType: tenant.IsolationRaft, AdminUsername: "admin", AdminCSRPEM: csrPEM},
	})
	if err != nil {
		t.Fatalf("ImportTenantBundle: %v", err)
	}
	if imported.Admin == nil || imported.Admin.Username != "admin" || imported.Admin.UserID == 0 || len(imported.Admin.CertPEM) == 0 {
		t.Fatalf("imported admin = %+v, want admin bound with a certificate", imported.Admin)
	}
	info, err := deps.Tenants.GetTenant(ctx, "acme")
	if err != nil || info.Name != "Acme" || info.IsolationType != tenant.IsolationPrefix || info.Status != tenant.StatusActive {
		t.Fatalf("imported tenant = %+v (%v), want Acme on prefix, active", info, err)
	}
	if _, err := deps.Tenants.GetTenant(ctx, "other"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("the request's own id was created (err=%v)", err)
	}
	if got := readTransferDatabase(t, dstMgr, "acme", "orders"); got["o/1"] != "widget" {
		t.Fatalf("orders = %v, want the bundle's pair", got)
	}
}

// TestTenantTransferStore_ImportRefusesNoFirstAdmin refuses an import that
// names no first admin, as a create that names none is, and writes nothing.
func TestTenantTransferStore_ImportRefusesNoFirstAdmin(t *testing.T) {
	ctx := context.Background()
	deps := newOnboardingDeps(t)
	bundle, importer, dstMgr := importTransferFixture(t, deps)
	for _, admin := range []*OnboardTenantRequest{nil, {}} {
		_, err := importer.ImportTenantBundle(ctx, ImportTenantOptions{Bundle: bundle, Isolation: tenant.IsolationPrefix, FirstAdmin: admin})
		var field *TenantOnboardingFieldError
		if !errors.As(err, &field) || field.Field != "admin_username" {
			t.Fatalf("import with first admin %+v: err = %v, want the create's admin_username refusal", admin, err)
		}
	}
	if _, err := deps.Tenants.GetTenant(ctx, "acme"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("tenant left behind (err=%v)", err)
	}
	if names, _ := dstMgr.TenantDatabases(ctx, "acme"); len(names) != 0 {
		t.Fatalf("databases left behind: %v", names)
	}
}

// TestTenantTransferStore_ImportAdminBindFails imports through a create
// whose first-admin binder fails: the import fails with the binder's cause
// and leaves no tenant and no database behind.
func TestTenantTransferStore_ImportAdminBindFails(t *testing.T) {
	ctx := context.Background()
	deps := newOnboardingDeps(t)
	users := deps.Users
	deps.Users = refusingAdminUsers{users}
	bundle, importer, dstMgr := importTransferFixture(t, deps)
	_, csrPEM, err := certtest.NewCSR("imported-admin")
	if err != nil {
		t.Fatal(err)
	}
	opts := ImportTenantOptions{Bundle: bundle, Isolation: tenant.IsolationPrefix, FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin", AdminCSRPEM: csrPEM}}

	if _, err := importer.ImportTenantBundle(ctx, opts); !errors.Is(err, errTransferAdminRefused) {
		t.Fatalf("ImportTenantBundle err = %v, want the binder's cause", err)
	}
	if _, err := deps.Tenants.GetTenant(ctx, "acme"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("tenant left behind (err=%v)", err)
	}
	if names, _ := dstMgr.TenantDatabases(ctx, "acme"); len(names) != 0 {
		t.Fatalf("databases left behind: %v", names)
	}
}

// TestTenantTransferStore_ListRefusesUnknownTenant refuses to export a
// tenant the tenant service does not know.
func TestTenantTransferStore_ListRefusesUnknownTenant(t *testing.T) {
	store := NewTenantTransferStore(newTransferManager(t), newFakeTransferTenants())
	if _, err := store.ListTenantDatabases(context.Background(), "ghost"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("ListTenantDatabases(ghost) err = %v, want ErrTenantNotFound", err)
	}
}

// TestTenantTransfer_NotConfigured refuses both verbs on a service with
// no store installed.
func TestTenantTransfer_NotConfigured(t *testing.T) {
	svc := newTenantExportService(t)
	var notConfigured *TenantTransferNotConfiguredError
	if _, err := svc.ExportTenantBundle(context.Background(), ExportTenantOptions{TenantID: "acme", KeyRef: "k"}); !errors.As(err, &notConfigured) {
		t.Fatalf("ExportTenantBundle err = %v, want *TenantTransferNotConfiguredError", err)
	}
	if _, err := svc.ImportTenantBundle(context.Background(), ImportTenantOptions{Isolation: tenant.IsolationPrefix}); !errors.As(err, &notConfigured) {
		t.Fatalf("ImportTenantBundle err = %v, want *TenantTransferNotConfiguredError", err)
	}
}

// TestTenantDatabaseSnapshot_Codec round-trips a snapshot and refuses a
// malformed one.
func TestTenantDatabaseSnapshot_Codec(t *testing.T) {
	cfg := tenantDatabaseSnapshotConfig{Backend: database.BackendMemory, Mode: database.DatabaseMode("kv"), StorageCodec: "raw", Leases: map[int64]tenantSnapshotLease{7: {Granted: 60, Remaining: 30}}}
	kvs := []tenantDatabasePair{{Key: []byte("a"), Value: []byte("1"), Lease: 7}, {Key: []byte("b"), Value: nil}}
	data, err := encodeTenantDatabaseSnapshot(cfg, kvs)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	gotCfg, gotKVs, err := decodeTenantDatabaseSnapshot(data)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if gotCfg.Backend != cfg.Backend || gotCfg.StorageCodec != cfg.StorageCodec || gotCfg.Leases[7] != (tenantSnapshotLease{Granted: 60, Remaining: 30}) || len(gotKVs) != 2 ||
		!bytes.Equal(gotKVs[0].Key, []byte("a")) || !bytes.Equal(gotKVs[0].Value, []byte("1")) || gotKVs[0].Lease != 7 || gotKVs[1].Lease != 0 || len(gotKVs[1].Value) != 0 {
		t.Fatalf("decode = %+v %+v, want %+v %+v", gotCfg, gotKVs, cfg, kvs)
	}
	bad := map[string][]byte{
		"empty":         nil,
		"wrong version": append([]byte{9}, data[1:]...),
		"version 1":     append([]byte{1}, data[1:]...),
		"lease not carried": func() []byte {
			b, err := encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{}, []tenantDatabasePair{{Key: []byte("a"), Lease: 7}})
			if err != nil {
				t.Fatal(err)
			}
			return b
		}(),
		"lease granted less than it had left": func() []byte {
			b, err := encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{Leases: map[int64]tenantSnapshotLease{7: {Granted: 10, Remaining: 30}}}, []tenantDatabasePair{{Key: []byte("a"), Lease: 7}})
			if err != nil {
				t.Fatal(err)
			}
			return b
		}(),
		"truncated": data[:len(data)-1],
		"trailing":  append(append([]byte(nil), data...), 0),
	}
	for name, b := range bad {
		var snapErr *TenantDatabaseSnapshotError
		if _, _, err := decodeTenantDatabaseSnapshot(b); !errors.As(err, &snapErr) {
			t.Fatalf("%s: err = %v, want *TenantDatabaseSnapshotError", name, err)
		}
	}
}

// TestTenantTransferStore_RefusesRemoteDatabase refuses, at export, a
// database that proxies to a remote server: the bundle carries no
// connection, so the destination could not create it.
func TestTenantTransferStore_RefusesRemoteDatabase(t *testing.T) {
	ctx := context.Background()
	mgr := newTransferManager(t)
	if _, err := mgr.Create(database.DatabaseConfig{
		TenantID: "acme", Name: "proxied", Backend: database.BackendMemory, Mode: database.ModeRemote,
		Connection: &database.DatabaseConnectionConfig{Transport: "grpc", Address: "db.example:7443"},
	}); err != nil {
		t.Fatalf("create remote database: %v", err)
	}
	tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix})
	store := NewTenantTransferStore(mgr, tenants, withBackendViews(mgr))
	exporter := newTenantExportService(t)
	SetTenantTransferStore(exporter, store, store)

	_, err := exporter.ExportTenantBundle(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE5)})
	var remote *TenantDatabaseRemoteError
	if !errors.As(err, &remote) || remote.TenantID != "acme" || remote.Database != "proxied" {
		t.Fatalf("ExportTenantBundle = %v, want a TenantDatabaseRemoteError for acme/proxied", err)
	}
}

// barrierConfiguredDatabases serves acme/vault from a database whose
// configuration enables its own barrier, before the barrier is unsealed.
type barrierConfiguredDatabases struct {
	*database.Manager
	vault *database.Database
}

func (b barrierConfiguredDatabases) GetOwned(name, tenantID string) (*database.Database, error) {
	if name == "vault" && tenantID == "acme" {
		return b.vault, nil
	}
	return b.Manager.GetOwned(name, tenantID)
}

func (b barrierConfiguredDatabases) TenantDatabases(ctx context.Context, tenantID string) ([]string, error) {
	names, err := b.Manager.TenantDatabases(ctx, tenantID)
	if err != nil || tenantID != "acme" {
		return names, err
	}
	return append(names, "vault"), nil
}

// TestTenantTransferStore_RefusesBarrierDatabase refuses, at export, a
// database sealed under its own barrier, whether its live state or its
// configuration says so: the bundle records neither the barrier nor its
// dedicated store, so an import would recreate the content unprotected.
func TestTenantTransferStore_RefusesBarrierDatabase(t *testing.T) {
	ctx := context.Background()
	newStore := func(t *testing.T, dbs TenantTransferDatabases, mgr *database.Manager) *BackupService {
		tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix})
		store := NewTenantTransferStore(dbs, tenants, withBackendViews(mgr))
		exporter := newTenantExportService(t)
		SetTenantTransferStore(exporter, store, store)
		return exporter
	}
	refused := func(t *testing.T, exporter *BackupService) {
		t.Helper()
		_, err := exporter.ExportTenantBundle(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE5)})
		var barrier *TenantDatabaseBarrierError
		if !errors.As(err, &barrier) || barrier.TenantID != "acme" || barrier.Database != "vault" {
			t.Fatalf("ExportTenantBundle = %v, want a TenantDatabaseBarrierError for acme/vault", err)
		}
	}
	t.Run("unsealed barrier", func(t *testing.T) {
		mgr := newTransferManager(t)
		db, err := mgr.Create(database.DatabaseConfig{TenantID: "acme", Name: "vault", Backend: database.BackendMemory})
		if err != nil {
			t.Fatalf("create database: %v", err)
		}
		exporter := newStore(t, mgr, mgr)
		if _, err := exporter.ExportTenantBundle(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE5)}); err != nil {
			t.Fatalf("ExportTenantBundle without a barrier = %v, want success", err)
		}
		db.SetBarrierEnabled(true)
		refused(t, exporter)
	})
	t.Run("configured barrier", func(t *testing.T) {
		mgr := newTransferManager(t)
		vault := database.NewDatabase(database.DatabaseConfig{
			TenantID: "acme", Name: "vault", Backend: database.BackendMemory,
			Barrier: &database.DatabaseBarrierConfig{Enabled: true, Mode: database.BarrierModePassphrase},
		}, nil, t.TempDir())
		refused(t, newStore(t, barrierConfiguredDatabases{Manager: mgr, vault: vault}, mgr))
	})
}

// dedicatedWALSnapshot exports acme/orders, created with a dedicated WAL.
func dedicatedWALSnapshot(t *testing.T) []byte {
	t.Helper()
	mgr := newTransferManager(t)
	if _, err := mgr.Create(database.DatabaseConfig{TenantID: "acme", Name: "orders", Backend: database.BackendMemory, DedicatedWAL: true}); err != nil {
		t.Fatalf("create: %v", err)
	}
	tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationRaft})
	store := NewTenantTransferStore(mgr, tenants, withBackendViews(mgr))
	snap, err := store.SnapshotTenantDatabase(context.Background(), "acme", "orders")
	if err != nil {
		t.Fatalf("SnapshotTenantDatabase: %v", err)
	}
	cfg, _, err := decodeTenantDatabaseSnapshot(snap)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !cfg.DedicatedWAL {
		t.Fatal("the snapshot dropped the database's dedicated WAL")
	}
	return snap
}

// clearingProvisioner creates a database but reports it without the
// dedicated WAL asked for, as a destination that cannot place one does.
type clearingProvisioner struct{ recordingProvisioner }

func (p *clearingProvisioner) CreateForTenant(ctx context.Context, cfg database.DatabaseConfig) (*database.DatabaseInfo, error) {
	if _, err := p.recordingProvisioner.CreateForTenant(ctx, cfg); err != nil {
		return nil, err
	}
	return &database.DatabaseInfo{Name: cfg.Name, DedicatedWAL: false}, nil
}

// TestTenantTransferStore_DedicatedWAL carries a database's dedicated WAL
// through the snapshot, restores it on a destination that honours it, and
// refuses one that cannot: a tenant off the raft rung, or a provisioner
// that clears the flag (whose database is dropped again).
func TestTenantTransferStore_DedicatedWAL(t *testing.T) {
	ctx := context.Background()
	snap := dedicatedWALSnapshot(t)

	t.Run("raft destination", func(t *testing.T) {
		mgr := newTransferManager(t)
		tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", IsolationType: tenant.IsolationRaft})
		store := NewTenantTransferStore(mgr, tenants, withBackendViews(mgr))
		if err := store.RestoreTenantDatabase(ctx, "acme", "orders", snap); err != nil {
			t.Fatalf("RestoreTenantDatabase: %v", err)
		}
		db, err := mgr.GetOwned("orders", "acme")
		if err != nil || !db.Config().DedicatedWAL {
			t.Fatalf("restored database = %v (%v), want a dedicated WAL", db, err)
		}
	})

	t.Run("barrier destination", func(t *testing.T) {
		mgr := newTransferManager(t)
		tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", IsolationType: tenant.IsolationBarrier})
		store := NewTenantTransferStore(mgr, tenants, withBackendViews(mgr))
		err := store.RestoreTenantDatabase(ctx, "acme", "orders", snap)
		var wal *TenantDatabaseDedicatedWALError
		if !errors.As(err, &wal) || wal.Database != "orders" {
			t.Fatalf("RestoreTenantDatabase = %v, want a TenantDatabaseDedicatedWALError", err)
		}
		if names, _ := mgr.TenantDatabases(ctx, "acme"); len(names) != 0 {
			t.Fatalf("a refused restore created %v", names)
		}
	})

	t.Run("flag cleared", func(t *testing.T) {
		mgr := newTransferManager(t)
		tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", IsolationType: tenant.IsolationRaft})
		prov := &clearingProvisioner{recordingProvisioner{mgr: mgr}}
		store := NewTenantTransferStore(mgr, tenants, withBackendViews(mgr),
			WithTenantDatabaseProvisioner(func() TenantDatabaseProvisioner { return prov }))
		err := store.RestoreTenantDatabase(ctx, "acme", "orders", snap)
		var wal *TenantDatabaseDedicatedWALError
		if !errors.As(err, &wal) {
			t.Fatalf("RestoreTenantDatabase = %v, want a TenantDatabaseDedicatedWALError", err)
		}
		if len(prov.dropped) != 1 || prov.dropped[0] != "orders" {
			t.Fatalf("dropped = %v, want the database without its dedicated WAL dropped", prov.dropped)
		}
	})
}

// exportAcmeViews exports tenant acme from a store over srcViews, whose
// catalog holds the databases named in catalogued.
func exportAcmeViews(t *testing.T, srcViews TenantDatabaseViews, catalogued ...string) (*TenantExportResult, error) {
	t.Helper()
	srcMgr := newTransferManager(t)
	for _, name := range catalogued {
		seedTransferDatabase(t, srcMgr, "acme", name, nil)
	}
	exporter := newTenantExportService(t)
	srcStore := NewTenantTransferStore(srcMgr, newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix}))
	SetTenantTransferStore(exporter, srcStore, srcStore)
	SetTenantTransferViews(exporter, srcViews)
	return exporter.ExportTenantBundle(context.Background(), ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE4)})
}

// TestTenantTransferStore_DefaultDatabaseRoundTrip proves the tenant's
// default database, which a client writes by naming no database and which
// has no catalog record, is exported and imported with the catalogued
// ones, and that the import creates no catalog record for it.
func TestTenantTransferStore_DefaultDatabaseRoundTrip(t *testing.T) {
	ctx := context.Background()
	srcViews := newFakeDatabaseViews()
	defaults := map[string]string{"settings/theme": "dark", "k": "v"}
	orders := map[string]string{"o/1": "widget"}
	putThroughView(t, srcViews, "acme", "", defaults)
	putThroughView(t, srcViews, "acme", "orders", orders)
	exported, err := exportAcmeViews(t, srcViews, "orders")
	if err != nil {
		t.Fatalf("ExportTenantBundle: %v", err)
	}
	if got := exported.Databases; len(got) != 2 || got[0] != "orders" || got[1] != tenant.DefaultDatabase {
		t.Fatalf("exported databases = %v, want [orders %s]", got, tenant.DefaultDatabase)
	}

	dstViews := newFakeDatabaseViews()
	dstMgr := newTransferManager(t)
	dstTenants := undoingTransferTenants{newFakeTransferTenants()}
	importer := newTenantExportService(t)
	provisioned := &recordingProvisioner{mgr: dstMgr}
	dstStore := NewTenantTransferStore(dstMgr, dstTenants, fakeTransferOnboarding(dstTenants),
		WithTenantDatabaseProvisioner(func() TenantDatabaseProvisioner { return provisioned }))
	dstStore.SetDatabaseViews(dstViews)
	SetTenantTransferStore(importer, dstStore, dstStore)
	if _, err := importer.ImportTenantBundle(ctx, ImportTenantOptions{Bundle: exported.Bundle, Isolation: tenant.IsolationPrefix, FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin"}}); err != nil {
		t.Fatalf("ImportTenantBundle: %v", err)
	}
	if got := readThroughView(t, dstViews, "acme", ""); !equalStringMaps(got, defaults) {
		t.Fatalf("default database = %v, want %v", got, defaults)
	}
	if got := readThroughView(t, dstViews, "acme", "orders"); !equalStringMaps(got, orders) {
		t.Fatalf("orders = %v, want %v", got, orders)
	}
	if got := provisioned.created; len(got) != 1 || got[0] != "orders" {
		t.Fatalf("databases created = %v, want [orders]", got)
	}
}

// TestTenantTransferStore_EmptyDefaultDatabaseNotExported proves a tenant
// that never wrote its default database exports only its catalogued ones.
func TestTenantTransferStore_EmptyDefaultDatabaseNotExported(t *testing.T) {
	srcViews := newFakeDatabaseViews()
	putThroughView(t, srcViews, "acme", "orders", map[string]string{"o/1": "widget"})
	exported, err := exportAcmeViews(t, srcViews, "orders")
	if err != nil {
		t.Fatalf("ExportTenantBundle: %v", err)
	}
	if got := exported.Databases; len(got) != 1 || got[0] != "orders" {
		t.Fatalf("exported databases = %v, want [orders]", got)
	}
}

// TestTenantTransferStore_DefaultDatabaseRefusedOnRaft proves a bundle
// carrying the tenant's default database is refused on the raft rung,
// where every database is its own shard and none is placed under the
// default's empty name, and that the refusal leaves no tenant behind.
func TestTenantTransferStore_DefaultDatabaseRefusedOnRaft(t *testing.T) {
	ctx := context.Background()
	srcViews := newFakeDatabaseViews()
	putThroughView(t, srcViews, "acme", "", map[string]string{"k": "v"})
	putThroughView(t, srcViews, "acme", "orders", map[string]string{"o/1": "widget"})
	exported, err := exportAcmeViews(t, srcViews, "orders")
	if err != nil {
		t.Fatalf("ExportTenantBundle: %v", err)
	}

	dstViews := newFakeDatabaseViews()
	dstViews.raft["acme"] = true
	dstMgr := newTransferManager(t)
	dstTenants := undoingTransferTenants{newFakeTransferTenants()}
	importer := newTenantExportService(t)
	provisioned := &recordingProvisioner{mgr: dstMgr}
	dstStore := NewTenantTransferStore(dstMgr, dstTenants, fakeTransferOnboarding(dstTenants),
		WithTenantDatabaseProvisioner(func() TenantDatabaseProvisioner { return provisioned }))
	dstStore.SetDatabaseViews(dstViews)
	SetTenantTransferStore(importer, dstStore, dstStore)
	_, err = importer.ImportTenantBundle(ctx, ImportTenantOptions{Bundle: exported.Bundle, Isolation: tenant.IsolationRaft, FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin", BarrierAutoUnseal: true}})
	var refused *TenantDatabaseDefaultUnsupportedError
	if !errors.As(err, &refused) {
		t.Fatalf("ImportTenantBundle err = %v, want *TenantDatabaseDefaultUnsupportedError", err)
	}
	if _, err := dstTenants.GetTenant(ctx, "acme"); err == nil {
		t.Fatal("the refused import left tenant acme behind")
	}
	if names, _ := dstMgr.TenantDatabases(ctx, "acme"); len(names) != 0 {
		t.Fatalf("the refused import left databases %v behind", names)
	}
}

// engineContentViews adds index, time-series, vector and verifiable-log
// engines to the fake views, holding the named indexes and metrics, the
// vector namespaces and the logs for every database. A nil metrics,
// namespaces or logs is an engine the node does not serve.
type engineContentViews struct {
	*fakeDatabaseViews
	indexes    []string
	metrics    []string
	namespaces []string
	logs       []vlog.LogID
	// logsErr, when set, is what the log engine's listing answers.
	logsErr error
}

func (v engineContentViews) IndexService(string, string) (IndexServicer, error) {
	return listedIndexes{names: v.indexes}, nil
}

func (v engineContentViews) TimeSeriesService(string, string) (TimeSeriesServicer, error) {
	if v.metrics == nil {
		return nil, &CapabilityUnsupportedError{Message: "timeseries: not implemented on this server"}
	}
	return listedMetrics{names: v.metrics}, nil
}

func (v engineContentViews) VectorService(string, string) (VectorServicer, error) {
	if v.namespaces == nil {
		return nil, &CapabilityUnsupportedError{Message: "vector: not implemented on this server"}
	}
	return listedNamespaces{names: v.namespaces}, nil
}

func (v engineContentViews) LogService(string, string) (LogService, error) {
	if v.logs == nil && v.logsErr == nil {
		return nil, &CapabilityUnsupportedError{Message: "verifiable logs: not implemented on this server"}
	}
	return listedLogs{ids: v.logs, err: v.logsErr}, nil
}

type listedNamespaces struct {
	VectorServicer
	names []string
}

func (l listedNamespaces) ListNamespaces(context.Context, *ListNamespacesRequest) (*ListNamespacesResponse, error) {
	resp := &ListNamespacesResponse{TotalCount: len(l.names)}
	for _, name := range l.names {
		resp.Namespaces = append(resp.Namespaces, &NamespaceInfo{Namespace: name})
	}
	return resp, nil
}

type listedLogs struct {
	LogService
	ids []vlog.LogID
	err error
}

func (l listedLogs) ListLogs(context.Context, *ListLogsRequest) (*ListLogsResponse, error) {
	if l.err != nil {
		return nil, l.err
	}
	return &ListLogsResponse{Logs: l.ids}, nil
}

type listedIndexes struct {
	IndexServicer
	names []string
}

func (l listedIndexes) ListIndexes(context.Context) ([]string, error) { return l.names, nil }

type listedMetrics struct {
	TimeSeriesServicer
	names []string
}

func (l listedMetrics) ListMetricsWithConsistency(context.Context, string, int, consistency.ReadOptions) ([]string, error) {
	return l.names, nil
}

// TestTenantTransferStore_RefusesEngineContent proves a database holding
// secondary indexes or time-series points, which live outside the
// namespace a snapshot reads, is refused with a typed error before any
// bundle is made, and that engines holding nothing, or not served, let
// the export through.
func TestTenantTransferStore_RefusesEngineContent(t *testing.T) {
	for _, tc := range []struct {
		name             string
		indexes, metrics []string
		refused          string
	}{
		{name: "index", indexes: []string{"by_email"}, refused: "secondary indexes"},
		{name: "time series", metrics: []string{"cpu"}, refused: "time-series points"},
		{name: "empty engines", metrics: []string{}},
		{name: "no time series engine"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			views := newFakeDatabaseViews()
			putThroughView(t, views, "acme", "orders", map[string]string{"o/1": "widget"})
			res, err := exportAcmeViews(t, engineContentViews{fakeDatabaseViews: views, indexes: tc.indexes, metrics: tc.metrics}, "orders")
			if tc.refused == "" {
				if err != nil {
					t.Fatalf("ExportTenantBundle: %v", err)
				}
				return
			}
			var refused *TenantDatabaseEngineContentError
			if !errors.As(err, &refused) || refused.Content != tc.refused || refused.Database != "orders" {
				t.Fatalf("ExportTenantBundle = %v, want *TenantDatabaseEngineContentError for %s", err, tc.refused)
			}
			if res != nil {
				t.Fatal("a refused export returned a bundle")
			}
		})
	}
}

// TestTenantTransferStore_RefusesLiveLock: a database holding a lock record
// is refused before any bundle is made, since a restore would give the
// lock a new fencing token and lease its holder could not extend or
// release; once the lock is gone the same database exports.
// TestTenantTransferStore_ImportBoundInsideReconcileAge: the tenant
// reconcile drops the databases of a never-activated tenant once it is older
// than tenant.ProvisioningImportReconcileAge, so an import, with its undo,
// must always finish inside that age or the reconcile would drop a live
// import's databases.
func TestTenantTransferStore_ImportBoundInsideReconcileAge(t *testing.T) {
	if bound := TenantImportTimeout + TenantImportUndoTimeout; bound >= tenant.ProvisioningImportReconcileAge {
		t.Fatalf("import bound %v is not inside the reconcile age %v", bound, tenant.ProvisioningImportReconcileAge)
	}
}

func TestTenantTransferStore_RefusesLiveLock(t *testing.T) {
	views := newFakeDatabaseViews()
	putThroughView(t, views, "acme", "orders", map[string]string{"o/1": "widget", lock.RecordKey("jobs/nightly"): `{"lease_id":7}`})
	res, err := exportAcmeViews(t, views, "orders")
	var refused *TenantDatabaseLiveLockError
	if !errors.As(err, &refused) || refused.Database != "orders" || refused.Lock != "jobs/nightly" {
		t.Fatalf("ExportTenantBundle = %v, want *TenantDatabaseLiveLockError naming jobs/nightly", err)
	}
	if res != nil {
		t.Fatal("a refused export returned a bundle")
	}

	free := newFakeDatabaseViews()
	putThroughView(t, free, "acme", "orders", map[string]string{"o/1": "widget"})
	if _, err := exportAcmeViews(t, free, "orders"); err != nil {
		t.Fatalf("ExportTenantBundle without a lock: %v", err)
	}
}

// TestTenantTransferStore_RefusesVectors proves a database holding one
// vector namespace, which lives outside the namespace a snapshot reads, is
// refused with a typed error before any bundle is made, and that a vector
// engine holding no namespace lets the export through.
func TestTenantTransferStore_RefusesVectors(t *testing.T) {
	views := newFakeDatabaseViews()
	putThroughView(t, views, "acme", "orders", map[string]string{"o/1": "widget"})
	res, err := exportAcmeViews(t, engineContentViews{fakeDatabaseViews: views, namespaces: []string{"embeddings"}}, "orders")
	var refused *TenantDatabaseEngineContentError
	if !errors.As(err, &refused) || refused.Content != "vectors" || refused.Database != "orders" {
		t.Fatalf("ExportTenantBundle = %v, want *TenantDatabaseEngineContentError for vectors", err)
	}
	if res != nil {
		t.Fatal("a refused export returned a bundle")
	}
	if _, err := exportAcmeViews(t, engineContentViews{fakeDatabaseViews: views, namespaces: []string{}}, "orders"); err != nil {
		t.Fatalf("ExportTenantBundle with an empty vector engine: %v", err)
	}
}

// TestTenantTransferStore_RefusesVerifiableLogs proves a database holding
// a verifiable log, which lives outside the namespace a snapshot reads, is
// refused with a typed error, a client log named like the audit log
// included, and that a log engine holding none lets the export through.
func TestTenantTransferStore_RefusesVerifiableLogs(t *testing.T) {
	for _, tc := range []struct {
		name string
		logs []vlog.LogID
	}{
		{name: "client log", logs: []vlog.LogID{{TenantID: "acme", Database: "orders", Log: "receipts"}}},
		{name: "client log named audit", logs: []vlog.LogID{{TenantID: "acme", Database: "orders", Log: vlog.AuditLog}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			views := newFakeDatabaseViews()
			putThroughView(t, views, "acme", "orders", map[string]string{"o/1": "widget"})
			res, err := exportAcmeViews(t, engineContentViews{fakeDatabaseViews: views, logs: tc.logs}, "orders")
			var refused *TenantDatabaseEngineContentError
			if !errors.As(err, &refused) || refused.Content != "verifiable logs" || refused.Database != "orders" {
				t.Fatalf("ExportTenantBundle = %v, want *TenantDatabaseEngineContentError for verifiable logs", err)
			}
			if res != nil {
				t.Fatal("a refused export returned a bundle")
			}
		})
	}
	views := newFakeDatabaseViews()
	putThroughView(t, views, "acme", "orders", map[string]string{"o/1": "widget"})
	if _, err := exportAcmeViews(t, engineContentViews{fakeDatabaseViews: views, logs: []vlog.LogID{}}, "orders"); err != nil {
		t.Fatalf("ExportTenantBundle with an empty log engine: %v", err)
	}
}

// TestTenantTransferStore_DedicatedTenantHoldsNoLogs proves the export of
// a dedicated (volume or raft) tenant, whose log route refuses it with
// *DedicatedTenantAuditNotSupportedError, reads that refusal as no logs
// and succeeds, while any other log-listing failure still fails the export.
func TestTenantTransferStore_DedicatedTenantHoldsNoLogs(t *testing.T) {
	for _, isolation := range []string{"volume", "raft"} {
		t.Run(isolation, func(t *testing.T) {
			views := newFakeDatabaseViews()
			putThroughView(t, views, "acme", "orders", map[string]string{"o/1": "widget"})
			refusal := &DedicatedTenantAuditNotSupportedError{TenantID: "acme", IsolationType: isolation}
			res, err := exportAcmeViews(t, engineContentViews{fakeDatabaseViews: views, logsErr: refusal}, "orders")
			if err != nil {
				t.Fatalf("ExportTenantBundle of a %s tenant: %v", isolation, err)
			}
			if res == nil {
				t.Fatal("ExportTenantBundle returned no bundle")
			}
		})
	}
	views := newFakeDatabaseViews()
	putThroughView(t, views, "acme", "orders", map[string]string{"o/1": "widget"})
	failure := errors.New("log listing failed")
	if _, err := exportAcmeViews(t, engineContentViews{fakeDatabaseViews: views, logsErr: failure}, "orders"); !errors.Is(err, failure) {
		t.Fatalf("ExportTenantBundle with a failing log listing = %v, want %v", err, failure)
	}
}

// TestTenantTransferStore_AuditLogIsNotLogContent proves the tenant's
// audit log, which the node writes of the tenant, does not count as
// verifiable-log content: an export of a tenant holding only it succeeds.
func TestTenantTransferStore_AuditLogIsNotLogContent(t *testing.T) {
	views := newFakeDatabaseViews()
	putThroughView(t, views, "acme", "orders", map[string]string{"o/1": "widget"})
	audit := []vlog.LogID{vlog.AuditLogID("acme")}
	res, err := exportAcmeViews(t, engineContentViews{fakeDatabaseViews: views, logs: audit}, "orders")
	if err != nil {
		t.Fatalf("ExportTenantBundle of a tenant holding only its audit log: %v", err)
	}
	if res == nil {
		t.Fatal("ExportTenantBundle returned no bundle")
	}
}

// TestTenantTransferStore_DefaultDatabaseEngineContentListed proves the
// implicit default database is listed when it holds one time-series point
// and no key, so the tenant's export is refused rather than reported as a
// success that drops the database whole.
func TestTenantTransferStore_DefaultDatabaseEngineContentListed(t *testing.T) {
	ctx := context.Background()
	views := engineContentViews{fakeDatabaseViews: newFakeDatabaseViews(), metrics: []string{"cpu"}}
	store := NewTenantTransferStore(newTransferManager(t), newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix}))
	store.SetDatabaseViews(views)
	names, err := store.ListTenantDatabases(ctx, "acme")
	if err != nil {
		t.Fatalf("ListTenantDatabases: %v", err)
	}
	if !slices.Equal(names, []string{tenant.DefaultDatabase}) {
		t.Fatalf("ListTenantDatabases = %v, want [%s]", names, tenant.DefaultDatabase)
	}
	res, err := exportAcmeViews(t, views)
	var refused *TenantDatabaseEngineContentError
	if !errors.As(err, &refused) || refused.Content != "time-series points" || refused.Database != tenant.DefaultDatabase {
		t.Fatalf("ExportTenantBundle = %v, want *TenantDatabaseEngineContentError for the default database's time-series points", err)
	}
	if res != nil {
		t.Fatal("a refused export returned a bundle")
	}
}

// importAdminRequest names an imported tenant's first admin by a fresh CSR.
func importAdminRequest(t *testing.T) *OnboardTenantRequest {
	t.Helper()
	_, csrPEM, err := certtest.NewCSR("imported-admin")
	if err != nil {
		t.Fatal(err)
	}
	return &OnboardTenantRequest{AdminUsername: "admin", AdminCSRPEM: csrPEM}
}

var errInjectedCreate = errors.New("injected database create failure")

// failOnceProvisioner creates through the manager, records the importing
// tenant's status at each create, and fails the first create of failOn.
type failOnceProvisioner struct {
	recordingProvisioner
	tenants  TenantTransferTenants
	failOn   string
	failed   bool
	statuses []tenant.Status
}

func (p *failOnceProvisioner) CreateForTenant(ctx context.Context, cfg database.DatabaseConfig) (*database.DatabaseInfo, error) {
	if info, err := p.tenants.GetTenant(ctx, "acme"); err == nil {
		p.statuses = append(p.statuses, info.Status)
	}
	if cfg.Name == p.failOn && !p.failed {
		p.failed = true
		return nil, errInjectedCreate
	}
	return p.recordingProvisioner.CreateForTenant(ctx, cfg)
}

// TestTenantTransferStore_FailedImportRetries fails an import's second
// database restore: the tenant stayed provisioning while its databases
// were written, the rollback drops only the database the import created
// and undoes the tenant create, and the same bundle then imports.
func TestTenantTransferStore_FailedImportRetries(t *testing.T) {
	ctx := context.Background()
	deps := newOnboardingDeps(t)
	bundle, _, _ := importTransferFixture(t, deps)

	dstMgr := newTransferManager(t)
	prov := &failOnceProvisioner{recordingProvisioner: recordingProvisioner{mgr: dstMgr}, tenants: deps.Tenants, failOn: "users"}
	onboarding := NewTenantOnboardingService(deps)
	importer := newTenantExportService(t)
	dstStore := NewTenantTransferStore(dstMgr, deps.Tenants, withBackendViews(dstMgr),
		WithTenantImportOnboarding(func() TenantOnboardingServicer { return onboarding }),
		WithTenantDatabaseProvisioner(func() TenantDatabaseProvisioner { return prov }))
	SetTenantTransferStore(importer, dstStore, dstStore)
	opts := ImportTenantOptions{Bundle: bundle, Isolation: tenant.IsolationPrefix, FirstAdmin: importAdminRequest(t)}

	_, err := importer.ImportTenantBundle(ctx, opts)
	if !errors.Is(err, errInjectedCreate) {
		t.Fatalf("ImportTenantBundle = %v, want the injected create failure", err)
	}
	var importErr *TenantImportError
	if !errors.As(err, &importErr) || importErr.Database != "users" {
		t.Fatalf("ImportTenantBundle = %v, want a TenantImportError naming users", err)
	}
	for i, st := range prov.statuses {
		if st != tenant.StatusProvisioning {
			t.Fatalf("restore %d saw the tenant %q, want it provisioning until every restore commits", i, st)
		}
	}
	if len(prov.statuses) != 2 {
		t.Fatalf("restores seen = %d, want 2", len(prov.statuses))
	}
	if len(prov.dropped) != 1 || prov.dropped[0] != "orders" {
		t.Fatalf("dropped = %v, want only the database the import created", prov.dropped)
	}
	if _, err := deps.Tenants.GetTenant(ctx, "acme"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("tenant left behind (err=%v)", err)
	}
	if names, _ := dstMgr.TenantDatabases(ctx, "acme"); len(names) != 0 {
		t.Fatalf("databases left behind: %v", names)
	}

	opts.FirstAdmin = importAdminRequest(t)
	imported, err := importer.ImportTenantBundle(ctx, opts)
	if err != nil {
		t.Fatalf("second ImportTenantBundle: %v", err)
	}
	if imported.TenantID != "acme" {
		t.Fatalf("imported = %+v", imported)
	}
	info, err := deps.Tenants.GetTenant(ctx, "acme")
	if err != nil || info.Status != tenant.StatusActive {
		t.Fatalf("imported tenant = %+v (%v), want active", info, err)
	}
	names, _ := dstMgr.TenantDatabases(ctx, "acme")
	sort.Strings(names)
	if len(names) != 2 || names[0] != "orders" || names[1] != "users" {
		t.Fatalf("imported databases = %v, want [orders users]", names)
	}
	if got := readTransferDatabase(t, dstMgr, "acme", "users"); got["u/alice"] != "admin" {
		t.Fatalf("users = %v, want the bundle's pair", got)
	}
}

// TestTenantTransferStore_ImportRefusesWithoutUndo refuses an import, before
// any tenant is created, on a tenant service that cannot undo a create: a
// rollback would otherwise have to delete the tenant, which retires its ID.
func TestTenantTransferStore_ImportRefusesWithoutUndo(t *testing.T) {
	ctx := context.Background()
	srcMgr := newTransferManager(t)
	seedTransferDatabase(t, srcMgr, "acme", "orders", map[string]string{"o/1": "widget"})
	srcTenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix})
	exporter := newTenantExportService(t)
	srcStore := NewTenantTransferStore(srcMgr, srcTenants, withBackendViews(srcMgr))
	SetTenantTransferStore(exporter, srcStore, srcStore)
	exported, err := exporter.ExportTenantBundle(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE6)})
	if err != nil {
		t.Fatalf("ExportTenantBundle: %v", err)
	}

	dstMgr := newTransferManager(t)
	dstTenants := newFakeTransferTenants()
	onboarded := false
	importer := newTenantExportService(t)
	dstStore := NewTenantTransferStore(dstMgr, dstTenants, withBackendViews(dstMgr),
		WithTenantImportOnboarding(func() TenantOnboardingServicer {
			return onboardingFunc(func(context.Context, *OnboardTenantRequest) (*OnboardTenantResult, error) {
				onboarded = true
				return nil, errors.New("onboarding must not run")
			})
		}))
	SetTenantTransferStore(importer, dstStore, dstStore)
	_, err = importer.ImportTenantBundle(ctx, ImportTenantOptions{Bundle: exported.Bundle, Isolation: tenant.IsolationPrefix, FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin"}})
	var undo *TenantImportUndoUnavailableError
	if !errors.As(err, &undo) {
		t.Fatalf("ImportTenantBundle = %v, want a TenantImportUndoUnavailableError", err)
	}
	if onboarded || len(dstTenants.deleted) != 0 {
		t.Fatalf("onboarded=%t deleted=%v, want nothing created and nothing deleted", onboarded, dstTenants.deleted)
	}
}

// TestTenantTransferStore_RefusesSelfManagedDedicatedImport refuses, before
// any tenant is created, an import onto a dedicated rung whose barrier
// would be self-managed: that barrier is created sealed and uninitialised,
// so nothing could be restored into it until its admin initialises it. The
// refusal names the staged import such a tenant needs.
func TestTenantTransferStore_RefusesSelfManagedDedicatedImport(t *testing.T) {
	ctx := context.Background()
	srcMgr := newTransferManager(t)
	seedTransferDatabase(t, srcMgr, "acme", "orders", map[string]string{"o/1": "widget"})
	srcTenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix})
	exporter := newTenantExportService(t)
	srcStore := NewTenantTransferStore(srcMgr, srcTenants, withBackendViews(srcMgr))
	SetTenantTransferStore(exporter, srcStore, srcStore)
	exported, err := exporter.ExportTenantBundle(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE7)})
	if err != nil {
		t.Fatalf("ExportTenantBundle: %v", err)
	}

	for _, iso := range []tenant.IsolationType{tenant.IsolationBarrier, tenant.IsolationVolume, tenant.IsolationRaft} {
		t.Run(string(iso), func(t *testing.T) {
			dstMgr := newTransferManager(t)
			dstTenants := undoingTransferTenants{newFakeTransferTenants()}
			onboarded := 0
			importer := newTenantExportService(t)
			base := fakeTransferOnboarding(dstTenants)
			dstStore := NewTenantTransferStore(dstMgr, dstTenants, withBackendViews(dstMgr), base)
			inner := dstStore.onboarding
			dstStore.onboarding = func() TenantOnboardingServicer {
				return onboardingFunc(func(ctx context.Context, req *OnboardTenantRequest) (*OnboardTenantResult, error) {
					onboarded++
					return inner().OnboardTenant(ctx, req)
				})
			}
			SetTenantTransferStore(importer, dstStore, dstStore)

			_, err := importer.ImportTenantBundle(ctx, ImportTenantOptions{Bundle: exported.Bundle, Isolation: iso,
				FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin"}})
			var selfManaged *TenantImportSelfManagedBarrierError
			if !errors.As(err, &selfManaged) || selfManaged.TenantID != "acme" || selfManaged.Isolation != iso {
				t.Fatalf("ImportTenantBundle = %v, want a TenantImportSelfManagedBarrierError for %s", err, iso)
			}
			if !strings.Contains(err.Error(), "staged import") {
				t.Fatalf("refusal %q does not name the staged import", err)
			}
			if onboarded != 0 {
				t.Fatalf("onboarding ran %d times, want the refusal before any create", onboarded)
			}
			if _, err := dstTenants.GetTenant(ctx, "acme"); !errors.Is(err, tenant.ErrTenantNotFound) {
				t.Fatalf("tenant created (err=%v)", err)
			}

			// With a system-managed barrier the same bundle imports.
			if _, err := importer.ImportTenantBundle(ctx, ImportTenantOptions{Bundle: exported.Bundle, Isolation: iso,
				FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin", BarrierAutoUnseal: true}}); err != nil {
				t.Fatalf("auto-unseal ImportTenantBundle: %v", err)
			}
			if onboarded != 1 {
				t.Fatalf("onboarding ran %d times, want 1", onboarded)
			}
		})
	}
}

// backendViews is a TenantDatabaseViews over each database's own backend
// in a manager, for the store tests that seed and read the backend.
type backendViews struct {
	mgr *database.Manager
}

// MVCCService refuses as a node whose state machine is not MVCC does
// (--sm pebble): the store reads and writes through the KV view instead.
func (v backendViews) MVCCService(string, string) (MVCCKVServicer, error) {
	return nil, &MVCCBackendRequiredError{}
}

func (v backendViews) LeaseService(string, string) (LeaseServicer, error) {
	return nil, &MVCCBackendRequiredError{}
}

func (v backendViews) KVService(tenantID, db string) (KVServicer, error) {
	if db == "" {
		// The tenant's default database: never written in these tests.
		return &backendView{db: nil}, nil
	}
	d, err := v.mgr.GetOwned(db, tenantID)
	if err != nil {
		return nil, err
	}
	return &backendView{db: d}, nil
}

// withBackendViews installs backendViews over mgr on the store.
func withBackendViews(mgr *database.Manager) TenantTransferStoreOption {
	return func(s *TenantTransferStore) { s.SetDatabaseViews(backendViews{mgr: mgr}) }
}

type backendView struct {
	MVCCKVServicer
	db *database.Database
}

func (b *backendView) Put(ctx context.Context, key string, value []byte) error {
	return b.db.Backend().Put(ctx, []byte(key), value)
}

func (b *backendView) Get(ctx context.Context, key string) ([]byte, error) {
	v, err := b.db.Backend().Get(ctx, []byte(key))
	if err != nil || v == nil {
		return nil, &KeyNotFoundError{Key: key}
	}
	return v, nil
}

// SnapshotPairs reads every pair of the backend in one Range: the
// KV-only export path's point-in-time snapshot.
func (b *backendView) SnapshotPairs(ctx context.Context, prefix string, _ SnapshotLimit) ([]*KeyValue, error) {
	if b.db == nil {
		return nil, nil
	}
	kvs, err := b.db.Backend().Range(ctx, []byte(prefix), nil, 0)
	if err != nil {
		return nil, err
	}
	out := make([]*KeyValue, 0, len(kvs))
	for _, kv := range kvs {
		out = append(out, &KeyValue{Key: kv.Key, Value: kv.Value})
	}
	return out, nil
}

func (b *backendView) ListAll(ctx context.Context, prefix string) ([]string, error) {
	if b.db == nil {
		return nil, nil
	}
	kvs, err := b.db.Backend().Range(ctx, []byte{}, nil, 0)
	if err != nil {
		return nil, err
	}
	var keys []string
	for _, kv := range kvs {
		if strings.HasPrefix(string(kv.Key), prefix) {
			keys = append(keys, string(kv.Key))
		}
	}
	sort.Strings(keys)
	return keys, nil
}

func TestTenantTransferStore_RefusesWithoutViews(t *testing.T) {
	ctx := context.Background()
	mgr := newTransferManager(t)
	seedTransferDatabase(t, mgr, "acme", "orders", map[string]string{"k": "v"})
	store := NewTenantTransferStore(mgr, newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix}))
	var refused *TenantTransferViewsNotInstalledError
	if _, err := store.SnapshotTenantDatabase(ctx, "acme", "orders"); !errors.As(err, &refused) {
		t.Fatalf("SnapshotTenantDatabase err = %v, want *TenantTransferViewsNotInstalledError", err)
	}
	empty, err := encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{Backend: database.BackendMemory}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.RestoreTenantDatabase(ctx, "acme", "fresh", empty); !errors.As(err, &refused) {
		t.Fatalf("RestoreTenantDatabase err = %v, want *TenantTransferViewsNotInstalledError", err)
	}
	if names, _ := mgr.TenantDatabases(ctx, "acme"); len(names) != 1 {
		t.Fatalf("a refused restore created a database: %v", names)
	}
}

// TestTenantTransferStore_RestoreRefusesSignedLockRecord imports a snapshot
// that carries a lock record, as one signed before the export refused them
// would: the restore refuses it before creating the database.
func TestTenantTransferStore_RestoreRefusesSignedLockRecord(t *testing.T) {
	ctx := context.Background()
	mgr := newTransferManager(t)
	tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix})
	store := NewTenantTransferStore(mgr, tenants, withBackendViews(mgr))
	snap, err := encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{Backend: database.BackendMemory}, []tenantDatabasePair{
		{Key: []byte("k"), Value: []byte("v")},
		{Key: []byte(lock.RecordKey("jobs/nightly")), Value: []byte("{}")},
	})
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	var refused *TenantDatabaseLiveLockError
	if err := store.RestoreTenantDatabase(ctx, "acme", "orders", snap); !errors.As(err, &refused) || refused.Lock != "jobs/nightly" {
		t.Fatalf("RestoreTenantDatabase = %v, want *TenantDatabaseLiveLockError naming jobs/nightly", err)
	}
	if names, _ := mgr.TenantDatabases(ctx, "acme"); len(names) != 0 {
		t.Fatalf("a refused restore created a database: %v", names)
	}
}

// vanishingView lists a key its Get then reports missing (a delete between
// the listing and the read), and offers no point-in-time snapshot.
type vanishingView struct{ KVServicer }

func (v *vanishingView) ListAll(context.Context, string) ([]string, error) {
	return []string{"a", "gone"}, nil
}

func (v *vanishingView) Get(_ context.Context, key string) ([]byte, error) {
	if key == "gone" {
		return nil, &KeyNotFoundError{Key: key}
	}
	return []byte("1"), nil
}

type vanishingViews struct{}

func (vanishingViews) MVCCService(string, string) (MVCCKVServicer, error) {
	return nil, &MVCCBackendRequiredError{}
}

func (vanishingViews) LeaseService(string, string) (LeaseServicer, error) {
	return nil, &MVCCBackendRequiredError{}
}

func (vanishingViews) KVService(string, string) (KVServicer, error) {
	return &vanishingView{}, nil
}

// TestTenantTransferStore_KVViewWithoutSnapshotRefusesExport exports a
// database through a KV-only view that can only list and then read key by
// key: the export is refused (a listing and per-key reads could seal
// values that never coexisted), never sealed from those reads.
func TestTenantTransferStore_KVViewWithoutSnapshotRefusesExport(t *testing.T) {
	mgr := newTransferManager(t)
	seedTransferDatabase(t, mgr, "acme", "orders", nil)
	store := NewTenantTransferStore(mgr, newFakeTransferTenants())
	store.SetDatabaseViews(vanishingViews{})
	_, err := store.SnapshotTenantDatabase(context.Background(), "acme", "orders")
	var unsupported *TenantDatabaseSnapshotUnsupportedError
	if !errors.As(err, &unsupported) || unsupported.TenantID != "acme" || unsupported.Database != "orders" {
		t.Fatalf("err = %v, want *TenantDatabaseSnapshotUnsupportedError for acme/orders", err)
	}
}

// kvOnlyFakeViews serves fakeDatabaseViews' databases as a node whose
// state machine is not MVCC does: the MVCC handle refuses, and the export
// reads the KV view's point-in-time snapshot.
type kvOnlyFakeViews struct{ *fakeDatabaseViews }

func (kvOnlyFakeViews) MVCCService(string, string) (MVCCKVServicer, error) {
	return nil, &MVCCBackendRequiredError{}
}

// TestTenantTransferStore_KVSnapshotKeepsLeases exports, through a KV-only
// view, a key attached to a lease: the snapshot records the key's lease
// and the lease's granted and remaining TTL, so restore attaches it to a
// lease rather than making it permanent; a lease gone by the time its TTL
// is read fails the snapshot as changed.
func TestTenantTransferStore_KVSnapshotKeepsLeases(t *testing.T) {
	ctx := context.Background()
	views := newFakeDatabaseViews()
	mgr := newTransferManager(t)
	seedTransferDatabase(t, mgr, "acme", "orders", nil)
	store := NewTenantTransferStore(mgr, newFakeTransferTenants())
	store.SetDatabaseViews(kvOnlyFakeViews{views})
	view := views.view("acme", "orders")
	l, err := fakeLeases{views: views}.Grant(ctx, 45)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := view.PutWithLease(ctx, "session", []byte("s"), l.ID); err != nil {
		t.Fatal(err)
	}
	if err := view.Put(ctx, "durable", []byte("d")); err != nil {
		t.Fatal(err)
	}
	views.age(l.ID, 5)
	pairs, leases, err := store.snapshotPairs(ctx, "acme", "orders")
	if err != nil {
		t.Fatalf("snapshotPairs: %v", err)
	}
	if len(pairs) != 2 || string(pairs[1].Key) != "session" || pairs[1].Lease != l.ID || pairs[0].Lease != 0 {
		t.Fatalf("pairs = %+v, want durable unleased and session on lease %d", pairs, l.ID)
	}
	if got := leases[l.ID]; got.Granted != 45 || got.Remaining != 5 {
		t.Fatalf("lease %d = %+v, want granted 45, remaining 5", l.ID, got)
	}
	// The lease ends between the snapshot read and its TTL lookup: the
	// key is still in the snapshot, its lease is not.
	views.mu.Lock()
	delete(views.leases, l.ID)
	views.mu.Unlock()
	var changed *TenantDatabaseChangedError
	if _, _, err := store.snapshotPairs(ctx, "acme", "orders"); !errors.As(err, &changed) {
		t.Fatalf("snapshot after the lease expired: err = %v, want *TenantDatabaseChangedError", err)
	}
}

// snapshotThroughFake reads acme/orders from views after seed puts its
// pairs through the database's view.
func snapshotThroughFake(t *testing.T, views *fakeDatabaseViews, seed func(view *fakeDatabaseView)) ([]byte, error) {
	t.Helper()
	mgr := newTransferManager(t)
	seedTransferDatabase(t, mgr, "acme", "orders", nil)
	store := NewTenantTransferStore(mgr, newFakeTransferTenants())
	store.SetDatabaseViews(views)
	seed(views.view("acme", "orders"))
	return store.SnapshotTenantDatabase(context.Background(), "acme", "orders")
}

// TestTenantTransferStore_SnapshotBudgetHoldsWithoutShardBound reads, at
// one revision, a database many pages long through a view that pages but
// ignores WithMaxResultBytes, as the production MVCC service does: under a
// small budget the read is refused having held no more than a page, and
// with room for it every pair is read, across pages, in order.
func TestTenantTransferStore_SnapshotBudgetHoldsWithoutShardBound(t *testing.T) {
	ctx := context.Background()
	views := newFakeDatabaseViews()
	views.pageOnly = true
	mgr := newTransferManager(t)
	seedTransferDatabase(t, mgr, "acme", "orders", nil)
	store := NewTenantTransferStore(mgr, newFakeTransferTenants())
	store.SetDatabaseViews(views)
	view := views.view("acme", "orders")
	const keys = 3*tenantSnapshotPageKeys + 7
	for i := range keys {
		if err := view.Put(ctx, fmt.Sprintf("k%05d", i), bytes.Repeat([]byte("x"), 10)); err != nil {
			t.Fatal(err)
		}
	}
	var tooLarge *RangeResultTooLargeError
	if _, err := store.SnapshotTenantDatabase(withTenantSnapshotBudget(ctx, 100), "acme", "orders"); !errors.As(err, &tooLarge) || tooLarge.Limit != 100 {
		t.Fatalf("snapshot over budget: err = %v, want *RangeResultTooLargeError at 100", err)
	}
	if views.largestRange > tenantSnapshotPageKeys+1 {
		t.Fatalf("a range held %d keys, want at most one page (%d)", views.largestRange, tenantSnapshotPageKeys+1)
	}
	pairs, _, err := store.snapshotPairs(withTenantSnapshotBudget(ctx, 1<<20), "acme", "orders")
	if err != nil {
		t.Fatalf("snapshot within budget: %v", err)
	}
	if len(pairs) != keys {
		t.Fatalf("snapshot read %d pairs, want %d", len(pairs), keys)
	}
	for i, p := range pairs {
		if want := fmt.Sprintf("k%05d", i); string(p.Key) != want || len(p.Value) != 10 {
			t.Fatalf("pair %d = %q (%d bytes), want %q with its value", i, p.Key, len(p.Value), want)
		}
	}
}

// TestTenantTransferStore_SnapshotStopsAtTheBudget reads a database whose
// pairs take 104 bytes: under a 50-byte budget the read fails with
// *RangeResultTooLargeError instead of returning the database whole, on
// the MVCC path and the KV-only one; with room for it the read succeeds.
func TestTenantTransferStore_SnapshotStopsAtTheBudget(t *testing.T) {
	ctx := context.Background()
	views := newFakeDatabaseViews()
	mgr := newTransferManager(t)
	seedTransferDatabase(t, mgr, "acme", "orders", nil)
	store := NewTenantTransferStore(mgr, newFakeTransferTenants())
	store.SetDatabaseViews(views)
	view := views.view("acme", "orders")
	for _, key := range []string{"a", "b"} {
		if err := view.Put(ctx, key, bytes.Repeat([]byte("x"), 51)); err != nil {
			t.Fatal(err)
		}
	}
	var tooLarge *RangeResultTooLargeError
	if _, err := store.SnapshotTenantDatabase(withTenantSnapshotBudget(ctx, 50), "acme", "orders"); !errors.As(err, &tooLarge) || tooLarge.Limit != 50 {
		t.Fatalf("MVCC snapshot over budget: err = %v, want *RangeResultTooLargeError at 50", err)
	}
	if _, err := store.SnapshotTenantDatabase(withTenantSnapshotBudget(ctx, 0), "acme", "orders"); !errors.As(err, &tooLarge) {
		t.Fatalf("MVCC snapshot with no budget left: err = %v, want *RangeResultTooLargeError", err)
	}
	if _, err := store.SnapshotTenantDatabase(withTenantSnapshotBudget(ctx, 104), "acme", "orders"); err != nil {
		t.Fatalf("MVCC snapshot within budget: %v", err)
	}
	if _, err := snapshotKVPairs(ctx, view, "acme", "orders", 50, true); !errors.As(err, &tooLarge) || tooLarge.Read != 52 {
		t.Fatalf("KV snapshot over budget: err = %v, want *RangeResultTooLargeError after 52 bytes", err)
	}
	if pairs, err := snapshotKVPairs(ctx, view, "acme", "orders", 104, true); err != nil || len(pairs) != 2 {
		t.Fatalf("KV snapshot within budget = %d pairs, %v; want 2", len(pairs), err)
	}
}

// TestTenantTransferStore_SnapshotIsOnePointInTime updates two keys
// together while the snapshot is being read: the snapshot holds both old
// values, never one old and one new.
func TestTenantTransferStore_SnapshotIsOnePointInTime(t *testing.T) {
	ctx := context.Background()
	views := newFakeDatabaseViews()
	data, err := snapshotThroughFake(t, views, func(view *fakeDatabaseView) {
		for _, k := range []string{"a", "b"} {
			if err := view.Put(ctx, k, []byte("old")); err != nil {
				t.Fatal(err)
			}
		}
		views.onRevision = func() {
			for _, k := range []string{"a", "b"} {
				if err := view.Put(ctx, k, []byte("new")); err != nil {
					t.Error(err)
				}
			}
		}
	})
	if err != nil {
		t.Fatalf("SnapshotTenantDatabase: %v", err)
	}
	_, pairs, err := decodeTenantDatabaseSnapshot(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(pairs) != 2 || string(pairs[0].Value) != "old" || string(pairs[1].Value) != "old" {
		t.Fatalf("snapshot = %+v, want both keys at their old value", pairs)
	}
}

// TestTenantTransferStore_SnapshotOfCompactedRevisionFails fails the
// export when its pinned revision is compacted under the read.
func TestTenantTransferStore_SnapshotOfCompactedRevisionFails(t *testing.T) {
	views := newFakeDatabaseViews()
	_, err := snapshotThroughFake(t, views, func(view *fakeDatabaseView) {
		if err := view.Put(context.Background(), "a", []byte("1")); err != nil {
			t.Fatal(err)
		}
		views.onRevision = func() {
			views.mu.Lock()
			views.compacted = views.rev + 1
			views.mu.Unlock()
		}
	})
	var compacted *RevisionCompactedError
	if !errors.As(err, &compacted) {
		t.Fatalf("err = %v, want *RevisionCompactedError", err)
	}
}

// TestTenantTransferStore_ImportedLeasedKeyExpires exports a key attached
// to a lease and imports it: the imported key is attached to a lease
// granted the source's TTL, which a renewal restores in full, and is gone
// once that lease expires. A key with
// no lease is still there.
func TestTenantTransferStore_ImportedLeasedKeyExpires(t *testing.T) {
	ctx := context.Background()
	src := newFakeDatabaseViews()
	data, err := snapshotThroughFake(t, src, func(view *fakeDatabaseView) {
		l, err := fakeLeases{views: src}.Grant(ctx, 45)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := view.PutWithLease(ctx, "session", []byte("s"), l.ID); err != nil {
			t.Fatal(err)
		}
		if err := view.Put(ctx, "durable", []byte("d")); err != nil {
			t.Fatal(err)
		}
		// The export finds the lease 40 of its 45 seconds in.
		src.age(l.ID, 5)
	})
	if err != nil {
		t.Fatalf("SnapshotTenantDatabase: %v", err)
	}

	dst := newFakeDatabaseViews()
	dstMgr := newTransferManager(t)
	tenants := undoingTransferTenants{newFakeTransferTenants()}
	store := NewTenantTransferStore(dstMgr, tenants, fakeTransferOnboarding(tenants))
	store.SetDatabaseViews(dst)
	if _, err := store.CreateImportedTenant(ctx, "acme", "Acme", tenant.IsolationPrefix, &OnboardTenantRequest{AdminUsername: "admin"}, nil, nil); err != nil {
		t.Fatalf("CreateImportedTenant: %v", err)
	}
	if err := store.RestoreTenantDatabase(ctx, "acme", "orders", data); err != nil {
		t.Fatalf("RestoreTenantDatabase: %v", err)
	}
	view := dst.view("acme", "orders")
	kvs, _, _, err := view.Range(ctx, []byte("session"), nil)
	if err != nil || len(kvs) != 1 || kvs[0].LeaseID == 0 {
		t.Fatalf("imported leased key = %+v, %v; want one key attached to a lease", kvs, err)
	}
	if l, err := (fakeLeases{views: dst}).TimeToLive(ctx, kvs[0].LeaseID); err != nil || l.GrantedTTL != 45 || l.RemainingTTL > 45 || l.RemainingTTL < 5 {
		t.Fatalf("imported lease = %+v, %v; want granted 45s, 5..45s remaining", l, err)
	}
	// A client renewing at its old interval gets the lease's whole 45s,
	// not the 5s it had left at the export.
	dst.age(kvs[0].LeaseID, 1)
	if l, err := (fakeLeases{views: dst}).KeepAlive(ctx, kvs[0].LeaseID); err != nil || l.RemainingTTL != 45 {
		t.Fatalf("renewed imported lease = %+v, %v; want 45s remaining", l, err)
	}
	dst.expire(kvs[0].LeaseID)
	if _, err := view.Get(ctx, "session"); err == nil {
		t.Fatal("the imported leased key outlived its lease")
	}
	if v, err := view.Get(ctx, "durable"); err != nil || string(v) != "d" {
		t.Fatalf("unleased key = %q, %v", v, err)
	}
}

// TestTenantTransferStore_FailedImportRevokesItsLeases fails the second of
// two lease grants: the first is revoked, not left to its TTL. A restore
// that succeeded and is then rolled back by DropImportedDatabases revokes
// the leases it granted as well.
func TestTenantTransferStore_FailedImportRevokesItsLeases(t *testing.T) {
	ctx := context.Background()
	src := newFakeDatabaseViews()
	data, err := snapshotThroughFake(t, src, func(view *fakeDatabaseView) {
		for _, key := range []string{"a", "b"} {
			l, err := fakeLeases{views: src}.Grant(ctx, 30)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := view.PutWithLease(ctx, key, []byte(key), l.ID); err != nil {
				t.Fatal(err)
			}
		}
	})
	if err != nil {
		t.Fatalf("SnapshotTenantDatabase: %v", err)
	}
	newStore := func(dst *fakeDatabaseViews) *TenantTransferStore {
		t.Helper()
		dstMgr := newTransferManager(t)
		tenants := undoingTransferTenants{newFakeTransferTenants()}
		store := NewTenantTransferStore(dstMgr, tenants, fakeTransferOnboarding(tenants))
		store.SetDatabaseViews(dst)
		if _, err := store.CreateImportedTenant(ctx, "acme", "Acme", tenant.IsolationPrefix, &OnboardTenantRequest{AdminUsername: "admin"}, nil, nil); err != nil {
			t.Fatalf("CreateImportedTenant: %v", err)
		}
		return store
	}

	dst := newFakeDatabaseViews()
	dst.grantsLeft = 1
	if err := newStore(dst).RestoreTenantDatabase(ctx, "acme", "orders", data); !errors.Is(err, errFakeGrant) {
		t.Fatalf("RestoreTenantDatabase with a failed grant = %v; want errFakeGrant", err)
	}
	if len(dst.leases) != 0 || len(dst.revoked) != 1 {
		t.Fatalf("after a partial grant failure: leases %v, revoked %v; want none left, one revoked", dst.leases, dst.revoked)
	}

	dst = newFakeDatabaseViews()
	store := newStore(dst)
	if err := store.RestoreTenantDatabase(ctx, "acme", "orders", data); err != nil {
		t.Fatalf("RestoreTenantDatabase: %v", err)
	}
	if len(dst.leases) != 2 {
		t.Fatalf("imported leases = %v; want 2", dst.leases)
	}
	if err := store.DropImportedDatabases(ctx, "acme", []string{"orders"}); err != nil {
		t.Fatalf("DropImportedDatabases: %v", err)
	}
	if len(dst.leases) != 0 || len(dst.revoked) != 2 {
		t.Fatalf("after the rollback: leases %v, revoked %v; want none left, both revoked", dst.leases, dst.revoked)
	}
}

// TestTenantTransferStore_CrashCleanupRevokesItsLeases drops a database an
// interrupted import left, as the tenant reconcile does: the leases its
// restore granted are revoked before the drop, as a rollback's are.
func TestTenantTransferStore_CrashCleanupRevokesItsLeases(t *testing.T) {
	ctx := context.Background()
	src := newFakeDatabaseViews()
	data, err := snapshotThroughFake(t, src, func(view *fakeDatabaseView) {
		l, err := fakeLeases{views: src}.Grant(ctx, 30)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := view.PutWithLease(ctx, "a", []byte("a"), l.ID); err != nil {
			t.Fatal(err)
		}
	})
	if err != nil {
		t.Fatalf("SnapshotTenantDatabase: %v", err)
	}
	dst := newFakeDatabaseViews()
	tenants := undoingTransferTenants{newFakeTransferTenants()}
	store := NewTenantTransferStore(newTransferManager(t), tenants, fakeTransferOnboarding(tenants))
	store.SetDatabaseViews(dst)
	if _, err := store.CreateImportedTenant(ctx, "acme", "Acme", tenant.IsolationPrefix, &OnboardTenantRequest{AdminUsername: "admin"}, nil, nil); err != nil {
		t.Fatalf("CreateImportedTenant: %v", err)
	}
	if err := store.RestoreTenantDatabase(ctx, "acme", "orders", data); err != nil {
		t.Fatalf("RestoreTenantDatabase: %v", err)
	}
	if err := store.DropProvisioningDatabase(ctx, "acme", "orders"); err != nil {
		t.Fatalf("DropProvisioningDatabase: %v", err)
	}
	if len(dst.leases) != 0 || len(dst.revoked) != 1 {
		t.Fatalf("after the crash cleanup: leases %v, revoked %v; want none left, one revoked", dst.leases, dst.revoked)
	}
}

// TestTenantTransferStore_ProvisioningImplicitDatabases reports the implicit
// default database an interrupted import wrote into, which has no catalog
// record, and the crash cleanup clears it.
func TestTenantTransferStore_ProvisioningImplicitDatabases(t *testing.T) {
	ctx := context.Background()
	views := newFakeDatabaseViews()
	store := NewTenantTransferStore(newTransferManager(t), newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix}))
	store.SetDatabaseViews(views)
	if names, err := store.ProvisioningImplicitDatabases(ctx, "acme"); err != nil || len(names) != 0 {
		t.Fatalf("ProvisioningImplicitDatabases before the restore = %v, %v; want none", names, err)
	}
	snap, err := encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{ImplicitDefault: true}, []tenantDatabasePair{{Key: []byte("k"), Value: []byte("v")}})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.RestoreTenantDatabase(ctx, "acme", tenant.DefaultDatabase, snap); err != nil {
		t.Fatalf("RestoreTenantDatabase: %v", err)
	}
	if names, err := store.ProvisioningImplicitDatabases(ctx, "acme"); err != nil || len(names) != 1 || names[0] != tenant.DefaultDatabase {
		t.Fatalf("ProvisioningImplicitDatabases = %v, %v; want [%s]", names, err, tenant.DefaultDatabase)
	}
	if err := store.DropProvisioningDatabase(ctx, "acme", tenant.DefaultDatabase); err != nil {
		t.Fatalf("DropProvisioningDatabase: %v", err)
	}
	if got := readThroughView(t, views, "acme", tenant.DefaultDatabase); len(got) != 0 {
		t.Fatalf("the implicit default database after the cleanup = %v, want empty", got)
	}
}

// TestTenantTransferStore_ProvisioningImplicitDatabasesSkipsRaft: a
// raft-isolated tenant has no implicit database, and the crash cleanup of
// one never probes the default's empty name, which has no placement.
func TestTenantTransferStore_ProvisioningImplicitDatabasesSkipsRaft(t *testing.T) {
	ctx := context.Background()
	views := newFakeDatabaseViews()
	views.raft["acme"] = true
	store := NewTenantTransferStore(newTransferManager(t), newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationRaft}))
	store.SetDatabaseViews(views)
	names, err := store.ProvisioningImplicitDatabases(ctx, "acme")
	if err != nil || len(names) != 0 {
		t.Fatalf("ProvisioningImplicitDatabases of a raft tenant = %v, %v; want none and no error", names, err)
	}
}

// TestTenantTransferStore_ProvisioningCleanupNeedsTheLeaseInventory: the
// crash cleanup never takes an absent inventory for an empty one. Without
// the data-plane views (a boot reconcile ahead of SetTenantTransferViews)
// neither the implicit databases nor a database's leases can be listed, so
// both refuse rather than let the tenant be undone over live leases; and
// an implicit database whose import granted a lease before writing its
// first key is reported, so its lease is revoked.
func TestTenantTransferStore_ProvisioningCleanupNeedsTheLeaseInventory(t *testing.T) {
	ctx := context.Background()
	tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix})
	bare := NewTenantTransferStore(newTransferManager(t), tenants)
	var notInstalled *TenantTransferViewsNotInstalledError
	if names, err := bare.ProvisioningImplicitDatabases(ctx, "acme"); !errors.As(err, &notInstalled) {
		t.Fatalf("ProvisioningImplicitDatabases without views = %v, %v; want TenantTransferViewsNotInstalledError", names, err)
	}
	if err := bare.DropProvisioningDatabase(ctx, "acme", tenant.DefaultDatabase); !errors.As(err, &notInstalled) {
		t.Fatalf("DropProvisioningDatabase without views = %v; want TenantTransferViewsNotInstalledError", err)
	}

	views := newFakeDatabaseViews()
	store := NewTenantTransferStore(newTransferManager(t), tenants)
	store.SetDatabaseViews(views)
	// The restore records its import incarnation before its first grant.
	if err := store.markImportIncarnation(tenant.WithTenantID(ctx, "acme"), "acme", tenant.DefaultDatabase); err != nil {
		t.Fatal(err)
	}
	if _, err := (fakeLeases{views: views}).Grant(ctx, 30); err != nil {
		t.Fatal(err)
	}
	names, err := store.ProvisioningImplicitDatabases(ctx, "acme")
	if err != nil || !slices.Contains(names, tenant.DefaultDatabase) {
		t.Fatalf("ProvisioningImplicitDatabases with only a lease = %v, %v; want %q listed", names, err, tenant.DefaultDatabase)
	}
	if err := store.DropProvisioningDatabase(ctx, "acme", tenant.DefaultDatabase); err != nil {
		t.Fatalf("DropProvisioningDatabase: %v", err)
	}
	if len(views.leases) != 0 || len(views.revoked) != 1 {
		t.Fatalf("after the cleanup: leases %v, revoked %v; want none left, one revoked", views.leases, views.revoked)
	}
}

// fencedDatabases answers every GetOwned as a database fenced for its drop
// and records the drops it is asked for.
type fencedDatabases struct {
	TenantTransferDatabases
	dropped []string
}

func (f *fencedDatabases) GetOwned(name, tenantID string) (*database.Database, error) {
	return nil, &database.DroppingError{Name: name, TenantID: tenantID}
}

func (f *fencedDatabases) DropForTenant(_ context.Context, name string) error {
	f.dropped = append(f.dropped, name)
	return nil
}

// fencedLeaseViews refuses the lease view of every database, as the
// registry does for one fenced for its drop.
type fencedLeaseViews struct {
	*fakeDatabaseViews
}

func (fencedLeaseViews) LeaseService(tenantID, name string) (LeaseServicer, error) {
	return nil, &database.DroppingError{Name: name, TenantID: tenantID}
}

// TestTenantTransferStore_CleanupResumesAFencedDrop: a database whose drop
// was fenced (by a cleanup that revoked its leases, then stopped) is
// dropped by the next cleanup, which does not stop at the lease view the
// registry refuses for a fenced database.
func TestTenantTransferStore_CleanupResumesAFencedDrop(t *testing.T) {
	ctx := context.Background()
	tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix})
	dbs := &fencedDatabases{TenantTransferDatabases: newTransferManager(t)}
	store := NewTenantTransferStore(dbs, tenants)
	store.SetDatabaseViews(fencedLeaseViews{newFakeDatabaseViews()})
	if err := store.DropProvisioningDatabase(ctx, "acme", "orders"); err != nil {
		t.Fatalf("DropProvisioningDatabase of a fenced database: %v", err)
	}
	if err := store.DropImportedDatabases(ctx, "acme", []string{"ledger"}); err != nil {
		t.Fatalf("DropImportedDatabases of a fenced database: %v", err)
	}
	if !slices.Equal(dbs.dropped, []string{"orders", "ledger"}) {
		t.Fatalf("drops resumed = %v; want [orders ledger]", dbs.dropped)
	}
}

// placementFencedDatabases records drops of a catalog record that is not
// fenced, as a Raft-isolated database's is while its drop has marked only
// the replicated placement dropping.
type placementFencedDatabases struct {
	TenantTransferDatabases
	dropped []string
}

func (f *placementFencedDatabases) GetOwned(string, string) (*database.Database, error) {
	return nil, nil
}

func (f *placementFencedDatabases) DropForTenant(_ context.Context, name string) error {
	f.dropped = append(f.dropped, name)
	return nil
}

// TestTenantTransferStore_CleanupResumesAPlacementFencedDrop: a
// Raft-isolated database whose drop marked its placement dropping (after
// revoking its leases) and then stopped has an unfenced catalog record but
// a lease view the registry refuses. The next cleanup resumes the drop
// instead of failing on the lease view on every pass.
func TestTenantTransferStore_CleanupResumesAPlacementFencedDrop(t *testing.T) {
	ctx := context.Background()
	tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationRaft})
	dbs := &placementFencedDatabases{TenantTransferDatabases: newTransferManager(t)}
	store := NewTenantTransferStore(dbs, tenants)
	store.SetDatabaseViews(fencedLeaseViews{newFakeDatabaseViews()})
	if err := store.DropProvisioningDatabase(ctx, "acme", "orders"); err != nil {
		t.Fatalf("DropProvisioningDatabase of a placement-fenced database: %v", err)
	}
	if err := store.DropImportedDatabases(ctx, "acme", []string{"ledger"}); err != nil {
		t.Fatalf("DropImportedDatabases of a placement-fenced database: %v", err)
	}
	if !slices.Equal(dbs.dropped, []string{"orders", "ledger"}) {
		t.Fatalf("drops resumed = %v; want [orders ledger]", dbs.dropped)
	}
}

// revokeFailingViews serves lease views whose every Revoke fails.
type revokeFailingViews struct {
	*fakeDatabaseViews
}

var errFakeRevoke = errors.New("lease revoke: no leader")

type revokeFailingLeases struct {
	LeaseServicer
}

func (revokeFailingLeases) Revoke(context.Context, int64) error { return errFakeRevoke }

func (v revokeFailingViews) LeaseService(tenantID, name string) (LeaseServicer, error) {
	l, err := v.fakeDatabaseViews.LeaseService(tenantID, name)
	if err != nil {
		return nil, err
	}
	return revokeFailingLeases{l}, nil
}

// recordingDropDatabases records every drop and passes it on.
type recordingDropDatabases struct {
	TenantTransferDatabases
	dropped []string
}

func (r *recordingDropDatabases) DropForTenant(ctx context.Context, name string) error {
	r.dropped = append(r.dropped, name)
	return r.TenantTransferDatabases.DropForTenant(ctx, name)
}

// TestTenantTransferStore_RestoreKeepsADatabaseWhoseLeasesSurvive: a
// restore that fails and cannot revoke the leases it granted does not drop
// its database. A drop fences it, and a fenced database's drop is resumed
// without a revoke, so the leases would stay live; unfenced, the
// provisioning reconcile revokes them before it drops.
func TestTenantTransferStore_RestoreKeepsADatabaseWhoseLeasesSurvive(t *testing.T) {
	ctx := context.Background()
	views := newFakeDatabaseViews()
	views.grantsLeft = 1
	tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix})
	dbs := &recordingDropDatabases{TenantTransferDatabases: newTransferManager(t)}
	store := NewTenantTransferStore(dbs, tenants)
	store.SetDatabaseViews(revokeFailingViews{views})
	snap, err := encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{Backend: database.BackendMemory, Leases: map[int64]tenantSnapshotLease{
		1: {Granted: 60, Remaining: 60}, 2: {Granted: 60, Remaining: 60},
	}}, []tenantDatabasePair{{Key: []byte("a"), Value: []byte("v"), Lease: 1}, {Key: []byte("b"), Value: []byte("v"), Lease: 2}})
	if err != nil {
		t.Fatal(err)
	}
	err = store.RestoreTenantDatabase(ctx, "acme", "orders", snap)
	var rollback *TenantImportRollbackError
	if !errors.As(err, &rollback) || !errors.Is(err, errFakeRevoke) {
		t.Fatalf("RestoreTenantDatabase = %v; want the failed revoke reported", err)
	}
	if len(dbs.dropped) != 0 {
		t.Fatalf("drops = %v; want the database kept unfenced with its leases listable", dbs.dropped)
	}
}

// failingLookupDatabases answers every GetOwned with a transient error.
type failingLookupDatabases struct {
	TenantTransferDatabases
}

var errFakeCatalogLookup = errors.New("catalog: lookup timed out")

func (failingLookupDatabases) GetOwned(string, string) (*database.Database, error) {
	return nil, errFakeCatalogLookup
}

// TestTenantTransferStore_CrashCleanupPropagatesLookupFailure: a catalog
// lookup that fails for any reason but a typed absence is not proof that
// the database is implicit. The cleanup returns the failure and deletes no
// key, so it never clears a catalogued database's content and leaves its
// record behind.
func TestTenantTransferStore_CrashCleanupPropagatesLookupFailure(t *testing.T) {
	ctx := context.Background()
	views := newFakeDatabaseViews()
	tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix})
	store := NewTenantTransferStore(newTransferManager(t), tenants)
	store.SetDatabaseViews(views)
	snap, err := encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{ImplicitDefault: true}, []tenantDatabasePair{{Key: []byte("k"), Value: []byte("v")}})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.RestoreTenantDatabase(ctx, "acme", tenant.DefaultDatabase, snap); err != nil {
		t.Fatalf("RestoreTenantDatabase: %v", err)
	}
	failing := NewTenantTransferStore(failingLookupDatabases{newTransferManager(t)}, tenants)
	failing.SetDatabaseViews(views)
	if err := failing.DropProvisioningDatabase(ctx, "acme", tenant.DefaultDatabase); !errors.Is(err, errFakeCatalogLookup) {
		t.Fatalf("DropProvisioningDatabase with a failing lookup = %v; want the lookup failure", err)
	}
	if err := failing.DropImportedDatabases(ctx, "acme", []string{tenant.DefaultDatabase}); !errors.Is(err, errFakeCatalogLookup) {
		t.Fatalf("DropImportedDatabases with a failing lookup = %v; want the lookup failure", err)
	}
	if got := readThroughView(t, views, "acme", tenant.DefaultDatabase); got["k"] != "v" || got[tenantImportIncarnationKey] == "" {
		t.Fatalf("the database after a failed lookup = %v; want its key and import incarnation kept", got)
	}
}

// TestTenantTransferStore_KVOnlyViewRoundTrip exports and imports through
// a node whose state machine is not MVCC (--sm pebble): the store reads
// and writes through the KV view.
func TestTenantTransferStore_KVOnlyViewRoundTrip(t *testing.T) {
	ctx := context.Background()
	srcMgr := newTransferManager(t)
	seedTransferDatabase(t, srcMgr, "acme", "orders", map[string]string{"k1": "v1", "k2": "v2"})
	src := NewTenantTransferStore(srcMgr, newFakeTransferTenants(), withBackendViews(srcMgr))
	data, err := src.SnapshotTenantDatabase(ctx, "acme", "orders")
	if err != nil {
		t.Fatalf("SnapshotTenantDatabase: %v", err)
	}
	dstMgr := newTransferManager(t)
	tenants := undoingTransferTenants{newFakeTransferTenants()}
	dst := NewTenantTransferStore(dstMgr, tenants, withBackendViews(dstMgr), fakeTransferOnboarding(tenants))
	if _, err := dst.CreateImportedTenant(ctx, "acme", "Acme", tenant.IsolationPrefix, &OnboardTenantRequest{AdminUsername: "admin"}, nil, nil); err != nil {
		t.Fatalf("CreateImportedTenant: %v", err)
	}
	if err := dst.RestoreTenantDatabase(ctx, "acme", "orders", data); err != nil {
		t.Fatalf("RestoreTenantDatabase: %v", err)
	}
	d, err := dstMgr.GetOwned("orders", "acme")
	if err != nil {
		t.Fatal(err)
	}
	for k, want := range map[string]string{"k1": "v1", "k2": "v2"} {
		if v, err := d.Backend().Get(ctx, []byte(k)); err != nil || string(v) != want {
			t.Fatalf("%s = %q, %v; want %q", k, v, err, want)
		}
	}
}

// sharedSQLViews are fake data-plane views that, as the server's registry
// does with a SQL surface, serve the default SQL database "qrdb" to every
// tenant without a catalog record.
type sharedSQLViews struct {
	*fakeDatabaseViews
}

func (sharedSQLViews) SharedDatabaseNames(context.Context, string) ([]string, error) {
	return []string{"qrdb"}, nil
}

// Delete writes a tombstone version of key, as the store's delete does.
func (f *fakeDatabaseView) Delete(_ context.Context, key string) error {
	f.views.mu.Lock()
	defer f.views.mu.Unlock()
	f.views.rev++
	k := f.prefix + key
	f.views.stores[f.store][k] = append(f.views.stores[f.store][k], fakeVersion{rev: f.views.rev, deleted: true})
	return nil
}

// CompareAndDelete deletes key only while it holds expected. A guard the
// context carries (WriteGuard) is not evaluated: the apply-time refusal is
// the state machine's, proved through a real one in pkg/server.
func (f *fakeDatabaseView) CompareAndDelete(_ context.Context, key string, expected []byte) (bool, error) {
	f.views.mu.Lock()
	defer f.views.mu.Unlock()
	k := f.prefix + key
	ver, ok := f.at(k, f.views.rev)
	if !ok || !bytes.Equal(ver.value, expected) {
		return false, nil
	}
	f.views.rev++
	f.views.stores[f.store][k] = append(f.views.stores[f.store][k], fakeVersion{rev: f.views.rev, deleted: true})
	return true, nil
}

// TestTenantTransferStore_SharedSQLDefaultDatabaseRoundTrip: a table a
// MySQL or PostgreSQL client creates through its default connection lands
// in the shared default SQL database, which the tenant owns no catalog
// record of. The export carries it, and the import writes it back without
// creating a record.
func TestTenantTransferStore_SharedSQLDefaultDatabaseRoundTrip(t *testing.T) {
	ctx := context.Background()
	srcViews := sharedSQLViews{newFakeDatabaseViews()}
	sqlRows := map[string]string{"t/users/1": "ada", "t/users/2": "grace"}
	orders := map[string]string{"o/1": "widget"}
	putThroughView(t, srcViews.fakeDatabaseViews, "acme", "qrdb", sqlRows)
	putThroughView(t, srcViews.fakeDatabaseViews, "acme", "orders", orders)
	exported, err := exportAcmeViews(t, srcViews, "orders")
	if err != nil {
		t.Fatalf("ExportTenantBundle: %v", err)
	}
	if got := exported.Databases; len(got) != 2 || got[0] != "orders" || got[1] != "qrdb" {
		t.Fatalf("exported databases = %v, want [orders qrdb]", got)
	}

	dstViews := sharedSQLViews{newFakeDatabaseViews()}
	dstMgr := newTransferManager(t)
	dstTenants := undoingTransferTenants{newFakeTransferTenants()}
	importer := newTenantExportService(t)
	provisioned := &recordingProvisioner{mgr: dstMgr}
	dstStore := NewTenantTransferStore(dstMgr, dstTenants, fakeTransferOnboarding(dstTenants),
		WithTenantDatabaseProvisioner(func() TenantDatabaseProvisioner { return provisioned }))
	dstStore.SetDatabaseViews(dstViews)
	SetTenantTransferStore(importer, dstStore, dstStore)
	if _, err := importer.ImportTenantBundle(ctx, ImportTenantOptions{Bundle: exported.Bundle, Isolation: tenant.IsolationPrefix, FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin"}}); err != nil {
		t.Fatalf("ImportTenantBundle: %v", err)
	}
	if got := readThroughView(t, dstViews.fakeDatabaseViews, "acme", "qrdb"); !equalStringMaps(got, sqlRows) {
		t.Fatalf("qrdb = %v, want %v", got, sqlRows)
	}
	if got := provisioned.created; len(got) != 1 || got[0] != "orders" {
		t.Fatalf("databases created = %v, want [orders]", got)
	}

	// A destination that serves no shared SQL database refuses the
	// snapshot rather than inventing a record for it.
	plain := NewTenantTransferStore(newTransferManager(t), dstTenants)
	plain.SetDatabaseViews(newFakeDatabaseViews())
	snap, err := encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{ImplicitDefault: true}, []tenantDatabasePair{{Key: []byte("k"), Value: []byte("v")}})
	if err != nil {
		t.Fatal(err)
	}
	if err := plain.RestoreTenantDatabase(ctx, "acme", "qrdb", snap); err == nil {
		t.Fatal("RestoreTenantDatabase of an implicit qrdb on a node that serves none succeeded")
	}
}

// registeredDefaultViews are fake data-plane views that, as the server's
// registry does with a registered default database named "default", serve
// that name to every tenant without a catalog record, in a namespace apart
// from the one an empty database name writes (tenant.DefaultDatabase).
type registeredDefaultViews struct {
	*fakeDatabaseViews
}

func (registeredDefaultViews) SharedDatabaseNames(context.Context, string) ([]string, error) {
	return []string{"default"}, nil
}

// TestTenantTransferStore_RegisteredDefaultRoundTrip: a tenant holding
// distinct values under the registered default's namespace and under the
// empty name's exports both, and the import restores each to its own
// namespace.
func TestTenantTransferStore_RegisteredDefaultRoundTrip(t *testing.T) {
	ctx := context.Background()
	srcViews := registeredDefaultViews{newFakeDatabaseViews()}
	named := map[string]string{"k": "named-default"}
	empty := map[string]string{"k": "empty-name"}
	orders := map[string]string{"o/1": "widget"}
	putThroughView(t, srcViews.fakeDatabaseViews, "acme", "default", named)
	putThroughView(t, srcViews.fakeDatabaseViews, "acme", tenant.DefaultDatabase, empty)
	putThroughView(t, srcViews.fakeDatabaseViews, "acme", "orders", orders)
	exported, err := exportAcmeViews(t, srcViews, "orders")
	if err != nil {
		t.Fatalf("ExportTenantBundle: %v", err)
	}
	for _, want := range []string{"orders", "default", tenant.DefaultDatabase} {
		if !slices.Contains(exported.Databases, want) {
			t.Fatalf("exported databases = %v, want %q among them", exported.Databases, want)
		}
	}

	dstViews := registeredDefaultViews{newFakeDatabaseViews()}
	dstMgr := newTransferManager(t)
	dstTenants := undoingTransferTenants{newFakeTransferTenants()}
	importer := newTenantExportService(t)
	provisioned := &recordingProvisioner{mgr: dstMgr}
	dstStore := NewTenantTransferStore(dstMgr, dstTenants, fakeTransferOnboarding(dstTenants),
		WithTenantDatabaseProvisioner(func() TenantDatabaseProvisioner { return provisioned }))
	dstStore.SetDatabaseViews(dstViews)
	SetTenantTransferStore(importer, dstStore, dstStore)
	if _, err := importer.ImportTenantBundle(ctx, ImportTenantOptions{Bundle: exported.Bundle, Isolation: tenant.IsolationPrefix, FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin"}}); err != nil {
		t.Fatalf("ImportTenantBundle: %v", err)
	}
	if got := readThroughView(t, dstViews.fakeDatabaseViews, "acme", "default"); !equalStringMaps(got, named) {
		t.Fatalf("registered default = %v, want %v", got, named)
	}
	if got := readThroughView(t, dstViews.fakeDatabaseViews, "acme", tenant.DefaultDatabase); !equalStringMaps(got, empty) {
		t.Fatalf("empty-name default = %v, want %v", got, empty)
	}
}

// raftSharedSQLViews are sharedSQLViews whose raft tenants, as the
// server's raft resolver does, have no shard for a shared SQL name they
// never created: resolving one fails.
type raftSharedSQLViews struct{ sharedSQLViews }

var errFakeNoShard = errors.New("placement: database not found")

func (v raftSharedSQLViews) MVCCService(tenantID, db string) (MVCCKVServicer, error) {
	if v.raft[tenantID] && db == "qrdb" {
		return nil, errFakeNoShard
	}
	return v.sharedSQLViews.MVCCService(tenantID, db)
}

func (v raftSharedSQLViews) KVService(tenantID, db string) (KVServicer, error) {
	if v.raft[tenantID] && db == "qrdb" {
		return nil, errFakeNoShard
	}
	return v.sharedSQLViews.KVService(tenantID, db)
}

// TestTenantTransferStore_RaftTenantSkipsSharedSQLNames: a raft tenant's
// databases are its catalogued shards. Discovery never probes the shared
// SQL name, which has no shard there, so the tenant's real databases
// still export.
func TestTenantTransferStore_RaftTenantSkipsSharedSQLNames(t *testing.T) {
	ctx := context.Background()
	mgr := newTransferManager(t)
	if _, err := mgr.Create(database.DatabaseConfig{TenantID: "acme", Name: "orders", Backend: database.BackendMemory}); err != nil {
		t.Fatalf("create: %v", err)
	}
	views := raftSharedSQLViews{sharedSQLViews{newFakeDatabaseViews()}}
	views.raft["acme"] = true
	tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationRaft})
	store := NewTenantTransferStore(mgr, tenants)
	store.SetDatabaseViews(views)
	names, err := store.ListTenantDatabases(ctx, "acme")
	if err != nil || len(names) != 1 || names[0] != "orders" {
		t.Fatalf("ListTenantDatabases = %v, %v; want [orders]", names, err)
	}
}

// TestTenantTransferStore_DropImportedClearsImplicitDatabases: a failed
// import deletes what it restored into an implicit database, which has no
// record to drop, so nothing of the tenant is left behind.
func TestTenantTransferStore_DropImportedClearsImplicitDatabases(t *testing.T) {
	views := sharedSQLViews{newFakeDatabaseViews()}
	store := NewTenantTransferStore(newTransferManager(t), newFakeTransferTenants())
	store.SetDatabaseViews(views)
	// As the restore does, the import's incarnation record goes in first.
	for _, db := range []string{"qrdb", tenant.DefaultDatabase} {
		if err := store.markImportIncarnation(tenant.WithTenantID(context.Background(), "acme"), "acme", db); err != nil {
			t.Fatalf("markImportIncarnation(%s): %v", db, err)
		}
	}
	putThroughView(t, views.fakeDatabaseViews, "acme", "qrdb", map[string]string{"a": "1"})
	putThroughView(t, views.fakeDatabaseViews, "acme", "", map[string]string{"b": "2"})
	if err := store.DropImportedDatabases(context.Background(), "acme", []string{"qrdb", tenant.DefaultDatabase}); err != nil {
		t.Fatalf("DropImportedDatabases: %v", err)
	}
	for _, db := range []string{"qrdb", ""} {
		if got := readThroughView(t, views.fakeDatabaseViews, "acme", db); len(got) != 0 {
			t.Fatalf("database %q holds %v after the drop", db, got)
		}
	}
}

// afterRestore wraps a tenant-create service: once an import's restore has
// returned, then runs before the tenant is activated.
func afterRestore(onboarding TenantOnboardingServicer, then func(cancel context.CancelFunc)) TenantOnboardingServicer {
	return onboardingFunc(func(ctx context.Context, req *OnboardTenantRequest) (*OnboardTenantResult, error) {
		cctx, cancel := context.WithCancel(ctx)
		defer cancel()
		restore := req.beforeActivate
		req.beforeActivate = func(hctx context.Context, info *tenant.TenantInfo) error {
			err := restore(hctx, info)
			then(cancel)
			return err
		}
		return onboarding.OnboardTenant(cctx, req)
	})
}

// importAfterRestore imports acme's two-database bundle through a real
// tenant-create service whose undo, as in production, is refused while the
// tenant owns databases; then runs between the restore and the activation.
func importAfterRestore(t *testing.T, deps TenantOnboardingDeps, then func(cancel context.CancelFunc)) (*TenantImportResult, *database.Manager, error) {
	t.Helper()
	bundle, importer, dstMgr := importTransferFixture(t, deps)
	deps.Tenants.(tenant.TeardownWiring).SetDatabaseLister(dstMgr)
	store := NewTenantTransferStore(dstMgr, deps.Tenants, withBackendViews(dstMgr),
		WithTenantImportOnboarding(func() TenantOnboardingServicer { return afterRestore(NewTenantOnboardingService(deps), then) }))
	SetTenantTransferStore(importer, store, store)
	_, csrPEM, err := certtest.NewCSR("imported-admin")
	if err != nil {
		t.Fatal(err)
	}
	imported, err := importer.ImportTenantBundle(context.Background(), ImportTenantOptions{
		Bundle: bundle, Isolation: tenant.IsolationPrefix,
		FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin", AdminCSRPEM: csrPEM},
	})
	return imported, dstMgr, err
}

// TestTenantTransferStore_ActivationFailureDropsRestoredDatabases fails the
// tenant's activation after its restore completed: the restored databases
// are dropped and the create undone, so neither holds the tenant ID.
func TestTenantTransferStore_ActivationFailureDropsRestoredDatabases(t *testing.T) {
	ctx := context.Background()
	deps := newOnboardingDeps(t)
	_, dstMgr, err := importAfterRestore(t, deps, func(cancel context.CancelFunc) { cancel() })
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("ImportTenantBundle = %v, want the activation's context.Canceled", err)
	}
	if names, lErr := dstMgr.TenantDatabases(ctx, "acme"); lErr != nil || len(names) != 0 {
		t.Fatalf("databases left behind: %v (%v)", names, lErr)
	}
	if _, gErr := deps.Tenants.GetTenant(ctx, "acme"); !errors.Is(gErr, tenant.ErrTenantNotFound) {
		t.Fatalf("tenant left behind (err=%v)", gErr)
	}
}

// TestTenantTransferStore_ActivationFailureLeavesAReplacementTenantAlone
// fails an import's activation after its restore, and has another create
// take the tenant ID as soon as the tenant-create service returns. The
// restored databases are dropped before the create's own undo, so that
// undo frees the id, and nothing after it drops or undoes anything under
// the id: the replacement tenant survives the failed import.
func TestTenantTransferStore_ActivationFailureLeavesAReplacementTenantAlone(t *testing.T) {
	ctx := context.Background()
	deps := newOnboardingDeps(t)
	bundle, importer, dstMgr := importTransferFixture(t, deps)
	deps.Tenants.(tenant.TeardownWiring).SetDatabaseLister(dstMgr)
	inner := NewTenantOnboardingService(deps)
	replaced := errors.New("no replacement attempted")
	onboarding := onboardingFunc(func(octx context.Context, req *OnboardTenantRequest) (*OnboardTenantResult, error) {
		cctx, cancel := context.WithCancel(octx)
		defer cancel()
		restore := req.beforeActivate
		req.beforeActivate = func(hctx context.Context, info *tenant.TenantInfo) error {
			err := restore(hctx, info)
			cancel()
			return err
		}
		res, err := inner.OnboardTenant(cctx, req)
		if err != nil {
			_, replaced = deps.Tenants.CreateTenant(ctx, "acme", "Replacement", tenant.IsolationPrefix, tenanttest.FirstAdmin())
		}
		return res, err
	})
	store := NewTenantTransferStore(dstMgr, deps.Tenants, withBackendViews(dstMgr),
		WithTenantImportOnboarding(func() TenantOnboardingServicer { return onboarding }))
	SetTenantTransferStore(importer, store, store)
	_, csrPEM, err := certtest.NewCSR("imported-admin")
	if err != nil {
		t.Fatal(err)
	}
	_, err = importer.ImportTenantBundle(ctx, ImportTenantOptions{
		Bundle: bundle, Isolation: tenant.IsolationPrefix,
		FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin", AdminCSRPEM: csrPEM},
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("ImportTenantBundle = %v, want the activation's context.Canceled", err)
	}
	if replaced != nil {
		t.Fatalf("the replacement create = %v: the failed create still held the id", replaced)
	}
	got, gErr := deps.Tenants.GetTenant(ctx, "acme")
	if gErr != nil || got.Name != "Replacement" {
		t.Fatalf("GetTenant(acme) = %+v, %v; want the replacement tenant left alone", got, gErr)
	}
	if names, lErr := dstMgr.TenantDatabases(ctx, "acme"); lErr != nil || len(names) != 0 {
		t.Fatalf("databases left behind: %v (%v)", names, lErr)
	}
}

// TestTenantTransferStore_ImportDeadlineCoversRestoreAndActivation runs a
// restore longer than the tenant-create service's own budget: the
// activation after it is not cut short by that budget.
func TestTenantTransferStore_ImportDeadlineCoversRestoreAndActivation(t *testing.T) {
	deps := newOnboardingDeps(t)
	deps.Timeout = 2 * time.Second
	imported, dstMgr, err := importAfterRestore(t, deps, func(context.CancelFunc) { time.Sleep(deps.Timeout + 500*time.Millisecond) })
	if err != nil {
		t.Fatalf("ImportTenantBundle: %v", err)
	}
	if imported.TenantID != "acme" {
		t.Fatalf("imported = %+v, want acme", imported)
	}
	if got := readTransferDatabase(t, dstMgr, "acme", "orders"); got["o/1"] != "widget" {
		t.Fatalf("orders = %v, want the bundle's pair", got)
	}
}

// TestDecodeTenantBundle_DoesNotAllocateFromTheDeclaredCount declares a
// database count the bundle's length allows, of entries that are rejected
// at the second: the decoder allocates for what it read, not the count.
func TestDecodeTenantBundle_DoesNotAllocateFromTheDeclaredCount(t *testing.T) {
	const count = 1 << 20
	enc, err := EncodeTenantBundle(&TenantBundle{FormatVersion: tenantBundleFormatVersion, BundleID: "b", TenantID: "acme"})
	if err != nil {
		t.Fatal(err)
	}
	// The count is the last field of a bundle with no databases; every
	// entry after it is an empty name and an empty snapshot.
	binary.BigEndian.PutUint32(enc[len(enc)-4:], count)
	enc = append(enc, make([]byte, 8*count)...)

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	_, err = DecodeTenantBundle(enc)
	runtime.ReadMemStats(&after)
	var malformed *TenantBundleMalformedError
	if !errors.As(err, &malformed) {
		t.Fatalf("DecodeTenantBundle = %v, want the duplicate entry refused", err)
	}
	if grew := after.TotalAlloc - before.TotalAlloc; grew > 1<<20 {
		t.Fatalf("decoding allocated %d bytes for a bundle refused at its second entry, want under 1 MiB", grew)
	}
}

// countingTenantSource counts the database snapshots an export reads.
type countingTenantSource struct {
	*memTenantSource
	snapshots int
}

func (c *countingTenantSource) SnapshotTenantDatabase(ctx context.Context, tenantID, name string) ([]byte, error) {
	c.snapshots++
	return c.memTenantSource.SnapshotTenantDatabase(ctx, tenantID, name)
}

// TestBeginTenantExport_RefusedAtTheLimitBeforeReading opens
// TenantTransferMaxOpen transfers: an export begun then is refused before
// it reads any database.
func TestBeginTenantExport_RefusedAtTheLimitBeforeReading(t *testing.T) {
	ctx := context.Background()
	svc := newTenantExportService(t)
	src := &countingTenantSource{memTenantSource: &memTenantSource{dbs: map[string]map[string][]byte{"acme": {"orders": []byte("o")}}}}
	SetTenantTransferStore(svc, src, newMemTenantTarget())
	for i := 0; i < TenantTransferMaxOpen; i++ {
		if _, err := svc.BeginTenantImport(ctx, ImportTenantOptions{Isolation: tenant.IsolationPrefix}); err != nil {
			t.Fatalf("Begin %d: %v", i, err)
		}
	}
	_, err := svc.BeginTenantExport(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE3)})
	var limit *TenantTransferLimitError
	if !errors.As(err, &limit) {
		t.Fatalf("BeginTenantExport at the limit = %v, want TenantTransferLimitError", err)
	}
	if src.snapshots != 0 {
		t.Fatalf("export at the limit read %d database(s), want none", src.snapshots)
	}
}

// TestBeginTenantExport_InlineReleasesItsSlot: the slot an export holds
// while it is built is released when it is answered inline.
func TestBeginTenantExport_InlineReleasesItsSlot(t *testing.T) {
	ctx := context.Background()
	svc := newTenantExportService(t)
	src := &countingTenantSource{memTenantSource: &memTenantSource{dbs: map[string]map[string][]byte{"acme": {"orders": []byte("o")}}}}
	SetTenantTransferStore(svc, src, newMemTenantTarget())
	if _, err := svc.BeginTenantExport(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE4)}); err != nil {
		t.Fatalf("BeginTenantExport: %v", err)
	}
	// The build's slot was released: every slot is free again.
	for i := 0; i < TenantTransferMaxOpen; i++ {
		if _, err := svc.BeginTenantImport(ctx, ImportTenantOptions{Isolation: tenant.IsolationPrefix}); err != nil {
			t.Fatalf("Begin %d after an inline export: %v", i, err)
		}
	}
}

// TestExportTenant_RefusesABundleOverTheCap builds an export whose
// databases exceed the transfer cap: it stops with TenantTransferTooLargeError
// at the database that crossed it, and no transfer is registered.
func TestExportTenant_RefusesABundleOverTheCap(t *testing.T) {
	ctx := context.Background()
	svc := newTenantExportService(t)
	src := &countingTenantSource{memTenantSource: &memTenantSource{dbs: map[string]map[string][]byte{"acme": {
		"a": make([]byte, 4096), "b": make([]byte, 4096), "c": make([]byte, 4096),
	}}}}
	SetTenantTransferStore(svc, src, newMemTenantTarget())
	svc.transferMaxBytes = 6000
	_, err := svc.BeginTenantExport(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE5)})
	var tooLarge *TenantTransferTooLargeError
	if !errors.As(err, &tooLarge) || tooLarge.Max != 6000 {
		t.Fatalf("BeginTenantExport over the cap = %v, want TenantTransferTooLargeError{6000}", err)
	}
	if src.snapshots != 2 {
		t.Fatalf("export read %d database(s), want it stopped at the second", src.snapshots)
	}
	if n := svc.openTenantTransfers(); n != 0 {
		t.Fatalf("%d transfer(s) registered, want none", n)
	}
}

// TestTenantTransferStore_SnapshotCarriesReplicasAndSQLSettings: a restored
// database keeps the source's replication factor and SQL settings; an
// import that dropped them would serve the tenant's database with
// different durability and transaction semantics than it was exported with.
func TestTenantTransferStore_SnapshotCarriesReplicasAndSQLSettings(t *testing.T) {
	ctx := context.Background()
	srcMgr := newTransferManager(t)
	if _, err := srcMgr.Create(database.DatabaseConfig{
		TenantID: "acme", Name: "orders", Backend: database.BackendMemory, Replicas: 3,
		SQL: &database.SQLConfig{Concurrency: database.ConcurrencyPessimistic},
	}); err != nil {
		t.Fatalf("create: %v", err)
	}
	tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix})
	src := NewTenantTransferStore(srcMgr, tenants, withBackendViews(srcMgr))
	snap, err := src.SnapshotTenantDatabase(ctx, "acme", "orders")
	if err != nil {
		t.Fatalf("SnapshotTenantDatabase: %v", err)
	}
	dstMgr := newTransferManager(t)
	dst := NewTenantTransferStore(dstMgr, tenants, withBackendViews(dstMgr))
	if err := dst.RestoreTenantDatabase(ctx, "acme", "orders", snap); err != nil {
		t.Fatalf("RestoreTenantDatabase: %v", err)
	}
	db, err := dstMgr.GetOwned("orders", "acme")
	if err != nil {
		t.Fatalf("restored database: %v", err)
	}
	got := db.Config()
	if got.Replicas != 3 || got.SQL == nil || got.SQL.Concurrency != database.ConcurrencyPessimistic {
		t.Fatalf("restored config Replicas=%d SQL=%+v, want 3 and pessimistic", got.Replicas, got.SQL)
	}
}

// placedProvisioner is a recordingProvisioner whose placement table holds
// replicas for every database, or fails the read with err.
type placedProvisioner struct {
	*recordingProvisioner
	replicas int
	err      error
}

func (p *placedProvisioner) PlacedReplicas(context.Context, string, string) (int, bool, error) {
	return p.replicas, p.err == nil && p.replicas > 0, p.err
}

// TestTenantTransferStore_SnapshotReadsReplicasFromPlacement: the snapshot
// carries the replication factor the placement table holds, not the one
// this node's configuration copy kept from before a scale on another
// node; a placement read that fails fails the export.
func TestTenantTransferStore_SnapshotReadsReplicasFromPlacement(t *testing.T) {
	ctx := context.Background()
	mgr := newTransferManager(t)
	if _, err := mgr.Create(database.DatabaseConfig{TenantID: "acme", Name: "orders", Backend: database.BackendMemory, Replicas: 3}); err != nil {
		t.Fatalf("create: %v", err)
	}
	tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix})
	prov := &placedProvisioner{recordingProvisioner: &recordingProvisioner{mgr: mgr}, replicas: 5}
	store := NewTenantTransferStore(mgr, tenants, withBackendViews(mgr), WithTenantDatabaseProvisioner(func() TenantDatabaseProvisioner { return prov }))
	snap, err := store.SnapshotTenantDatabase(ctx, "acme", "orders")
	if err != nil {
		t.Fatalf("SnapshotTenantDatabase: %v", err)
	}
	cfg, _, err := decodeTenantDatabaseSnapshot(snap)
	if err != nil || cfg.Replicas != 5 {
		t.Fatalf("snapshot replicas = %d, %v; want the placement table's 5", cfg.Replicas, err)
	}

	prov.replicas = 0
	if snap, err = store.SnapshotTenantDatabase(ctx, "acme", "orders"); err != nil {
		t.Fatalf("SnapshotTenantDatabase without a placement entry: %v", err)
	}
	if cfg, _, err = decodeTenantDatabaseSnapshot(snap); err != nil || cfg.Replicas != 3 {
		t.Fatalf("snapshot replicas without a placement entry = %d, %v; want the configuration's 3", cfg.Replicas, err)
	}

	boom := errors.New("placement unreachable")
	prov.err = boom
	if _, err := store.SnapshotTenantDatabase(ctx, "acme", "orders"); !errors.Is(err, boom) {
		t.Fatalf("SnapshotTenantDatabase with a failed placement read = %v; want it", err)
	}
}

// followerLeaseViews serves the fake views with a lease service that
// answers TimeToLive as a follower does: the lease exists, its remaining TTL
// is the leader's to give.
type followerLeaseViews struct{ *fakeDatabaseViews }

func (v followerLeaseViews) LeaseService(string, string) (LeaseServicer, error) {
	return followerLeases{fakeLeases{views: v.fakeDatabaseViews}}, nil
}

type followerLeases struct{ fakeLeases }

func (l followerLeases) TimeToLive(ctx context.Context, id int64) (*lease.Lease, error) {
	held, err := l.fakeLeases.TimeToLive(ctx, id)
	if err != nil {
		return nil, err
	}
	return nil, &LeaseTTLNotLeaderError{NotLeaderError: NotLeaderError{ShardID: 1, LeaderAddress: "leader:7000"}, Lease: held}
}

// TestTenantTransferStore_FollowerLeaseLookupIsNotAChangedDatabase: an
// export on a follower whose lease lookup must be answered by the leader
// returns that not-leader refusal, which the transports forward, rather than
// reporting a live lease as expired and the database as changed.
func TestTenantTransferStore_FollowerLeaseLookupIsNotAChangedDatabase(t *testing.T) {
	ctx := context.Background()
	src := newFakeDatabaseViews()
	mgr := newTransferManager(t)
	seedTransferDatabase(t, mgr, "acme", "orders", nil)
	store := NewTenantTransferStore(mgr, newFakeTransferTenants())
	store.SetDatabaseViews(followerLeaseViews{src})
	l, err := fakeLeases{views: src}.Grant(ctx, 45)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := src.view("acme", "orders").PutWithLease(ctx, "session", []byte("s"), l.ID); err != nil {
		t.Fatal(err)
	}
	_, err = store.SnapshotTenantDatabase(ctx, "acme", "orders")
	var changed *TenantDatabaseChangedError
	if errors.As(err, &changed) {
		t.Fatalf("SnapshotTenantDatabase on a follower = %v, want the not-leader refusal", err)
	}
	var notLeader *NotLeaderError
	if !errors.As(err, &notLeader) || notLeader.LeaderAddress != "leader:7000" {
		t.Fatalf("SnapshotTenantDatabase on a follower = %v, want *NotLeaderError naming the leader", err)
	}
}

// TestTenantTransferSession_IdleExpiresWithoutTraffic: an abandoned
// transfer is dropped once idle past TenantTransferIdleTimeout though no
// other transfer arrives to sweep it, so its buffer is not held until
// shutdown.
func TestTenantTransferSession_IdleExpiresWithoutTraffic(t *testing.T) {
	svc := newTenantExportService(t)
	mgr := newTransferManager(t)
	store := NewTenantTransferStore(mgr, newFakeTransferTenants(), withBackendViews(mgr))
	SetTenantTransferStore(svc, store, store)
	var now atomic.Int64
	now.Store(1_000_000)
	svc.transferNow = func() time.Time { return time.Unix(now.Load(), 0) }
	svc.transferSweepEvery = 5 * time.Millisecond

	ctx := context.Background()
	id, err := svc.BeginTenantImport(ctx, ImportTenantOptions{Isolation: tenant.IsolationPrefix})
	if err != nil {
		t.Fatalf("BeginTenantImport: %v", err)
	}
	if err := svc.AppendTenantImport(ctx, id, 0, make([]byte, 1<<20)); err != nil {
		t.Fatalf("AppendTenantImport: %v", err)
	}
	now.Add(int64((TenantTransferIdleTimeout + time.Second) / time.Second))
	open := func() int {
		svc.sessions.mu.Lock()
		defer svc.sessions.mu.Unlock()
		return len(svc.sessions.open)
	}
	deadline := time.Now().Add(2 * time.Second)
	for open() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%d idle transfers still held with no traffic, want 0", open())
		}
		time.Sleep(5 * time.Millisecond)
	}
}
