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

package embedded

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ---------------------------------------------------------------------------
// Mock snapshot provider for embedded tests
// ---------------------------------------------------------------------------

type testSnapshotProvider struct {
	shards map[uint64][]byte
}

func newTestSnapshotProvider() *testSnapshotProvider {
	return &testSnapshotProvider{
		shards: map[uint64][]byte{
			1: []byte("shard-1-snapshot"),
			2: []byte("shard-2-snapshot"),
		},
	}
}

func (p *testSnapshotProvider) AvailableShards(_ context.Context) ([]uint64, error) {
	ids := make([]uint64, 0, len(p.shards))
	for id := range p.shards {
		ids = append(ids, id)
	}
	return ids, nil
}

func (p *testSnapshotProvider) SnapshotShard(_ context.Context, shardID uint64) ([]byte, error) {
	data, ok := p.shards[shardID]
	if !ok {
		return nil, errors.New("shard not found")
	}
	return data, nil
}

func (p *testSnapshotProvider) RestoreShard(_ context.Context, _ uint64, _ []byte) error {
	return nil
}

// newBackupTransport creates a Transport with a BackupServicer for testing.
func newBackupTransport(t *testing.T) *Transport {
	t.Helper()
	kvSvc := newMockKVService()
	adminSvc := &mockAdminService{}
	provider := newTestSnapshotProvider()
	backupSvc, err := service.NewBackupService(provider)
	if err != nil {
		t.Fatalf("NewBackupService: %v", err)
	}

	tr, err := New(kvSvc, adminSvc, WithBackupService(backupSvc))
	if err != nil {
		t.Fatalf("New transport: %v", err)
	}
	return tr
}

// ---------------------------------------------------------------------------
// CreateBackup tests
// ---------------------------------------------------------------------------

func TestTransportBackup_CreateBackup_Success(t *testing.T) {
	tr := newBackupTransport(t)
	ctx := context.Background()

	info, err := tr.CreateBackup(ctx, &transport.BackupRequest{
		Destination: "/backups/embedded-test",
		Encryption:  transport.EncryptionNone,
		Metadata:    map[string]string{"test": "true"},
	})
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	if info.ID == "" {
		t.Fatal("expected non-empty backup ID")
	}
	if info.Status != transport.BackupStatusComplete {
		t.Fatalf("expected status complete, got %s", info.Status)
	}
	if info.ShardCount != 2 {
		t.Fatalf("expected 2 shards, got %d", info.ShardCount)
	}
	if info.Destination != "/backups/embedded-test" {
		t.Fatalf("expected destination /backups/embedded-test, got %s", info.Destination)
	}
}

func TestTransportBackup_CreateBackup_EmptyDestination(t *testing.T) {
	tr := newBackupTransport(t)
	ctx := context.Background()

	_, err := tr.CreateBackup(ctx, &transport.BackupRequest{})
	if err == nil {
		t.Fatal("expected error for empty destination")
	}
	var emptyDest *transport.BackupEmptyDestinationError
	if !errors.As(err, &emptyDest) {
		t.Fatalf("expected BackupEmptyDestinationError, got %T: %v", err, err)
	}
}

func TestTransportBackup_CreateBackup_NilService(t *testing.T) {
	kvSvc := newMockKVService()
	adminSvc := &mockAdminService{}
	tr, err := New(kvSvc, adminSvc)
	if err != nil {
		t.Fatalf("New transport: %v", err)
	}

	ctx := context.Background()
	_, err = tr.CreateBackup(ctx, &transport.BackupRequest{
		Destination: "/backups/test",
	})
	if err == nil {
		t.Fatal("expected NilServiceError")
	}
	var nilSvc *NilServiceError
	if !errors.As(err, &nilSvc) {
		t.Fatalf("expected NilServiceError, got %T: %v", err, err)
	}
}

// captureCounter is a standalone node's units that count the captures. They
// are not restored.
type captureCounter struct {
	service.StandaloneUnitProvider
	captures int
}

func (*captureCounter) Units(context.Context) ([]service.BackupUnit, error) { return nil, nil }

func (c *captureCounter) Capture(context.Context, []service.BackupUnit) (*service.StandaloneCapture, error) {
	c.captures++
	return nil, errors.New("captured")
}

// TestTransportBackup_CreateBackup_UnauthorizedCapturesNothing: a capture
// checks no permission itself, so the caller must be refused before it. A
// tenant's officer holding backup:create is refused, for a backup holds
// every tenant's records; the system tenant's officer reaches the capture.
func TestTransportBackup_CreateBackup_UnauthorizedCapturesNothing(t *testing.T) {
	const other = "acme"
	roles := authtest.BuiltInRoles(t, tenantid.System, other)
	keyDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(keyDir, "backup.key"), bytes.Repeat([]byte{7}, 32), 0o600); err != nil {
		t.Fatal(err)
	}
	units := &captureCounter{}
	backupSvc, err := service.NewBackupService(nil, service.WithKeyDir(keyDir), service.WithStandaloneUnits(units))
	if err != nil {
		t.Fatalf("NewBackupService: %v", err)
	}
	tr, err := New(newMockKVService(), &mockAdminService{}, WithBackupService(backupSvc),
		WithAuthMiddleware(authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles))))
	if err != nil {
		t.Fatalf("New transport: %v", err)
	}
	for _, tc := range []struct {
		tenantID string
		captures int
	}{{other, 0}, {tenantid.System, 1}} {
		id := authtest.Grant(t, roles, authtest.SOIdentity(tc.tenantID, "officer@"+tc.tenantID), permission.BackupCreate)
		_, err := tr.CreateBackup(ctxFor(id), &transport.BackupRequest{Destination: "local", KeyRef: "backup.key"})
		if errors.Is(err, auth.ErrUnauthorized) != (tc.captures == 0) || units.captures != tc.captures {
			t.Errorf("%s: CreateBackup = %v after %d captures; want %d", tc.tenantID, err, units.captures, tc.captures)
		}
	}
}

// restoreCounter is a standalone node with an empty system unit, whose four
// parts are framed with length zero. It counts the restores that reach its
// targets.
type restoreCounter struct {
	service.StandaloneUnitProvider
	restores int
}

func (*restoreCounter) Capture(context.Context, []service.BackupUnit) (*service.StandaloneCapture, error) {
	return &service.StandaloneCapture{Units: []service.StandaloneUnitCapture{{
		Unit: service.BackupUnit{Kind: service.BackupUnitSystem},
		Data: make([]byte, 4),
	}}}, nil
}

func (c *restoreCounter) CheckRestoreTargets(context.Context, []service.BackupUnit, bool) error {
	c.restores++
	return nil
}

func (c *restoreCounter) RestoreAudit(context.Context, []byte) error {
	c.restores++
	return nil
}

func (c *restoreCounter) RestoreUnit(context.Context, service.BackupUnit, []byte) error {
	c.restores++
	return nil
}

// TestTransportBackup_RestoreBackup_UnauthorizedRestoresNothing: a restore
// checks no permission itself, so the caller must be refused before it. An
// officer without backup:restore is refused, and so is a tenant's officer who
// holds it, for a backup holds every tenant's records; the system tenant's
// officer who holds it reaches the service, which refuses a full restore of a
// standalone node that serves.
func TestTransportBackup_RestoreBackup_UnauthorizedRestoresNothing(t *testing.T) {
	const other = "acme"
	roles := authtest.BuiltInRoles(t, tenantid.System, other)
	keyDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(keyDir, "backup.key"), bytes.Repeat([]byte{7}, 32), 0o600); err != nil {
		t.Fatal(err)
	}
	units := &restoreCounter{}
	backupSvc, err := service.NewBackupService(nil, service.WithKeyDir(keyDir), service.WithStandaloneUnits(units))
	if err != nil {
		t.Fatalf("NewBackupService: %v", err)
	}
	info, err := backupSvc.CreateBackup(context.Background(), service.BackupOptions{Destination: "local", KeyRef: "backup.key"})
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	tr, err := New(newMockKVService(), &mockAdminService{}, WithBackupService(backupSvc),
		WithAuthMiddleware(authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles))))
	if err != nil {
		t.Fatalf("New transport: %v", err)
	}
	officer := func(name, tenantID string, perm permission.Permission) *auth.Identity {
		return authtest.Grant(t, roles, authtest.SOIdentity(tenantID, name), perm)
	}
	for _, tc := range []struct {
		name string
		id   *auth.Identity
	}{
		{"system officer with backup:create only", officer("creator", tenantid.System, permission.BackupCreate)},
		{"tenant officer with backup:restore", officer("tenant", other, permission.BackupRestore)},
	} {
		_, err := tr.RestoreBackup(ctxFor(tc.id), &transport.RestoreRequest{BackupID: info.ID})
		if !errors.Is(err, auth.ErrUnauthorized) || units.restores != 0 {
			t.Errorf("%s: RestoreBackup = %v after %d restores; want it unauthorized", tc.name, err, units.restores)
		}
	}
	id := officer("restorer", tenantid.System, permission.BackupRestore)
	var online *service.BackupFullRestoreOnlineError
	if _, err := tr.RestoreBackup(ctxFor(id), &transport.RestoreRequest{BackupID: info.ID}); !errors.As(err, &online) || units.restores != 0 {
		t.Errorf("system officer with backup:restore: RestoreBackup = %v after %d restores; want it refused because the node serves", err, units.restores)
	}
}

// ---------------------------------------------------------------------------
// ListBackups tests
// ---------------------------------------------------------------------------

func TestTransportBackup_ListBackups_Empty(t *testing.T) {
	tr := newBackupTransport(t)
	ctx := context.Background()

	backups, err := tr.ListBackups(ctx)
	if err != nil {
		t.Fatalf("ListBackups: %v", err)
	}
	if len(backups) != 0 {
		t.Fatalf("expected 0 backups, got %d", len(backups))
	}
}

func TestTransportBackup_ListBackups_NilService(t *testing.T) {
	kvSvc := newMockKVService()
	adminSvc := &mockAdminService{}
	tr, err := New(kvSvc, adminSvc)
	if err != nil {
		t.Fatalf("New transport: %v", err)
	}

	ctx := context.Background()
	_, err = tr.ListBackups(ctx)
	if err == nil {
		t.Fatal("expected NilServiceError")
	}
}

// ---------------------------------------------------------------------------
// GetBackup tests
// ---------------------------------------------------------------------------

func TestTransportBackup_GetBackup_NotFound(t *testing.T) {
	tr := newBackupTransport(t)
	ctx := context.Background()

	_, err := tr.GetBackup(ctx, "nonexistent")
	if err == nil {
		t.Fatal("expected error")
	}
	var notFound *transport.BackupNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("expected BackupNotFoundError, got %T: %v", err, err)
	}
}

func TestTransportBackup_GetBackup_NilService(t *testing.T) {
	kvSvc := newMockKVService()
	adminSvc := &mockAdminService{}
	tr, err := New(kvSvc, adminSvc)
	if err != nil {
		t.Fatalf("New transport: %v", err)
	}

	ctx := context.Background()
	_, err = tr.GetBackup(ctx, "any-id")
	if err == nil {
		t.Fatal("expected NilServiceError")
	}
}

// ---------------------------------------------------------------------------
// DeleteBackup tests
// ---------------------------------------------------------------------------

func TestTransportBackup_DeleteBackup_NotFound(t *testing.T) {
	tr := newBackupTransport(t)
	ctx := context.Background()

	err := tr.DeleteBackup(ctx, "nonexistent")
	if err == nil {
		t.Fatal("expected error")
	}
	var notFound *transport.BackupNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("expected BackupNotFoundError, got %T: %v", err, err)
	}
}

func TestTransportBackup_DeleteBackup_NilService(t *testing.T) {
	kvSvc := newMockKVService()
	adminSvc := &mockAdminService{}
	tr, err := New(kvSvc, adminSvc)
	if err != nil {
		t.Fatalf("New transport: %v", err)
	}

	ctx := context.Background()
	err = tr.DeleteBackup(ctx, "any-id")
	if err == nil {
		t.Fatal("expected NilServiceError")
	}
}

// ---------------------------------------------------------------------------
// RestoreBackup tests
// ---------------------------------------------------------------------------

func TestTransportBackup_RestoreBackup_Success(t *testing.T) {
	tr := newBackupTransport(t)
	ctx := context.Background()

	created, err := tr.CreateBackup(ctx, &transport.BackupRequest{
		Destination: "/backups/restore-test",
		Encryption:  transport.EncryptionNone,
	})
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	result, err := tr.RestoreBackup(ctx, &transport.RestoreRequest{
		BackupID:       created.ID,
		AllowPlaintext: true,
	})
	if err != nil {
		t.Fatalf("RestoreBackup: %v", err)
	}
	if result.BackupID != created.ID {
		t.Fatalf("expected BackupID %s, got %s", created.ID, result.BackupID)
	}
	if result.ShardsRestored != 2 {
		t.Fatalf("expected 2 shards restored, got %d", result.ShardsRestored)
	}
}

// TestTransportBackup_RestoreBackup_PlaintextRefusedWithoutOptIn proves a
// plaintext-stored backup is refused with
// *transport.BackupPlaintextRestoreNotAllowedError when the caller does
// not set RestoreRequest.AllowPlaintext (go-qrdb security review,
// backup-encrypt-default round 4).
func TestTransportBackup_RestoreBackup_NotFound(t *testing.T) {
	tr := newBackupTransport(t)
	ctx := context.Background()

	_, err := tr.RestoreBackup(ctx, &transport.RestoreRequest{
		BackupID: "nonexistent",
	})
	if err == nil {
		t.Fatal("expected error")
	}
	var notFound *transport.BackupNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("expected BackupNotFoundError, got %T: %v", err, err)
	}
}

func TestTransportBackup_RestoreBackup_NilService(t *testing.T) {
	kvSvc := newMockKVService()
	adminSvc := &mockAdminService{}
	tr, err := New(kvSvc, adminSvc)
	if err != nil {
		t.Fatalf("New transport: %v", err)
	}

	ctx := context.Background()
	_, err = tr.RestoreBackup(ctx, &transport.RestoreRequest{
		BackupID: "any-id",
	})
	if err == nil {
		t.Fatal("expected NilServiceError")
	}
}

// ---------------------------------------------------------------------------
// VerifyBackup tests
// ---------------------------------------------------------------------------

func TestTransportBackup_VerifyBackup_Success(t *testing.T) {
	tr := newBackupTransport(t)
	ctx := context.Background()

	created, err := tr.CreateBackup(ctx, &transport.BackupRequest{
		Destination: "/backups/verify-test",
		Encryption:  transport.EncryptionNone,
	})
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	result, err := tr.VerifyBackup(ctx, created.ID)
	if err != nil {
		t.Fatalf("VerifyBackup: %v", err)
	}
	if !result.Valid {
		t.Fatal("expected valid backup")
	}
	if !result.ChecksumMatch {
		t.Fatal("expected checksum match")
	}
}

func TestTransportBackup_VerifyBackup_NotFound(t *testing.T) {
	tr := newBackupTransport(t)
	ctx := context.Background()

	_, err := tr.VerifyBackup(ctx, "nonexistent")
	if err == nil {
		t.Fatal("expected error")
	}
	var notFound *transport.BackupNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("expected BackupNotFoundError, got %T: %v", err, err)
	}
}

func TestTransportBackup_VerifyBackup_NilService(t *testing.T) {
	kvSvc := newMockKVService()
	adminSvc := &mockAdminService{}
	tr, err := New(kvSvc, adminSvc)
	if err != nil {
		t.Fatalf("New transport: %v", err)
	}

	ctx := context.Background()
	_, err = tr.VerifyBackup(ctx, "any-id")
	if err == nil {
		t.Fatal("expected NilServiceError")
	}
}

// ---------------------------------------------------------------------------
// Full lifecycle test (create -> list -> get -> verify -> restore -> delete)
// ---------------------------------------------------------------------------

func TestTransportBackup_FullLifecycle(t *testing.T) {
	tr := newBackupTransport(t)
	ctx := context.Background()

	// Create.
	created, err := tr.CreateBackup(ctx, &transport.BackupRequest{
		Destination: "/backups/lifecycle",
		Compression: transport.CompressionSnappy,
		Encryption:  transport.EncryptionNone,
	})
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	if created.Compression != transport.CompressionSnappy {
		t.Fatalf("expected compression snappy, got %s", created.Compression)
	}

	// List.
	backups, err := tr.ListBackups(ctx)
	if err != nil {
		t.Fatalf("ListBackups: %v", err)
	}
	if len(backups) != 1 {
		t.Fatalf("expected 1 backup, got %d", len(backups))
	}

	// Get.
	info, err := tr.GetBackup(ctx, created.ID)
	if err != nil {
		t.Fatalf("GetBackup: %v", err)
	}
	if info.ID != created.ID {
		t.Fatalf("expected ID %s, got %s", created.ID, info.ID)
	}

	// Verify.
	verify, err := tr.VerifyBackup(ctx, created.ID)
	if err != nil {
		t.Fatalf("VerifyBackup: %v", err)
	}
	if !verify.Valid {
		t.Fatal("expected valid backup")
	}

	// Restore.
	result, err := tr.RestoreBackup(ctx, &transport.RestoreRequest{
		BackupID:       created.ID,
		ValidateFirst:  true,
		AllowPlaintext: true,
	})
	if err != nil {
		t.Fatalf("RestoreBackup: %v", err)
	}
	if result.ShardsRestored != 2 {
		t.Fatalf("expected 2 shards restored, got %d", result.ShardsRestored)
	}

	// Delete.
	err = tr.DeleteBackup(ctx, created.ID)
	if err != nil {
		t.Fatalf("DeleteBackup: %v", err)
	}

	// Verify deleted.
	_, err = tr.GetBackup(ctx, created.ID)
	var notFound *transport.BackupNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("expected BackupNotFoundError, got %T: %v", err, err)
	}
}

// translateBackupError maps every service backup error onto its transport
// counterpart and passes anything else through unchanged.
func TestEmbeddedTranslateBackupError(t *testing.T) {
	t.Run("Nil", func(t *testing.T) {
		if translateBackupError(nil) != nil {
			t.Fatal("expected nil")
		}
	})
	t.Run("NotFound", func(t *testing.T) {
		got := translateBackupError(&service.BackupNotFoundError{ID: "b1"})
		var want *transport.BackupNotFoundError
		if !errors.As(got, &want) {
			t.Fatalf("got %T", got)
		}
	})
	t.Run("EmptyDestination", func(t *testing.T) {
		got := translateBackupError(&service.BackupEmptyDestinationError{})
		var want *transport.BackupEmptyDestinationError
		if !errors.As(got, &want) {
			t.Fatalf("got %T", got)
		}
	})
	t.Run("EmptyID", func(t *testing.T) {
		got := translateBackupError(&service.BackupEmptyIDError{})
		var want *transport.BackupEmptyIDError
		if !errors.As(got, &want) {
			t.Fatalf("got %T", got)
		}
	})
	t.Run("CreateError", func(t *testing.T) {
		inner := errors.New("inner")
		got := translateBackupError(&service.BackupCreateError{Err: inner})
		var want *transport.BackupCreateError
		if !errors.As(got, &want) {
			t.Fatalf("got %T", got)
		}
	})
	t.Run("RestoreError", func(t *testing.T) {
		inner := errors.New("inner")
		got := translateBackupError(&service.BackupRestoreError{BackupID: "b1", Err: inner})
		var want *transport.BackupRestoreError
		if !errors.As(got, &want) {
			t.Fatalf("got %T", got)
		}
	})
	t.Run("ChecksumMismatch", func(t *testing.T) {
		got := translateBackupError(&service.BackupChecksumMismatchError{Expected: "a", Actual: "b"})
		var want *transport.BackupChecksumMismatchError
		if !errors.As(got, &want) {
			t.Fatalf("got %T", got)
		}
	})
	t.Run("EncryptionKeyRequired", func(t *testing.T) {
		got := translateBackupError(&service.BackupEncryptionKeyRequiredError{})
		var want *transport.BackupCreateError
		if !errors.As(got, &want) {
			t.Fatalf("got %T", got)
		}
	})
	t.Run("DecryptionFailed", func(t *testing.T) {
		got := translateBackupError(&service.BackupDecryptionFailedError{BackupID: "b1", Err: errors.New("wrong key")})
		var want *transport.BackupDecryptionFailedError
		if !errors.As(got, &want) {
			t.Fatalf("got %T", got)
		}
		if want.BackupID != "b1" {
			t.Fatalf("BackupID = %q, want %q", want.BackupID, "b1")
		}
	})
	t.Run("Passthrough", func(t *testing.T) {
		want := errors.New("other")
		got := translateBackupError(want)
		if !errors.Is(got, want) {
			t.Fatalf("expected passthrough, got %v", got)
		}
	})
}
