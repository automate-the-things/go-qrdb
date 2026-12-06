package service

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// failingSink stores nothing: every write fails.
type failingSink struct{ *mapSink }

func (failingSink) Write(context.Context, BackupInfo, map[uint64][]byte, *BackupEnvelope) error {
	return errCaptureFault
}

func TestStandaloneBackup_CreateFaults(t *testing.T) {
	ctx := context.Background()
	unitsService := func(p *LocalUnitProvider, opts ...BackupServiceOption) *BackupService {
		return mustNewBackupService(t, nil, append([]BackupServiceOption{WithStandaloneUnits(p)}, opts...)...).(*BackupService)
	}
	acmeProvider := func() *LocalUnitProvider {
		return NewLocalUnitProvider(openFence(), fixedSources(tenantSource("acme", memory.NewStorage())), "")
	}
	ident := func(b []byte) ([]byte, error) { return append([]byte(nil), b...), nil }
	var ku *BackupTenantKeyUnavailableError
	var ce *BackupCreateError

	svc := unitsService(acmeProvider())
	opts := standaloneOpts(t)
	opts.Encryption = "rot13"
	var inv *BackupInvalidEncryptionError
	if _, err := svc.CreateBackup(ctx, opts); !errors.As(err, &inv) {
		t.Fatalf("unknown encryption = %v, want *BackupInvalidEncryptionError", err)
	}

	lookupFails := acmeProvider().WithTenantKeys(func(context.Context, string) (*TenantUnitKey, error) { return nil, errCaptureFault })
	if _, err := unitsService(lookupFails).CreateBackup(ctx, BackupOptions{Destination: "local", Encryption: EncryptionNone}); !errors.As(err, &ku) {
		t.Fatalf("plaintext backup with a failing key lookup = %v, want *BackupTenantKeyUnavailableError", err)
	}
	if _, err := unitsService(lookupFails).CreateBackup(ctx, standaloneOpts(t)); !errors.As(err, &ku) {
		t.Fatalf("backup with a failing key lookup = %v, want *BackupTenantKeyUnavailableError", err)
	}

	unlisted := NewLocalUnitProvider(openFence(), func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) { return nil, errCaptureFault }, "")
	if _, err := unitsService(unlisted).CreateBackup(ctx, standaloneOpts(t)); !errors.As(err, &ce) || !errors.Is(err, errCaptureFault) {
		t.Fatalf("backup when the units cannot be listed = %v", err)
	}

	opts = standaloneOpts(t)
	opts.KeyRef = filepath.Join(t.TempDir(), "missing.key")
	if info, err := svc.CreateBackup(ctx, opts); err == nil || info != nil {
		t.Fatalf("backup under a missing key = %v, %v", info, err)
	}

	// A capture that fails leaves a failed backup on record.
	src := tenantSource("acme", memory.NewStorage())
	src.Catalog = faultCatalog{}
	info, err := unitsService(NewLocalUnitProvider(openFence(), fixedSources(src), "")).CreateBackup(ctx, standaloneOpts(t))
	if !errors.As(err, &ce) || !errors.Is(err, errCaptureFault) || info == nil || info.Status != BackupStatusFailed || info.ErrorMessage == "" {
		t.Fatalf("backup whose capture fails = %+v, %v", info, err)
	}

	// The key resolved at the cut seals the unit; a wrap that fails there
	// fails the backup.
	wrapFails := acmeProvider().WithTenantKeys(func(context.Context, string) (*TenantUnitKey, error) {
		return &TenantUnitKey{KeyID: "k", Wrap: func([]byte) ([]byte, error) { return nil, errCaptureFault }, Unwrap: ident}, nil
	})
	info, err = unitsService(wrapFails).CreateBackup(ctx, standaloneOpts(t))
	if !errors.As(err, &ku) || info == nil || info.Status != BackupStatusFailed {
		t.Fatalf("backup whose tenant key cannot wrap = %+v, %v", info, err)
	}

	info, err = unitsService(acmeProvider(), WithBackupSink(failingSink{newMapSink()})).CreateBackup(ctx, standaloneOpts(t))
	if !errors.Is(err, errCaptureFault) || info == nil || info.Status != BackupStatusFailed {
		t.Fatalf("backup whose sink write fails = %+v, %v", info, err)
	}
}

func TestStandaloneBackup_RestoreFaults(t *testing.T) {
	ctx := context.Background()
	src := newStandaloneNode(t, "acme")
	src.put(t, "default/x", "1", src.system, src.tenants["acme"])
	sink := newMapSink()
	svc := newStandaloneService(t, src, sink)
	info, err := svc.CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	target := newStandaloneService(t, newStandaloneNode(t), sink)

	if _, err := target.RestoreBackup(ctx, RestoreOptions{BackupID: "no-such-backup"}); err == nil {
		t.Fatal("RestoreBackup of an unknown backup succeeded")
	}

	artifacts := sink.shards[info.ID]
	var id uint64
	for k := range artifacts {
		id = k
		break
	}
	stored := artifacts[id]
	artifacts[id] = append(append([]byte(nil), stored...), 0x00)
	if _, err := target.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, ValidateFirst: true}); err == nil {
		t.Fatal("RestoreBackup validated a tampered unit")
	}
	var vf *BackupVerificationFailedError
	if _, err := target.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID}); !errors.As(err, &vf) {
		t.Fatalf("RestoreBackup of a tampered unit = %v, want *BackupVerificationFailedError", err)
	}
	delete(artifacts, id)
	if _, err := target.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID}); !errors.As(err, &vf) {
		t.Fatalf("RestoreBackup of a missing unit = %v, want *BackupVerificationFailedError", err)
	}
	artifacts[id] = stored
	if _, err := target.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID}); err != nil {
		t.Fatalf("RestoreBackup of the intact backup: %v", err)
	}
}
