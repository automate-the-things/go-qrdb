package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// verifyOnlyBackups is a BackupServicer that is not the concrete
// BackupService: it verifies without a key reference.
type verifyOnlyBackups struct {
	service.BackupServicer
	verified string
}

func (v *verifyOnlyBackups) VerifyBackup(_ context.Context, id string) (*service.VerifyResult, error) {
	v.verified = id
	return &service.VerifyResult{}, nil
}

func TestVerifyStandaloneBackup_FallsBackToVerifyBackup(t *testing.T) {
	svc := &verifyOnlyBackups{}
	res, err := verifyStandaloneBackup(context.Background(), svc, "b1", "ignored-key")
	if err != nil || res == nil {
		t.Fatalf("verifyStandaloneBackup = %v, %v", res, err)
	}
	if svc.verified != "b1" {
		t.Fatalf("verified %q; want b1", svc.verified)
	}
}

func TestRestoreStandaloneFromBackup_ReportsTheFailingPhase(t *testing.T) {
	conflict := &startFlags{backupDir: t.TempDir(), backupDestination: &qrdbconfig.ObjstoreConfig{}, restoreBackupID: "x"}
	var re *RestoreBackupError
	err := restoreStandaloneFromBackup(context.Background(), conflict, newBootUnitNode(t).provider(), service.RestorePartAll, nil, audit.FailClosed)
	if !errors.As(err, &re) || re.Phase != "open-backup-store" {
		t.Fatalf("restore with conflicting repositories = %v; want the open-backup-store phase", err)
	}
	missing := &startFlags{backupDir: t.TempDir(), restoreBackupID: "missing"}
	err = restoreStandaloneFromBackup(context.Background(), missing, newBootUnitNode(t).provider(), service.RestorePartAll, nil, audit.FailClosed)
	if !errors.As(err, &re) || re.Phase != "verify" {
		t.Fatalf("restore of a missing backup = %v; want the verify phase", err)
	}
}

func TestCheckBootRestoreTarget_UnreadableStoreDir(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "tenants"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	var dde *DataDirError
	if err := checkBootRestoreTarget(dir); !errors.As(err, &dde) {
		t.Fatalf("checkBootRestoreTarget over a file = %v; want DataDirError", err)
	}
}
