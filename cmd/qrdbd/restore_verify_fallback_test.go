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
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// verifyOnlyBackups is a backup service that verifies without a key
// reference.
type verifyOnlyBackups struct {
	service.BackupServicer
	verified string
	result   service.VerifyResult
}

func (v *verifyOnlyBackups) VerifyBackup(_ context.Context, id string) (*service.VerifyResult, error) {
	v.verified = id
	return &v.result, nil
}

// keyRefBackups is one that can verify under a key reference as well.
type keyRefBackups struct {
	verifyOnlyBackups
	keyRefID, keyRef string
}

func (v *keyRefBackups) VerifyBackupWithKeyRef(_ context.Context, id, keyRef string) (*service.VerifyResult, error) {
	v.keyRefID, v.keyRef = id, keyRef
	return &v.result, nil
}

// TestVerifyStandaloneBackup_FallsBackToVerifyBackup: the operator's key
// reference reaches a service that can verify under it, and only a service
// that cannot verifies without it.
func TestVerifyStandaloneBackup_FallsBackToVerifyBackup(t *testing.T) {
	plain := &verifyOnlyBackups{}
	res, err := verifyStandaloneBackup(context.Background(), plain, "b1", "ignored-key")
	if err != nil || res != &plain.result {
		t.Fatalf("verifyStandaloneBackup = %v, %v; want the service's own result", res, err)
	}
	if plain.verified != "b1" {
		t.Fatalf("verified %q; want b1", plain.verified)
	}

	keyed := &keyRefBackups{}
	res, err = verifyStandaloneBackup(context.Background(), keyed, "b2", "recovery-key")
	if err != nil || res != &keyed.result {
		t.Fatalf("verifyStandaloneBackup = %v, %v; want the service's own result", res, err)
	}
	if keyed.keyRefID != "b2" || keyed.keyRef != "recovery-key" || keyed.verified != "" {
		t.Fatalf("verified %q under %q, and %q without a key; want b2 under recovery-key alone", keyed.keyRefID, keyed.keyRef, keyed.verified)
	}
}

// TestRestoreStandaloneFromBackup_ReportsTheFailingPhase: a repository that
// cannot be opened and a backup it does not hold are told apart.
func TestRestoreStandaloneFromBackup_ReportsTheFailingPhase(t *testing.T) {
	conflict := &startFlags{backupDir: t.TempDir(), backupDestination: &qrdbconfig.ObjstoreConfig{}, restoreBackupID: "x"}
	err := restoreStandaloneFromBackup(context.Background(), conflict, newBootUnitNode(t).provider(), service.RestorePartAll, nil, audit.FailClosed)
	requirePhase(t, err, "open-backup-store")

	missing := &startFlags{backupDir: t.TempDir(), restoreBackupID: "missing"}
	err = restoreStandaloneFromBackup(context.Background(), missing, newBootUnitNode(t).provider(), service.RestorePartAll, nil, audit.FailClosed)
	requirePhase(t, err, "verify")
}

// Every store directory is checked, and one that is there but cannot be
// listed refuses the restore: it never counts as empty.
func TestCheckBootRestoreTarget_UnreadableStoreDir(t *testing.T) {
	for _, name := range []string{"pebble", "file", "objstore", "objstore-lsm", "objstore-lsm-cache", "vector", "tenant-homes", "tenants"} {
		if !slices.Contains(bootRestoreStoreDirs, name) {
			t.Errorf("%s is not checked", name)
		}
	}
	for _, name := range bootRestoreStoreDirs {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			p := filepath.Join(dir, name)
			if err := checkBootRestoreTarget(dir); err != nil {
				t.Fatalf("no store: %v", err)
			}

			refused := func(state string) {
				t.Helper()
				var dde *DataDirError
				if err := checkBootRestoreTarget(dir); !errors.As(err, &dde) || dde.Path != p {
					t.Fatalf("%s: %v; want *DataDirError for %s", state, err, p)
				}
				if err := os.Remove(p); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
				t.Fatal(err)
			}
			refused("a file")
			if err := os.Symlink(filepath.Join(dir, "unmounted"), p); err != nil {
				t.Fatal(err)
			}
			refused("a link to a missing directory")

			if err := os.Mkdir(p, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := checkBootRestoreTarget(dir); err != nil {
				t.Fatalf("an empty store directory: %v", err)
			}
			if err := os.WriteFile(filepath.Join(p, "data"), []byte("x"), 0o600); err != nil {
				t.Fatal(err)
			}
			var notEmpty *service.RestoreTargetNotEmptyError
			if err := checkBootRestoreTarget(dir); !errors.As(err, &notEmpty) || notEmpty.Unit != p {
				t.Fatalf("a store: %v; want *RestoreTargetNotEmptyError for %s", err, p)
			}
		})
	}

	// A data directory that cannot be examined refuses too.
	notDir := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(notDir, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	var dde *DataDirError
	if err := checkBootRestoreTarget(notDir); !errors.As(err, &dde) {
		t.Fatalf("a data directory that is a file: %v; want *DataDirError", err)
	}
}
