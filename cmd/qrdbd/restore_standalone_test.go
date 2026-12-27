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
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/service/backupsink"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/file"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// bootUnitNode is a standalone node's unit set over in-memory stores: the
// system store and one store per tenant, created on demand for a restore.
type bootUnitNode struct {
	system  storage.Storage
	tenants map[string]storage.Storage
	audit   string
}

func newBootUnitNode(t *testing.T, tenants ...string) *bootUnitNode {
	t.Helper()
	n := &bootUnitNode{system: memory.NewStorage(), tenants: map[string]storage.Storage{}, audit: filepath.Join(t.TempDir(), "audit.log")}
	for _, id := range tenants {
		n.tenants[id] = memory.NewStorage()
	}
	t.Cleanup(func() {
		_ = n.system.Close()
		for _, s := range n.tenants {
			_ = s.Close()
		}
	})
	return n
}

func (n *bootUnitNode) provider() service.StandaloneUnitProvider {
	fence := service.BackupFenceFunc(func(context.Context) (func(), error) { return func() {}, nil })
	return service.NewLocalUnitProvider(fence, func(_ context.Context, create []service.BackupUnit) ([]service.StandaloneUnitSource, error) {
		for _, u := range create {
			if u.Kind == service.BackupUnitTenant && n.tenants[u.TenantID] == nil {
				n.tenants[u.TenantID] = memory.NewStorage()
			}
		}
		out := []service.StandaloneUnitSource{{Unit: service.BackupUnit{Kind: service.BackupUnitSystem, Databases: []string{"default"}}, Store: n.system}}
		for id, s := range n.tenants {
			out = append(out, service.StandaloneUnitSource{Unit: service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: id, Databases: []string{"default"}}, Store: s})
		}
		return out, nil
	}, n.audit)
}

// requireUntouched fails unless n is as newBootUnitNode(t) made it: no
// tenant, an empty system store and no audit trail.
func (n *bootUnitNode) requireUntouched(t *testing.T) {
	t.Helper()
	if len(n.tenants) != 0 {
		t.Fatalf("the refused restore made %d tenant stores", len(n.tenants))
	}
	if _, err := os.Stat(n.audit); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the refused restore left an audit trail: %v", err)
	}
	system := []service.BackupUnit{{Kind: service.BackupUnitSystem}}
	if err := n.provider().CheckRestoreTargets(context.Background(), system, true); err != nil {
		t.Fatalf("the refused restore wrote to the node: %v", err)
	}
}

func bootPut(t *testing.T, s storage.Storage, key, value string) {
	t.Helper()
	if err := s.Set([]byte(key), []byte(value)); err != nil {
		t.Fatalf("Set: %v", err)
	}
}

func bootGet(t *testing.T, s storage.Storage, key string) string {
	t.Helper()
	v, err := s.Get([]byte(key))
	if err != nil {
		t.Fatalf("Get %s: %v", key, err)
	}
	return string(v)
}

// requirePhase fails unless err is a *RestoreBackupError at phase.
func requirePhase(t *testing.T, err error, phase string) {
	t.Helper()
	var re *RestoreBackupError
	if !errors.As(err, &re) || re.Phase != phase {
		t.Fatalf("restore = %v (%T), want *RestoreBackupError at phase %q", err, err, phase)
	}
}

// seedStandaloneBackup writes a standalone backup of src into dir and
// returns the key directory and key name it was sealed under.
func seedStandaloneBackup(t *testing.T, dir, id string, src *bootUnitNode) (string, string) {
	t.Helper()
	return seedStandaloneBackupFrom(t, dir, id, src.provider())
}

func seedStandaloneBackupFrom(t *testing.T, dir, id string, units service.StandaloneUnitProvider) (string, string) {
	t.Helper()
	keyDir := t.TempDir()
	key := make([]byte, 32)
	for i := range key {
		key[i] = byte(i + 7)
	}
	if err := os.WriteFile(filepath.Join(keyDir, "backup.key"), key, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	store, err := file.New(dir)
	if err != nil {
		t.Fatalf("file.New: %v", err)
	}
	defer func() { _ = store.Close() }()
	svc, err := service.NewBackupService(nil,
		service.WithStandaloneUnits(units),
		service.WithBackupSink(backupsink.New(store)),
		service.WithKeyDir(keyDir),
		service.WithIDGenerator(func() string { return id }),
	)
	if err != nil {
		t.Fatalf("NewBackupService: %v", err)
	}
	if _, err := svc.CreateBackup(context.Background(), service.BackupOptions{Destination: "local", KeyRef: "backup.key"}); err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	return keyDir, "backup.key"
}

// seedTwoUnitBackup writes a backup of a node with a system unit, the tenant
// acme and an audit trail, and returns its directories and the trail.
func seedTwoUnitBackup(t *testing.T) (backupDir, keyDir string, trail []byte) {
	t.Helper()
	src := newBootUnitNode(t, "acme")
	bootPut(t, src.system, "default/s1", "sys")
	bootPut(t, src.tenants["acme"], "default/a1", "acme")
	trail = []byte("rec-1\nrec-2\n")
	if err := os.WriteFile(src.audit, trail, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	backupDir = t.TempDir()
	keyDir, _ = seedStandaloneBackup(t, backupDir, "sa-backup", src)
	return backupDir, keyDir, trail
}

// TestRestoreStandaloneFromBackup_FullRoundTrip restores every unit and the
// audit trail prefix onto a fresh node, then refuses a second restore onto
// the now non-empty node.
func TestRestoreStandaloneFromBackup_FullRoundTrip(t *testing.T) {
	backupDir, keyDir, trail := seedTwoUnitBackup(t)

	dst := newBootUnitNode(t)
	f := &startFlags{backupDir: backupDir, backupKeyDir: keyDir, restoreBackupID: "sa-backup"}
	if err := restoreStandaloneFromBackup(context.Background(), f, dst.provider(), service.RestorePartAll, nil, audit.FailClosed); err != nil {
		t.Fatalf("restoreStandaloneFromBackup: %v", err)
	}
	if got := bootGet(t, dst.system, "default/s1"); got != "sys" {
		t.Fatalf("system default/s1 = %q, want sys", got)
	}
	if dst.tenants["acme"] == nil {
		t.Fatal("the restore made no store for acme")
	}
	if got := bootGet(t, dst.tenants["acme"], "default/a1"); got != "acme" {
		t.Fatalf("acme default/a1 = %q, want acme", got)
	}
	if got, err := os.ReadFile(dst.audit); err != nil || !bytes.Equal(got, trail) {
		t.Fatalf("audit trail = %q, %v; want %q", got, err, trail)
	}

	bootPut(t, dst.system, "default/s1", "newer")
	err := restoreStandaloneFromBackup(context.Background(), f, dst.provider(), service.RestorePartAll, nil, audit.FailClosed)
	requirePhase(t, err, "import")
	var notEmpty *service.RestoreTargetNotEmptyError
	if !errors.As(err, &notEmpty) {
		t.Fatalf("second restore = %v, want *service.RestoreTargetNotEmptyError", err)
	}
	if got := bootGet(t, dst.system, "default/s1"); got != "newer" {
		t.Fatalf("the refused restore overwrote default/s1 with %q", got)
	}
}

// TestRestoreStandaloneFromBackup_RestoresOnlyThePart: each part writes its
// own units and nothing else, so a boot can import them in its own order.
func TestRestoreStandaloneFromBackup_RestoresOnlyThePart(t *testing.T) {
	backupDir, keyDir, _ := seedTwoUnitBackup(t)
	f := &startFlags{backupDir: backupDir, backupKeyDir: keyDir, restoreBackupID: "sa-backup"}
	for _, tc := range []struct {
		name                  string
		part                  service.RestorePart
		audit, system, tenant bool
	}{
		{"audit", service.RestorePartAudit, true, false, false},
		{"system", service.RestorePartSystem, false, true, false},
		{"tenants", service.RestorePartTenants, false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dst := newBootUnitNode(t)
			if err := restoreStandaloneFromBackup(context.Background(), f, dst.provider(), tc.part, nil, audit.FailClosed); err != nil {
				t.Fatalf("restoreStandaloneFromBackup: %v", err)
			}
			_, auditErr := os.Stat(dst.audit)
			if got := auditErr == nil; got != tc.audit {
				t.Errorf("audit trail restored = %v, want %v", got, tc.audit)
			}
			if got := bootGet(t, dst.system, "default/s1") == "sys"; got != tc.system {
				t.Errorf("system unit restored = %v, want %v", got, tc.system)
			}
			if got := dst.tenants["acme"] != nil; got != tc.tenant {
				t.Errorf("tenant unit restored = %v, want %v", got, tc.tenant)
			}
		})
	}
}

// TestRestoreStandaloneFromBackup_VerifyUsesKeyRefOverride: the backup is
// encrypted under key name "backup.key" and the recovery node holds that key
// only as "recovery.key". The restore that names "recovery.key" succeeds;
// the one that does not is refused before it writes.
func TestRestoreStandaloneFromBackup_VerifyUsesKeyRefOverride(t *testing.T) {
	backupDir, keyDir, _ := seedTwoUnitBackup(t)
	if err := os.Rename(filepath.Join(keyDir, "backup.key"), filepath.Join(keyDir, "recovery.key")); err != nil {
		t.Fatalf("Rename: %v", err)
	}

	without := newBootUnitNode(t)
	f := &startFlags{backupDir: backupDir, backupKeyDir: keyDir, restoreBackupID: "sa-backup"}
	err := restoreStandaloneFromBackup(context.Background(), f, without.provider(), service.RestorePartAll, nil, audit.FailClosed)
	// A service that opens the manifest to verify finds the backup invalid;
	// one that verifies the checksum alone is refused at the decryption.
	var verifyErr *RestoreBackupVerifyError
	if !errors.As(err, &verifyErr) {
		requirePhase(t, err, "decrypt")
	}
	without.requireUntouched(t)

	dst := newBootUnitNode(t)
	f.restoreDecryptionKeyRef = "recovery.key"
	if err := restoreStandaloneFromBackup(context.Background(), f, dst.provider(), service.RestorePartAll, nil, audit.FailClosed); err != nil {
		t.Fatalf("restore with override: %v", err)
	}
	if got := bootGet(t, dst.system, "default/s1"); got != "sys" {
		t.Fatalf("system default/s1 = %q, want sys", got)
	}
}

// TestRestoreStandaloneFromBackup_TamperedBackupWritesNothing: a backup
// whose stored bytes changed is refused before the first write. With the
// checksum left stale the verification refuses it; with the checksum made to
// match, as a writer to the repository can, the authentication does, also
// when the part asked for is not the unit that changed.
func TestRestoreStandaloneFromBackup_TamperedBackupWritesNothing(t *testing.T) {
	ctx := context.Background()
	for _, fixChecksum := range []bool{false, true} {
		name := "stale checksum"
		if fixChecksum {
			name = "matching checksum"
		}
		t.Run(name, func(t *testing.T) {
			backupDir, keyDir, _ := seedTwoUnitBackup(t)
			store, err := file.New(backupDir)
			if err != nil {
				t.Fatalf("file.New: %v", err)
			}
			defer func() { _ = store.Close() }()
			sink := backupsink.New(store)
			info, err := sink.ReadInfo(ctx, "sa-backup")
			if err != nil {
				t.Fatalf("ReadInfo: %v", err)
			}
			shards, err := sink.ReadShards(ctx, "sa-backup")
			if err != nil {
				t.Fatalf("ReadShards: %v", err)
			}
			envelope, err := sink.ReadEnvelope(ctx, "sa-backup")
			if err != nil {
				t.Fatalf("ReadEnvelope: %v", err)
			}
			// The last unit in the manifest's order, so units before it open.
			ids := make([]uint64, 0, len(shards))
			for id := range shards {
				ids = append(ids, id)
			}
			last := shards[slices.Max(ids)]
			last[len(last)-1] ^= 0xFF
			if err := sink.Write(ctx, *info, shards, envelope); err != nil {
				t.Fatalf("Write: %v", err)
			}
			if fixChecksum {
				checker, err := service.NewBackupService(nil, service.WithStandaloneUnits(newBootUnitNode(t).provider()),
					service.WithBackupSink(sink), service.WithKeyDir(keyDir))
				if err != nil {
					t.Fatalf("NewBackupService: %v", err)
				}
				res, err := checker.VerifyBackup(ctx, "sa-backup")
				if err != nil {
					t.Fatalf("VerifyBackup: %v", err)
				}
				if res.ActualChecksum == info.Checksum {
					t.Fatal("the tampering did not change the checksum")
				}
				info.Checksum = res.ActualChecksum
				if err := sink.Write(ctx, *info, shards, envelope); err != nil {
					t.Fatalf("Write: %v", err)
				}
			}

			f := &startFlags{backupDir: backupDir, backupKeyDir: keyDir, restoreBackupID: "sa-backup"}
			for _, part := range []service.RestorePart{service.RestorePartAll, service.RestorePartAudit, service.RestorePartSystem, service.RestorePartTenants} {
				dst := newBootUnitNode(t)
				err := restoreStandaloneFromBackup(ctx, f, dst.provider(), part, nil, audit.FailClosed)
				var verifyErr *RestoreBackupVerifyError
				if !fixChecksum && !errors.As(err, &verifyErr) {
					t.Fatalf("part %d = %v, want *RestoreBackupVerifyError", part, err)
				}
				if fixChecksum && !errors.As(err, &verifyErr) {
					requirePhase(t, err, "decrypt")
				}
				dst.requireUntouched(t)
			}
		})
	}
}

// TestRestoreStandaloneFromBackup_RefusesRaftBackup: a raft backup is
// refused at a standalone boot with the run-mode mismatch.
func TestRestoreStandaloneFromBackup_RefusesRaftBackup(t *testing.T) {
	backupDir := t.TempDir()
	seedPlaintextBackup(t, backupDir, "raft-backup", 1, []byte("shard"))
	f := &startFlags{backupDir: backupDir, restoreBackupID: "raft-backup"}
	dst := newBootUnitNode(t)
	err := restoreStandaloneFromBackup(context.Background(), f, dst.provider(), service.RestorePartAll, nil, audit.FailClosed)
	var mismatch *service.BackupRunModeMismatchError
	if !errors.As(err, &mismatch) || mismatch.BackupMode != service.BackupRunModeRaft || mismatch.NodeMode != service.BackupRunModeStandalone {
		t.Fatalf("restore of a raft backup = %v, want *service.BackupRunModeMismatchError from raft", err)
	}
	requirePhase(t, err, "decrypt")
	dst.requireUntouched(t)
}

// TestRestoreShardFromBackup_RefusesStandaloneBackup is the other direction:
// the offline Raft boot restore refuses a standalone backup with the typed
// mismatch at the decrypt phase, before any shard is bootstrapped (the nil
// host would fail any bootstrap with a different error).
func TestRestoreShardFromBackup_RefusesStandaloneBackup(t *testing.T) {
	backupDir, keyDir, _ := seedBootRestoreBackup(t)
	f := &startFlags{backupDir: backupDir, restoreBackupID: "boot", backupKeyDir: keyDir}
	err := restoreShardFromBackup(context.Background(), f, nil, nil, quicraftconfig.Config{ShardID: 1}, nil, audit.FailClosed)
	var mismatch *service.BackupRunModeMismatchError
	if !errors.As(err, &mismatch) || mismatch.BackupMode != service.BackupRunModeStandalone || mismatch.NodeMode != service.BackupRunModeRaft {
		t.Fatalf("raft boot restore of a standalone backup = %v, want *service.BackupRunModeMismatchError from standalone", err)
	}
	requirePhase(t, err, "decrypt")
}

// TestRestoreStandaloneFromBackup_RefusesPlaintextOptIn: standalone has no
// plaintext restore path, so the opt-in is refused even for a backup that
// would restore without it, and a missing source is refused.
func TestRestoreStandaloneFromBackup_RefusesPlaintextOptIn(t *testing.T) {
	backupDir, keyDir, _ := seedTwoUnitBackup(t)
	dst := newBootUnitNode(t)
	f := &startFlags{backupDir: backupDir, backupKeyDir: keyDir, restoreBackupID: "sa-backup", allowPlaintextRestore: true}
	err := restoreStandaloneFromBackup(context.Background(), f, dst.provider(), service.RestorePartAll, nil, audit.FailClosed)
	var addr *service.BackupAddressingModeError
	if !errors.As(err, &addr) || addr.Mode != service.BackupRunModeStandalone {
		t.Fatalf("plaintext opt-in = %v, want *service.BackupAddressingModeError", err)
	}
	requirePhase(t, err, "decrypt")
	dst.requireUntouched(t)

	var src *RestoreBackupSourceRequiredError
	if err := restoreStandaloneFromBackup(context.Background(), &startFlags{restoreBackupID: "x"}, dst.provider(), service.RestorePartAll, nil, audit.FailClosed); !errors.As(err, &src) {
		t.Fatalf("no source = %v, want *RestoreBackupSourceRequiredError", err)
	}
}
