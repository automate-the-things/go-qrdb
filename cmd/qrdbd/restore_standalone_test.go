package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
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
	return n
}

func (n *bootUnitNode) provider() service.StandaloneUnitProvider {
	prefix := func(db string) [][]byte { return [][]byte{[]byte(db + "/")} }
	fence := service.BackupFenceFunc(func(context.Context) (func(), error) { return func() {}, nil })
	return service.NewLocalUnitProvider(fence, func(_ context.Context, create []service.BackupUnit) ([]service.StandaloneUnitSource, error) {
		for _, u := range create {
			if u.Kind == service.BackupUnitTenant && n.tenants[u.TenantID] == nil {
				n.tenants[u.TenantID] = memory.NewStorage()
			}
		}
		out := []service.StandaloneUnitSource{{Unit: service.BackupUnit{Kind: service.BackupUnitSystem, Databases: []string{"default"}}, Store: n.system, DatabasePrefix: prefix}}
		if s := n.tenants["acme"]; s != nil {
			out = append(out, service.StandaloneUnitSource{Unit: service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: "acme", Databases: []string{"default"}}, Store: s, DatabasePrefix: prefix})
		}
		return out, nil
	}, n.audit)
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

// TestRestoreStandaloneFromBackup_FullRoundTrip restores every unit and the
// audit trail prefix onto a fresh node, then refuses a second restore onto
// the now non-empty node.
func TestRestoreStandaloneFromBackup_FullRoundTrip(t *testing.T) {
	src := newBootUnitNode(t, "acme")
	bootPut(t, src.system, "default/s1", "sys")
	bootPut(t, src.tenants["acme"], "default/a1", "acme")
	trail := []byte("rec-1\nrec-2\n")
	if err := os.WriteFile(src.audit, trail, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	backupDir := t.TempDir()
	keyDir, _ := seedStandaloneBackup(t, backupDir, "sa-backup", src)

	dst := newBootUnitNode(t)
	f := &startFlags{backupDir: backupDir, backupKeyDir: keyDir, restoreBackupID: "sa-backup"}
	if err := restoreStandaloneFromBackup(context.Background(), f, dst.provider(), service.RestorePartAll, nil, audit.FailClosed); err != nil {
		t.Fatalf("restoreStandaloneFromBackup: %v", err)
	}
	if got := bootGet(t, dst.system, "default/s1"); got != "sys" {
		t.Fatalf("system default/s1 = %q, want sys", got)
	}
	if got := bootGet(t, dst.tenants["acme"], "default/a1"); got != "acme" {
		t.Fatalf("acme default/a1 = %q, want acme", got)
	}
	if got, err := os.ReadFile(dst.audit); err != nil || !bytes.Equal(got, trail) {
		t.Fatalf("audit trail = %q, %v; want %q", got, err, trail)
	}

	err := restoreStandaloneFromBackup(context.Background(), f, dst.provider(), service.RestorePartAll, nil, audit.FailClosed)
	var notEmpty *service.RestoreTargetNotEmptyError
	if !errors.As(err, &notEmpty) {
		t.Fatalf("second restore = %v, want *service.RestoreTargetNotEmptyError", err)
	}
}

// TestRestoreStandaloneFromBackup_VerifyUsesKeyRefOverride pins Codex round 5
// finding 1: the backup is encrypted under key name "backup.key", the recovery
// node holds that key only as "recovery.key", and the restore names
// "recovery.key". Boot verification opens the manifest under the override, so
// verify and restore both succeed; without the override verification fails.
func TestRestoreStandaloneFromBackup_VerifyUsesKeyRefOverride(t *testing.T) {
	src := newBootUnitNode(t, "acme")
	bootPut(t, src.system, "default/s1", "sys")
	backupDir := t.TempDir()
	keyDir, keyName := seedStandaloneBackup(t, backupDir, "sa-backup", src)
	if err := os.Rename(filepath.Join(keyDir, keyName), filepath.Join(keyDir, "recovery.key")); err != nil {
		t.Fatalf("Rename: %v", err)
	}

	without := newBootUnitNode(t)
	f := &startFlags{backupDir: backupDir, backupKeyDir: keyDir, restoreBackupID: "sa-backup"}
	err := restoreStandaloneFromBackup(context.Background(), f, without.provider(), service.RestorePartAll, nil, audit.FailClosed)
	var verifyErr *RestoreBackupVerifyError
	if !errors.As(err, &verifyErr) {
		t.Fatalf("restore without override = %v, want *RestoreBackupVerifyError", err)
	}

	dst := newBootUnitNode(t)
	f.restoreDecryptionKeyRef = "recovery.key"
	if err := restoreStandaloneFromBackup(context.Background(), f, dst.provider(), service.RestorePartAll, nil, audit.FailClosed); err != nil {
		t.Fatalf("restore with override: %v", err)
	}
	if got := bootGet(t, dst.system, "default/s1"); got != "sys" {
		t.Fatalf("system default/s1 = %q, want sys", got)
	}
}

// TestRestoreStandaloneFromBackup_RefusesRaftBackup: a raft backup is
// refused at a standalone boot with the run-mode mismatch.
func TestRestoreStandaloneFromBackup_RefusesRaftBackup(t *testing.T) {
	backupDir := t.TempDir()
	seedPlaintextBackup(t, backupDir, "raft-backup", 1, []byte("shard"))
	f := &startFlags{backupDir: backupDir, restoreBackupID: "raft-backup"}
	err := restoreStandaloneFromBackup(context.Background(), f, newBootUnitNode(t).provider(), service.RestorePartAll, nil, audit.FailClosed)
	var mismatch *service.BackupRunModeMismatchError
	if !errors.As(err, &mismatch) || mismatch.BackupMode != service.BackupRunModeRaft {
		t.Fatalf("restore of a raft backup = %v, want *service.BackupRunModeMismatchError from raft", err)
	}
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
	var restoreErr *RestoreBackupError
	if errors.As(err, &restoreErr) && restoreErr.Phase != "decrypt" {
		t.Fatalf("refused at phase %q, want decrypt (before any bootstrap)", restoreErr.Phase)
	}
}

// TestRestoreStandaloneFromBackup_RefusesPlaintextOptIn: standalone has no
// plaintext restore path, and a missing source is refused before anything.
func TestRestoreStandaloneFromBackup_RefusesPlaintextOptIn(t *testing.T) {
	f := &startFlags{backupDir: t.TempDir(), restoreBackupID: "x", allowPlaintextRestore: true}
	err := restoreStandaloneFromBackup(context.Background(), f, newBootUnitNode(t).provider(), service.RestorePartAll, nil, audit.FailClosed)
	var addr *service.BackupAddressingModeError
	if !errors.As(err, &addr) {
		t.Fatalf("plaintext opt-in = %v, want *service.BackupAddressingModeError", err)
	}
	var src *RestoreBackupSourceRequiredError
	if err := restoreStandaloneFromBackup(context.Background(), &startFlags{restoreBackupID: "x"}, newBootUnitNode(t).provider(), service.RestorePartAll, nil, audit.FailClosed); !errors.As(err, &src) {
		t.Fatalf("no source = %v, want *RestoreBackupSourceRequiredError", err)
	}
}
