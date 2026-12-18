package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/service/backupsink"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/file"
)

func TestBootRestoreTrail_StatesAndUndo(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "file")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}

	// A trail path that cannot be examined stops the boot.
	var dd *DataDirError
	if tr, err := beginBootRestoreTrail(filepath.Join(file, "audit.trail")); tr != nil || !errors.As(err, &dd) {
		t.Fatalf("beginBootRestoreTrail under a file = %v, %v; want *DataDirError", tr, err)
	}

	// Nothing to undo: no trail, a completed restore, a trail that held records.
	var none *bootRestoreTrail
	none.complete()
	none.undo()
	held, err := beginBootRestoreTrail(file)
	if err != nil || held.absent || held.empty {
		t.Fatalf("beginBootRestoreTrail of a written trail = %+v, %v", held, err)
	}
	held.undo()
	if got, _ := os.ReadFile(file); string(got) != "x" {
		t.Fatalf("undo touched a trail that held records: %q", got)
	}

	absent := filepath.Join(dir, "absent.trail")
	done, err := beginBootRestoreTrail(absent)
	if err != nil || !done.absent {
		t.Fatalf("beginBootRestoreTrail of no trail = %+v, %v", done, err)
	}
	if err := os.WriteFile(absent, []byte("imported"), 0o600); err != nil {
		t.Fatal(err)
	}
	done.complete()
	done.undo()
	if _, err := os.Stat(absent); err != nil {
		t.Fatalf("undo removed the trail of a completed restore: %v", err)
	}

	// A restore that stopped before writing the trail leaves nothing to remove.
	never, err := beginBootRestoreTrail(filepath.Join(dir, "never.trail"))
	if err != nil {
		t.Fatal(err)
	}
	never.undo()

	// An absent trail the restore wrote is removed; an empty one is emptied.
	gone, err := beginBootRestoreTrail(filepath.Join(dir, "gone.trail"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(gone.path, []byte("imported"), 0o600); err != nil {
		t.Fatal(err)
	}
	gone.undo()
	if _, err := os.Stat(gone.path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("undo left the imported trail: %v", err)
	}
	emptyPath := filepath.Join(dir, "empty.trail")
	if err := os.WriteFile(emptyPath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	empty, err := beginBootRestoreTrail(emptyPath)
	if err != nil || !empty.empty {
		t.Fatalf("beginBootRestoreTrail of an empty trail = %+v, %v", empty, err)
	}
	if err := os.WriteFile(emptyPath, []byte("imported"), 0o600); err != nil {
		t.Fatal(err)
	}
	empty.undo()
	if fi, err := os.Stat(emptyPath); err != nil || fi.Size() != 0 {
		t.Fatalf("undo of an empty trail = %v, %v; want it empty", fi, err)
	}

	// An empty trail replaced by something that cannot be truncated is
	// reported, not hidden.
	if err := os.Remove(emptyPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(emptyPath, 0o700); err != nil {
		t.Fatal(err)
	}
	empty.undo()
	if fi, err := os.Stat(emptyPath); err != nil || !fi.IsDir() {
		t.Fatalf("undo over a directory = %v, %v", fi, err)
	}
}

// The standalone boot restore resolves a backup's key provider through the
// key-wrap provider injected into the daemon, as the shard restore does.
func TestRestoreStandaloneFromBackup_UsesInjectedKeyWrap(t *testing.T) {
	fake := &fakeInjectedProvider{id: "fake-hw"}
	reg := keywrap.NewRegistry()
	if err := reg.Register("fake-hw", func() (keywrap.Provider, error) { return fake, nil }); err != nil {
		t.Fatalf("Register: %v", err)
	}
	src := newBootUnitNode(t, "acme")
	bootPut(t, src.tenants["acme"], "default/a1", "acme")
	backupDir := t.TempDir()
	store, err := file.New(backupDir)
	if err != nil {
		t.Fatalf("file.New: %v", err)
	}
	seed, err := service.NewBackupService(nil,
		service.WithStandaloneUnits(src.provider()),
		service.WithBackupSink(backupsink.New(store)),
		service.WithKeyWrapProvider(fake),
		service.WithIDGenerator(func() string { return "hw-backup" }),
	)
	if err != nil {
		t.Fatalf("NewBackupService: %v", err)
	}
	if _, err := seed.CreateBackup(context.Background(), service.BackupOptions{Destination: "local", KeyProviderID: "fake-hw", KeyRef: "irrelevant-to-the-fake"}); err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	_ = store.Close()

	for name, inject := range map[string]func(){
		"provider": func() { keyWrapInjection.provider = fake },
		"registry": func() { keyWrapInjection.registry = reg },
	} {
		t.Run(name, func(t *testing.T) {
			prev := keyWrapInjection
			inject()
			t.Cleanup(func() { keyWrapInjection = prev })
			dst := newBootUnitNode(t)
			f := &startFlags{backupDir: backupDir, restoreBackupID: "hw-backup"}
			if err := restoreStandaloneFromBackup(context.Background(), f, dst.provider(), service.RestorePartAll, nil, audit.FailClosed); err != nil {
				t.Fatalf("restoreStandaloneFromBackup: %v", err)
			}
			if got := bootGet(t, dst.tenants["acme"], "default/a1"); got != "acme" {
				t.Fatalf("acme default/a1 = %q, want acme", got)
			}
		})
	}
}

func TestRestoreStandaloneFromBackup_StoreVerifyAndImportFaults(t *testing.T) {
	ctx := context.Background()
	var re *RestoreBackupError

	f := &startFlags{backupDir: t.TempDir(), backupDestination: &qrdbconfig.ObjstoreConfig{}, restoreBackupID: "x"}
	if err := restoreStandaloneFromBackup(ctx, f, newBootUnitNode(t).provider(), service.RestorePartAll, nil, audit.FailClosed); !errors.As(err, &re) || re.Phase != "open-backup-store" {
		t.Fatalf("conflicting backup sources = %v, want the open-backup-store phase", err)
	}

	src := newBootUnitNode(t, "acme")
	bootPut(t, src.tenants["acme"], "default/a1", "acme")
	backupDir := t.TempDir()
	keyDir, _ := seedStandaloneBackup(t, backupDir, "sa-backup", src)

	if err := restoreStandaloneFromBackup(ctx, &startFlags{backupDir: backupDir, backupKeyDir: keyDir, restoreBackupID: "missing"},
		newBootUnitNode(t).provider(), service.RestorePartAll, nil, audit.FailClosed); !errors.As(err, &re) || re.Phase != "verify" {
		t.Fatalf("unknown backup = %v, want the verify phase", err)
	}

	var ve *RestoreBackupVerifyError
	if err := restoreStandaloneFromBackup(ctx, &startFlags{backupDir: backupDir, backupKeyDir: t.TempDir(), restoreBackupID: "sa-backup"},
		newBootUnitNode(t).provider(), service.RestorePartAll, nil, audit.FailClosed); err == nil || (!errors.As(err, &ve) && !errors.As(err, &re)) {
		t.Fatalf("backup under a missing key = %v, want a verify refusal", err)
	}

	// A target that already holds the unit refuses the import.
	dst := newBootUnitNode(t, "acme")
	bootPut(t, dst.tenants["acme"], "default/own", "own")
	var notEmpty *service.RestoreTargetNotEmptyError
	if err := restoreStandaloneFromBackup(ctx, &startFlags{backupDir: backupDir, backupKeyDir: keyDir, restoreBackupID: "sa-backup"},
		dst.provider(), service.RestorePartTenants, nil, audit.FailClosed); !errors.As(err, &re) || re.Phase != "import" || !errors.As(err, &notEmpty) {
		t.Fatalf("restore over a held unit = %v, want an import-phase *RestoreTargetNotEmptyError", err)
	}
}
