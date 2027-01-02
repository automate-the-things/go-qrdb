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
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/service/backupsink"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/file"
)

// TestRestoreStandaloneFromBackup_UsesInjectedKeyWrap: the standalone boot
// restore resolves a backup's key provider through the key-wrap provider
// injected into the daemon, as the shard restore does.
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

	prev := keyWrapInjection
	t.Cleanup(func() { keyWrapInjection = prev })
	restore := func(t *testing.T, inject func()) (*bootUnitNode, error) {
		t.Helper()
		keyWrapInjection = prev
		inject()
		dst := newBootUnitNode(t)
		f := &startFlags{backupDir: backupDir, restoreBackupID: "hw-backup"}
		return dst, restoreStandaloneFromBackup(context.Background(), f, dst.provider(), service.RestorePartAll, nil, audit.FailClosed)
	}

	for name, inject := range map[string]func(){
		"provider": func() { keyWrapInjection.provider = fake },
		"registry": func() { keyWrapInjection.registry = reg },
	} {
		t.Run(name, func(t *testing.T) {
			dst, err := restore(t, inject)
			if err != nil {
				t.Fatalf("restoreStandaloneFromBackup: %v", err)
			}
			if dst.tenants["acme"] == nil {
				t.Fatal("the restore made no store for acme")
			}
			if got := bootGet(t, dst.tenants["acme"], "default/a1"); got != "acme" {
				t.Fatalf("acme default/a1 = %q, want acme", got)
			}
		})
	}

	// The registry already holds the injected provider's id: the service is
	// refused before the backup is read.
	t.Run("conflict", func(t *testing.T) {
		dst, err := restore(t, func() { keyWrapInjection.provider, keyWrapInjection.registry = fake, reg })
		requirePhase(t, err, "open-backup-service")
		var dup *keywrap.ProviderAlreadyRegisteredError
		if !errors.As(err, &dup) {
			t.Fatalf("conflicting injection = %v, want *keywrap.ProviderAlreadyRegisteredError", err)
		}
		dst.requireUntouched(t)
	})
}

// failingUnits is a node whose system store refuses the import.
type failingUnits struct {
	service.StandaloneUnitProvider
	err error
}

func (u failingUnits) RestoreUnit(context.Context, service.BackupUnit, []byte) error { return u.err }

// TestRestoreStandaloneFromBackup_StoreVerifyAndImportFaults: each fault is
// reported at its own phase, with its own type, and a fault before the import
// leaves the node as it was.
func TestRestoreStandaloneFromBackup_StoreVerifyAndImportFaults(t *testing.T) {
	ctx := context.Background()
	run := func(f *startFlags, units service.StandaloneUnitProvider, part service.RestorePart) error {
		return restoreStandaloneFromBackup(ctx, f, units, part, nil, audit.FailClosed)
	}

	dst := newBootUnitNode(t)
	err := run(&startFlags{backupDir: t.TempDir(), backupDestination: &qrdbconfig.ObjstoreConfig{}, restoreBackupID: "x"}, dst.provider(), service.RestorePartAll)
	requirePhase(t, err, "open-backup-store")
	dst.requireUntouched(t)

	backupDir, keyDir, _ := seedTwoUnitBackup(t)

	err = run(&startFlags{backupDir: backupDir, backupKeyDir: keyDir, restoreBackupID: "missing"}, dst.provider(), service.RestorePartAll)
	requirePhase(t, err, "verify")
	var unknown *service.BackupNotFoundError
	if !errors.As(err, &unknown) {
		t.Fatalf("unknown backup = %v, want *service.BackupNotFoundError", err)
	}
	dst.requireUntouched(t)

	// A key reference can hold a secret, such as a token's PIN: the refusal
	// names the backup and not the reference.
	const keyRef = "pin-value-1234"
	err = run(&startFlags{backupDir: backupDir, backupKeyDir: t.TempDir(), restoreBackupID: "sa-backup", restoreDecryptionKeyRef: keyRef}, dst.provider(), service.RestorePartAll)
	var invalid *RestoreBackupVerifyError
	if !errors.As(err, &invalid) {
		requirePhase(t, err, "decrypt")
		var refused *service.BackupDecryptionFailedError
		if !errors.As(err, &refused) {
			t.Fatalf("backup under a missing key = %v, want *service.BackupDecryptionFailedError", err)
		}
	}
	if strings.Contains(err.Error(), keyRef) {
		t.Fatalf("the refusal shows the key reference: %v", err)
	}
	dst.requireUntouched(t)

	// A target that already holds the unit refuses the import and keeps
	// what it holds.
	held := newBootUnitNode(t, "acme")
	bootPut(t, held.tenants["acme"], "default/own", "own")
	good := &startFlags{backupDir: backupDir, backupKeyDir: keyDir, restoreBackupID: "sa-backup"}
	err = run(good, held.provider(), service.RestorePartTenants)
	requirePhase(t, err, "import")
	var notEmpty *service.RestoreTargetNotEmptyError
	if !errors.As(err, &notEmpty) {
		t.Fatalf("restore over a held unit = %v, want *service.RestoreTargetNotEmptyError", err)
	}
	if got := bootGet(t, held.tenants["acme"], "default/own"); got != "own" {
		t.Fatalf("the refused restore changed the held unit: %q", got)
	}
	if got := bootGet(t, held.tenants["acme"], "default/a1"); got != "" {
		t.Fatalf("the refused restore wrote %q into the held unit", got)
	}

	// A write that fails is the import's, with its cause kept.
	full := errors.New("disk full")
	err = run(good, failingUnits{StandaloneUnitProvider: dst.provider(), err: full}, service.RestorePartSystem)
	requirePhase(t, err, "import")
	if !errors.Is(err, full) {
		t.Fatalf("failed write = %v, want its cause", err)
	}
}

func writeTrail(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func wantTrail(t *testing.T, path, content string) {
	t.Helper()
	got, err := os.ReadFile(path)
	if err != nil || string(got) != content {
		t.Fatalf("trail = %q, %v; want %q", got, err, content)
	}
}

func wantNoTrail(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Lstat(%s) = %v; want no trail", path, err)
	}
}

func TestBootRestoreTrail_StatesAndUndo(t *testing.T) {
	errPhase := errors.New("audit phase failed")
	begin := func(t *testing.T, path string) *bootRestoreTrail {
		t.Helper()
		tr, err := beginBootRestoreTrail(path)
		if err != nil {
			t.Fatalf("beginBootRestoreTrail: %v", err)
		}
		t.Cleanup(tr.release)
		return tr
	}
	// rotated is a rotated file of the trail at path.
	rotated := func(path string) string { return strings.TrimSuffix(path, ".trail") + "-1.trail" }
	// importing returns an audit phase that writes content to a new active
	// file and to a rotated one, as RestoreAudit does, and then returns err.
	importing := func(t *testing.T, path, content string, err error) func() error {
		return func() error {
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
			writeTrail(t, rotated(path), content)
			writeTrail(t, path, content)
			return err
		}
	}

	for _, before := range []string{"absent", "empty"} {
		restored := func(t *testing.T, path string) {
			t.Helper()
			wantNoTrail(t, rotated(path))
			if before == "absent" {
				wantNoTrail(t, path)
			} else {
				wantTrail(t, path, "")
			}
		}
		setup := func(t *testing.T) (string, *bootRestoreTrail) {
			t.Helper()
			path := filepath.Join(t.TempDir(), "audit.trail")
			if before == "empty" {
				writeTrail(t, path, "")
			}
			return path, begin(t, path)
		}
		t.Run(before, func(t *testing.T) {
			t.Run("imported", func(t *testing.T) {
				path, tr := setup(t)
				if err := tr.importTrail(importing(t, path, "imported", nil)); err != nil {
					t.Fatal(err)
				}
				tr.undo()
				restored(t, path)
				tr.undo()
			})
			t.Run("part imported", func(t *testing.T) {
				path, tr := setup(t)
				if err := tr.importTrail(importing(t, path, "imp", errPhase)); !errors.Is(err, errPhase) {
					t.Fatalf("importTrail = %v; want the phase's error", err)
				}
				tr.undo()
				restored(t, path)
			})
			t.Run("stopped before the import", func(t *testing.T) {
				path, tr := setup(t)
				tr.undo()
				restored(t, path)
			})
			t.Run("completed", func(t *testing.T) {
				path, tr := setup(t)
				if err := tr.importTrail(importing(t, path, "imported", nil)); err != nil {
					t.Fatal(err)
				}
				tr.complete()
				tr.undo()
				wantTrail(t, path, "imported")
				wantTrail(t, rotated(path), "imported")
			})
			t.Run("filled by another writer", func(t *testing.T) {
				path, tr := setup(t)
				writeTrail(t, path, "other")
				var notEmpty *service.RestoreTargetNotEmptyError
				if err := tr.importTrail(func() error { t.Error("the audit phase ran"); return nil }); !errors.As(err, &notEmpty) {
					t.Fatalf("importTrail = %v; want *RestoreTargetNotEmptyError", err)
				}
				tr.undo()
				wantTrail(t, path, "other")
			})
			t.Run("refused by the audit phase", func(t *testing.T) {
				path, tr := setup(t)
				var notEmpty *service.RestoreTargetNotEmptyError
				if err := tr.importTrail(importing(t, path, "other", &service.RestoreTargetNotEmptyError{Unit: "audit"})); !errors.As(err, &notEmpty) {
					t.Fatalf("importTrail = %v; want *RestoreTargetNotEmptyError", err)
				}
				tr.undo()
				wantTrail(t, path, "other")
			})
			t.Run("nothing imported and another writer's records", func(t *testing.T) {
				path, tr := setup(t)
				if err := tr.importTrail(func() error { return errPhase }); !errors.Is(err, errPhase) {
					t.Fatalf("importTrail = %v; want the phase's error", err)
				}
				writeTrail(t, path, "other")
				if err := tr.takeBack(); !errors.Is(err, errBootRestoreTrailNotOurs) {
					t.Fatalf("takeBack = %v; want %v", err, errBootRestoreTrailNotOurs)
				}
				wantTrail(t, path, "other")
			})
			t.Run("appended by another writer after the import", func(t *testing.T) {
				path, tr := setup(t)
				if err := tr.importTrail(importing(t, path, "imported", nil)); err != nil {
					t.Fatal(err)
				}
				writeTrail(t, path, "imported, other")
				tr.undo()
				wantTrail(t, path, "imported, other")
				wantTrail(t, rotated(path), "imported")
			})
			t.Run("rotated file before the import", func(t *testing.T) {
				path, tr := setup(t)
				writeTrail(t, rotated(path), "other")
				var notEmpty *service.RestoreTargetNotEmptyError
				if err := tr.importTrail(func() error { t.Error("the audit phase ran"); return nil }); !errors.As(err, &notEmpty) {
					t.Fatalf("importTrail = %v; want *RestoreTargetNotEmptyError", err)
				}
				tr.undo()
				wantTrail(t, rotated(path), "other")
				if before == "absent" {
					wantNoTrail(t, path)
				} else {
					wantTrail(t, path, "")
				}
			})
			t.Run("locked against audit loggers", func(t *testing.T) {
				path, tr := setup(t)
				open := func() (*audit.ChainFileLogger, error) {
					return audit.NewFileLoggerIn(filepath.Dir(path), filepath.Base(path))
				}
				if l, err := open(); !errors.Is(err, audit.ErrTrailInUse) {
					t.Fatalf("open during the restore = %v, %v; want %v", l, err, audit.ErrTrailInUse)
				}
				if err := tr.importTrail(importing(t, path, "", nil)); err != nil {
					t.Fatal(err)
				}
				tr.handOver()
				l, err := open()
				if err != nil {
					t.Fatalf("open after the hand-over: %v", err)
				}
				// The trail is the size the import left, and still the
				// logger's: removing it would lose what it appends next.
				if err := tr.takeBack(); !errors.Is(err, audit.ErrTrailInUse) {
					t.Fatalf("takeBack under an open logger = %v; want %v", err, audit.ErrTrailInUse)
				}
				if next, err := beginBootRestoreTrail(path); next != nil || !errors.Is(err, audit.ErrTrailInUse) {
					t.Fatalf("begin under an open logger = %v, %v; want %v", next, err, audit.ErrTrailInUse)
				}
				if err := l.Close(); err != nil {
					t.Fatal(err)
				}
				tr.undo()
				restored(t, path)
			})
			t.Run("replaced", func(t *testing.T) {
				path, tr := setup(t)
				if err := tr.importTrail(importing(t, path, "imported", nil)); err != nil {
					t.Fatal(err)
				}
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
				writeTrail(t, path, "other")
				tr.undo()
				wantTrail(t, path, "other")
				wantTrail(t, rotated(path), "imported")
			})
			t.Run("gone", func(t *testing.T) {
				path, tr := setup(t)
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
				if err := tr.takeBack(); err != nil {
					t.Fatalf("takeBack = %v; want nothing to take back", err)
				}
				wantNoTrail(t, path)
			})
		})
	}

	t.Run("with records", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "audit.trail")
		writeTrail(t, path, "records")
		tr := begin(t, path)
		if err := tr.importTrail(func() error { return errPhase }); !errors.Is(err, errPhase) {
			t.Fatalf("importTrail = %v; want the phase's error", err)
		}
		tr.undo()
		wantTrail(t, path, "records")
	})

	t.Run("unreadable", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Log("root reads every file; the mode cases below prove nothing for it")
			return
		}
		for _, content := range []string{"", "records"} {
			path := filepath.Join(t.TempDir(), "audit.trail")
			writeTrail(t, path, content)
			if err := os.Chmod(path, 0); err != nil {
				t.Fatal(err)
			}
			var dde *DataDirError
			if tr, err := beginBootRestoreTrail(path); tr != nil || !errors.As(err, &dde) {
				t.Fatalf("beginBootRestoreTrail = %v, %v; want *DataDirError", tr, err)
			}
			if err := os.Chmod(path, 0o600); err != nil {
				t.Fatal(err)
			}
			wantTrail(t, path, content)
		}
	})

	t.Run("not a trail file", func(t *testing.T) {
		dir := t.TempDir()
		file := filepath.Join(dir, "file")
		writeTrail(t, file, "")
		link, sub := filepath.Join(dir, "link"), filepath.Join(dir, "sub")
		if err := os.Symlink("file", link); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(sub, 0o700); err != nil {
			t.Fatal(err)
		}
		var dde *DataDirError
		for _, path := range []string{link, sub} {
			if tr, err := beginBootRestoreTrail(path); tr != nil || !errors.As(err, &dde) || !errors.Is(err, errBootRestoreTrailNotRegular) {
				t.Fatalf("beginBootRestoreTrail(%s) = %v, %v; want not a regular file", path, tr, err)
			}
		}
		if tr, err := beginBootRestoreTrail(filepath.Join(file, "audit.trail")); tr != nil || !errors.As(err, &dde) {
			t.Fatalf("beginBootRestoreTrail under a file = %v, %v; want *DataDirError", tr, err)
		}
	})

	t.Run("no boot restore", func(_ *testing.T) {
		var none *bootRestoreTrail
		none.complete()
		none.undo()
	})
}
