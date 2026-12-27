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
