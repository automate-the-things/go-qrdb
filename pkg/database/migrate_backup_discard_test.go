// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package database

import (
	"context"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync"
)

// failBackupRemoves makes every single-entry removal under dir's backup
// fail with errInjected until the returned function is called.
func failBackupRemoves(t *testing.T, dir string) (heal func()) {
	t.Helper()
	backup := dir + backupSuffix
	restore := fsync.SetRemoveForTest(func(p string) error {
		if p == backup || strings.HasPrefix(p, backup+string(filepath.Separator)) {
			return errInjected
		}
		return os.Remove(p)
	})
	t.Cleanup(restore)
	return restore
}

// TestNodeStoreMigration_BackupDiscardFault_KeepsJournalUntilBackupGone
// proves the backup removal is a condition of the migration's completion:
// a backup that cannot be removed fails Run with ErrMigrationRetirePending,
// the committed journal stays (never PhaseComplete), and the live store
// reads under the keyed root key. The in-process finish refuses the same
// way while the fault holds, and once it clears it removes the backup and
// then the journal.
func TestNodeStoreMigration_BackupDiscardFault_KeepsJournalUntilBackupGone(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "file")
	pairs := fileStorePairs(8)
	f := NewFileStoreMigrationForTest(t, dir, pairs)
	heal := failBackupRemoves(t, dir)

	err := f.Run()
	if !errors.Is(err, ErrMigrationRetirePending) || !errors.Is(err, errInjected) {
		t.Fatalf("Run with a failing backup removal = %v, want ErrMigrationRetirePending wrapping the fault", err)
	}
	j, jerr := seal.LoadMigrationJournalFrom(ctx, f.raw, "root-key")
	if jerr != nil || j == nil || !j.Committed() || j.Phase == seal.PhaseComplete {
		t.Fatalf("journal after the failed backup removal = %+v, %v; want the committed journal kept, not complete", j, jerr)
	}
	if fi, serr := os.Stat(dir + backupSuffix); serr != nil || !fi.IsDir() {
		t.Fatalf("backup after the failed removal: %v; want it kept", serr)
	}
	if got := f.ReadKeyed(dir); !maps.Equal(got, pairs) {
		t.Fatalf("live store under the keyed key holds %d records, want %d", len(got), len(pairs))
	}

	keyed := initReopenKeyed(t, f.raw, "root-key", migrationTestPassphrase)
	ferr := FinishCommittedMigration(ctx, keyed, nil)
	if !errors.Is(ferr, ErrMigrationRetirePending) || !errors.Is(ferr, errInjected) {
		t.Fatalf("FinishCommittedMigration under the fault = %v, want ErrMigrationRetirePending wrapping the fault", ferr)
	}
	if j, _ := seal.LoadMigrationJournalFrom(ctx, f.raw, "root-key"); j == nil || j.Phase == seal.PhaseComplete {
		t.Fatalf("journal after a failed finish = %+v; want the committed journal kept", j)
	}

	heal()
	if err := FinishCommittedMigration(ctx, keyed, nil); err != nil {
		t.Fatalf("FinishCommittedMigration once the fault clears: %v", err)
	}
	if _, serr := os.Stat(dir + backupSuffix); !errors.Is(serr, os.ErrNotExist) {
		t.Fatalf("backup after the finish: %v; want it removed", serr)
	}
	if j, _ := seal.LoadMigrationJournalFrom(ctx, f.raw, "root-key"); j != nil {
		t.Fatalf("journal after the finish = %+v; want it removed", j)
	}
	if got := f.ReadKeyed(dir); !maps.Equal(got, pairs) {
		t.Fatalf("live store after the finish holds %d records, want %d", len(got), len(pairs))
	}
}

// TestRecoverInterruptedMigration_BackupDiscardFault_KeepsJournal proves the
// boot's roll-forward keeps the journal while a backup cannot be removed:
// a cleared journal over a backup left behind would leave a copy under the
// retired key that no later recovery removes.
func TestRecoverInterruptedMigration_BackupDiscardFault_KeepsJournal(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "file")
	pairs := fileStorePairs(8)
	f := NewFileStoreMigrationForTest(t, dir, pairs)
	heal := failBackupRemoves(t, dir)
	if err := f.Run(); !errors.Is(err, ErrMigrationRetirePending) {
		t.Fatalf("Run = %v, want ErrMigrationRetirePending", err)
	}

	if err := RecoverInterruptedMigration(ctx, f.raw, "root-key", nil); !errors.Is(err, errInjected) {
		t.Fatalf("RecoverInterruptedMigration under the fault = %v, want the removal fault", err)
	}
	if j, _ := seal.LoadMigrationJournalFrom(ctx, f.raw, "root-key"); j == nil || !j.Committed() {
		t.Fatalf("journal after a failed recovery = %+v; want the committed journal kept", j)
	}
	if _, serr := os.Stat(dir + backupSuffix); serr != nil {
		t.Fatalf("backup after a failed recovery: %v; want it kept", serr)
	}

	heal()
	if err := RecoverInterruptedMigration(ctx, f.raw, "root-key", nil); err != nil {
		t.Fatalf("RecoverInterruptedMigration once the fault clears: %v", err)
	}
	if _, serr := os.Stat(dir + backupSuffix); !errors.Is(serr, os.ErrNotExist) {
		t.Fatalf("backup after the recovery: %v; want it removed", serr)
	}
	if j, _ := seal.LoadMigrationJournalFrom(ctx, f.raw, "root-key"); j != nil {
		t.Fatalf("journal after the recovery = %+v; want it removed", j)
	}
	if got := f.ReadKeyed(dir); !maps.Equal(got, pairs) {
		t.Fatalf("live store after the recovery holds %d records, want %d", len(got), len(pairs))
	}
}
