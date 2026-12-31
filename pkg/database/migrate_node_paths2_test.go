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

package database

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync"
)

// The checkpoint recording a store's staging identity fails before the
// staging directory is claimed: Run returns it and leaves no staging behind.
func TestNodeStoreMigration_CheckpointStagingRecordFault(t *testing.T) {
	fake := &faultJournal{failCheckErr: errInjected, failWhen: func(j *seal.MigrationJournal) bool {
		return j.Phase == seal.PhaseCopying && len(j.Staging) > 0
	}}
	fm := newFaultMigration(t, fake)
	if err := fm.run(t); !errors.Is(err, errInjected) {
		t.Fatalf("Run err = %v, want %v", err, errInjected)
	}
	if !fake.fired {
		t.Fatal("Run never checkpointed a staging record")
	}
	if fm.keyedDirsExist() {
		t.Fatal("a staging directory exists after the staging record failed")
	}
}

// A failure to retire the replaced records' history after the commit is
// ErrMigrationRetirePending: the commit stands.
func TestNodeStoreMigration_RetireFailureIsRetirePending(t *testing.T) {
	fm := newFaultMigration(t, &faultJournal{})
	fm.mig.RetireRecords = func(context.Context) error { return errInjected }
	err := fm.run(t)
	if !errors.Is(err, ErrMigrationRetirePending) || !errors.Is(err, errInjected) {
		t.Fatalf("Run err = %v, want ErrMigrationRetirePending and %v", err, errInjected)
	}
	if got := fm.persistedStrategy(); got != seal.StrategyPassphrase {
		t.Fatalf("source strategy = %q, want passphrase (commit succeeded)", got)
	}
}

// A rollback whose failed-journal checkpoint fails reports both errors.
func TestNodeStoreMigration_RollbackCheckpointFault(t *testing.T) {
	fm := newFaultMigration(t, &faultJournal{failCheckAt: seal.PhaseFailed, failCheckErr: errInjected})
	mkdir(t, fm.base, fm.dirs[0]+keyedSuffix)
	err := fm.run(t)
	if !errors.Is(err, ErrMigrationForeignStaging) || !errors.Is(err, errInjected) {
		t.Fatalf("Run err = %v, want ErrMigrationForeignStaging and %v", err, errInjected)
	}
	if !exists(fm.dirs[0] + keyedSuffix) {
		t.Fatal("the foreign sibling was removed")
	}
}

// failingPutBackend fails the Puts whose 1-based ordinal is in fail.
type failingPutBackend struct {
	seal.StorageBackend
	fail map[int]bool
	puts int
}

func (b *failingPutBackend) Put(ctx context.Context, key string, value []byte) error {
	b.puts++
	if b.fail[b.puts] {
		return errInjected
	}
	return b.StorageBackend.Put(ctx, key, value)
}

func TestAdoptLegacyOutstanding_FailuresAreCollected(t *testing.T) {
	ctx := context.Background()
	setup := func(t *testing.T) (good, bad string, outstanding map[string]*seal.DirIdentity) {
		base := t.TempDir()
		good, bad = filepath.Join(base, "good"), filepath.Join(base, "bad")
		mkdir(t, base, good+keyedSuffix)
		mkdir(t, base, bad+keyedSuffix)
		gid, other := identityOf(t, good+keyedSuffix), identityOf(t, base)
		return good, bad, map[string]*seal.DirIdentity{good: &gid, bad: &other}
	}
	t.Run("first record", func(t *testing.T) {
		_, _, outstanding := setup(t)
		b := &failingPutBackend{StorageBackend: seal.NewMemoryBackend(), fail: map[int]bool{1: true}}
		errs := adoptLegacyOutstanding(ctx, b, "root-key", &seal.MigrationJournal{}, outstanding)
		if len(errs) != 1 || !errors.Is(errs[0], errInjected) {
			t.Fatalf("errs = %v, want the record failure", errs)
		}
	})
	t.Run("moved record and refused move", func(t *testing.T) {
		good, bad, outstanding := setup(t)
		b := &failingPutBackend{StorageBackend: seal.NewMemoryBackend(), fail: map[int]bool{2: true}}
		j := &seal.MigrationJournal{}
		errs := adoptLegacyOutstanding(ctx, b, "root-key", j, outstanding)
		var dirErr *MigrateStoreDirError
		if len(errs) != 2 || !errors.As(errs[0], &dirErr) || dirErr.Dir != bad ||
			!errors.Is(errs[0], ErrMigrationForeignStaging) || !errors.Is(errs[1], errInjected) {
			t.Fatalf("errs = %v, want the refused move of %s and the record failure", errs, bad)
		}
		if exists(good+keyedSuffix) || !exists(bad+keyedSuffix) {
			t.Fatal("want the recorded copy moved and the foreign one left")
		}
		if j.LegacyMove[good] || !j.LegacyMove[bad] {
			t.Fatalf("LegacyMove = %v, want only %s outstanding", j.LegacyMove, bad)
		}
	})
}

func TestRemoveLegacyStaging_ReplacedOrUninspectableSibling(t *testing.T) {
	for _, tc := range []struct {
		name    string
		replace func(t *testing.T, at place)
		foreign bool
	}{
		{"different directory", func(t *testing.T, at place) { mkdir(t, at.base, at.path) }, true},
		{"regular file", func(t *testing.T, at place) { writeFile(t, at.base, at.path, "x") }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := t.TempDir()
			dir := filepath.Join(base, "pebble")
			keyed := dir + keyedSuffix
			mkdir(t, base, keyed)
			defer fsync.SetRemoveInForTest(func(p string) error {
				if err := renameIn(base, p, dir+".aside"); err != nil {
					return err
				}
				tc.replace(t, place{base, p})
				return errInjected
			})()
			outstanding := map[string]*seal.DirIdentity{}
			err := removeLegacyStaging(dir, outstanding)
			if !errors.Is(err, errInjected) || errors.Is(err, ErrMigrationForeignStaging) != tc.foreign {
				t.Fatalf("removeLegacyStaging = %v, want %v (foreign %v)", err, errInjected, tc.foreign)
			}
			if _, ok := outstanding[dir]; ok {
				t.Fatal("a sibling that is not the copy was recorded as outstanding")
			}
		})
	}
}

// A legacy recovery that finds a different directory at <dir>.keyed after
// its removal failed persists that exclusion, even with no tree of its own
// left to move: the second recovery leaves the replacement in place and
// clears the journal, never removing it.
func TestRecoverInterruptedMigration_LegacyForeignSiblingSurvivesSecondRecovery(t *testing.T) {
	ctx := context.Background()
	backend := seal.NewMemoryBackend()
	_ = initNoneBarrierBackend(t, backend, "root-key")
	base := t.TempDir()
	dir := filepath.Join(base, "pebble")
	keyed := dir + keyedSuffix
	mkdir(t, base, dir)
	writeFile(t, base, filepath.Join(dir, "live"), "source data")
	mkdir(t, base, keyed)
	restore := fsync.SetRemoveInForTest(func(p string) error {
		if p != keyed {
			return removeIn(base, p)
		}
		if err := renameIn(base, p, dir+".aside"); err != nil {
			return err
		}
		mkdir(t, base, p)
		writeFile(t, base, filepath.Join(p, "operator-file"), "keep me")
		return errInjected
	})
	t.Cleanup(restore)
	putIdentityJournal(t, backend, &seal.MigrationJournal{
		Phase:          seal.PhaseCopying,
		TargetStrategy: seal.StrategyPassphrase,
		StoreDirs:      []string{dir},
	})

	err := RecoverInterruptedMigration(ctx, backend, "root-key", nil)
	restore()
	if !errors.Is(err, ErrMigrationForeignStaging) {
		t.Fatalf("first recovery err = %v, want ErrMigrationForeignStaging", err)
	}
	jj := keptJournal(t, backend)
	if !jj.StagingOwned || len(jj.Stores) != 0 {
		t.Fatalf("kept journal = %+v, want an ownership-aware record excluding %s", jj, keyed)
	}

	if err := RecoverInterruptedMigration(ctx, backend, "root-key", nil); err != nil {
		t.Fatalf("second recovery: %v", err)
	}
	if b, rerr := os.ReadFile(filepath.Join(keyed, "operator-file")); rerr != nil || string(b) != "keep me" {
		t.Fatalf("replacement content = %q, %v; want it untouched by the second recovery", b, rerr)
	}
	if b, rerr := os.ReadFile(filepath.Join(dir, "live")); rerr != nil || string(b) != "source data" {
		t.Fatalf("live store = %q, %v; want it kept", b, rerr)
	}
	wantNoJournal(t, backend)
}
