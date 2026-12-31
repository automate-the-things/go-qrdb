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

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/testutil/testfs"
)

// replaceStoreAtCommitJournal replaces the verified store inside dir's
// (still owned) staging directory when the commit phase (or the phase at
// names) is checkpointed.
type replaceStoreAtCommitJournal struct {
	*seal.StorageBarrier
	dir      string
	at       seal.MigrationPhase
	replaced bool
}

func (r *replaceStoreAtCommitJournal) CheckpointMigration(ctx context.Context, j *seal.MigrationJournal) error {
	at := r.at
	if at == "" {
		at = seal.PhaseCommitting
	}
	if j.Phase == at && !r.replaced {
		r.replaced = true
		store := stagingDir(j, r.dir)
		if err := os.Rename(store, store+".verified"); err != nil {
			return err
		}
		if err := os.MkdirAll(store, 0o700); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(store, "replacement"), []byte("x"), 0o600); err != nil {
			return err
		}
	}
	return r.StorageBarrier.CheckpointMigration(ctx, j)
}

// Run never installs a store that replaced the verified copy inside the
// migration's own staging directory: the owner file still matches, but the
// store is not the directory the migration created and verified.
func TestNodeStoreMigration_CommitRefusesReplacedVerifiedStore(t *testing.T) {
	ctx := context.Background()
	backend := seal.NewMemoryBackend()
	source := initNoneBarrier(t, backend, "root-key")
	target := initKeyedBarrier(t, backend, "root-key.migrating", "pw")
	dir := filepath.Join(t.TempDir(), "pebble")
	writeStore(t, dir, atrest.New(source), map[string]string{"a": "1"})
	before := identityOf(t, dir)
	rj := &replaceStoreAtCommitJournal{StorageBarrier: source, dir: dir}
	mig := &NodeStoreMigration{Source: source, Target: target, StoreDirs: []string{dir}, Logger: reencTestLogger(), journal: rj}

	err := mig.Run(ctx, stagingTestOpts())
	if !errors.Is(err, ErrMigrationStagingUnverified) {
		t.Fatalf("Run err = %v, want ErrMigrationStagingUnverified", err)
	}
	if got := identityOf(t, dir); got != before {
		t.Fatal("the live store must stay the source directory")
	}
	if _, serr := os.Stat(filepath.Join(dir, "replacement")); !errors.Is(serr, os.ErrNotExist) {
		t.Fatalf("the replacement must not be installed, stat err = %v", serr)
	}
	if _, serr := os.Stat(dir + backupSuffix); !errors.Is(serr, os.ErrNotExist) {
		t.Fatalf("the live store must not be moved aside, stat err = %v", serr)
	}
	if got := persistedStrategy(ctx, backend, "root-key"); got != seal.StrategyNone {
		t.Fatalf("canonical strategy = %q, want the source's none (target not adopted)", got)
	}
	if jj := keptJournal(t, backend); !jj.Committed() || jj.Swapped[dir] {
		t.Fatalf("kept journal = %+v, want it committed with no swap recorded", jj)
	}
}

// A store that replaced the copy inside the migration's own staging
// directory after the copy was written fails verification, and the rollback
// that failure starts leaves the replacement and everything in it: the
// owner file matches, but the store is not the directory the migration
// created, so nothing in it is deleted. The journal keeps the record.
func TestNodeStoreMigration_RollbackLeavesReplacedStore(t *testing.T) {
	ctx := context.Background()
	backend := seal.NewMemoryBackend()
	source := initNoneBarrier(t, backend, "root-key")
	target := initKeyedBarrier(t, backend, "root-key.migrating", "pw")
	dir := filepath.Join(t.TempDir(), "pebble")
	writeStore(t, dir, atrest.New(source), map[string]string{"a": "1"})
	rj := &replaceStoreAtCommitJournal{StorageBarrier: source, dir: dir, at: seal.PhaseVerifying}
	mig := &NodeStoreMigration{Source: source, Target: target, StoreDirs: []string{dir}, Logger: reencTestLogger(), journal: rj}

	err := mig.Run(ctx, stagingTestOpts())
	if !rj.replaced {
		t.Fatal("the store was never replaced")
	}
	var dirErr *MigrateStoreDirError
	if !errors.As(err, &dirErr) || dirErr.Dir != dir || !errors.Is(err, ErrMigrationForeignStaging) {
		t.Fatalf("Run err = %v, want the verification failure of %s joined with the refused removal", err, dir)
	}
	jj := keptJournal(t, backend)
	id := jj.Staging[dir]
	if id == "" || !jj.StagingOutstanding() {
		t.Fatalf("kept journal = %+v, want it failed and recording the staging copy of %s", jj, dir)
	}
	survived := false
	for _, root := range []string{stagingRoot(dir, id), stagingIsolated(dir, id)} {
		if _, serr := os.Stat(filepath.Join(root, stagingStoreName, "replacement")); serr == nil {
			survived = true
		}
	}
	if !survived {
		t.Fatal("the replacement store must survive the rollback")
	}
}

// Cleanup removes only the directory whose owner file it verified: a
// directory renamed into the isolated path after that check keeps its store.
func TestRecoverInterruptedMigration_ReplacementAfterOwnerCheckSurvives(t *testing.T) {
	backend := seal.NewMemoryBackend()
	_ = initNoneBarrierBackend(t, backend, "root-key")
	base := t.TempDir()
	dir := filepath.Join(base, "pebble")
	if _, err := claimStaging(dir, identityTestID); err != nil {
		t.Fatalf("claim: %v", err)
	}
	writeIdentityFile(t, base, filepath.Join(stagingRoot(dir, identityTestID), stagingStoreName, "live"), "our copy")
	isolated := stagingIsolated(dir, identityTestID)
	aside := filepath.Join(t.TempDir(), "ours")
	prev := stagingPurgeHook
	stagingPurgeHook = func(string) {
		if err := os.Rename(isolated, aside); err != nil {
			t.Errorf("move the isolated directory aside: %v", err)
			return
		}
		writeIdentityFile(t, base, filepath.Join(isolated, stagingStoreName, "live"), "foreign store")
	}
	j := withCopyIdentity(t, copyingJournal(dir), dir)
	t.Cleanup(func() { stagingPurgeHook = prev })
	putIdentityJournal(t, backend, j)

	err := RecoverInterruptedMigration(context.Background(), backend, "root-key", nil)
	if !errors.Is(err, ErrMigrationForeignStaging) {
		t.Fatalf("recover err = %v, want ErrMigrationForeignStaging", err)
	}
	wantIdentityFile(t, filepath.Join(isolated, stagingStoreName, "live"), "foreign store")
	if _, lerr := os.Lstat(filepath.Join(aside, stagingStoreName)); !errors.Is(lerr, os.ErrNotExist) {
		t.Fatalf("the verified directory's copy must be removed, lstat err = %v", lerr)
	}
	if jj := keptJournal(t, backend); jj.Staging[dir] != identityTestID {
		t.Fatalf("kept journal Staging = %v, want the record of %s", jj.Staging, dir)
	}
}

// After a recorded swap, an ownerless directory at the staging path is a
// replacement, not an interrupted claim: recovery leaves it in place.
func TestRecoverInterruptedMigration_PostSwapReplacementLeft(t *testing.T) {
	cases := map[string]func(t *testing.T, at place){
		"empty": func(t *testing.T, at place) {
			if err := testfs.MkdirAll(at.base, nameIn(t, at.base, at.path), 0o700); err != nil {
				t.Fatalf("mkdir: %v", err)
			}
		},
		"empty owner temp": func(t *testing.T, at place) {
			writeIdentityFile(t, at.base, filepath.Join(at.path, stagingOwnerTemp), "")
		},
	}
	for name, seed := range cases {
		t.Run(name, func(t *testing.T) {
			backend := seal.NewMemoryBackend()
			_ = initNoneBarrierBackend(t, backend, "root-key")
			base := t.TempDir()
			dir := filepath.Join(base, "pebble")
			writeIdentityFile(t, base, filepath.Join(dir, "live"), "keyed data")
			root := stagingRoot(dir, identityTestID)
			seed(t, place{base, root})
			putIdentityJournal(t, backend, &seal.MigrationJournal{
				Phase:          seal.PhaseCommitting,
				TargetStrategy: seal.StrategyPassphrase,
				StagingOwned:   true,
				StoreDirs:      []string{dir},
				Stores:         map[string]bool{dir: true},
				Staging:        map[string]string{dir: identityTestID},
				StoreIdentity:  map[string]seal.DirIdentity{dir: identityOf(t, dir)},
				Swapped:        map[string]bool{dir: true},
			})

			if err := RecoverInterruptedMigration(context.Background(), backend, "root-key", nil); err != nil {
				t.Fatalf("recover: %v", err)
			}
			if _, lerr := os.Lstat(root); lerr != nil {
				t.Fatalf("the replacement at %s must be left in place, lstat err = %v", root, lerr)
			}
			wantIdentityFile(t, filepath.Join(dir, "live"), "keyed data")
			wantNoJournal(t, backend)
		})
	}
}

// A restart right after legacy conversion's first checkpoint (identity and
// original location recorded, nothing moved yet) finishes the move and
// removes the copy instead of retiring a record that names an empty path.
func TestRecoverInterruptedMigration_LegacyMoveResumesAfterCheckpoint(t *testing.T) {
	cases := map[string]func(t *testing.T, dir string){
		"nothing claimed": func(*testing.T, string) {},
		"staging claimed": func(t *testing.T, dir string) {
			if err := claimStagingRoot(dir, identityTestID); err != nil {
				t.Fatalf("claim: %v", err)
			}
		},
	}
	for name, seed := range cases {
		t.Run(name, func(t *testing.T) {
			backend := seal.NewMemoryBackend()
			_ = initNoneBarrierBackend(t, backend, "root-key")
			base := t.TempDir()
			dir := filepath.Join(base, "pebble")
			writeIdentityFile(t, base, filepath.Join(dir, "live"), "source data")
			keyed := dir + keyedSuffix
			writeIdentityFile(t, base, filepath.Join(keyed, "partial"), "staging")
			seed(t, dir)
			putIdentityJournal(t, backend, legacyMoveJournal(dir, identityOf(t, keyed)))

			if err := RecoverInterruptedMigration(context.Background(), backend, "root-key", nil); err != nil {
				t.Fatalf("recover: %v", err)
			}
			for _, gone := range []string{keyed, stagingRoot(dir, identityTestID)} {
				if _, lerr := os.Lstat(gone); !errors.Is(lerr, os.ErrNotExist) {
					t.Fatalf("%s must be removed, lstat err = %v", gone, lerr)
				}
			}
			wantIdentityFile(t, filepath.Join(dir, "live"), "source data")
			wantNoJournal(t, backend)
		})
	}
}

// A different directory at <dir>.keyed than the tree legacy conversion
// recorded is never moved under the migration's owner marker or removed.
func TestRecoverInterruptedMigration_LegacyMoveRefusesNewOccupant(t *testing.T) {
	backend := seal.NewMemoryBackend()
	_ = initNoneBarrierBackend(t, backend, "root-key")
	base := t.TempDir()
	dir := filepath.Join(base, "pebble")
	keyed := dir + keyedSuffix
	writeIdentityFile(t, base, filepath.Join(keyed, "operator-file"), "keep me")
	putIdentityJournal(t, backend, legacyMoveJournal(dir, identityOf(t, t.TempDir())))

	err := RecoverInterruptedMigration(context.Background(), backend, "root-key", nil)
	if !errors.Is(err, ErrMigrationForeignStaging) {
		t.Fatalf("recover err = %v, want ErrMigrationForeignStaging", err)
	}
	wantIdentityFile(t, filepath.Join(keyed, "operator-file"), "keep me")
	if _, lerr := os.Lstat(stagingRoot(dir, identityTestID)); !errors.Is(lerr, os.ErrNotExist) {
		t.Fatalf("no staging directory is claimed for a tree that is not the record's, lstat err = %v", lerr)
	}
	if jj := keptJournal(t, backend); !jj.LegacyMove[dir] || jj.Staging[dir] != identityTestID {
		t.Fatalf("kept journal = %+v, want the pending move of %s kept", jj, dir)
	}
}

// legacyMoveJournal is the journal legacy conversion checkpoints before it
// moves dir's <dir>.keyed tree (identified by ident) under identityTestID.
func legacyMoveJournal(dir string, ident seal.DirIdentity) *seal.MigrationJournal {
	return &seal.MigrationJournal{
		Phase:          seal.PhaseFailed,
		TargetStrategy: seal.StrategyPassphrase,
		StagingOwned:   true,
		StoreDirs:      []string{dir},
		Stores:         map[string]bool{dir: false},
		Staging:        map[string]string{dir: identityTestID},
		StoreIdentity:  map[string]seal.DirIdentity{dir: ident},
		LegacyMove:     map[string]bool{dir: true},
	}
}
