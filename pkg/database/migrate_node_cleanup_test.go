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

//go:build unix

package database

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync"
)

// copyingJournal is a rolled-back attempt's journal recording dir's staging
// copy under identityTestID.
func copyingJournal(dir string) *seal.MigrationJournal {
	return &seal.MigrationJournal{
		Phase:          seal.PhaseCopying,
		TargetStrategy: seal.StrategyPassphrase,
		StagingOwned:   true,
		StoreDirs:      []string{dir},
		Stores:         map[string]bool{dir: false},
		Staging:        map[string]string{dir: identityTestID},
	}
}

// keptJournal returns the journal recovery left, failing when there is none.
func keptJournal(t *testing.T, backend seal.StorageBackend) *seal.MigrationJournal {
	t.Helper()
	jj, err := seal.LoadMigrationJournalFrom(context.Background(), backend, "root-key")
	if err != nil || jj == nil {
		t.Fatalf("journal = %v, %v; want it kept", jj, err)
	}
	return jj
}


// claimOwnedRoot claims the staging directory root (identityTestID's under
// its store directory) as this migration's, with no copy in it.
func claimOwnedRoot(t *testing.T, root string) {
	t.Helper()
	dir := strings.TrimSuffix(root, keyedSuffix+"-"+identityTestID)
	if err := claimStagingRoot(dir, identityTestID); err != nil {
		t.Fatalf("claim %s: %v", root, err)
	}
}

// A committed journal that records no swap of a store refuses the
// roll-forward when that store's staging directory is absent, replaced or
// cut short: the live store keeps its source data, nothing is moved aside,
// the target root key is not adopted and the journal is kept.
func TestRecoverInterruptedMigration_CommittedRefusesUnprovenSwap(t *testing.T) {
	cases := map[string]func(t *testing.T, root string){
		"absent": func(*testing.T, string) {},
		"replaced by another owner": func(t *testing.T, root string) {
			writeIdentityFile(t, filepath.Join(root, stagingOwnerFile), "another-attempt")
			writeIdentityFile(t, filepath.Join(root, stagingStoreName, "live"), "foreign")
		},
		"replaced without an owner": func(t *testing.T, root string) {
			writeIdentityFile(t, filepath.Join(root, stagingStoreName, "live"), "foreign")
		},
		"emptied": func(t *testing.T, root string) {
			if err := os.MkdirAll(root, 0o700); err != nil {
				t.Fatalf("mkdir: %v", err)
			}
		},
		// Owned staging directory whose verified store was replaced after
		// verification: the replacement is not the recorded copy.
		"store replaced after verification": func(t *testing.T, root string) {
			claimOwnedRoot(t, root)
			writeIdentityFile(t, filepath.Join(root, stagingStoreName, "live"), "replacement")
		},
		// Owned staging directory without its store while the source is
		// still live: the live directory is not the recorded copy, so it
		// is no evidence of a finished swap.
		"store missing, source still live": func(t *testing.T, root string) {
			claimOwnedRoot(t, root)
		},
	}
	for name, seed := range cases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			backend := seal.NewMemoryBackend()
			_ = initNoneBarrierBackend(t, backend, "root-key")
			canonical, err := backend.Get(ctx, "root-key")
			if err != nil {
				t.Fatalf("read the canonical root key: %v", err)
			}
			if err := backend.Put(ctx, "root-key.migrating", []byte("target root key")); err != nil {
				t.Fatalf("write the staging root key: %v", err)
			}
			dir := filepath.Join(t.TempDir(), "pebble")
			writeIdentityFile(t, filepath.Join(dir, "live"), "source data")
			root := stagingRoot(dir, identityTestID)
			seed(t, root)
			putIdentityJournal(t, backend, &seal.MigrationJournal{
				Phase:              seal.PhaseCommitting,
				TargetStrategy:     seal.StrategyPassphrase,
				StagingRootKeyPath: "root-key.migrating",
				StagingOwned:       true,
				StoreDirs:          []string{dir},
				Stores:             map[string]bool{dir: true},
				Staging:            map[string]string{dir: identityTestID},
				// The verified copy: a directory that is neither the
				// staging path's occupant nor the live store.
				StoreIdentity: map[string]seal.DirIdentity{dir: identityOf(t, t.TempDir())},
			})

			err = RecoverInterruptedMigration(ctx, backend, "root-key", nil)
			if !errors.Is(err, ErrMigrationStagingUnverified) {
				t.Fatalf("recover err = %v, want ErrMigrationStagingUnverified", err)
			}
			wantIdentityFile(t, filepath.Join(dir, "live"), "source data")
			if _, serr := os.Stat(dir + backupSuffix); !errors.Is(serr, os.ErrNotExist) {
				t.Fatalf("the live store must not be moved aside, stat err = %v", serr)
			}
			if got, gerr := backend.Get(ctx, "root-key"); gerr != nil || !bytes.Equal(got, canonical) {
				t.Fatalf("canonical root key = %q, %v; want it not adopted", got, gerr)
			}
			if jj := keptJournal(t, backend); !jj.Committed() {
				t.Fatalf("kept journal phase = %s, want it committed", jj.Phase)
			}
		})
	}
}

// A crash after the swap moved the verified copy into place, but before the
// swap was recorded, leaves this migration's staging directory without its
// copy: that is the evidence of the swap, so recovery records it, removes the
// emptied directory and rolls forward.
func TestRecoverInterruptedMigration_CommittedAcceptsOwnedEmptiedStaging(t *testing.T) {
	ctx := context.Background()
	backend := seal.NewMemoryBackend()
	_ = initNoneBarrierBackend(t, backend, "root-key")
	dir := filepath.Join(t.TempDir(), "pebble")
	writeIdentityFile(t, filepath.Join(dir, "live"), "keyed data")
	writeIdentityFile(t, filepath.Join(dir+backupSuffix, "live"), "source data")
	if err := claimStagingRoot(dir, identityTestID); err != nil {
		t.Fatalf("claim: %v", err)
	}
	putIdentityJournal(t, backend, &seal.MigrationJournal{
		Phase:          seal.PhaseCommitting,
		TargetStrategy: seal.StrategyPassphrase,
		StagingOwned:   true,
		StoreDirs:      []string{dir},
		Stores:         map[string]bool{dir: true},
		Staging:        map[string]string{dir: identityTestID},
		StoreIdentity:  map[string]seal.DirIdentity{dir: identityOf(t, dir)},
	})
	if err := RecoverInterruptedMigration(ctx, backend, "root-key", nil); err != nil {
		t.Fatalf("recover: %v", err)
	}
	wantIdentityFile(t, filepath.Join(dir, "live"), "keyed data")
	for _, gone := range []string{stagingRoot(dir, identityTestID), dir + backupSuffix} {
		if _, err := os.Lstat(gone); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s must be removed, lstat err = %v", gone, err)
		}
	}
	wantNoJournal(t, backend)
}

// replaceAtCommitJournal replaces dir's staging directory with a foreign one
// when Run checkpoints the commit point, before the first swap.
type replaceAtCommitJournal struct {
	*seal.StorageBarrier
	dir   string
	aside string
	swaps []bool
}

func (r *replaceAtCommitJournal) CheckpointMigration(ctx context.Context, j *seal.MigrationJournal) error {
	if j.Phase == seal.PhaseCommitting && r.aside == "" {
		root := stagingRoot(r.dir, j.Staging[r.dir])
		r.aside = root + ".aside"
		if err := os.Rename(root, r.aside); err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Join(root, stagingStoreName), 0o700); err != nil {
			return err
		}
	}
	r.swaps = append(r.swaps, j.Swapped[r.dir])
	return r.StorageBarrier.CheckpointMigration(ctx, j)
}

// Run refuses to adopt the target root key when a store's staging directory
// was replaced before its swap: the live store keeps its source data and the
// committed journal is kept for recovery.
func TestNodeStoreMigration_CommitRefusesReplacedStaging(t *testing.T) {
	ctx := context.Background()
	backend := seal.NewMemoryBackend()
	source := initNoneBarrier(t, backend, "root-key")
	target := initKeyedBarrier(t, backend, "root-key.migrating", "pw")
	dir := filepath.Join(t.TempDir(), "pebble")
	writeStore(t, dir, atrest.New(source), map[string]string{"a": "1"})
	before, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("list the live store: %v", err)
	}
	rj := &replaceAtCommitJournal{StorageBarrier: source, dir: dir}
	mig := &NodeStoreMigration{Source: source, Target: target, StoreDirs: []string{dir}, Logger: reencTestLogger(), journal: rj}
	err = mig.Run(ctx, stagingTestOpts())
	if !errors.Is(err, ErrMigrationStagingUnverified) {
		t.Fatalf("Run err = %v, want ErrMigrationStagingUnverified", err)
	}
	if got := persistedStrategy(ctx, backend, "root-key"); got != seal.StrategyNone {
		t.Fatalf("canonical strategy = %q, want the source's none (target not adopted)", got)
	}
	after, err := os.ReadDir(dir)
	if err != nil || len(after) != len(before) {
		t.Fatalf("live store entries = %v, %v; want the %d source entries", after, err, len(before))
	}
	if _, serr := os.Stat(dir + backupSuffix); !errors.Is(serr, os.ErrNotExist) {
		t.Fatalf("the live store must not be moved aside, stat err = %v", serr)
	}
	if jj := keptJournal(t, backend); !jj.Committed() || jj.Swapped[dir] {
		t.Fatalf("kept journal = %+v, want it committed with no swap recorded", jj)
	}
}

// Run records each swap in the journal before it removes the emptied
// staging directory.
func TestNodeStoreMigration_CommitRecordsSwapBeforeCleanup(t *testing.T) {
	ctx := context.Background()
	backend := seal.NewMemoryBackend()
	source := initNoneBarrier(t, backend, "root-key")
	target := initKeyedBarrier(t, backend, "root-key.migrating", "pw")
	dir := filepath.Join(t.TempDir(), "pebble")
	writeStore(t, dir, atrest.New(source), map[string]string{"a": "1"})
	rj := &recordSwapJournal{StorageBarrier: source, dir: dir}
	mig := &NodeStoreMigration{Source: source, Target: target, StoreDirs: []string{dir}, Logger: reencTestLogger(), journal: rj}
	if err := mig.Run(ctx, stagingTestOpts()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !rj.recorded || rj.stagingAtRecord != stagingOurs {
		t.Fatalf("swap recorded = %v with staging %v; want it recorded while the emptied staging directory remained", rj.recorded, rj.stagingAtRecord)
	}
}

// recordSwapJournal notes the staging directory's state when the journal
// first records dir's swap.
type recordSwapJournal struct {
	*seal.StorageBarrier
	dir             string
	recorded        bool
	stagingAtRecord stagingOwnership
}

func (r *recordSwapJournal) CheckpointMigration(ctx context.Context, j *seal.MigrationJournal) error {
	if !r.recorded && j.Swapped[r.dir] {
		r.recorded = true
		r.stagingAtRecord, _ = inspectStaging(r.dir, j.Staging[r.dir])
	}
	return r.StorageBarrier.CheckpointMigration(ctx, j)
}

// A staging directory whose only entry is an owner temp entry is removed only
// when that entry is a regular file whose bytes begin the identity: a
// directory, or a file naming something else, is not a cut-short claim, and
// recovery leaves the directory and everything in it.
func TestRecoverInterruptedMigration_OwnerTempMustBeProvenClaim(t *testing.T) {
	cases := map[string]func(t *testing.T, tmp string){
		"subdirectory": func(t *testing.T, tmp string) {
			writeIdentityFile(t, filepath.Join(tmp, "unrelated"), "keep me")
		},
		"other identity": func(t *testing.T, tmp string) {
			writeIdentityFile(t, tmp, "ffff")
		},
		"oversized": func(t *testing.T, tmp string) {
			writeIdentityFile(t, tmp, identityTestID+"extra")
		},
	}
	for name, seed := range cases {
		t.Run(name, func(t *testing.T) {
			backend := seal.NewMemoryBackend()
			_ = initNoneBarrierBackend(t, backend, "root-key")
			dir := filepath.Join(t.TempDir(), "pebble")
			root := stagingRoot(dir, identityTestID)
			tmp := filepath.Join(root, stagingOwnerTemp)
			seed(t, tmp)
			if got, err := inspectStaging(dir, identityTestID); err != nil || got != stagingForeign {
				t.Fatalf("inspect = %v, %v; want stagingForeign", got, err)
			}
			putIdentityJournal(t, backend, copyingJournal(dir))
			if err := RecoverInterruptedMigration(context.Background(), backend, "root-key", nil); err != nil {
				t.Fatalf("recover: %v", err)
			}
			if _, err := os.Lstat(tmp); err != nil {
				t.Fatalf("the foreign owner temp entry must be left, lstat err = %v", err)
			}
			if name == "subdirectory" {
				wantIdentityFile(t, filepath.Join(tmp, "unrelated"), "keep me")
			}
		})
	}
	t.Run("partial claim", func(t *testing.T) {
		backend := seal.NewMemoryBackend()
		_ = initNoneBarrierBackend(t, backend, "root-key")
		dir := filepath.Join(t.TempDir(), "pebble")
		root := stagingRoot(dir, identityTestID)
		writeIdentityFile(t, filepath.Join(root, stagingOwnerTemp), identityTestID[:7])
		putIdentityJournal(t, backend, copyingJournal(dir))
		if err := RecoverInterruptedMigration(context.Background(), backend, "root-key", nil); err != nil {
			t.Fatalf("recover: %v", err)
		}
		if _, err := os.Lstat(root); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("a cut-short claim must be removed, lstat err = %v", err)
		}
		wantNoJournal(t, backend)
	})
}

// A directory that replaces the staging directory after recovery inspected
// it, and before the removal, is not deleted: the removal isolates the entry,
// finds it is not this migration's, puts it back and keeps the record.
func TestRecoverInterruptedMigration_ReplacementDuringCleanupSurvives(t *testing.T) {
	backend := seal.NewMemoryBackend()
	_ = initNoneBarrierBackend(t, backend, "root-key")
	dir := filepath.Join(t.TempDir(), "pebble")
	if err := claimStaging(dir, identityTestID); err != nil {
		t.Fatalf("claim: %v", err)
	}
	root := stagingRoot(dir, identityTestID)
	aside := filepath.Join(t.TempDir(), "ours")
	prev := stagingIsolateHook
	stagingIsolateHook = func(string) {
		if err := os.Rename(root, aside); err != nil {
			t.Errorf("move the staging directory aside: %v", err)
			return
		}
		writeIdentityFile(t, filepath.Join(root, stagingStoreName, "live"), "foreign store")
	}
	t.Cleanup(func() { stagingIsolateHook = prev })
	putIdentityJournal(t, backend, copyingJournal(dir))

	err := RecoverInterruptedMigration(context.Background(), backend, "root-key", nil)
	if !errors.Is(err, ErrMigrationForeignStaging) {
		t.Fatalf("recover err = %v, want ErrMigrationForeignStaging", err)
	}
	wantIdentityFile(t, filepath.Join(root, stagingStoreName, "live"), "foreign store")
	if _, lerr := os.Lstat(stagingIsolated(dir, identityTestID)); !errors.Is(lerr, os.ErrNotExist) {
		t.Fatalf("the replacement must be returned from the isolated path, lstat err = %v", lerr)
	}
	if jj := keptJournal(t, backend); jj.Staging[dir] != identityTestID {
		t.Fatalf("kept journal Staging = %v, want the record of %s", jj.Staging, dir)
	}
}

// failParentSync fails the n-th sync of parent while failing is set and
// counts every sync of parent.
type failParentSync struct {
	parent  string
	failAt  int
	failing bool
	calls   int
}

var errParentSync = errors.New("injected parent sync failure")

func (f *failParentSync) sync(dir string) error {
	if dir != f.parent {
		return nil
	}
	f.calls++
	if f.failing && f.calls == f.failAt {
		return errParentSync
	}
	return nil
}

// A removal whose unlink succeeded but whose parent sync failed keeps its
// record; the retry, which finds the staging directory absent, syncs the
// parent before it retires the record.
func TestRecoverInterruptedMigration_AbsentRetrySyncsParent(t *testing.T) {
	backend := seal.NewMemoryBackend()
	_ = initNoneBarrierBackend(t, backend, "root-key")
	dir := filepath.Join(t.TempDir(), "pebble")
	if err := claimStaging(dir, identityTestID); err != nil {
		t.Fatalf("claim: %v", err)
	}
	root := stagingRoot(dir, identityTestID)
	// The first parent sync is the isolation's; the second follows the
	// unlink of the isolated directory.
	fp := &failParentSync{parent: filepath.Dir(root), failAt: 2, failing: true}
	t.Cleanup(fsync.SetForTest(fp.sync))
	putIdentityJournal(t, backend, copyingJournal(dir))

	err := RecoverInterruptedMigration(context.Background(), backend, "root-key", nil)
	if !errors.Is(err, errParentSync) {
		t.Fatalf("recover err = %v, want the parent sync failure", err)
	}
	for _, gone := range []string{root, stagingIsolated(dir, identityTestID)} {
		if _, lerr := os.Lstat(gone); !errors.Is(lerr, os.ErrNotExist) {
			t.Fatalf("%s must be unlinked, lstat err = %v", gone, lerr)
		}
	}
	if jj := keptJournal(t, backend); jj.Staging[dir] != identityTestID {
		t.Fatalf("kept journal Staging = %v, want the record kept until the removal is durable", jj.Staging)
	}

	fp.failing, fp.calls = false, 0
	if err := RecoverInterruptedMigration(context.Background(), backend, "root-key", nil); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if fp.calls == 0 {
		t.Fatal("the retry must sync the parent of the absent staging directory before retiring its record")
	}
	wantNoJournal(t, backend)
}

// An older journal's removal of a fixed sibling that unlinked it and then
// failed to sync the parent records the store under a fresh identity with no
// tree: the retry syncs the parent and leaves a directory an operator placed
// at the fixed sibling path in the meantime.
func TestRecoverInterruptedMigration_LegacyPendingSyncLeavesNewOccupant(t *testing.T) {
	backend := seal.NewMemoryBackend()
	_ = initNoneBarrierBackend(t, backend, "root-key")
	dir := filepath.Join(t.TempDir(), "pebble")
	writeIdentityFile(t, filepath.Join(dir, "live"), "source data")
	writeIdentityFile(t, filepath.Join(dir+keyedSuffix, "partial"), "staging")
	fp := &failParentSync{parent: filepath.Dir(dir), failAt: 1, failing: true}
	t.Cleanup(fsync.SetForTest(fp.sync))
	putIdentityJournal(t, backend, &seal.MigrationJournal{
		Phase:          seal.PhaseCopying,
		TargetStrategy: seal.StrategyPassphrase,
		StoreDirs:      []string{dir},
	})

	err := RecoverInterruptedMigration(context.Background(), backend, "root-key", nil)
	if !errors.Is(err, errParentSync) {
		t.Fatalf("recover err = %v, want the parent sync failure", err)
	}
	jj := keptJournal(t, backend)
	id := jj.Staging[dir]
	if !jj.StagingOwned || id == "" {
		t.Fatalf("kept journal = %+v, want an ownership-aware retry with a staging identity for %s", jj, dir)
	}
	if _, lerr := os.Lstat(stagingRoot(dir, id)); !errors.Is(lerr, os.ErrNotExist) {
		t.Fatalf("no tree remained, so none is adopted, lstat err = %v", lerr)
	}

	writeIdentityFile(t, filepath.Join(dir+keyedSuffix, "operator-file"), "keep me")
	fp.failing, fp.calls = false, 0
	if err := RecoverInterruptedMigration(context.Background(), backend, "root-key", nil); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if fp.calls == 0 {
		t.Fatal("the retry must sync the parent before retiring the record")
	}
	wantIdentityFile(t, filepath.Join(dir+keyedSuffix, "operator-file"), "keep me")
	wantIdentityFile(t, filepath.Join(dir, "live"), "source data")
	wantNoJournal(t, backend)
}

// An owner entry that is not a regular file of the identity's size is
// classified foreign without being followed or read in full, and a FIFO
// there never blocks recovery.
func TestInspectStaging_OwnerEntryBounded(t *testing.T) {
	cases := map[string]func(t *testing.T, owner string){
		"fifo": func(t *testing.T, owner string) {
			if err := syscall.Mkfifo(owner, 0o600); err != nil {
				t.Skipf("mkfifo: %v", err)
			}
		},
		"symlink to the identity": func(t *testing.T, owner string) {
			target := filepath.Join(t.TempDir(), "id")
			writeIdentityFile(t, target, identityTestID)
			if err := os.Symlink(target, owner); err != nil {
				t.Fatalf("symlink: %v", err)
			}
		},
		"oversized": func(t *testing.T, owner string) {
			writeIdentityFile(t, owner, identityTestID+strings.Repeat("x", 1<<20))
		},
		"directory": func(t *testing.T, owner string) {
			if err := os.MkdirAll(owner, 0o700); err != nil {
				t.Fatalf("mkdir: %v", err)
			}
		},
	}
	for name, seed := range cases {
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "pebble")
			root := stagingRoot(dir, identityTestID)
			if err := os.MkdirAll(root, 0o700); err != nil {
				t.Fatalf("mkdir: %v", err)
			}
			seed(t, filepath.Join(root, stagingOwnerFile))
			type result struct {
				state stagingOwnership
				err   error
			}
			done := make(chan result, 1)
			go func() {
				st, err := inspectStaging(dir, identityTestID)
				done <- result{st, err}
			}()
			select {
			case r := <-done:
				if r.err != nil || r.state != stagingForeign {
					t.Fatalf("inspect = %v, %v; want stagingForeign", r.state, r.err)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("inspecting the owner entry blocked")
			}
		})
	}
}

// Boot recovery with a FIFO at a recorded staging directory's owner path
// returns, leaving the directory in place.
func TestRecoverInterruptedMigration_OwnerFIFODoesNotBlock(t *testing.T) {
	backend := seal.NewMemoryBackend()
	_ = initNoneBarrierBackend(t, backend, "root-key")
	dir := filepath.Join(t.TempDir(), "pebble")
	root := stagingRoot(dir, identityTestID)
	writeIdentityFile(t, filepath.Join(root, stagingStoreName, "live"), "foreign")
	if err := syscall.Mkfifo(filepath.Join(root, stagingOwnerFile), 0o600); err != nil {
		t.Skipf("mkfifo: %v", err)
	}
	putIdentityJournal(t, backend, copyingJournal(dir))
	done := make(chan error, 1)
	go func() { done <- RecoverInterruptedMigration(context.Background(), backend, "root-key", nil) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("recover: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("recovery blocked on the owner FIFO")
	}
	wantIdentityFile(t, filepath.Join(root, stagingStoreName, "live"), "foreign")
}
