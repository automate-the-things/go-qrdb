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
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// committingSwapJournal records a verified copy of dir, with want as the
// copy's identity, and optionally a recorded swap.
func committingSwapJournal(dir string, want seal.DirIdentity, swapped bool) *seal.MigrationJournal {
	j := &seal.MigrationJournal{
		Phase:          seal.PhaseCommitting,
		TargetStrategy: seal.StrategyPassphrase,
		StagingOwned:   true,
		StoreDirs:      []string{dir},
		Stores:         map[string]bool{dir: true},
		Staging:        map[string]string{dir: identityTestID},
		StoreIdentity:  map[string]seal.DirIdentity{dir: want},
	}
	if swapped {
		j.Swapped = map[string]bool{dir: true}
	}
	return j
}

// TestRecoverInterruptedMigration_SwapRecordRefusesOtherLive: a recorded
// swap is accepted only while dir is still the verified copy.
func TestRecoverInterruptedMigration_SwapRecordRefusesOtherLive(t *testing.T) {
	backend := seal.NewMemoryBackend()
	_ = initNoneBarrierBackend(t, backend, "root-key")
	dir := filepath.Join(t.TempDir(), "pebble")
	if _, err := claimStaging(dir, identityTestID); err != nil {
		t.Fatalf("claim: %v", err)
	}
	writeIdentityFile(t, filepath.Join(dir, "live"), "replacement")
	other := filepath.Join(t.TempDir(), "verified")
	writeIdentityFile(t, filepath.Join(other, "live"), "verified copy")
	putIdentityJournal(t, backend, committingSwapJournal(dir, identityOf(t, other), true))

	err := RecoverInterruptedMigration(context.Background(), backend, "root-key", nil)
	if !errors.Is(err, ErrMigrationStagingUnverified) {
		t.Fatalf("recover err = %v, want ErrMigrationStagingUnverified", err)
	}
	if _, lerr := os.Lstat(stagingRoot(dir, identityTestID)); lerr != nil {
		t.Fatalf("the staging root must be kept, lstat err = %v", lerr)
	}
	wantIdentityFile(t, filepath.Join(dir, "live"), "replacement")
	if jj := keptJournal(t, backend); !jj.Swapped[dir] {
		t.Fatalf("kept journal = %+v, want the swap record kept", jj)
	}
}

// TestRecoverInterruptedMigration_RecoveredSwapSyncedBeforeRecord: a swap
// found done before a crash is recorded only after both rename parents
// are synced; a failed sync keeps it unrecorded and a retry completes it.
func TestRecoverInterruptedMigration_RecoveredSwapSyncedBeforeRecord(t *testing.T) {
	backend := seal.NewMemoryBackend()
	_ = initNoneBarrierBackend(t, backend, "root-key")
	dir := filepath.Join(t.TempDir(), "pebble")
	if err := claimStagingRoot(dir, identityTestID); err != nil {
		t.Fatalf("claim: %v", err)
	}
	writeIdentityFile(t, filepath.Join(dir, "live"), "keyed data")
	putIdentityJournal(t, backend, committingSwapJournal(dir, identityOf(t, dir), false))
	failSyncOf(t, stagingRoot(dir, identityTestID), 1, nil)

	if err := RecoverInterruptedMigration(context.Background(), backend, "root-key", nil); !errors.Is(err, errSyncFailed) {
		t.Fatalf("recover err = %v, want the staging sync failure", err)
	}
	if jj := keptJournal(t, backend); jj.Swapped[dir] {
		t.Fatalf("kept journal = %+v, want no swap recorded before the sync", jj)
	}
	if err := RecoverInterruptedMigration(context.Background(), backend, "root-key", nil); err != nil {
		t.Fatalf("second recover: %v", err)
	}
	wantIdentityFile(t, filepath.Join(dir, "live"), "keyed data")
	wantNoJournal(t, backend)
}

// TestRecoverInterruptedMigration_ReplacementAfterSwapCheckNotInstalled: a
// store replaced after its identity check is caught at the isolated
// candidate, before the live store is moved aside.
func TestRecoverInterruptedMigration_ReplacementAfterSwapCheckNotInstalled(t *testing.T) {
	backend := seal.NewMemoryBackend()
	_ = initNoneBarrierBackend(t, backend, "root-key")
	dir := filepath.Join(t.TempDir(), "pebble")
	if _, err := claimStaging(dir, identityTestID); err != nil {
		t.Fatalf("claim: %v", err)
	}
	root := stagingRoot(dir, identityTestID)
	store := filepath.Join(root, stagingStoreName)
	writeIdentityFile(t, filepath.Join(store, "live"), "verified copy")
	writeIdentityFile(t, filepath.Join(dir, "live"), "source")
	putIdentityJournal(t, backend, committingSwapJournal(dir, identityOf(t, store), false))
	aside := filepath.Join(t.TempDir(), "ours")
	prev := swapCheckedHook
	t.Cleanup(func() { swapCheckedHook = prev })
	swapCheckedHook = func(string) {
		if err := os.Rename(store, aside); err != nil {
			t.Errorf("move the verified copy aside: %v", err)
			return
		}
		writeIdentityFile(t, filepath.Join(store, "live"), "replacement")
	}

	err := RecoverInterruptedMigration(context.Background(), backend, "root-key", nil)
	if !errors.Is(err, ErrMigrationStagingUnverified) {
		t.Fatalf("recover err = %v, want ErrMigrationStagingUnverified", err)
	}
	wantIdentityFile(t, filepath.Join(dir, "live"), "source")
	if _, serr := os.Stat(dir + backupSuffix); !errors.Is(serr, os.ErrNotExist) {
		t.Fatalf("the live store must not be moved aside, stat err = %v", serr)
	}
	wantIdentityFile(t, filepath.Join(root+swapCandidateSuffix, "live"), "replacement")
	if jj := keptJournal(t, backend); jj.Swapped[dir] {
		t.Fatalf("kept journal = %+v, want no swap recorded", jj)
	}
}

// TestRecoverInterruptedMigration_IsolatedCandidateInstalled: a crash after
// the verified copy was isolated leaves the candidate; recovery verifies
// and installs it.
func TestRecoverInterruptedMigration_IsolatedCandidateInstalled(t *testing.T) {
	backend := seal.NewMemoryBackend()
	_ = initNoneBarrierBackend(t, backend, "root-key")
	dir := filepath.Join(t.TempDir(), "pebble")
	if err := claimStagingRoot(dir, identityTestID); err != nil {
		t.Fatalf("claim: %v", err)
	}
	candidate := stagingRoot(dir, identityTestID) + swapCandidateSuffix
	writeIdentityFile(t, filepath.Join(candidate, "live"), "verified copy")
	writeIdentityFile(t, filepath.Join(dir, "live"), "source")
	putIdentityJournal(t, backend, committingSwapJournal(dir, identityOf(t, candidate), false))

	if err := RecoverInterruptedMigration(context.Background(), backend, "root-key", nil); err != nil {
		t.Fatalf("recover: %v", err)
	}
	wantIdentityFile(t, filepath.Join(dir, "live"), "verified copy")
	if _, lerr := os.Lstat(candidate); !errors.Is(lerr, os.ErrNotExist) {
		t.Fatalf("the candidate must be consumed, lstat err = %v", lerr)
	}
	wantNoJournal(t, backend)
}

// TestRecoverInterruptedMigration_VanishedCandidateLeavesSource: a
// candidate that disappears after its identity check leaves nothing to
// install; recovery refuses the swap and never moves the source still in
// place, so a first swap (no backup to restore) keeps its live store.
func TestRecoverInterruptedMigration_VanishedCandidateLeavesSource(t *testing.T) {
	backend := seal.NewMemoryBackend()
	_ = initNoneBarrierBackend(t, backend, "root-key")
	dir := filepath.Join(t.TempDir(), "pebble")
	if _, err := claimStaging(dir, identityTestID); err != nil {
		t.Fatalf("claim: %v", err)
	}
	root := stagingRoot(dir, identityTestID)
	store := filepath.Join(root, stagingStoreName)
	writeIdentityFile(t, filepath.Join(store, "live"), "verified copy")
	writeIdentityFile(t, filepath.Join(dir, "live"), "source")
	putIdentityJournal(t, backend, committingSwapJournal(dir, identityOf(t, store), false))
	aside := filepath.Join(t.TempDir(), "gone")
	reached := false
	prev := candidateCheckedHook
	t.Cleanup(func() { candidateCheckedHook = prev })
	candidateCheckedHook = func(candidate string) {
		reached = true
		if err := os.Rename(candidate, aside); err != nil {
			t.Errorf("remove the candidate: %v", err)
		}
	}

	err := RecoverInterruptedMigration(context.Background(), backend, "root-key", nil)
	if !errors.Is(err, ErrMigrationStagingUnverified) {
		t.Fatalf("recover err = %v, want ErrMigrationStagingUnverified", err)
	}
	if !reached {
		t.Fatal("recovery never reached the checked candidate")
	}
	wantIdentityFile(t, filepath.Join(dir, "live"), "source")
	if _, lerr := os.Lstat(root + swapCandidateSuffix); !errors.Is(lerr, os.ErrNotExist) {
		t.Fatalf("the source was moved to the candidate path, lstat err = %v", lerr)
	}
	if jj := keptJournal(t, backend); jj.Swapped[dir] {
		t.Fatalf("kept journal = %+v, want no swap recorded", jj)
	}
}

// TestRecoverInterruptedMigration_IncompleteStoreRecordRefused: a committed
// ownership-aware journal that lists a store in StoreDirs without a
// completed copy refuses the roll-forward before anything is swapped or
// adopted, and keeps the journal, whether the store's record is missing or
// false. A caller-supplied directory the journal never staged is ignored.
func TestRecoverInterruptedMigration_IncompleteStoreRecordRefused(t *testing.T) {
	for _, tc := range []struct {
		name   string
		record func(j *seal.MigrationJournal, dir string)
	}{
		{"missing", func(*seal.MigrationJournal, string) {}},
		{"false", func(j *seal.MigrationJournal, dir string) { j.Stores[dir] = false }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			backend := seal.NewMemoryBackend()
			_ = initNoneBarrierBackend(t, backend, "root-key")
			base := t.TempDir()
			dir, other := filepath.Join(base, "pebble"), filepath.Join(base, "vector")
			if _, err := claimStaging(dir, identityTestID); err != nil {
				t.Fatalf("claim: %v", err)
			}
			store := filepath.Join(stagingRoot(dir, identityTestID), stagingStoreName)
			writeIdentityFile(t, filepath.Join(store, "live"), "verified copy")
			writeIdentityFile(t, filepath.Join(dir, "live"), "source")
			writeIdentityFile(t, filepath.Join(other, "live"), "source")
			j := committingSwapJournal(dir, identityOf(t, store), false)
			j.StoreDirs = append(j.StoreDirs, other)
			tc.record(j, other)
			putIdentityJournal(t, backend, j)

			err := RecoverInterruptedMigration(ctx, backend, "root-key", []string{filepath.Join(base, "unstaged")})
			var dirErr *MigrateStoreDirError
			if !errors.Is(err, ErrMigrationStagingUnverified) || !errors.As(err, &dirErr) || dirErr.Dir != other {
				t.Fatalf("recover err = %v, want ErrMigrationStagingUnverified naming %s", err, other)
			}
			wantIdentityFile(t, filepath.Join(dir, "live"), "source")
			wantIdentityFile(t, filepath.Join(other, "live"), "source")
			if got := persistedStrategy(ctx, backend, "root-key"); got == seal.StrategyPassphrase {
				t.Fatal("the target root key was adopted")
			}
			if jj := keptJournal(t, backend); !jj.Committed() {
				t.Fatalf("kept journal = %+v, want the committed journal kept", jj)
			}
		})
	}
}
