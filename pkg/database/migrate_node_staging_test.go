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
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

func stagingTestOpts() seal.MigrationOptions {
	return seal.MigrationOptions{
		TargetStrategy: seal.StrategyPassphrase,
		Mechanism:      seal.MechanismSwap,
		Availability:   seal.AvailabilityQuiesced,
		Credentials:    seal.MustCredentials(context.Background(), []byte("pw")),
	}
}

// A keyed sibling that exists before the migration is not the migration's
// own: Run refuses it and leaves it, and its contents, in place. The staging
// copy the migration did create for an earlier store is still rolled back.
func TestNodeStoreMigration_ForeignKeyedSiblingRefusedAndSurvives(t *testing.T) {
	ctx := context.Background()
	backend := seal.NewMemoryBackend()
	source := initNoneBarrier(t, backend, "root-key")
	target := initKeyedBarrier(t, backend, "root-key.migrating", "pw")

	noneEnc := atrest.New(source)
	dirA := filepath.Join(t.TempDir(), "pebble")
	dirB := filepath.Join(t.TempDir(), "vector")
	writeStore(t, dirA, noneEnc, map[string]string{"a": "1"})
	writeStore(t, dirB, noneEnc, map[string]string{"b": "2"})

	foreign := dirB + keyedSuffix
	if err := os.MkdirAll(foreign, 0o700); err != nil {
		t.Fatalf("mkdir foreign sibling: %v", err)
	}
	marker := filepath.Join(foreign, "operator-file")
	if err := os.WriteFile(marker, []byte("keep me"), 0o600); err != nil {
		t.Fatalf("seed foreign sibling: %v", err)
	}

	mig := &NodeStoreMigration{Source: source, Target: target, StoreDirs: []string{dirA, dirB}, Logger: reencTestLogger()}
	err := mig.Run(ctx, stagingTestOpts())
	if !errors.Is(err, ErrMigrationForeignStaging) {
		t.Fatalf("Run err = %v, want ErrMigrationForeignStaging", err)
	}
	var dirErr *MigrateStoreDirError
	if !errors.As(err, &dirErr) || dirErr.Dir != dirB {
		t.Fatalf("Run err = %v, want *MigrateStoreDirError naming %s", err, dirB)
	}
	got, rerr := os.ReadFile(marker)
	if rerr != nil || string(got) != "keep me" {
		t.Fatalf("foreign sibling content = %q, %v; want it untouched", got, rerr)
	}
	if _, serr := os.Stat(dirA + keyedSuffix); !os.IsNotExist(serr) {
		t.Fatalf("the migration's own staging copy of %s must be rolled back, stat err = %v", dirA, serr)
	}
	if got := source.Status().Strategy; got != seal.StrategyNone {
		t.Fatalf("source strategy = %q, want none", got)
	}

	// The failed journal Run left behind is rolled back at the next boot:
	// recovery must leave the refused sibling in place too.
	jj, lerr := seal.LoadMigrationJournalFrom(ctx, backend, "root-key")
	if lerr != nil || jj == nil {
		t.Fatalf("journal after the refused Run = %v, %v; want the failed journal", jj, lerr)
	}
	if !jj.StagingOwned {
		t.Fatal("Run's journal must mark StagingOwned")
	}
	// The rollback removed A's staging copy and retired its record: a
	// directory placed at A's sibling path afterwards is not the migration's.
	if _, owned := jj.Stores[dirA]; owned {
		t.Fatalf("failed journal Stores = %v, want %s retired after its copy was removed", jj.Stores, dirA)
	}
	replacement := filepath.Join(dirA+keyedSuffix, "operator-file")
	if err := os.MkdirAll(dirA+keyedSuffix, 0o700); err != nil {
		t.Fatalf("mkdir replacement: %v", err)
	}
	if err := os.WriteFile(replacement, []byte("keep me too"), 0o600); err != nil {
		t.Fatalf("seed replacement: %v", err)
	}
	if err := RecoverInterruptedMigration(ctx, backend, "root-key", []string{dirA, dirB}); err != nil {
		t.Fatalf("recover: %v", err)
	}
	got, rerr = os.ReadFile(marker)
	if rerr != nil || string(got) != "keep me" {
		t.Fatalf("foreign sibling content after recovery = %q, %v; want it untouched", got, rerr)
	}
	got, rerr = os.ReadFile(replacement)
	if rerr != nil || string(got) != "keep me too" {
		t.Fatalf("replacement at %s after recovery = %q, %v; want it untouched", dirA+keyedSuffix, got, rerr)
	}
	if jj, _ := seal.LoadMigrationJournalFrom(ctx, backend, "root-key"); jj != nil {
		t.Fatal("journal must be cleared after recovery")
	}
}

// A journal that records staging ownership (StagingOwned) rolls back only the
// staging copies its Stores names, each verified by its staging identity: a
// crash mid-copy leaves a partial copy of a recorded store, which recovery
// removes, while a fixed <dir>.keyed sibling (of a store never recorded, or
// recorded without an identity that proves it the migration's) survives.
func TestRecoverInterruptedMigration_RemovesOnlyRecordedStaging(t *testing.T) {
	ctx := context.Background()
	backend := seal.NewMemoryBackend()
	_ = initNoneBarrierBackend(t, backend, "root-key")
	dirA := filepath.Join(t.TempDir(), "pebble")
	dirB := filepath.Join(t.TempDir(), "vector")
	dirC := filepath.Join(t.TempDir(), "ts") // recorded without an identity
	for _, d := range []string{dirA, dirB, dirC} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatalf("mkdir %s: %v", d, err)
		}
	}
	if _, err := claimStaging(dirA, identityTestID); err != nil {
		t.Fatalf("claim: %v", err)
	}
	writeIdentityFile(t, filepath.Join(stagingRoot(dirA, identityTestID), stagingStoreName, "partial"), "a")
	keep := []string{
		filepath.Join(dirA+keyedSuffix, "operator-file"),
		filepath.Join(dirB+keyedSuffix, "operator-file"),
		filepath.Join(dirC+keyedSuffix, "operator-file"),
	}
	for _, marker := range keep {
		writeIdentityFile(t, marker, "keep me")
	}

	j := &seal.MigrationJournal{
		Phase:          seal.PhaseCopying,
		TargetStrategy: seal.StrategyPassphrase,
		StagingOwned:   true,
		StoreDirs:      []string{dirA, dirB, dirC},
		Stores:         map[string]bool{dirA: false, dirC: false},
		Staging:        map[string]string{dirA: identityTestID},
	}
	withCopyIdentity(t, j, dirA)
	jblob, err := json.Marshal(j)
	if err != nil {
		t.Fatalf("marshal journal: %v", err)
	}
	if err := backend.Put(ctx, "root-key.migration", jblob); err != nil {
		t.Fatalf("write journal: %v", err)
	}

	if err := RecoverInterruptedMigration(ctx, backend, "root-key", nil); err != nil {
		t.Fatalf("recover: %v", err)
	}
	if _, serr := os.Stat(stagingRoot(dirA, identityTestID)); !errors.Is(serr, fs.ErrNotExist) {
		t.Fatalf("recorded partial staging copy of %s must be removed, stat err = %v", dirA, serr)
	}
	for _, marker := range keep {
		got, rerr := os.ReadFile(marker)
		if rerr != nil || string(got) != "keep me" {
			t.Fatalf("%s content = %q, %v; want the unverifiable sibling untouched", marker, got, rerr)
		}
	}
	if jj, _ := seal.LoadMigrationJournalFrom(ctx, backend, "root-key"); jj != nil {
		t.Fatal("journal must be cleared after rollback")
	}
}

// stagingLockJournal fails the checkpoint that records lockDir's copy as
// complete, after making lockDir's staging copy unremovable, so the rollback
// that follows cannot remove it.
type stagingLockJournal struct {
	*seal.StorageBarrier
	lockDir string
	locked  bool
	// lockedPath is the staging copy made unremovable.
	lockedPath string
}

var errStagingCheckpoint = errors.New("injected checkpoint failure")

func (f *stagingLockJournal) CheckpointMigration(ctx context.Context, j *seal.MigrationJournal) error {
	if !f.locked && j.Stores[f.lockDir] {
		f.locked = true
		f.lockedPath = stagingDir(j, f.lockDir)
		if err := os.Chmod(f.lockedPath, 0o500); err != nil {
			return err
		}
		return errStagingCheckpoint
	}
	return f.StorageBarrier.CheckpointMigration(ctx, j)
}

// A staging copy the rollback cannot remove is reported: Run returns the
// removal error, naming the store, joined with the failure that caused the
// rollback.
func TestNodeStoreMigration_RollbackRemoveFailureSurfaces(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions; the removal cannot be made to fail")
	}
	ctx := context.Background()
	backend := seal.NewMemoryBackend()
	source := initNoneBarrier(t, backend, "root-key")
	target := initKeyedBarrier(t, backend, "root-key.migrating", "pw")

	dir := filepath.Join(t.TempDir(), "pebble")
	writeStore(t, dir, atrest.New(source), map[string]string{"a": "1"})
	lock := &stagingLockJournal{StorageBarrier: source, lockDir: dir}
	// The rollback isolates the staging directory before it removes the
	// copy, so the unremovable copy is held at the isolated path.
	held := func() string {
		return filepath.Join(filepath.Dir(lock.lockedPath)+".removing", stagingStoreName)
	}
	t.Cleanup(func() {
		if lock.lockedPath != "" {
			_ = os.Chmod(lock.lockedPath, 0o700)
			_ = os.Chmod(held(), 0o700)
		}
	})

	mig := &NodeStoreMigration{
		Source: source, Target: target, StoreDirs: []string{dir}, Logger: reencTestLogger(),
		journal: lock,
	}
	err := mig.Run(ctx, stagingTestOpts())
	if !errors.Is(err, errStagingCheckpoint) {
		t.Fatalf("Run err = %v, want the checkpoint failure", err)
	}
	if !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("Run err = %v, want the staging removal's permission error", err)
	}
	var dirErr *MigrateStoreDirError
	if !errors.As(err, &dirErr) || dirErr.Dir != dir {
		t.Fatalf("Run err = %v, want *MigrateStoreDirError naming %s", err, dir)
	}
	if _, serr := os.Stat(held()); serr != nil {
		t.Fatalf("unremovable staging copy should remain, stat err = %v", serr)
	}
	recorded := func(when string) {
		t.Helper()
		jj, jerr := seal.LoadMigrationJournalFrom(ctx, backend, "root-key")
		if jerr != nil || jj == nil || !jj.StagingOutstanding() {
			t.Fatalf("%s: journal = %+v, %v; want the failed journal recording the copy", when, jj, jerr)
		}
		if _, ok := jj.Stores[dir]; !ok || jj.Staging[dir] == "" {
			t.Fatalf("%s: journal records %v / %v, want %s and its staging identity", when, jj.Stores, jj.Staging, dir)
		}
	}
	recorded("after the failed rollback")

	// A second Run before any reboot keeps the record and refuses while the
	// copy still cannot be removed: BeginMigration never overwrites it.
	err = mig.Run(ctx, stagingTestOpts())
	if !errors.Is(err, seal.ErrMigrationStagingOutstanding) || !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("second Run err = %v, want ErrMigrationStagingOutstanding with the removal error", err)
	}
	recorded("after the refused second Run")
	if _, serr := os.Stat(held()); serr != nil {
		t.Fatalf("staging copy must remain after the refused retry, stat err = %v", serr)
	}

	// Once the copy can be removed, the next Run removes it, then migrates.
	if cerr := os.Chmod(held(), 0o700); cerr != nil {
		t.Fatalf("unlock: %v", cerr)
	}
	if err := mig.Run(ctx, stagingTestOpts()); err != nil {
		t.Fatalf("third Run: %v", err)
	}
	for _, gone := range []string{filepath.Dir(lock.lockedPath), filepath.Dir(held())} {
		if _, serr := os.Stat(gone); !errors.Is(serr, fs.ErrNotExist) {
			t.Fatalf("the failed attempt's staging directory %s must be removed, stat err = %v", gone, serr)
		}
	}
}
