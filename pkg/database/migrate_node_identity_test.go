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
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync"
)

const identityTestID = "0123456789abcdef0123456789abcdef"

// putIdentityJournal persists j as the migration journal beside "root-key".
func putIdentityJournal(t *testing.T, backend seal.StorageBackend, j *seal.MigrationJournal) {
	t.Helper()
	blob, err := json.Marshal(j)
	if err != nil {
		t.Fatalf("marshal journal: %v", err)
	}
	if err := backend.Put(context.Background(), "root-key"+migrationJournalKeySuffix, blob); err != nil {
		t.Fatalf("write journal: %v", err)
	}
}

// identityOf returns the identity of the directory at path.
func identityOf(t *testing.T, path string) seal.DirIdentity {
	t.Helper()
	ident, err := pathIdentity(path)
	if err != nil {
		t.Fatalf("identity of %s: %v", path, err)
	}
	return ident
}

func writeIdentityFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func wantIdentityFile(t *testing.T, path, want string) {
	t.Helper()
	got, err := os.ReadFile(path)
	if err != nil || string(got) != want {
		t.Fatalf("%s = %q, %v; want %q", path, got, err, want)
	}
}

func wantNoJournal(t *testing.T, backend seal.StorageBackend) {
	t.Helper()
	if jj, err := seal.LoadMigrationJournalFrom(context.Background(), backend, "root-key"); err != nil || jj != nil {
		t.Fatalf("journal = %+v, %v; want it cleared", jj, err)
	}
}

// A journal that records staging ownership and is not committed moved no
// original aside (Run checkpoints PhaseCommitting before its first backup
// rename). Recovering it after a refused foreign sibling leaves the live
// store as it is: a stale <dir>.premigrate never replaces it.
func TestRecoverInterruptedMigration_OwnershipJournalRestoresNoBackup(t *testing.T) {
	backend := seal.NewMemoryBackend()
	_ = initNoneBarrierBackend(t, backend, "root-key")
	dir := filepath.Join(t.TempDir(), "pebble")
	writeIdentityFile(t, filepath.Join(dir, "live"), "current")
	writeIdentityFile(t, filepath.Join(dir+backupSuffix, "live"), "stale")
	writeIdentityFile(t, filepath.Join(dir+keyedSuffix, "operator-file"), "keep me")
	putIdentityJournal(t, backend, &seal.MigrationJournal{
		Phase:          seal.PhaseFailed,
		TargetStrategy: seal.StrategyPassphrase,
		StagingOwned:   true,
		StoreDirs:      []string{dir},
	})

	if err := RecoverInterruptedMigration(context.Background(), backend, "root-key", []string{dir}); err != nil {
		t.Fatalf("recover: %v", err)
	}
	wantIdentityFile(t, filepath.Join(dir, "live"), "current")
	wantIdentityFile(t, filepath.Join(dir+backupSuffix, "live"), "stale")
	wantIdentityFile(t, filepath.Join(dir+keyedSuffix, "operator-file"), "keep me")
	wantNoJournal(t, backend)
}

// A copy recorded as complete whose staging directory was consumed by its
// swap is not swapped again when a directory appears at that path with the
// old journal still on disk: the replacement does not carry the recorded
// staging identity, so recovery neither swaps it in nor removes it.
func TestRecoverInterruptedMigration_CommittedSkipsReplacementAtConsumedStaging(t *testing.T) {
	for _, owner := range []string{"", "another-attempt"} {
		t.Run(fmt.Sprintf("owner=%q", owner), func(t *testing.T) {
			backend := seal.NewMemoryBackend()
			_ = initNoneBarrierBackend(t, backend, "root-key")
			dir := filepath.Join(t.TempDir(), "pebble")
			root := stagingRoot(dir, identityTestID)
			writeIdentityFile(t, filepath.Join(dir, "live"), "keyed data")
			writeIdentityFile(t, filepath.Join(root, stagingStoreName, "live"), "foreign")
			if owner != "" {
				writeIdentityFile(t, filepath.Join(root, stagingOwnerFile), owner)
			}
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
			wantIdentityFile(t, filepath.Join(dir, "live"), "keyed data")
			wantIdentityFile(t, filepath.Join(root, stagingStoreName, "live"), "foreign")
			if _, err := os.Stat(dir + backupSuffix); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("the live store must not be moved aside, stat err = %v", err)
			}
			wantNoJournal(t, backend)
		})
	}
}

// The staging copy recovery does own (its owner file names the recorded
// identity) is swapped into place on roll-forward and its staging directory
// removed.
func TestRecoverInterruptedMigration_CommittedSwapsOwnedStaging(t *testing.T) {
	backend := seal.NewMemoryBackend()
	_ = initNoneBarrierBackend(t, backend, "root-key")
	dir := filepath.Join(t.TempDir(), "pebble")
	writeIdentityFile(t, filepath.Join(dir, "live"), "plaintext")
	if _, err := claimStaging(dir, identityTestID); err != nil {
		t.Fatalf("claim: %v", err)
	}
	root := stagingRoot(dir, identityTestID)
	writeIdentityFile(t, filepath.Join(root, stagingStoreName, "live"), "keyed data")
	putIdentityJournal(t, backend, &seal.MigrationJournal{
		Phase:          seal.PhaseCommitting,
		TargetStrategy: seal.StrategyPassphrase,
		StagingOwned:   true,
		StoreDirs:      []string{dir},
		Stores:         map[string]bool{dir: true},
		Staging:        map[string]string{dir: identityTestID},
		StoreIdentity:  map[string]seal.DirIdentity{dir: identityOf(t, filepath.Join(root, stagingStoreName))},
	})

	if err := RecoverInterruptedMigration(context.Background(), backend, "root-key", nil); err != nil {
		t.Fatalf("recover: %v", err)
	}
	wantIdentityFile(t, filepath.Join(dir, "live"), "keyed data")
	for _, gone := range []string{root, dir + backupSuffix} {
		if _, err := os.Stat(gone); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("%s must be removed, stat err = %v", gone, err)
		}
	}
	wantNoJournal(t, backend)
}

// A rollback whose removal succeeded but whose journal checkpoint did not
// leaves the record on disk: a directory later placed at the removed copy's
// path does not carry the recorded identity, and recovery leaves it.
func TestRecoverInterruptedMigration_RollbackSkipsReplacementAtRemovedStaging(t *testing.T) {
	for _, owner := range []string{"", "another-attempt"} {
		t.Run(fmt.Sprintf("owner=%q", owner), func(t *testing.T) {
			backend := seal.NewMemoryBackend()
			_ = initNoneBarrierBackend(t, backend, "root-key")
			dir := filepath.Join(t.TempDir(), "pebble")
			root := stagingRoot(dir, identityTestID)
			writeIdentityFile(t, filepath.Join(dir, "live"), "current")
			writeIdentityFile(t, filepath.Join(root, "operator-file"), "keep me")
			if owner != "" {
				writeIdentityFile(t, filepath.Join(root, stagingOwnerFile), owner)
			}
			putIdentityJournal(t, backend, &seal.MigrationJournal{
				Phase:          seal.PhaseFailed,
				TargetStrategy: seal.StrategyPassphrase,
				StagingOwned:   true,
				StoreDirs:      []string{dir},
				Stores:         map[string]bool{dir: true},
				Staging:        map[string]string{dir: identityTestID},
			})

			if err := RecoverInterruptedMigration(context.Background(), backend, "root-key", nil); err != nil {
				t.Fatalf("recover: %v", err)
			}
			wantIdentityFile(t, filepath.Join(root, "operator-file"), "keep me")
			wantIdentityFile(t, filepath.Join(dir, "live"), "current")
			wantNoJournal(t, backend)
		})
	}
}

// A crash after the journal records a store's staging identity and before
// the claim finishes leaves either nothing or an empty staging directory
// (holding at most the claim's temporary owner file): recovery removes it,
// so no manual cleanup is needed.
func TestRecoverInterruptedMigration_RemovesInterruptedClaim(t *testing.T) {
	cases := map[string]func(t *testing.T, root string){
		"never created": func(*testing.T, string) {},
		"empty": func(t *testing.T, root string) {
			if err := os.Mkdir(root, 0o700); err != nil {
				t.Fatalf("mkdir: %v", err)
			}
		},
		"owner file not committed": func(t *testing.T, root string) {
			writeIdentityFile(t, filepath.Join(root, stagingOwnerTemp), identityTestID[:5])
		},
	}
	for name, seed := range cases {
		t.Run(name, func(t *testing.T) {
			backend := seal.NewMemoryBackend()
			_ = initNoneBarrierBackend(t, backend, "root-key")
			dir := filepath.Join(t.TempDir(), "pebble")
			writeIdentityFile(t, filepath.Join(dir, "live"), "current")
			root := stagingRoot(dir, identityTestID)
			seed(t, root)
			putIdentityJournal(t, backend, &seal.MigrationJournal{
				Phase:          seal.PhaseCopying,
				TargetStrategy: seal.StrategyPassphrase,
				StagingOwned:   true,
				StoreDirs:      []string{dir},
				Stores:         map[string]bool{dir: false},
				Staging:        map[string]string{dir: identityTestID},
			})

			if err := RecoverInterruptedMigration(context.Background(), backend, "root-key", nil); err != nil {
				t.Fatalf("recover: %v", err)
			}
			if _, err := os.Stat(root); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("interrupted claim %s must be removed, stat err = %v", root, err)
			}
			wantIdentityFile(t, filepath.Join(dir, "live"), "current")
			wantNoJournal(t, backend)
		})
	}
}

// A legacy journal (no StagingOwned) whose rollback cannot remove one
// sibling is kept as a retry recording exactly the siblings still on disk,
// caller-supplied directories included: a directory placed afterwards at a
// sibling the first pass removed survives the retry.
func TestRecoverInterruptedMigration_LegacyRetryRecordsOnlyOutstanding(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions; the removal cannot be made to fail")
	}
	backend := seal.NewMemoryBackend()
	_ = initNoneBarrierBackend(t, backend, "root-key")
	base := t.TempDir()
	dirA := filepath.Join(base, "pebble")
	dirB := filepath.Join(base, "vector") // supplied by the caller only
	writeIdentityFile(t, filepath.Join(dirA, "live"), "a")
	writeIdentityFile(t, filepath.Join(dirB, "live"), "b")
	writeIdentityFile(t, filepath.Join(dirA+keyedSuffix, "partial"), "a")
	locked := filepath.Join(dirB+keyedSuffix, "sub")
	writeIdentityFile(t, filepath.Join(locked, "partial"), "b")
	if err := os.Chmod(locked, 0o500); err != nil {
		t.Fatalf("lock: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(locked, 0o700) })
	putIdentityJournal(t, backend, &seal.MigrationJournal{
		Phase:          seal.PhaseCopying,
		TargetStrategy: seal.StrategyPassphrase,
		StoreDirs:      []string{dirA},
	})

	err := RecoverInterruptedMigration(context.Background(), backend, "root-key", []string{dirB})
	if !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("recover err = %v, want the removal's permission error", err)
	}
	jj, jerr := seal.LoadMigrationJournalFrom(context.Background(), backend, "root-key")
	if jerr != nil || jj == nil || !jj.StagingOwned || jj.Phase != seal.PhaseFailed {
		t.Fatalf("journal = %+v, %v; want a failed ownership-aware retry", jj, jerr)
	}
	if len(jj.Stores) != 1 {
		t.Fatalf("retry records %v, want exactly %s", jj.Stores, dirB)
	}
	idB := jj.Staging[dirB]
	if _, ok := jj.Stores[dirB]; !ok || idB == "" {
		t.Fatalf("retry records %v / %v, want exactly %s with a staging identity", jj.Stores, jj.Staging, dirB)
	}
	// The remaining tree now lives under that identity, not at the fixed
	// sibling path.
	moved := filepath.Join(stagingRoot(dirB, idB), stagingStoreName, "sub")
	t.Cleanup(func() { _ = os.Chmod(moved, 0o700) })
	wantIdentityFile(t, filepath.Join(moved, "partial"), "b")
	if _, err := os.Lstat(dirB + keyedSuffix); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the outstanding tree must leave the fixed sibling path, lstat err = %v", err)
	}

	// An operator places new directories at both fixed sibling paths before
	// the retry: neither is this migration's, and both survive it.
	writeIdentityFile(t, filepath.Join(dirA+keyedSuffix, "operator-file"), "keep me")
	writeIdentityFile(t, filepath.Join(dirB+keyedSuffix, "operator-file"), "keep me too")
	if err := os.Chmod(moved, 0o700); err != nil {
		t.Fatalf("unlock: %v", err)
	}
	if err := RecoverInterruptedMigration(context.Background(), backend, "root-key", nil); err != nil {
		t.Fatalf("retry: %v", err)
	}
	wantIdentityFile(t, filepath.Join(dirA+keyedSuffix, "operator-file"), "keep me")
	wantIdentityFile(t, filepath.Join(dirB+keyedSuffix, "operator-file"), "keep me too")
	for _, gone := range []string{stagingRoot(dirB, idB), stagingIsolated(dirB, idB)} {
		if _, err := os.Lstat(gone); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("outstanding tree %s must be removed by the retry, lstat err = %v", gone, err)
		}
	}
	wantIdentityFile(t, filepath.Join(dirA, "live"), "a")
	wantIdentityFile(t, filepath.Join(dirB, "live"), "b")
	wantNoJournal(t, backend)
}

// durabilityLog records, in order, each removal fsync.RemoveAll makes, each
// directory sync, and each failed-journal checkpoint.
type durabilityLog struct {
	events []string
}

func (l *durabilityLog) DirSynced(dir string) { l.events = append(l.events, "synced:"+dir) }
func (l *durabilityLog) FileSynced(*os.File)  {}
func (l *durabilityLog) Removed(path string)  { l.events = append(l.events, "removed:"+path) }
func (l *durabilityLog) note(event string)    { l.events = append(l.events, event) }
func (l *durabilityLog) index(event string, from int) int {
	for i := from; i < len(l.events); i++ {
		if l.events[i] == event {
			return i
		}
	}
	return -1
}

// wantDurableRemoval asserts root was isolated and its copy removed, then
// its parent synced with root and the isolated path both gone, then (when
// retired is not empty) that event followed.
func (l *durabilityLog) wantDurableRemoval(t *testing.T, root, retired string) {
	t.Helper()
	isolated := root + ".removing"
	removed := l.index("removed:"+filepath.Join(isolated, stagingStoreName), 0)
	synced := l.index("synced:"+filepath.Dir(root), removed+1)
	if removed < 0 || synced < 0 {
		t.Fatalf("events %v: want %s isolated, its copy removed through fsync.RemoveAll and its parent synced", l.events, root)
	}
	for _, p := range []string{root, isolated} {
		if _, err := os.Lstat(p); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("%s must be removed, lstat err = %v", p, err)
		}
	}
	if retired != "" {
		if at := l.index(retired, 0); at < synced {
			t.Fatalf("events %v: want %q only after the removal is durable", l.events, retired)
		}
	}
}

// failVerifyJournal fails the checkpoint into the verify phase and notes each
// failed-journal checkpoint with the records it still carries.
type failVerifyJournal struct {
	*seal.StorageBarrier
	log  *durabilityLog
	dir  string
	root string
}

func (f *failVerifyJournal) CheckpointMigration(ctx context.Context, j *seal.MigrationJournal) error {
	if id := j.Staging[f.dir]; id != "" {
		f.root = stagingRoot(f.dir, id)
	}
	switch j.Phase {
	case seal.PhaseVerifying:
		return errStagingCheckpoint
	case seal.PhaseFailed:
		f.log.note(fmt.Sprintf("checkpoint-failed records=%d", len(j.Stores)))
	}
	return f.StorageBarrier.CheckpointMigration(ctx, j)
}

// Run's rollback removes its staging copy through fsync.RemoveAll and
// retires the record only after the removal is durable.
func TestNodeStoreMigration_RollbackRemovalDurableBeforeRetire(t *testing.T) {
	ctx := context.Background()
	backend := seal.NewMemoryBackend()
	source := initNoneBarrier(t, backend, "root-key")
	target := initKeyedBarrier(t, backend, "root-key.migrating", "pw")
	dir := filepath.Join(t.TempDir(), "pebble")
	writeStore(t, dir, atrest.New(source), map[string]string{"a": "1"})

	log := &durabilityLog{}
	restore := fsync.ObserveForTest(log)
	t.Cleanup(restore)
	fj := &failVerifyJournal{StorageBarrier: source, log: log, dir: dir}
	mig := &NodeStoreMigration{Source: source, Target: target, StoreDirs: []string{dir}, Logger: reencTestLogger(), journal: fj}
	if err := mig.Run(ctx, stagingTestOpts()); !errors.Is(err, errStagingCheckpoint) {
		t.Fatalf("Run err = %v, want the injected checkpoint failure", err)
	}
	if fj.root == "" {
		t.Fatal("Run never recorded a staging identity")
	}
	log.wantDurableRemoval(t, fj.root, "checkpoint-failed records=0")
	if _, err := os.Stat(fj.root); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("staging copy must be removed, stat err = %v", err)
	}
}

// Boot recovery removes a recorded staging copy through fsync.RemoveAll.
func TestRecoverInterruptedMigration_RemovalDurable(t *testing.T) {
	backend := seal.NewMemoryBackend()
	_ = initNoneBarrierBackend(t, backend, "root-key")
	dir := filepath.Join(t.TempDir(), "pebble")
	writeIdentityFile(t, filepath.Join(dir, "live"), "current")
	if _, err := claimStaging(dir, identityTestID); err != nil {
		t.Fatalf("claim: %v", err)
	}
	root := stagingRoot(dir, identityTestID)
	putIdentityJournal(t, backend, &seal.MigrationJournal{
		Phase:          seal.PhaseCopying,
		TargetStrategy: seal.StrategyPassphrase,
		StagingOwned:   true,
		StoreDirs:      []string{dir},
		Stores:         map[string]bool{dir: false},
		Staging:        map[string]string{dir: identityTestID},
	})
	log := &durabilityLog{}
	restore := fsync.ObserveForTest(log)
	t.Cleanup(restore)
	if err := RecoverInterruptedMigration(context.Background(), backend, "root-key", nil); err != nil {
		t.Fatalf("recover: %v", err)
	}
	log.wantDurableRemoval(t, root, "")
	wantNoJournal(t, backend)
}

// BeginMigration refuses to overwrite a failed journal that still records
// staging copies, and accepts one whose records are all retired.
func TestBeginMigration_RefusesOutstandingStaging(t *testing.T) {
	ctx := context.Background()
	backend := seal.NewMemoryBackend()
	source := initNoneBarrier(t, backend, "root-key")
	putIdentityJournal(t, backend, &seal.MigrationJournal{
		Phase:        seal.PhaseFailed,
		StagingOwned: true,
		Stores:       map[string]bool{"/x": false},
	})
	if _, err := source.BeginMigration(ctx, stagingTestOpts()); !errors.Is(err, seal.ErrMigrationStagingOutstanding) {
		t.Fatalf("BeginMigration err = %v, want ErrMigrationStagingOutstanding", err)
	}
	putIdentityJournal(t, backend, &seal.MigrationJournal{Phase: seal.PhaseFailed, StagingOwned: true})
	if _, err := source.BeginMigration(ctx, stagingTestOpts()); err != nil {
		t.Fatalf("BeginMigration over a retired failed journal: %v", err)
	}
}
