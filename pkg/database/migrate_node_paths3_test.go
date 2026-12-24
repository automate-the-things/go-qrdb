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
	"path/filepath"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// recoveryJournalKey is the storage key of the "root-key" barrier's journal.
const recoveryJournalKey = "root-key.migration"

// journalFaultBackend is a seal.StorageBackend whose Put or Delete of key
// fails with errInjected while the matching flag is set; every other call
// reaches the wrapped backend unchanged.
type journalFaultBackend struct {
	seal.StorageBackend
	key        string
	failPut    bool
	failDelete bool
}

func (b *journalFaultBackend) Put(ctx context.Context, key string, value []byte) error {
	if b.failPut && key == b.key {
		return errInjected
	}
	return b.StorageBackend.Put(ctx, key, value)
}

func (b *journalFaultBackend) Delete(ctx context.Context, key string) error {
	if b.failDelete && key == b.key {
		return errInjected
	}
	return b.StorageBackend.Delete(ctx, key)
}

// requireJournal fails the test unless backend still holds a journal for
// "root-key" whose committed state is committed.
func requireJournal(t *testing.T, backend seal.StorageBackend, committed bool) *seal.MigrationJournal {
	t.Helper()
	j, err := seal.LoadMigrationJournalFrom(context.Background(), backend, "root-key")
	if err != nil || j == nil {
		t.Fatalf("journal = %+v, %v; want it kept", j, err)
	}
	if j.Committed() != committed {
		t.Fatalf("journal phase = %q, want committed=%v", j.Phase, committed)
	}
	return j
}

func TestNodeStoreMigration_PriorJournalLoadFault(t *testing.T) {
	fm := newFaultMigration(t, &faultJournal{failLoad: errInjected})
	err := fm.run(t)
	if !errors.Is(err, errInjected) {
		t.Fatalf("Run err = %v, want %v", err, errInjected)
	}
	if fm.keyedDirsExist() {
		t.Fatal("a staging copy was created although the prior journal could not be read")
	}
	if got := fm.persistedStrategy(); got == seal.StrategyPassphrase {
		t.Fatal("the root key was adopted although Run failed before it began")
	}
}

func TestNodeStoreMigration_OutstandingStagingCheckpointFault(t *testing.T) {
	ctx := context.Background()
	fake := &faultJournal{failCheckAt: seal.PhaseFailed, failCheckErr: errInjected}
	fm := newFaultMigration(t, fake)
	prior, err := fake.StorageBarrier.BeginMigration(ctx, seal.MigrationOptions{
		TargetStrategy: seal.StrategyPassphrase,
		Mechanism:      seal.MechanismSwap,
		Availability:   seal.AvailabilityQuiesced,
		Credentials:    seal.MustCredentials(ctx, []byte("fault-injection-pass")),
	})
	if err != nil {
		t.Fatalf("BeginMigration: %v", err)
	}
	prior.Phase = seal.PhaseFailed
	prior.StagingOwned = true
	prior.Stores = map[string]bool{fm.dirs[0]: false}
	prior.Staging = map[string]string{fm.dirs[0]: testStagingID}
	if err := fake.StorageBarrier.CheckpointMigration(ctx, prior); err != nil {
		t.Fatalf("CheckpointMigration: %v", err)
	}

	err = fm.run(t)
	if !errors.Is(err, seal.ErrMigrationStagingOutstanding) || !errors.Is(err, errInjected) {
		t.Fatalf("Run err = %v, want ErrMigrationStagingOutstanding and %v", err, errInjected)
	}
	kept, lerr := fake.StorageBarrier.LoadMigrationJournal(ctx)
	if lerr != nil || !kept.StagingOutstanding() {
		t.Fatalf("prior journal = %+v, %v; want it kept with its outstanding record", kept, lerr)
	}
}

func TestNodeStoreMigration_RecordsCheckpointFault(t *testing.T) {
	// The copying-phase checkpoint that first names the staged records
	// fails: selected by the journal's contents, not by its position among
	// the per-store checkpoints.
	fake := &faultJournal{failCheckErr: errInjected, failWhen: func(j *seal.MigrationJournal) bool {
		return j.Phase == seal.PhaseCopying && len(j.StagedRecords) > 0
	}}
	fm := newFaultMigration(t, fake)
	fm.mig.Records = []seal.StagedRecords{{Prefix: "__home/", StagingPrefix: fm.mig.Target.RootKeyPath() + "/records/"}}
	err := fm.run(t)
	if !errors.Is(err, errInjected) {
		t.Fatalf("Run err = %v, want %v", err, errInjected)
	}
	if !fake.fired {
		t.Fatal("Run never checkpointed the staged records")
	}
	if fm.keyedDirsExist() {
		t.Fatal("the rollback left a staging copy")
	}
	if got := fm.persistedStrategy(); got == seal.StrategyPassphrase {
		t.Fatal("the root key was adopted although Run failed before the commit point")
	}
}

func TestNodeStoreMigration_ResumedStoreWithoutCopyFailsVerify(t *testing.T) {
	fake := &faultJournal{}
	fm := newFaultMigration(t, fake)
	fake.resumeStores = []string{fm.dirs[0]}
	err := fm.run(t)
	var dirErr *MigrateStoreDirError
	if !errors.As(err, &dirErr) || dirErr.Dir != fm.dirs[0] {
		t.Fatalf("Run err = %v, want a MigrateStoreDirError for %s", err, fm.dirs[0])
	}
	if got := fm.persistedStrategy(); got == seal.StrategyPassphrase {
		t.Fatal("the root key was adopted although a store failed verification")
	}
	if fm.anyBackupExists() {
		t.Fatal("an original was moved aside before the commit point")
	}
}

func TestNodeStoreMigration_RecodeFault(t *testing.T) {
	fm := newFaultMigration(t, &faultJournal{})
	bad := filepath.Join(t.TempDir(), "corrupt")
	mkdir(t, bad)
	writeFile(t, filepath.Join(bad, "CURRENT"), "not-a-manifest\n")
	fm.mig.StoreDirs = append(fm.mig.StoreDirs, bad)
	err := fm.run(t)
	var dirErr *MigrateStoreDirError
	if !errors.As(err, &dirErr) || dirErr.Dir != bad {
		t.Fatalf("Run err = %v, want a MigrateStoreDirError for %s", err, bad)
	}
	if fm.keyedDirsExist() {
		t.Fatal("the rollback left a staging copy")
	}
	if got := fm.persistedStrategy(); got == seal.StrategyPassphrase {
		t.Fatal("the root key was adopted although a store failed to re-encrypt")
	}
}

func TestNodeStoreMigration_UninspectableStagingSibling(t *testing.T) {
	fm := newFaultMigration(t, &faultJournal{})
	file := filepath.Join(t.TempDir(), "not-a-dir")
	writeFile(t, file, "x")
	bad := filepath.Join(file, "pebble")
	fm.mig.StoreDirs = append([]string{bad}, fm.mig.StoreDirs...)
	err := fm.run(t)
	var dirErr *MigrateStoreDirError
	if !errors.As(err, &dirErr) || dirErr.Dir != bad || errors.Is(err, ErrMigrationForeignStaging) {
		t.Fatalf("Run err = %v, want an inspection MigrateStoreDirError for %s", err, bad)
	}
	if fm.keyedDirsExist() {
		t.Fatal("a staging copy was created although a sibling could not be inspected")
	}
}

func TestNodeStoreMigration_RecordsStageFault(t *testing.T) {
	ctx := context.Background()
	fm := newFaultMigration(t, &faultJournal{})
	if err := fm.backend.Put(ctx, "__home/raw", []byte("not a sealed record")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	fm.mig.Records = []seal.StagedRecords{{Prefix: "__home/", StagingPrefix: fm.mig.Target.RootKeyPath() + "/records/"}}
	err := fm.run(t)
	if err == nil || !strings.Contains(err.Error(), "re-encrypt records") {
		t.Fatalf("Run err = %v, want a re-encrypt records failure", err)
	}
	if got := fm.persistedStrategy(); got == seal.StrategyPassphrase {
		t.Fatal("the root key was adopted although the records failed to stage")
	}
}

func TestNodeStoreMigration_RecordsVerifyFault(t *testing.T) {
	ctx := context.Background()
	fm := newFaultMigration(t, &faultJournal{})
	if err := fm.mig.Source.Put(ctx, "__home/a", []byte("alpha")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	// A staging keyspace inside the live one: the staged copy is itself a
	// live record with no staged copy of its own, so verification fails.
	fm.mig.Records = []seal.StagedRecords{{Prefix: "__home/", StagingPrefix: "__home/staged/"}}
	err := fm.run(t)
	if !errors.Is(err, seal.ErrMigrationRecordMismatch) {
		t.Fatalf("Run err = %v, want ErrMigrationRecordMismatch", err)
	}
	if got := fm.persistedStrategy(); got == seal.StrategyPassphrase {
		t.Fatal("the root key was adopted although the records failed verification")
	}
	if got, gerr := fm.mig.Source.Get(ctx, "__home/a"); gerr != nil || string(got) != "alpha" {
		t.Fatalf("live record = %q, %v; want it unchanged", got, gerr)
	}
}

func TestFinishCommittedMigration_JournalWriteFaults(t *testing.T) {
	ctx := context.Background()
	raw, fb, _, runErr := runStagedDeleteFaultMigration(t)
	if !errors.Is(runErr, ErrMigrationRecordsPending) {
		t.Fatalf("Run = %v, want ErrMigrationRecordsPending", runErr)
	}
	fb.fail.Store(false)
	jf := &journalFaultBackend{StorageBackend: fb, key: recoveryJournalKey}
	b, err := seal.NewStorageBarrier(reencTestLogger(), jf,
		seal.BarrierConfig{RootKeyPath: "root-key", DeploymentID: 1}, seal.NewDeferredSoftwareStrategy())
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}

	jf.failPut = true
	ferr := FinishCommittedMigration(ctx, b, nil)
	if !errors.Is(ferr, ErrMigrationRetirePending) || !errors.Is(ferr, errInjected) {
		t.Fatalf("FinishCommittedMigration with a failing checkpoint = %v, want ErrMigrationRetirePending wrapping the fault", ferr)
	}
	requireJournal(t, raw, true)

	jf.failPut = false
	jf.failDelete = true
	ferr = FinishCommittedMigration(ctx, b, nil)
	if !errors.Is(ferr, ErrMigrationRetirePending) || !errors.Is(ferr, errInjected) {
		t.Fatalf("FinishCommittedMigration with a failing finish = %v, want ErrMigrationRetirePending wrapping the fault", ferr)
	}
	j := requireJournal(t, raw, true)

	// The kept journal now names a store directory whose backup the
	// completed finish removes.
	jf.failDelete = false
	dir := filepath.Join(t.TempDir(), "pebble")
	mkdir(t, dir)
	mkdir(t, dir+backupSuffix)
	j.StoreDirs = []string{dir}
	if err := writeRecoveryJournal(ctx, raw, "root-key", j); err != nil {
		t.Fatalf("writeRecoveryJournal: %v", err)
	}
	if err := FinishCommittedMigration(ctx, b, nil); err != nil {
		t.Fatalf("FinishCommittedMigration: %v", err)
	}
	if exists(dir + backupSuffix) {
		t.Fatal("the completed finish kept the store's backup")
	}
	if !exists(dir) {
		t.Fatal("the completed finish removed the live store")
	}
	if j, _ := seal.LoadMigrationJournalFrom(ctx, raw, "root-key"); j != nil {
		t.Fatal("journal must be removed once the finish completes")
	}
}

func TestRecoverInterruptedMigration_StagedSnapshotCommitFault(t *testing.T) {
	ctx := context.Background()
	raw := seal.NewMemoryBackend()
	file := filepath.Join(t.TempDir(), "not-a-dir")
	writeFile(t, file, "x")
	j := &seal.MigrationJournal{
		Phase:           seal.PhaseCommitting,
		StagedSnapshots: []StagedSnapshot{{KeyedPath: filepath.Join(file, "snap.keyed"), FinalPath: filepath.Join(file, "snap")}},
	}
	if err := writeRecoveryJournal(ctx, raw, "root-key", j); err != nil {
		t.Fatalf("writeRecoveryJournal: %v", err)
	}
	err := RecoverInterruptedMigration(ctx, raw, "root-key", nil)
	var stageErr *SnapshotStageError
	if !errors.As(err, &stageErr) {
		t.Fatalf("RecoverInterruptedMigration = %v, want a SnapshotStageError", err)
	}
	requireJournal(t, raw, true)
}

func TestRecoverInterruptedMigration_StagedRecordsCommitFault(t *testing.T) {
	ctx := context.Background()
	raw, fb, rec, runErr := runStagedDeleteFaultMigration(t)
	if !errors.Is(runErr, ErrMigrationRecordsPending) {
		t.Fatalf("Run = %v, want ErrMigrationRecordsPending", runErr)
	}
	if err := RecoverInterruptedMigration(ctx, fb, "root-key", nil); !errors.Is(err, errInjected) {
		t.Fatalf("RecoverInterruptedMigration under the fault = %v, want %v", err, errInjected)
	}
	requireJournal(t, raw, true)
	if staged, _ := raw.List(ctx, rec.StagingPrefix); len(staged) == 0 {
		t.Fatal("the failed roll-forward lost the staged records")
	}
}

func TestRecoverInterruptedMigration_StagedRecordsRollbackFault(t *testing.T) {
	ctx := context.Background()
	raw := seal.NewMemoryBackend()
	fb := &failStagedDeleteBackend{StorageBackend: raw, prefix: "staging/"}
	fb.fail.Store(true)
	if err := raw.Put(ctx, "staging/__home/a", []byte("staged")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	j := &seal.MigrationJournal{
		Phase:         seal.PhaseCopying,
		StagingOwned:  true,
		StagedRecords: []seal.StagedRecords{{Prefix: "__home/", StagingPrefix: "staging/"}},
	}
	if err := writeRecoveryJournal(ctx, raw, "root-key", j); err != nil {
		t.Fatalf("writeRecoveryJournal: %v", err)
	}
	if err := RecoverInterruptedMigration(ctx, fb, "root-key", nil); !errors.Is(err, errInjected) {
		t.Fatalf("RecoverInterruptedMigration under the fault = %v, want %v", err, errInjected)
	}
	requireJournal(t, raw, false)
	if got, err := raw.Get(ctx, "staging/__home/a"); err != nil || string(got) != "staged" {
		t.Fatalf("staged record = %q, %v; want it kept", got, err)
	}
}

func TestRecoverInterruptedMigration_RollbackJournalWriteFault(t *testing.T) {
	ctx := context.Background()
	raw := seal.NewMemoryBackend()
	dir := filepath.Join(t.TempDir(), "pebble")
	j := legacyJournal(t, dir)
	// No recorded identity: the cut-short legacy move is refused, so the
	// rollback must keep the journal, and that write fails.
	delete(j.StoreIdentity, dir)
	j.Phase = seal.PhaseFailed
	j.StagingOwned = true
	j.Stores = map[string]bool{dir: false}
	j.LegacyMove = map[string]bool{dir: true}
	if err := writeRecoveryJournal(ctx, raw, "root-key", j); err != nil {
		t.Fatalf("writeRecoveryJournal: %v", err)
	}
	jf := &journalFaultBackend{StorageBackend: raw, key: recoveryJournalKey, failPut: true}
	err := RecoverInterruptedMigration(ctx, jf, "root-key", []string{dir})
	if !errors.Is(err, ErrMigrationStagingUnverified) || !errors.Is(err, errInjected) {
		t.Fatalf("RecoverInterruptedMigration = %v, want ErrMigrationStagingUnverified and %v", err, errInjected)
	}
	requireJournal(t, raw, false)
	if !exists(dir + keyedSuffix) {
		t.Fatal("the unverified legacy copy was removed")
	}
}
