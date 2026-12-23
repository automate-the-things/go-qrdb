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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// This file exports a node store migration of one file store to package
// database_test, whose power-loss tests import pkg/util/fsync/powerloss.

// KeyedSuffixForTest and BackupSuffixForTest are the migration's sibling
// directory suffixes: the keyed copy and the pre-migration backup.
const (
	KeyedSuffixForTest  = keyedSuffix
	BackupSuffixForTest = backupSuffix
)

// StagingDirForTest is where the migration j records builds dir's keyed
// copy: inside the attempt's staging directory.
func StagingDirForTest(j *seal.MigrationJournal, dir string) string { return stagingDir(j, dir) }

const migrationTestPassphrase = "powerloss-migration-pass"

// journalHookBackend is a seal backend that calls hook after every
// successful write of the migration journal at key.
type journalHookBackend struct {
	seal.StorageBackend
	key  string
	hook func()
}

func (b *journalHookBackend) Put(ctx context.Context, key string, value []byte) error {
	if err := b.StorageBackend.Put(ctx, key, value); err != nil {
		return err
	}
	if key == b.key && b.hook != nil {
		b.hook()
	}
	return nil
}

// FileStoreMigrationForTest is a swap migration of one file store from a
// none barrier to a passphrase-keyed one, both in one in-memory seal store.
type FileStoreMigrationForTest struct {
	t       *testing.T
	raw     seal.StorageBackend
	dir     string
	mig     *NodeStoreMigration
	backend *journalHookBackend
}

// NewFileStoreMigrationForTest writes pairs to a file store at dir under
// the none barrier and returns the migration of it, not yet run.
func NewFileStoreMigrationForTest(t *testing.T, dir string, pairs map[string]string) *FileStoreMigrationForTest {
	t.Helper()
	raw := seal.NewMemoryBackend()
	hooked := &journalHookBackend{StorageBackend: raw, key: "root-key.migration"}
	source := initNoneBarrier(t, hooked, "root-key")
	target := initKeyedBarrier(t, hooked, "root-key.migrating", migrationTestPassphrase)
	writeFileStore(t, dir, atrest.New(source), pairs)
	return &FileStoreMigrationForTest{
		t:   t,
		raw: raw,
		dir: dir,
		mig: &NodeStoreMigration{
			Source:        source,
			Target:        target,
			FileStoreDirs: []string{dir},
			Logger:        reencTestLogger(),
		},
		backend: hooked,
	}
}

// OnJournal calls fn with the journal as written, after each checkpoint.
func (f *FileStoreMigrationForTest) OnJournal(fn func(j *seal.MigrationJournal)) {
	f.backend.hook = func() {
		j, err := seal.LoadMigrationJournalFrom(context.Background(), f.raw, "root-key")
		if err != nil || j == nil {
			f.t.Errorf("read the journal just written: %+v, %v", j, err)
			return
		}
		fn(j)
	}
}

// Run runs the migration with the swap mechanism.
func (f *FileStoreMigrationForTest) Run() error {
	ctx := context.Background()
	return f.mig.Run(ctx, seal.MigrationOptions{
		TargetStrategy: seal.StrategyPassphrase,
		Mechanism:      seal.MechanismSwap,
		Availability:   seal.AvailabilityQuiesced,
		Credentials:    seal.MustCredentials(ctx, []byte(migrationTestPassphrase)),
	})
}

// ReadKeyed reads the file store at dir under the committed keyed root key.
func (f *FileStoreMigrationForTest) ReadKeyed(dir string) map[string]string {
	f.t.Helper()
	return readFileStore(f.t, dir, atrest.New(initReopenKeyed(f.t, f.raw, "root-key", migrationTestPassphrase)))
}
