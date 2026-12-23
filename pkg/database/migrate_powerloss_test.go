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

//go:build linux

package database_test

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync"
	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync/powerloss"
)

// treeContents reads every regular file under dir: path relative to dir to
// content. A missing dir is an empty tree.
func treeContents(t *testing.T, dir string) map[string]string {
	t.Helper()
	out := map[string]string{}
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.Type().IsRegular() {
			return nil
		}
		data, err := os.ReadFile(p) // #nosec G304 -- the test's own tree
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, p)
		if err != nil {
			return err
		}
		out[rel] = string(data)
		return nil
	})
	if errors.Is(err, fs.ErrNotExist) {
		return out
	}
	if err != nil {
		t.Fatalf("read the tree %s: %v", dir, err)
	}
	return out
}

// migrationPowerLoss is one run of a file store migration under the
// power-loss recorder: root holds the store and a sentinel directory whose
// sync crosses the boundary a cut is armed on.
type migrationPowerLoss struct {
	root, image, dir, sentinel string
	pairs                      map[string]string
	mig                        *database.FileStoreMigrationForTest
	rec                        *powerloss.Recorder
}

func newMigrationPowerLoss(t *testing.T) *migrationPowerLoss {
	base := t.TempDir()
	l := &migrationPowerLoss{
		root:  filepath.Join(base, "root"),
		image: filepath.Join(base, "image"),
		pairs: map[string]string{},
	}
	l.dir = filepath.Join(l.root, "file")
	l.sentinel = filepath.Join(l.root, "sentinel")
	for i := range 6 {
		l.pairs[fmt.Sprintf("k-%02d", i)] = fmt.Sprintf("acknowledged value %02d", i)
	}
	if err := os.MkdirAll(l.sentinel, 0o750); err != nil {
		t.Fatal(err)
	}
	l.mig = database.NewFileStoreMigrationForTest(t, l.dir, l.pairs)
	// The source store, written before the recorder, is durable.
	l.rec = powerloss.New(t, l.root, l.image)
	return l
}

// cutNow freezes the image at the state it holds now: the next boundary is
// the sentinel's sync, which adds nothing of the store's.
func (l *migrationPowerLoss) cutNow(t *testing.T) {
	l.rec.CutAfter(l.rec.Syncs()+1, nil)
	if err := fsync.Dir(l.sentinel); err != nil {
		t.Errorf("sync the sentinel: %v", err)
	}
}

// TestNodeStoreMigration_PowerLoss_KeyedCopyDurableBeforeJournal proves the
// copy phase's ordering (plan 923, M3/M4): the keyed copy of a store is
// durable, every file and directory entry of it, before the journal
// checkpoint that records it copied. The power is cut at that checkpoint:
// the restored image holds the keyed copy exactly as it stood, and the
// source store whole.
func TestNodeStoreMigration_PowerLoss_KeyedCopyDurableBeforeJournal(t *testing.T) {
	l := newMigrationPowerLoss(t)
	source := treeContents(t, l.dir)
	var keyedDir string
	var atCheckpoint map[string]string
	l.mig.OnJournal(func(j *seal.MigrationJournal) {
		if atCheckpoint != nil || !j.Stores[l.dir] {
			return
		}
		// The copy is recoded into the store directory of the staging
		// root the journal records for l.dir (<dir>.keyed-<id>/store).
		keyedDir = filepath.Join(l.dir+database.KeyedSuffixForTest+"-"+j.Staging[l.dir], "store")
		atCheckpoint = treeContents(t, keyedDir)
		l.cutNow(t)
	})
	if err := l.mig.Run(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(atCheckpoint) == 0 {
		t.Fatal("no checkpoint recorded the store copied, or the keyed copy was empty at it")
	}
	powerloss.Restore(t, l.root, l.image)
	if got := treeContents(t, keyedDir); !maps.Equal(got, atCheckpoint) {
		t.Fatalf("keyed copy in the image at the checkpoint is not the copy the checkpoint recorded (%d files, want %d, each with its content): a checkpoint names a copy a power loss loses", len(got), len(atCheckpoint))
	}
	if got := treeContents(t, l.dir); !maps.Equal(got, source) {
		t.Fatalf("source store in the image holds %d files, want %d", len(got), len(source))
	}
}

// TestNodeStoreMigration_PowerLoss_BackupGoneBeforeJournalCompletes proves
// the commit's cleanup ordering (plan 923, M3): the pre-migration backup is
// removed durably before the journal records the migration complete. The
// power is cut at that checkpoint: the restored image holds no backup (no
// copy under the retired key beside the live store) and the live store
// reads every acknowledged record under the keyed root key.
func TestNodeStoreMigration_PowerLoss_BackupGoneBeforeJournalCompletes(t *testing.T) {
	l := newMigrationPowerLoss(t)
	backup := l.dir + database.BackupSuffixForTest
	complete := false
	l.mig.OnJournal(func(j *seal.MigrationJournal) {
		if complete || j.Phase != seal.PhaseComplete {
			return
		}
		complete = true
		l.cutNow(t)
	})
	if err := l.mig.Run(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !complete {
		t.Fatal("the migration recorded no complete checkpoint")
	}
	powerloss.RestoreImage(t, l.root, l.image, powerloss.DropUnsynced)
	if _, err := os.Lstat(backup); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the image at the complete checkpoint holds the backup %s: %v", backup, err)
	}
	if got := l.mig.ReadKeyed(l.dir); !maps.Equal(got, l.pairs) {
		t.Fatalf("live store in the image holds %v, want %v", got, l.pairs)
	}
}
