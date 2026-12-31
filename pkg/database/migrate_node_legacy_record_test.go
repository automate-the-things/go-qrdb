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

// A legacy removal that fails, after which what remains at <dir>.keyed
// cannot be inspected, keeps the store outstanding under the tree's
// identity: the tree may have survived, and the retry must find it.
func TestRemoveLegacyStaging_UninspectableRemainderIsRecorded(t *testing.T) {
	base := t.TempDir()
	parent := filepath.Join(base, "stores")
	dir := filepath.Join(parent, "pebble")
	keyed := dir + keyedSuffix
	mkdir(t, base, keyed)
	before := identityOf(t, keyed)
	defer fsync.SetRemoveInForTest(func(p string) error {
		if p != keyed {
			return removeIn(base, p)
		}
		// The tree survives under a parent the path no longer reaches: the
		// inspection of <dir>.keyed then fails without finding it absent.
		if err := os.Rename(parent, filepath.Join(base, "aside")); err != nil {
			return err
		}
		writeFile(t, base, parent, "x")
		return errInjected
	})()
	outstanding := map[string]*seal.DirIdentity{}
	err := removeLegacyStaging(dir, outstanding)
	if !errors.Is(err, errInjected) || errors.Is(err, ErrMigrationForeignStaging) {
		t.Fatalf("removeLegacyStaging = %v, want %v and no foreign refusal", err, errInjected)
	}
	got, ok := outstanding[dir]
	if !ok || got == nil || *got != before {
		t.Fatalf("outstanding[%s] = %v (recorded %v), want the tree's identity %v", dir, got, ok, before)
	}
}

// A legacy removal that unlinks <dir>.keyed but cannot sync its parent keeps
// the tree's identity and location in the converted journal: a crash that
// brings the unsynced entry back leaves the retry the tree to recognise, move
// and remove, rather than a stranded sibling that blocks every later
// migration.
func TestRecoverInterruptedMigration_LegacyUnlinkUndoneByCrashIsRemoved(t *testing.T) {
	ctx := context.Background()
	backend := seal.NewMemoryBackend()
	_ = initNoneBarrierBackend(t, backend, "root-key")
	base := t.TempDir()
	parent := filepath.Join(base, "stores")
	dir := filepath.Join(parent, "pebble")
	keyed := dir + keyedSuffix
	ghost := filepath.Join(base, "unsynced")
	mkdir(t, base, dir)
	writeFile(t, base, filepath.Join(dir, "live"), "source data")
	mkdir(t, base, keyed)
	writeFile(t, base, filepath.Join(keyed, "data"), "copy")
	before := identityOf(t, keyed)

	// The unlink reaches the page cache only: the entry is held aside, and
	// every sync of the parent that would make it durable fails.
	restoreRemove := fsync.SetRemoveInForTest(func(p string) error {
		if p == keyed {
			return renameIn(base, p, ghost)
		}
		return removeIn(base, p)
	})
	t.Cleanup(restoreRemove)
	restoreSync := fsync.SetForTest(func(d string) error {
		if d == parent {
			return errSyncFailed
		}
		return nil
	})
	t.Cleanup(restoreSync)
	putIdentityJournal(t, backend, &seal.MigrationJournal{
		Phase:          seal.PhaseCopying,
		TargetStrategy: seal.StrategyPassphrase,
		StoreDirs:      []string{dir},
	})

	if err := RecoverInterruptedMigration(ctx, backend, "root-key", nil); !errors.Is(err, errSyncFailed) {
		t.Fatalf("first recovery err = %v, want %v", err, errSyncFailed)
	}
	restoreSync()
	restoreRemove()
	jj := keptJournal(t, backend)
	if got, ok := jj.StoreIdentity[dir]; !ok || got != before || !jj.LegacyMove[dir] {
		t.Fatalf("kept journal identity %v (recorded %v), LegacyMove %v; want %v at the legacy location",
			got, ok, jj.LegacyMove[dir], before)
	}

	// Power loss: the unsynced unlink is lost and the tree is back.
	if err := os.Rename(ghost, keyed); err != nil {
		t.Fatal(err)
	}
	if err := RecoverInterruptedMigration(ctx, backend, "root-key", nil); err != nil {
		t.Fatalf("second recovery: %v", err)
	}
	if exists(keyed) {
		t.Fatalf("%s survived the second recovery", keyed)
	}
	if b, rerr := os.ReadFile(filepath.Join(dir, "live")); rerr != nil || string(b) != "source data" {
		t.Fatalf("live store = %q, %v; want it kept", b, rerr)
	}
	wantNoJournal(t, backend)
}

// A crash after the legacy copy reached its staging destination, but before
// the record of the move was cleared, leaves a retry that finds the copy
// where it belongs: a different directory since placed at <dir>.keyed does
// not block it, and is left in place.
func TestMoveLegacyStaging_CompletedMoveIgnoresNewSibling(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "pebble")
	keyed := dir + keyedSuffix
	j := legacyJournal(t, base, dir)
	if err := claimStagingRoot(dir, testStagingID); err != nil {
		t.Fatal(err)
	}
	store := filepath.Join(stagingRoot(dir, testStagingID), stagingStoreName)
	if err := os.Rename(keyed, store); err != nil {
		t.Fatal(err)
	}
	mkdir(t, base, keyed)
	writeFile(t, base, filepath.Join(keyed, "operator-file"), "keep me")

	if err := moveLegacyStaging(j, dir); err != nil {
		t.Fatalf("moveLegacyStaging of a completed move = %v, want nil", err)
	}
	if b, err := os.ReadFile(filepath.Join(store, "data")); err != nil || string(b) != "copy" {
		t.Fatalf("staged copy = %q, %v; want it at its destination", b, err)
	}
	if b, err := os.ReadFile(filepath.Join(keyed, "operator-file")); err != nil || string(b) != "keep me" {
		t.Fatalf("new sibling = %q, %v; want it left in place", b, err)
	}
}

// A rollback during recoding finds the staging root replaced by a directory
// that looks like an interrupted claim. The journal recorded the copy's
// identity, which Run does only after the claim finished, so the
// replacement is left in place rather than removed as the claim's remnant.
func TestRemoveStaging_RecordedCopyIdentityProvesClaim(t *testing.T) {
	for _, tc := range []struct {
		name string
		fill func(t *testing.T, at place)
	}{
		{"empty directory", func(*testing.T, place) {}},
		{"partial owner temp file", func(t *testing.T, at place) {
			writeFile(t, at.base, filepath.Join(at.path, stagingOwnerTemp), testStagingID[:8])
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := t.TempDir()
			dir := filepath.Join(base, "pebble")
			mkdir(t, base, dir)
			root := stagingRoot(dir, testStagingID)
			mkdir(t, base, root)
			tc.fill(t, place{base, root})
			j := &seal.MigrationJournal{
				StagingOwned:  true,
				Stores:        map[string]bool{dir: false},
				Staging:       map[string]string{dir: testStagingID},
				StoreIdentity: map[string]seal.DirIdentity{dir: identityOf(t, dir)},
			}
			if err := removeStaging(j, dir); err != nil {
				t.Fatalf("removeStaging = %v, want nil", err)
			}
			if !exists(root) {
				t.Fatalf("%s was removed as an interrupted claim", root)
			}
		})
	}
}
