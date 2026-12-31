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
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/testutil/testfs"
)

// withClaimStoreHook sets claimStoreHook for the test.
func withClaimStoreHook(t *testing.T, hook func(string)) {
	t.Helper()
	prev := claimStoreHook
	claimStoreHook = hook
	t.Cleanup(func() { claimStoreHook = prev })
}

// A directory moved into the copy's path between its creation and the
// reading of its identity is refused: the claim never records it as the
// migration's copy, and its contents survive the rollback.
func TestNodeStoreMigration_ClaimRefusesReplacedCopyDirectory(t *testing.T) {
	fm := newFaultMigration(t, &faultJournal{})
	var replaced string
	withClaimStoreHook(t, func(store string) {
		if replaced != "" {
			return
		}
		replaced = store
		if err := testfs.Rename(store, store+".aside"); err != nil {
			t.Fatal(err)
		}
		mkdir(t, store)
		writeFile(t, filepath.Join(store, "precious"), "operator data")
	})
	err := fm.run(t)
	if !errors.Is(err, ErrMigrationForeignStaging) {
		t.Fatalf("Run err = %v, want ErrMigrationForeignStaging", err)
	}
	if replaced == "" {
		t.Fatal("the claim never reached the copy directory")
	}
	root := filepath.Dir(replaced)
	isolated := root + ".removing"
	found := false
	for _, p := range []string{replaced, filepath.Join(isolated, stagingStoreName)} {
		if b, rerr := os.ReadFile(filepath.Join(p, "precious")); rerr == nil && string(b) == "operator data" {
			found = true
		}
	}
	if !found {
		t.Fatal("the replacement's contents were removed")
	}
}

// claimStaging returns the identity of the empty copy directory it created,
// and refuses one that holds an entry.
func TestClaimStaging_ReturnsCreatedCopyIdentity(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "pebble")
	ident, err := claimStaging(dir, testStagingID)
	if err != nil {
		t.Fatal(err)
	}
	if got := identityOf(t, filepath.Join(stagingRoot(dir, testStagingID), stagingStoreName)); got != ident {
		t.Fatalf("claimStaging identity = %+v, want the copy directory's %+v", ident, got)
	}

	other := filepath.Join(t.TempDir(), "pebble")
	withClaimStoreHook(t, func(store string) { writeFile(t, filepath.Join(store, "entry"), "x") })
	if _, err := claimStaging(other, testStagingID); !errors.Is(err, ErrMigrationForeignStaging) {
		t.Fatalf("claimStaging of a nonempty copy directory = %v, want ErrMigrationForeignStaging", err)
	}
}
