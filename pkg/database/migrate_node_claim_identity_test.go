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
	"errors"
	"os"
	"path/filepath"
	"testing"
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
		if err := os.Rename(store, store+".aside"); err != nil {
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
