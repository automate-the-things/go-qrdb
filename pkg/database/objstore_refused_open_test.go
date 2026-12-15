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

package database_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/objstore"
)

// TestManager_CreateOverUnownedDataRefused: a create whose local-provider
// namespace already holds data no owner recorded is refused with
// *objstore.UnownedNamespaceError. The refusal writes nothing to the
// namespace, and leaves no catalog record, no namespace claim and no release
// entry: once the unowned data is gone, the same create succeeds.
func TestManager_CreateOverUnownedDataRefused(t *testing.T) {
	root := filepath.Join(t.TempDir(), "objects")
	nsRoot := dbRoot(root, "blobs")
	unowned, err := objstore.New("local", map[string]string{"path": nsRoot})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := unowned.Set([]byte("k"), []byte("v")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if err := unowned.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	before := fileContents(t, filepath.Dir(nsRoot))

	dataDir := t.TempDir()
	mgr := newManager(t, dataDir)
	_, err = mgr.Create(localObjstore("blobs", root))
	var refused *objstore.UnownedNamespaceError
	if !errors.As(err, &refused) {
		t.Fatalf("Create = %v, want *objstore.UnownedNamespaceError", err)
	}
	var createErr *database.StorageCreateError
	if !errors.As(err, &createErr) {
		t.Fatalf("Create = %v, want the refusal wrapped in *database.StorageCreateError", err)
	}
	if refused.Objects == 0 {
		t.Fatalf("UnownedNamespaceError.Objects = 0, want the unowned objects counted")
	}

	after := fileContents(t, filepath.Dir(nsRoot))
	if len(after) != len(before) {
		t.Fatalf("the refused create left %d files, want the pre-existing %d", len(after), len(before))
	}
	for path, body := range before {
		if after[path] != body {
			t.Fatalf("the refused create changed %s", path)
		}
	}
	if hasOwnerMarker(t, nsRoot) {
		t.Fatal("the refused create wrote an owner marker")
	}
	if _, err := mgr.Get("blobs"); err == nil {
		t.Fatal("the refused create left a catalog record")
	}
	if left := releaseLedgerFiles(t, dataDir); len(left) != 0 {
		t.Fatalf("the refused create recorded release entries %v", left)
	}

	// No namespace claim outlives the refusal: with the unowned data
	// removed the same create claims the namespace.
	if err := os.RemoveAll(filepath.Dir(nsRoot)); err != nil {
		t.Fatalf("RemoveAll: %v", err)
	}
	db, err := mgr.Create(localObjstore("blobs", root))
	if err != nil {
		t.Fatalf("Create after the unowned data is gone: %v", err)
	}
	if db == nil || !hasOwnerMarker(t, nsRoot) {
		t.Fatal("the create on the emptied namespace did not claim it")
	}
}

// TestManager_CreateOnEmptyNamespaceClaims: an owned create on an empty
// local-provider namespace (its root does not exist, or exists empty) still
// opens and claims it.
func TestManager_CreateOnEmptyNamespaceClaims(t *testing.T) {
	for name, prepare := range map[string]func(t *testing.T, nsRoot string){
		"absent root": func(*testing.T, string) {},
		"empty root": func(t *testing.T, nsRoot string) {
			if err := os.MkdirAll(nsRoot, 0o700); err != nil {
				t.Fatalf("MkdirAll: %v", err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "objects")
			nsRoot := dbRoot(root, "blobs")
			prepare(t, nsRoot)
			mgr := newManager(t, t.TempDir())
			if _, err := mgr.Create(localObjstore("blobs", root)); err != nil {
				t.Fatalf("Create on an empty namespace: %v", err)
			}
			if !hasOwnerMarker(t, nsRoot) {
				t.Fatal("the create on an empty namespace wrote no owner marker")
			}
			if _, err := mgr.Get("blobs"); err != nil {
				t.Fatalf("Get after the create: %v", err)
			}
		})
	}
}
