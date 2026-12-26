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
	"log/slog"
	"os"
	"path/filepath"
	"testing"
)

// listFaultCatalog is a catalog whose List fails with err when set, and
// with its context's error once that context has ended. createUndo.run
// returns the create's own failure, so the tests expect that cause back.
type listFaultCatalog struct {
	Catalog
	err error
}

func (c *listFaultCatalog) List(ctx context.Context) ([]DatabaseMeta, error) {
	if c.err != nil {
		return nil, c.err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return c.Catalog.List(ctx)
}

// undoOwnershipFixture is a manager whose catalog lists through a
// listFaultCatalog, and a directory a create made, holding a file.
func undoOwnershipFixture(t *testing.T) (*Manager, *listFaultCatalog, string) {
	t.Helper()
	m := newCatalogManager(slog.Default(), t.TempDir())
	t.Cleanup(func() { _ = m.Close() })
	cat, err := m.catalog("test")
	if err != nil {
		t.Fatal(err)
	}
	fault := &listFaultCatalog{Catalog: cat}
	m.SetCatalog(fault)
	dir := filepath.Join(t.TempDir(), "made")
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "data"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	return m, fault, dir
}

// TestCreateUndo_KeepsDirectoryWhenOwnershipIsIndeterminate rolls back a
// create whose ownership check cannot read the catalog: the check has not
// shown the directory is the create's alone, so the rollback keeps it.
func TestCreateUndo_KeepsDirectoryWhenOwnershipIsIndeterminate(t *testing.T) {
	m, fault, dir := undoOwnershipFixture(t)
	fault.err = errInjected
	if m.ownedByAnother(context.Background(), keyFor("", "outer"), dir) != true {
		t.Fatal("ownedByAnother with an unreadable catalog = false, want true (indeterminate is owned)")
	}
	undo := &createUndo{m: m, name: "outer", dirs: madeDirsForTest(t, dir)}
	if err := undo.run(context.Background(), errInjected); !errors.Is(err, errInjected) {
		t.Fatalf("undo: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "data")); err != nil {
		t.Fatalf("the rollback removed %s although its ownership could not be checked: %v", dir, err)
	}

	// Once the catalog reads and nothing else owns it, the rollback
	// removes the directory it made.
	fault.err = nil
	if err := undo.run(context.Background(), errInjected); !errors.Is(err, errInjected) {
		t.Fatalf("undo: %v", err)
	}
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the rollback kept %s, which no other database owns: %v", dir, err)
	}
}

// TestCreateUndo_ChecksOwnershipUnderTheRollbackContext rolls back a create
// whose own context has ended (the usual reason it failed): the ownership
// check runs under the bounded rollback context, so it completes and the
// unowned directory is removed rather than kept as indeterminate.
func TestCreateUndo_ChecksOwnershipUnderTheRollbackContext(t *testing.T) {
	m, _, dir := undoOwnershipFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	undo := &createUndo{m: m, name: "outer", dirs: madeDirsForTest(t, dir)}
	if err := undo.run(ctx, context.Canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("undo: %v", err)
	}
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the rollback of a cancelled create kept %s, which no other database owns: %v", dir, err)
	}
}
