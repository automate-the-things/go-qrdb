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
	"os"
	"path/filepath"
	"testing"
)

// copyTreeForMove puts a copy of the tree at fromRoot at toRoot, as the
// mover does before it calls RelocateTenantDataDirs: a relocation is
// refused when a store root's copy is not in place (round 8 finding 6 of
// go-qrdb#923).
func copyTreeForMove(t *testing.T, fromRoot, toRoot string) {
	t.Helper()
	if err := os.CopyFS(toRoot, os.DirFS(fromRoot)); err != nil {
		t.Fatalf("copy %s to %s: %v", fromRoot, toRoot, err)
	}
}

// relocateFailCatalog fails ListTenant or Update with its error when set.
type relocateFailCatalog struct {
	Catalog
	listErr   error
	updateErr error
}

func (c *relocateFailCatalog) ListTenant(ctx context.Context, tenantID string) ([]DatabaseMeta, error) {
	if c.listErr != nil {
		return nil, c.listErr
	}
	return c.Catalog.ListTenant(ctx, tenantID)
}

func (c *relocateFailCatalog) Update(ctx context.Context, tenantID, name, incarnation string, mutate func(*DatabaseMeta) error) error {
	if c.updateErr != nil {
		return c.updateErr
	}
	return c.Catalog.Update(ctx, tenantID, name, incarnation, mutate)
}

// relocateFixture is a manager on a fresh catalog holding one open database
// of tenant-a whose DataDir is fromRoot/databases/orders.
func relocateFixture(t *testing.T) (mgr *Manager, cat *hookCatalog, fromRoot, toRoot string) {
	t.Helper()
	cat = newHookCatalog(t)
	mgr = NewManager(nil, t.TempDir())
	mgr.SetCatalog(cat)
	t.Cleanup(func() { _ = mgr.Close() })
	fromRoot = filepath.Join(t.TempDir(), "from")
	toRoot = filepath.Join(t.TempDir(), "to")
	cfg := validMemoryConfig("orders")
	cfg.DataDir = filepath.Join(fromRoot, "databases", "orders")
	if _, err := mgr.CreateForTenant(tenantContext("tenant-a"), cfg); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	return mgr, cat, fromRoot, toRoot
}

func relocateMeta(t *testing.T, cat Catalog, name string) DatabaseMeta {
	t.Helper()
	meta, err := cat.Get(context.Background(), "tenant-a", name)
	if err != nil {
		t.Fatalf("catalog Get %s: %v", name, err)
	}
	return meta
}

func TestRelocateTenantDataDirs_NoopRoots(t *testing.T) {
	// No catalog is set: a no-op returns before it is consulted.
	mgr := NewManager(nil, t.TempDir())
	defer func() { _ = mgr.Close() }()
	ctx := context.Background()
	root := t.TempDir()
	for _, c := range [][2]string{{"", root}, {root, ""}, {root, root + string(filepath.Separator)}} {
		if err := mgr.RelocateTenantDataDirs(ctx, "tenant-a", c[0], c[1]); err != nil {
			t.Errorf("RelocateTenantDataDirs(%q, %q) = %v; want nil", c[0], c[1], err)
		}
	}
}

func TestRelocateTenantDataDirs_NoCatalog(t *testing.T) {
	mgr := NewManager(nil, t.TempDir())
	defer func() { _ = mgr.Close() }()
	err := mgr.RelocateTenantDataDirs(context.Background(), "tenant-a", "/pools/a", "/pools/b")
	var want *CatalogRequiredError
	if !errors.As(err, &want) {
		t.Fatalf("RelocateTenantDataDirs without a catalog = %v; want CatalogRequiredError", err)
	}
}

func TestRelocateTenantDataDirs_CatalogErrors(t *testing.T) {
	mgr, cat, from, to := relocateFixture(t)
	errList := errors.New("list failed")
	errUpdate := errors.New("update failed")

	mgr.SetCatalog(&relocateFailCatalog{Catalog: cat, listErr: errList})
	if err := mgr.RelocateTenantDataDirs(context.Background(), "tenant-a", from, to); !errors.Is(err, errList) {
		t.Fatalf("ListTenant failure: got %v; want %v", err, errList)
	}
	mgr.SetCatalog(&relocateFailCatalog{Catalog: cat, updateErr: errUpdate})
	copyTreeForMove(t, from, to)
	if err := mgr.RelocateTenantDataDirs(context.Background(), "tenant-a", from, to); !errors.Is(err, errUpdate) {
		t.Fatalf("Update failure: got %v; want %v", err, errUpdate)
	}
	if got := relocateMeta(t, cat, "orders").DataDir; got != filepath.Join(from, "databases", "orders") {
		t.Fatalf("DataDir after a failed relocate = %q; want it unchanged", got)
	}
}

func TestRelocateTenantDataDirs_MovesRecordsAndDropsOpenDatabase(t *testing.T) {
	mgr, cat, from, to := relocateFixture(t)
	ctx := tenantContext("tenant-a")

	// A database outside fromRoot is left alone.
	outside := validMemoryConfig("outside")
	outside.DataDir = filepath.Join(t.TempDir(), "outside")
	if _, err := mgr.CreateForTenant(ctx, outside); err != nil {
		t.Fatalf("CreateForTenant outside: %v", err)
	}
	// An open database whose record names fromRoot but which itself was
	// opened elsewhere: the record moves, the open database stays.
	elsewhere := validMemoryConfig("elsewhere")
	elsewhere.DataDir = filepath.Join(t.TempDir(), "elsewhere")
	if _, err := mgr.CreateForTenant(ctx, elsewhere); err != nil {
		t.Fatalf("CreateForTenant elsewhere: %v", err)
	}
	meta := relocateMeta(t, cat, "elsewhere")
	if err := cat.Update(ctx, meta.TenantID, meta.Name, meta.Incarnation, func(rec *DatabaseMeta) error {
		rec.DataDir = filepath.Join(from, "databases", "elsewhere")
		return nil
	}); err != nil {
		t.Fatalf("catalog Update elsewhere: %v", err)
	}

	copyTreeForMove(t, from, to)
	if err := mgr.RelocateTenantDataDirs(ctx, "tenant-a", from, to); err != nil {
		t.Fatalf("RelocateTenantDataDirs: %v", err)
	}

	if got, want := relocateMeta(t, cat, "orders").DataDir, filepath.Join(to, "databases", "orders"); got != want {
		t.Errorf("orders DataDir = %q; want %q", got, want)
	}
	if got, want := relocateMeta(t, cat, "elsewhere").DataDir, filepath.Join(to, "databases", "elsewhere"); got != want {
		t.Errorf("elsewhere DataDir = %q; want %q", got, want)
	}
	if got := relocateMeta(t, cat, "outside").DataDir; got != outside.DataDir {
		t.Errorf("outside DataDir = %q; want %q unchanged", got, outside.DataDir)
	}
	if _, open := mgr.databases.Load(keyFor("tenant-a", "orders")); open {
		t.Error("orders is still open at its old root")
	}
	if _, open := mgr.databases.Load(keyFor("tenant-a", "elsewhere")); !open {
		t.Error("elsewhere was dropped although it is not open under the old root")
	}
}

func TestRelocateTenantDataDirs_NotOpenOnThisManager(t *testing.T) {
	_, cat, from, to := relocateFixture(t)
	other := NewManager(nil, t.TempDir())
	other.SetCatalog(cat)
	defer func() { _ = other.Close() }()

	if err := other.RelocateTenantDataDirs(context.Background(), "tenant-a", from, to); err != nil {
		t.Fatalf("RelocateTenantDataDirs: %v", err)
	}
	if got, want := relocateMeta(t, cat, "orders").DataDir, filepath.Join(to, "databases", "orders"); got != want {
		t.Errorf("orders DataDir = %q; want %q", got, want)
	}
}

func TestRelocatedPath(t *testing.T) {
	from := filepath.FromSlash("/pools/a/t1")
	to := filepath.FromSlash("/pools/b/t1")
	cases := []struct {
		dir  string
		want string
		ok   bool
	}{
		{dir: filepath.FromSlash("/pools/a/t1/databases/db"), want: filepath.FromSlash("/pools/b/t1/databases/db"), ok: true},
		{dir: from, want: to, ok: true},
		{dir: filepath.FromSlash("/pools/a/t10/databases/db")},
		{dir: filepath.FromSlash("/pools/a")},
		{dir: ""},
	}
	for _, c := range cases {
		got, ok := relocatedPath(c.dir, from, to)
		if ok != c.ok || got != c.want {
			t.Errorf("relocatedPath(%q) = %q, %v; want %q, %v", c.dir, got, ok, c.want, c.ok)
		}
	}
}
