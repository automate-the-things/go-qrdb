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
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// loopRoot returns a path no resolver can follow: a symbolic link to itself.
func loopRoot(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "loop")
	if err := os.Symlink(path, path); err != nil {
		t.Fatal(err)
	}
	return path
}

// TestManager_UnresolvableRootsAreRefused: a store root whose path cannot be
// resolved is never compared as if it were free: every check refuses it.
func TestManager_UnresolvableRootsAreRefused(t *testing.T) {
	ctx := context.Background()
	m := newTestManager(t)
	loop := loopRoot(t)
	self := keyFor("acme", "app")
	cfg := DatabaseConfig{Name: "app", TenantID: "acme", Backend: BackendPebble, DataDir: loop}

	refusals := map[string]func() error{
		"backend root": func() error {
			return m.backendRootConflict(self, "app", rootedBackendAt{root: loop})
		},
		"record root":    func() error { return m.recordRootConflictBeside(ctx, self, "app", loop, "") },
		"removable root": func() error { return m.removableRoot("acme", "app", loop) },
		"reserved root": func() error {
			return m.reservedPathConflict("app", "/srv/app", "/srv/app", loop)
		},
		"create reservation": func() error {
			release, err := m.reserveCreateRoots(cfg)
			if release != nil {
				t.Error("a create whose root cannot be resolved was reserved")
			}
			return err
		},
	}
	for name, call := range refusals {
		var invalid *InvalidDataDirError
		if err := call(); !errors.As(err, &invalid) || invalid.Name != "app" {
			t.Errorf("%s = %v, want *InvalidDataDirError for app", name, err)
		}
	}

	if !m.heldByOtherCreate(self, loop) {
		t.Error("heldByOtherCreate = false for an unresolvable root, want it treated as held")
	}
	if err := m.backendRootConflict(self, "app", rootedBackendAt{root: " "}); err != nil {
		t.Errorf("a backend that owns no root = %v, want nil", err)
	}

	// Another database's record that cannot be resolved blocks the check too.
	cat, err := m.catalog("test")
	if err != nil {
		t.Fatal(err)
	}
	other := DatabaseMeta{TenantID: "acme", Name: "other", Incarnation: "inc-9", Backend: BackendPebble, DataDir: loop}
	if err := cat.Create(ctx, other); err != nil {
		t.Fatal(err)
	}
	var unresolved *RecordRootUnresolvedError
	err = m.recordRootConflictBeside(ctx, self, "app", t.TempDir(), "")
	if !errors.As(err, &unresolved) || unresolved.With != "other" {
		t.Errorf("check beside an unresolvable record = %v, want *RecordRootUnresolvedError naming other", err)
	}
}

// rootedBackendAt is a backend that owns the store directory it names.
type rootedBackendAt struct {
	Backend
	root string
}

func (r rootedBackendAt) DataRoot() string { return r.root }

// TestManager_NoCatalogIsRefused: without a catalog no root is reported free
// and no record is read or dropped.
func TestManager_NoCatalogIsRefused(t *testing.T) {
	ctx := context.Background()
	m := NewManager(nil, t.TempDir())
	key := keyFor("acme", "app")
	_, readErr := m.currentRecord(key, DatabaseMeta{TenantID: "acme", Name: "app"})
	for name, err := range map[string]error{
		"root check":     m.recordRootConflictBeside(ctx, key, "app", t.TempDir(), ""),
		"current record": readErr,
		"drop":           m.drop(ctx, key, nil),
	} {
		var required *CatalogRequiredError
		if !errors.As(err, &required) {
			t.Errorf("%s without a catalog = %v, want *CatalogRequiredError", name, err)
		}
	}
}

// TestManager_PrepareBindingRoot: before a binding's store opens, its
// tombstoned root is claimed for the opening generation; a binding that
// cannot be resolved or a record that cannot be read refuses the open.
func TestManager_PrepareBindingRoot(t *testing.T) {
	const generation = 7
	newCase := func(t *testing.T) (*Manager, *recordBindingFactory, string, string, DatabaseConfig) {
		t.Helper()
		root := filepath.Join(t.TempDir(), "binding")
		factory := &recordBindingFactory{
			bindings: map[string]*Binding{"app": {DataRoot: root}},
			errs:     map[string]error{"broken": errInjected},
		}
		dbDir := t.TempDir()
		return &Manager{factory: factory}, factory, dbDir, root, DatabaseConfig{Name: "app"}
	}

	m, _, dbDir, root, cfg := newCase(t)
	if err := m.prepareBindingRoot(dbDir, "", DatabaseConfig{Name: "broken"}, generation); !errors.Is(err, errInjected) {
		t.Fatalf("unresolvable binding = %v, want %v", err, errInjected)
	}
	for name, err := range map[string]error{
		"no binding":       m.prepareBindingRoot(dbDir, "", DatabaseConfig{Name: "fallback"}, generation),
		"default data dir": m.prepareBindingRoot(dbDir, root, cfg, generation),
		"no record":        m.prepareBindingRoot(dbDir, "", cfg, generation),
	} {
		if err != nil {
			t.Fatalf("%s = %v, want nil", name, err)
		}
	}
	if _, err := os.Lstat(root); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a root with no tombstone was touched: %v", err)
	}

	writeRootRecords(t, dbDir, map[string]storeRootRecord{root: {Cleared: true}})
	if err := m.prepareBindingRoot(dbDir, "", cfg, generation); err != nil {
		t.Fatalf("cleared binding root = %v, want it claimed", err)
	}
	records, err := readAdoptedRoots(dbDir)
	if err != nil {
		t.Fatal(err)
	}
	if rec := records[root]; rec.Cleared || rec.Generation != generation {
		t.Fatalf("record = %+v, want it owned by generation %d", rec, generation)
	}

	if err := os.WriteFile(filepath.Join(dbDir, adoptedRootsFile), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := m.prepareBindingRoot(dbDir, "", cfg, generation); err == nil {
		t.Fatal("a corrupt root record let the binding open")
	}
}

// TestManager_FactorySelection: the node's objstore opener reaches a factory
// built without one, on a copy, and the first factory set on a manager that
// has none replaces nothing.
func TestManager_FactorySelection(t *testing.T) {
	opener := &fakeObjstoreOpener{}
	given := &EmbeddedBackendFactory{}
	m := NewManager(nil, t.TempDir(), WithBackendFactory(given), WithObjstoreOpener(opener))
	got, ok := m.factory.(*EmbeddedBackendFactory)
	if !ok || got == given || got.objstore == nil {
		t.Fatalf("factory = %#v, want a copy that holds the opener", m.factory)
	}
	if given.objstore != nil {
		t.Fatal("the caller's factory was changed")
	}

	empty := &Manager{}
	if err := empty.SetBackendFactory(given); err != nil || empty.factory != BackendFactory(given) {
		t.Fatalf("SetBackendFactory = %v, factory %v; want the factory set", err, empty.factory)
	}
}

// TestMustDatabase_ForeignValue: a registry entry of another type is a
// programming error and never read as a database.
func TestMustDatabase_ForeignValue(t *testing.T) {
	if _, err := asDatabase(42); err == nil || err.Error() != "database: registry holds int, not *Database" {
		t.Fatalf("asDatabase(42) error = %v", err)
	}
	defer func() {
		if recover() == nil {
			t.Fatal("mustDatabase(42) did not panic")
		}
	}()
	mustDatabase(42)
}

// TestKeepStoredSecrets_Rebinds: a stored discovery secret is not carried to
// another destination, and an update with nothing stored is left alone.
func TestKeepStoredSecrets_Rebinds(t *testing.T) {
	if err := keepStoredSecrets(&DatabaseRaftConfig{}, nil); err != nil {
		t.Fatalf("nothing stored = %v, want nil", err)
	}
	for field, tc := range map[string]struct{ update, stored *DatabaseRaftConfig }{
		"interface": {
			update: &DatabaseRaftConfig{Multicast: &MulticastDiscoveryConfig{MulticastGroup: "g", Interface: "eth1"}},
			stored: &DatabaseRaftConfig{Multicast: &MulticastDiscoveryConfig{MulticastGroup: "g", Interface: "eth0", SharedSecret: "s"}},
		},
		"peers": {
			update: &DatabaseRaftConfig{Static: &StaticDiscoveryConfig{Peers: []string{"a:1", "b:1"}}},
			stored: &DatabaseRaftConfig{Static: &StaticDiscoveryConfig{Peers: []string{"a:1"}, SharedSecret: "s"}},
		},
	} {
		var rebind *DiscoverySecretRebindError
		if err := keepStoredSecrets(tc.update, tc.stored); !errors.As(err, &rebind) || rebind.Field != field {
			t.Fatalf("%s changed = %v, want *DiscoverySecretRebindError for it", field, err)
		}
	}
}

// TestBackendStorageAdapter_PlainBackend: over a backend with no atomic
// writes of its own the adapter still stores only what its conditions allow.
func TestBackendStorageAdapter_PlainBackend(t *testing.T) {
	ctx := context.Background()
	a := NewBackendStorageAdapter(plainBackend{newMemoryBackend(t)})
	step := func(name string, want bool, got bool, err error) {
		t.Helper()
		if err != nil || got != want {
			t.Fatalf("%s = %v, %v; want %v, nil", name, got, err, want)
		}
	}
	ok, err := a.PutIfAbsent(ctx, "k", []byte("v1"))
	step("PutIfAbsent on an absent key", true, ok, err)
	ok, err = a.PutIfAbsent(ctx, "k", []byte("v2"))
	step("PutIfAbsent on a present key", false, ok, err)
	ok, err = a.CompareAndSwap(ctx, "k", []byte("other"), []byte("v2"))
	step("CompareAndSwap on another value", false, ok, err)
	ok, err = a.CompareAndSwap(ctx, "k", []byte("v1"), []byte("v2"))
	step("CompareAndSwap", true, ok, err)
	ok, err = a.CompareAndDelete(ctx, "k", []byte("v1"))
	step("CompareAndDelete on another value", false, ok, err)
	if v, err := a.Get(ctx, "k"); err != nil || !bytes.Equal(v, []byte("v2")) {
		t.Fatalf("Get = %q, %v; want v2", v, err)
	}
}

// failingReads fails every read of the backend it wraps.
type failingReads struct{ Backend }

func (failingReads) Get(context.Context, []byte) ([]byte, error) { return nil, errInjected }

func (failingReads) Range(context.Context, []byte, []byte, int) ([]KeyValue, error) {
	return nil, errInjected
}

// failingEncrypt is a barrier that cannot encrypt.
type failingEncrypt struct{ xorBarrier }

func (*failingEncrypt) Encrypt(_, _ []byte) ([]byte, error) { return nil, errInjected }

// TestBarrierBackend_InnerFailures: a store or barrier failure under the
// database barrier reaches the caller, and nothing is returned with it.
func TestBarrierBackend_InnerFailures(t *testing.T) {
	ctx := context.Background()
	inner := newMemoryBackend(t)
	b := NewBarrierBackend(failingReads{inner}, &xorBarrier{mask: 1})
	if v, err := b.Get(ctx, []byte("k")); v != nil || !errors.Is(err, errInjected) {
		t.Fatalf("Get = %q, %v; want %v", v, err, errInjected)
	}
	if kvs, err := b.Range(ctx, nil, nil, 0); kvs != nil || !errors.Is(err, errInjected) {
		t.Fatalf("Range = %v, %v; want %v", kvs, err, errInjected)
	}
	var encErr *BarrierEncryptError
	if v, err := NewBarrierBackend(inner, &failingEncrypt{}).SealValue([]byte("x")); v != nil || !errors.As(err, &encErr) {
		t.Fatalf("SealValue = %q, %v; want *BarrierEncryptError", v, err)
	}
	swapped, err := NewBarrierBackend(inner, &xorBarrier{mask: 1}).CompareAndSwap(ctx, []byte("absent"), []byte("a"), []byte("b"))
	if err != nil || swapped {
		t.Fatalf("CompareAndSwap on an absent key = %v, %v; want false, nil", swapped, err)
	}
}

// TestUpdateBarrier_UnsupportedMode: a barrier mode no strategy serves is
// refused before the database changes.
func TestUpdateBarrier_UnsupportedMode(t *testing.T) {
	m := newTestManager(t)
	db := NewDatabase(DatabaseConfig{Name: "app", Backend: BackendPebble, DataDir: "/srv/app"}, nil, "/srv/app")
	var unsupported *UnsupportedBarrierStrategyError
	err := m.updateBarrier(db, &DatabaseBarrierConfig{Enabled: true, Mode: "no-such-mode"})
	if !errors.As(err, &unsupported) || unsupported.Mode != "no-such-mode" {
		t.Fatalf("updateBarrier = %v, want *UnsupportedBarrierStrategyError", err)
	}
	if db.BarrierEnabled() {
		t.Fatal("the refused barrier was enabled")
	}
}

func newMemoryBackend(t *testing.T) *StandaloneBackend {
	t.Helper()
	store := memory.NewStorage()
	t.Cleanup(func() { _ = store.Close() })
	return NewStandaloneBackend(store)
}
