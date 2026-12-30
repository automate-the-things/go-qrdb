package database

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
)

// migrationFactory resolves record bindings by database name and, for a
// raft record without one, describes the binding by name too.
type migrationFactory struct {
	EmbeddedBackendFactory
	bindings  map[string]*Binding
	described map[string]*Binding
	errs      map[string]error
	descErr   error
}

func (f *migrationFactory) RecordBinding(cfg DatabaseConfig) (*Binding, error) {
	if err := f.errs[cfg.Name]; err != nil {
		return nil, err
	}
	return f.bindings[cfg.Name], nil
}

func (f *migrationFactory) DescribeBinding(cfg DatabaseConfig) (*Binding, error) {
	if f.descErr != nil {
		return nil, f.descErr
	}
	return f.described[cfg.Name], nil
}

// newMigrationManager writes names as memory records of the system
// tenant and raftNames as raft records straight to the catalog.
func newMigrationManager(t *testing.T, f BackendFactory, names, raftNames []string) *Manager {
	t.Helper()
	m := newDescribingManager(t, f)
	cat, err := NewKVCatalog(kvstoretest.NewGuardedMemoryStore(), nil)
	if err != nil {
		t.Fatalf("NewKVCatalog: %v", err)
	}
	m.SetCatalog(cat)
	for _, name := range names {
		// The record carries the tenant its binding names, as a real
		// catalog record does.
		meta := DatabaseMeta{ID: "test-id", Name: name, Incarnation: "i-" + name, Backend: BackendMemory}
		if r, ok := f.(RecordBindingResolver); ok {
			if b, _ := r.RecordBinding(DatabaseConfig{Name: name}); b != nil {
				meta.TenantID = b.TenantID
			}
		}
		if err := cat.Create(context.Background(), meta); err != nil {
			t.Fatalf("record %s: %v", name, err)
		}
	}
	for _, name := range raftNames {
		if err := cat.Create(context.Background(), DatabaseMeta{ID: "test-id", Name: name, Incarnation: "i-" + name, Backend: BackendRaft}); err != nil {
			t.Fatalf("record %s: %v", name, err)
		}
	}
	return m
}

func mkdirs(t *testing.T, dirs ...string) {
	t.Helper()
	for _, d := range dirs {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
}

func TestNodeEncryptedStoreDirs_NilManager(t *testing.T) {
	p, f, err := NodeEncryptedStoreDirs(context.Background(), nil, "")
	if p != nil || f != nil || err != nil {
		t.Fatalf("NodeEncryptedStoreDirs(nil) = %v, %v, %v; want nothing", p, f, err)
	}
}

// Only node-encrypted stores with a data root that exist on disk are
// listed: a tenant-encrypted store, a memory store and a missing store
// directory are not.
func TestNodeEncryptedStoreDirs_ListsExistingNodeStores(t *testing.T) {
	root := t.TempDir()
	peb, file, tenantPeb, missing := filepath.Join(root, "p"), filepath.Join(root, "f"), filepath.Join(root, "t"), filepath.Join(root, "m")
	mkdirs(t, filepath.Join(peb, "pebble"), filepath.Join(file, "file"), filepath.Join(tenantPeb, "pebble"))
	f := &migrationFactory{bindings: map[string]*Binding{
		"peb":     {Backend: BackendPebble, DataRoot: peb, Encryptor: EncryptorNode},
		"file":    {Backend: BackendFile, DataRoot: file, Encryptor: EncryptorNode},
		"tenant":  {Backend: BackendPebble, DataRoot: tenantPeb, Encryptor: EncryptorTenant},
		"mem":     {Backend: BackendMemory, Encryptor: EncryptorNode},
		"missing": {Backend: BackendPebble, DataRoot: missing, Encryptor: EncryptorNode},
	}}
	m := newMigrationManager(t, f, []string{"peb", "file", "tenant", "mem", "missing"}, nil)
	pebbleDirs, fileDirs, err := NodeEncryptedStoreDirs(context.Background(), m, "")
	if err != nil {
		t.Fatalf("NodeEncryptedStoreDirs: %v", err)
	}
	if want := []string{filepath.Join(peb, "pebble")}; !reflect.DeepEqual(pebbleDirs, want) {
		t.Fatalf("pebble dirs = %v, want %v", pebbleDirs, want)
	}
	if want := []string{filepath.Join(file, "file")}; !reflect.DeepEqual(fileDirs, want) {
		t.Fatalf("file dirs = %v, want %v", fileDirs, want)
	}

	// A missing pebble store is no store to move, so an external WAL
	// directory does not refuse it.
	f.bindings = map[string]*Binding{"missing": f.bindings["missing"]}
	if p, _, err := NodeEncryptedStoreDirs(context.Background(), m, filepath.Join(root, "wal")); err != nil || p != nil {
		t.Fatalf("missing store with a wal_dir = %v, %v; want nothing", p, err)
	}
}

// walMigrationFactory reports a storage.wal_dir, as the node factory does
// when one is configured.
type walMigrationFactory struct {
	*migrationFactory
	wal string
}

func (f *walMigrationFactory) StorageWALDir() string { return f.wal }

// TestTenantEncryptedStoreDirs_ListsOnlyTheTenantsLocalStores covers the
// tenant encryption migration's store list: only the tenant's own
// tenant-encrypted local stores, never another tenant's, a node-encrypted one
// or a raft group's (the tenant migration re-encrypts those itself); a pebble
// store whose WAL lives under storage.wal_dir is refused.
func TestTenantEncryptedStoreDirs_ListsOnlyTheTenantsLocalStores(t *testing.T) {
	if p, f, err := TenantEncryptedStoreDirs(context.Background(), nil, "acme"); p != nil || f != nil || err != nil {
		t.Fatalf("nil manager = %v, %v, %v; want nothing", p, f, err)
	}
	root := t.TempDir()
	peb, file, other, node, raft := filepath.Join(root, "p"), filepath.Join(root, "f"), filepath.Join(root, "o"),
		filepath.Join(root, "n"), filepath.Join(root, "r")
	mkdirs(t, filepath.Join(peb, "pebble"), filepath.Join(file, "file"), filepath.Join(other, "pebble"),
		filepath.Join(node, "pebble"), filepath.Join(raft, "shard-1"))
	mf := &migrationFactory{bindings: map[string]*Binding{
		"peb":   {TenantID: "acme", Database: "peb", Backend: BackendPebble, DataRoot: peb, Encryptor: EncryptorTenant},
		"file":  {TenantID: "acme", Backend: BackendFile, DataRoot: file, Encryptor: EncryptorTenant},
		"other": {TenantID: "globex", Backend: BackendPebble, DataRoot: other, Encryptor: EncryptorTenant},
		"node":  {TenantID: "acme", Backend: BackendPebble, DataRoot: node, Encryptor: EncryptorNode},
		"raft":  {TenantID: "acme", Backend: BackendRaft, DataRoot: raft, Encryptor: EncryptorTenant},
	}}
	f := &walMigrationFactory{migrationFactory: mf}
	m := newMigrationManager(t, f, []string{"peb", "file", "other", "node", "raft"}, nil)

	pebbleDirs, fileDirs, err := TenantEncryptedStoreDirs(context.Background(), m, "acme")
	if err != nil {
		t.Fatalf("TenantEncryptedStoreDirs: %v", err)
	}
	if want := []string{filepath.Join(peb, "pebble")}; !reflect.DeepEqual(pebbleDirs, want) {
		t.Fatalf("pebble dirs = %v, want %v", pebbleDirs, want)
	}
	if want := []string{filepath.Join(file, "file")}; !reflect.DeepEqual(fileDirs, want) {
		t.Fatalf("file dirs = %v, want %v", fileDirs, want)
	}

	// The node keeps WALs under storage.wal_dir: the tenant's pebble store
	// cannot move with its log, so the migration is refused.
	f.wal = filepath.Join(root, "wal")
	_, _, err = TenantEncryptedStoreDirs(context.Background(), m, "acme")
	var unsupported *StoreMigrationUnsupportedError
	if !errors.As(err, &unsupported) || unsupported.Database != "peb" {
		t.Fatalf("wal_dir err = %v, want *StoreMigrationUnsupportedError for peb", err)
	}
}

// A record whose drop has not finished still owns its store: the
// migration lists it, or the store would stay under the old barrier key.
func TestEncryptedStoreDirs_ListsDroppingRecords(t *testing.T) {
	root := t.TempDir()
	node, tenant := filepath.Join(root, "n"), filepath.Join(root, "t")
	mkdirs(t, filepath.Join(node, "pebble"), filepath.Join(tenant, "pebble"))
	f := &migrationFactory{bindings: map[string]*Binding{
		"node":   {Database: "node", Backend: BackendPebble, DataRoot: node, Encryptor: EncryptorNode},
		"tenant": {TenantID: "acme", Database: "tenant", Backend: BackendPebble, DataRoot: tenant, Encryptor: EncryptorTenant},
	}}
	m := newMigrationManager(t, f, nil, nil)
	cat, err := m.catalog("test")
	if err != nil {
		t.Fatalf("catalog: %v", err)
	}
	for _, name := range []string{"node", "tenant"} {
		if err := cat.Create(context.Background(), DatabaseMeta{ID: "test-id", TenantID: f.bindings[name].TenantID, Name: name, Incarnation: "i-" + name, Backend: BackendMemory, Dropping: true}); err != nil {
			t.Fatalf("record %s: %v", name, err)
		}
	}
	if metas, err := m.ListRecords(context.Background()); err != nil || len(metas) != 0 {
		t.Fatalf("ListRecords = %v, %v; want dropping records left out", metas, err)
	}

	pebbleDirs, _, err := NodeEncryptedStoreDirs(context.Background(), m, "")
	if err != nil {
		t.Fatalf("NodeEncryptedStoreDirs: %v", err)
	}
	if want := []string{filepath.Join(node, "pebble")}; !reflect.DeepEqual(pebbleDirs, want) {
		t.Fatalf("node pebble dirs = %v, want %v", pebbleDirs, want)
	}
	pebbleDirs, _, err = TenantEncryptedStoreDirs(context.Background(), m, "acme")
	if err != nil {
		t.Fatalf("TenantEncryptedStoreDirs: %v", err)
	}
	if want := []string{filepath.Join(tenant, "pebble")}; !reflect.DeepEqual(pebbleDirs, want) {
		t.Fatalf("tenant pebble dirs = %v, want %v", pebbleDirs, want)
	}
}

// A store the migration cannot move is refused, naming the database.
func TestNodeEncryptedStoreDirs_RefusesUnmovableStores(t *testing.T) {
	root := t.TempDir()
	mkdirs(t, filepath.Join(root, "pebble"))
	cases := []struct {
		name    string
		binding *Binding
		walDir  string
		reason  string
	}{
		{"objstore", &Binding{Backend: BackendObjstore, DataRoot: root, Encryptor: EncryptorNode}, "", "objstore"},
		{"external wal", &Binding{Backend: BackendPebble, DataRoot: root, Encryptor: EncryptorNode}, filepath.Join(root, "wal"), "storage.wal_dir"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tc.binding.TenantID, tc.binding.Database = "acme", "app"
			m := newMigrationManager(t, &migrationFactory{bindings: map[string]*Binding{"app": tc.binding}}, []string{"app"}, nil)
			p, fd, err := NodeEncryptedStoreDirs(context.Background(), m, tc.walDir)
			var unsupported *StoreMigrationUnsupportedError
			if !errors.As(err, &unsupported) || p != nil || fd != nil {
				t.Fatalf("NodeEncryptedStoreDirs = %v, %v, %v; want *StoreMigrationUnsupportedError", p, fd, err)
			}
			msg := err.Error()
			if !strings.HasPrefix(msg, "database acme/app ") || !strings.Contains(msg, tc.reason) {
				t.Fatalf("Error() = %q, want it to name acme/app and %q", msg, tc.reason)
			}
		})
	}
}

// A raft record the resolver gives no binding is described: its group
// stores under the data root are listed unless the group's state runs in
// memory, and a record the resolver already bound is not described again.
func TestNodeEncryptedStoreDirs_DescribesRaftRecords(t *testing.T) {
	root := t.TempDir()
	ledger, cache := filepath.Join(root, "ledger"), filepath.Join(root, "cache")
	mkdirs(t, filepath.Join(ledger, "shard-1"), filepath.Join(cache, "shard-2"))
	if err := os.WriteFile(filepath.Join(ledger, "shard-9"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	bound := filepath.Join(root, "bound")
	mkdirs(t, filepath.Join(bound, "shard-3"))
	f := &migrationFactory{
		bindings: map[string]*Binding{
			"bound": {Backend: BackendRaft, DataRoot: bound, Encryptor: EncryptorNode, Raft: &RaftBinding{StateStorage: BackendPebble}},
		},
		described: map[string]*Binding{
			"ledger": {Backend: BackendRaft, DataRoot: ledger, Encryptor: EncryptorNode, Raft: &RaftBinding{StateStorage: BackendPebble}},
			"cache":  {Backend: BackendRaft, DataRoot: cache, Encryptor: EncryptorNode, Raft: &RaftBinding{StateStorage: BackendMemory}},
			"bound":  {Backend: BackendRaft, DataRoot: filepath.Join(root, "never"), Encryptor: EncryptorNode},
		},
	}
	m := newMigrationManager(t, f, nil, []string{"ledger", "cache", "bound", "gone"})
	pebbleDirs, fileDirs, err := NodeEncryptedStoreDirs(context.Background(), m, "")
	if err != nil {
		t.Fatalf("NodeEncryptedStoreDirs: %v", err)
	}
	got := map[string]bool{}
	for _, d := range pebbleDirs {
		got[d] = true
	}
	want := map[string]bool{filepath.Join(ledger, "shard-1"): true, filepath.Join(bound, "shard-3"): true}
	if !reflect.DeepEqual(got, want) || len(pebbleDirs) != 2 || fileDirs != nil {
		t.Fatalf("dirs = %v, %v; want pebble %v and no file dirs", pebbleDirs, fileDirs, want)
	}
}

// A Raft record's data root is a literal path, never a glob pattern: a
// root named "db[1]" lists its own groups and never the neighbouring
// "db1".
func TestNodeEncryptedStoreDirs_RaftRootIsLiteral(t *testing.T) {
	root := t.TempDir()
	literal, neighbour := filepath.Join(root, "db[1]"), filepath.Join(root, "db1")
	mkdirs(t, filepath.Join(literal, "shard-1"), filepath.Join(neighbour, "shard-2"))
	f := &migrationFactory{described: map[string]*Binding{
		"lit": {Backend: BackendRaft, DataRoot: literal, Encryptor: EncryptorNode, Raft: &RaftBinding{StateStorage: BackendPebble}},
	}}
	m := newMigrationManager(t, f, nil, []string{"lit"})
	pebbleDirs, _, err := NodeEncryptedStoreDirs(context.Background(), m, "")
	if err != nil {
		t.Fatalf("NodeEncryptedStoreDirs: %v", err)
	}
	if want := []string{filepath.Join(literal, "shard-1")}; !reflect.DeepEqual(pebbleDirs, want) {
		t.Fatalf("pebble dirs = %v, want %v", pebbleDirs, want)
	}
}

// A store directory that cannot be inspected refuses the migration with a
// *StoreInspectError; only a confirmed missing directory is skipped.
func TestNodeEncryptedStoreDirs_InspectErrorsRefuse(t *testing.T) {
	root := t.TempDir()
	// A regular file where a directory is expected makes Stat and ReadDir
	// fail with ENOTDIR, an inspect error that is neither absence nor success.
	locked := filepath.Join(root, "locked")
	peb, raftRoot := filepath.Join(locked, "p"), filepath.Join(root, "raft")
	for _, f := range []string{locked, raftRoot} {
		if err := os.WriteFile(f, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	cases := map[string]*migrationFactory{
		"pebble": {bindings: map[string]*Binding{
			"peb": {Backend: BackendPebble, DataRoot: peb, Encryptor: EncryptorNode},
		}},
		"raft": {described: map[string]*Binding{
			"ledger": {Backend: BackendRaft, DataRoot: raftRoot, Encryptor: EncryptorNode, Raft: &RaftBinding{StateStorage: BackendPebble}},
		}},
	}
	for name, f := range cases {
		t.Run(name, func(t *testing.T) {
			var m *Manager
			if name == "pebble" {
				m = newMigrationManager(t, f, []string{"peb"}, nil)
			} else {
				m = newMigrationManager(t, f, nil, []string{"ledger"})
			}
			p, fd, err := NodeEncryptedStoreDirs(context.Background(), m, "")
			if _, ok := errors.AsType[*StoreInspectError](err); !ok {
				t.Fatalf("NodeEncryptedStoreDirs = %v, %v, %v; want *StoreInspectError", p, fd, err)
			}
			if !errors.Is(err, syscall.ENOTDIR) {
				t.Fatalf("error %v does not unwrap to ENOTDIR", err)
			}
		})
	}
}

// TestEncryptedStoreDirs_FiltersOwnerAndScopeBeforeResolving pins
// go-qrdb#1771 round 6 P1 8: a database pinned to another node, or of
// another tenant than the one migrating, is never resolved, so neither its
// paths nor a resolution failure nor an unmovable backend refuses this
// node's migration.
func TestEncryptedStoreDirs_FiltersOwnerAndScopeBeforeResolving(t *testing.T) {
	root := t.TempDir()
	mine := filepath.Join(root, "mine")
	mkdirs(t, filepath.Join(mine, "pebble"))
	f := &migrationFactory{
		bindings: map[string]*Binding{
			"mine":   {TenantID: "acme", Backend: BackendPebble, DataRoot: mine, Encryptor: EncryptorTenant},
			"remote": {TenantID: "acme", Backend: BackendObjstore, DataRoot: filepath.Join(root, "remote"), Encryptor: EncryptorTenant},
		},
		errs: map[string]error{
			"broken": errors.New("unresolvable on this node"),
			"other":  errors.New("another tenant's record"),
		},
	}
	m := newDescribingManager(t, f)
	m.SetLocalNode("node-a")
	cat, err := NewKVCatalog(kvstoretest.NewGuardedMemoryStore(), nil)
	if err != nil {
		t.Fatalf("NewKVCatalog: %v", err)
	}
	m.SetCatalog(cat)
	for _, meta := range []DatabaseMeta{
		{ID: "id-mine", TenantID: "acme", Name: "mine", OwnerNode: "node-a"},
		{ID: "id-remote", TenantID: "acme", Name: "remote", OwnerNode: "node-b"},
		{ID: "id-broken", TenantID: "acme", Name: "broken", OwnerNode: "node-b"},
		{ID: "id-other", TenantID: "other", Name: "other", OwnerNode: "node-a"},
	} {
		meta.Incarnation, meta.Backend = "i-"+meta.Name, BackendMemory
		if err := cat.Create(context.Background(), meta); err != nil {
			t.Fatalf("record %s: %v", meta.Name, err)
		}
	}
	p, fd, err := TenantEncryptedStoreDirs(context.Background(), m, "acme")
	if err != nil || len(fd) != 0 || len(p) != 1 || p[0] != filepath.Join(mine, "pebble") {
		t.Fatalf("TenantEncryptedStoreDirs = %v, %v, %v; want only %s", p, fd, err, filepath.Join(mine, "pebble"))
	}
}

// A failure to resolve or describe a record fails closed, naming it.
func TestNodeEncryptedStoreDirs_ResolveFailures(t *testing.T) {
	cause := errors.New("tenant unknown")
	t.Run("record binding", func(t *testing.T) {
		m := newMigrationManager(t, &migrationFactory{errs: map[string]error{"app": cause}}, []string{"app"}, nil)
		_, _, err := NodeEncryptedStoreDirs(context.Background(), m, "")
		var unresolved *RecordRootUnresolvedError
		if !errors.As(err, &unresolved) || unresolved.Name != "app" || !errors.Is(err, cause) {
			t.Fatalf("err = %v, want *RecordRootUnresolvedError for app", err)
		}
	})
	t.Run("described binding", func(t *testing.T) {
		m := newMigrationManager(t, &migrationFactory{descErr: cause}, nil, []string{"ledger"})
		_, _, err := NodeEncryptedStoreDirs(context.Background(), m, "")
		var unresolved *RecordRootUnresolvedError
		if !errors.As(err, &unresolved) || unresolved.Name != "ledger" || !errors.Is(err, cause) {
			t.Fatalf("err = %v, want *RecordRootUnresolvedError for ledger", err)
		}
	})
	t.Run("no describer", func(t *testing.T) {
		f := &recordBindingFactory{bindings: map[string]*Binding{}}
		m := newMigrationManager(t, f, nil, []string{"ledger"})
		p, fd, err := NodeEncryptedStoreDirs(context.Background(), m, "")
		if p != nil || fd != nil || err != nil {
			t.Fatalf("NodeEncryptedStoreDirs = %v, %v, %v; want nothing", p, fd, err)
		}
	})
}
