package database

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// remnantFactory is the embedded factory that also reports a store root, a
// record binding and that binding's external write-ahead log directory, as
// a factory materializing databases in stores of their own does.
type remnantFactory struct {
	EmbeddedBackendFactory
	root    string
	rootErr error
	binding *Binding
	bindErr error
	walDir  string
}

func (f *remnantFactory) RecordRoot(DatabaseConfig) (string, error) { return f.root, f.rootErr }

func (f *remnantFactory) RecordBinding(DatabaseConfig) (*Binding, error) {
	return f.binding, f.bindErr
}

func (f *remnantFactory) BindingWALDir(*Binding) string { return f.walDir }

// fenceUnopenableStore creates the pebble database name in dir, fences it
// as a drop that crashed after its fence does, closes the node, and then
// replaces the database's store with a file, so the store no longer opens.
func fenceUnopenableStore(t *testing.T, dir, name string) {
	t.Helper()
	mgr := newCatalogManager(nil, dir)
	db, err := mgr.Create(DatabaseConfig{Name: name, Backend: BackendPebble})
	require.NoError(t, err)
	require.NoError(t, mgr.claimDrop(context.Background(), db, "test-claim"))
	db.SetDropping(true)
	data := filepath.Join(mgr.dbDir("", name), dataSubDir)
	require.NoError(t, mgr.Close())

	require.NoError(t, os.RemoveAll(data))
	require.NoError(t, os.WriteFile(data, []byte("not a store"), 0o600))
}

func TestOpenAll_FencedDatabaseWhoseStoreFailsOpensAsRemnant(t *testing.T) {
	dir := t.TempDir()
	fenceUnopenableStore(t, dir, "gone")

	outside := t.TempDir()
	root := filepath.Join(outside, "store")
	walDir := filepath.Join(outside, "wal")
	mkdirs(t, root, walDir)
	f := &remnantFactory{
		root:    root,
		binding: &Binding{Database: "gone", Backend: BackendPebble, DataRoot: root},
		walDir:  walDir,
	}
	restarted := newCatalogManager(nil, dir, WithBackendFactory(f))
	t.Cleanup(func() { _ = restarted.Close() })
	require.NoError(t, restarted.OpenAll(context.Background()))

	_, err := restarted.Get("gone")
	var dropping *DroppingError
	require.ErrorAs(t, err, &dropping, "a fenced database must stay refused")

	db, err := restarted.GetIgnoringFence("gone")
	require.NoError(t, err, "a fenced database whose store fails must still open, so its drop can be retried")
	be := db.rawBackend
	require.IsType(t, &dropRemnant{}, be)

	ctx := context.Background()
	_, err = be.Get(ctx, []byte("k"))
	assertDropping(t, err, "Get")
	assertDropping(t, be.Put(ctx, []byte("k"), []byte("v")), "Put")
	assertDropping(t, be.Delete(ctx, []byte("k")), "Delete")
	assertDropping(t, be.DeleteRange(ctx, []byte("a"), []byte("z")), "DeleteRange")
	_, err = be.List(ctx, "")
	assertDropping(t, err, "List")
	_, err = be.Range(ctx, []byte("a"), []byte("z"), 0)
	assertDropping(t, err, "Range")
	assertDropping(t, be.Batch(ctx, []BatchOp{{Key: []byte("k"), Value: []byte("v")}}), "Batch")

	owner, ok := be.(DataRootOwner)
	require.True(t, ok)
	assert.Equal(t, root, owner.DataRoot())
	ext, ok := be.(ExternalDirOwner)
	require.True(t, ok)
	assert.Equal(t, []string{walDir}, ext.ExternalDirs())

	require.NoError(t, restarted.Drop(ctx, "gone"), "the retried drop must complete on the remnant")
	for _, p := range []string{root, walDir, restarted.dbDir("", "gone")} {
		_, statErr := os.Stat(p)
		assert.True(t, os.IsNotExist(statErr), "%s must be removed by the drop, stat: %v", p, statErr)
	}
	_, err = restarted.GetIgnoringFence("gone")
	var notFound *NotFoundError
	require.ErrorAs(t, err, &notFound, "the drop must remove the record")
	assert.NoError(t, be.Close(), "a remnant holds nothing to close")
}

// recordOf reads the catalog record of the system tenant's database name.
func recordOf(t *testing.T, m *Manager, name string) (DatabaseMeta, error) {
	t.Helper()
	cat, err := m.catalog("test")
	require.NoError(t, err)
	return cat.Get(context.Background(), "", name)
}

func assertDropping(t *testing.T, err error, op string) {
	t.Helper()
	var dropping *DroppingError
	if assert.ErrorAs(t, err, &dropping, "%s on a remnant", op) {
		assert.Equal(t, "gone", dropping.Name)
	}
}

func TestOpenAll_LiveDatabaseWhoseStoreFailsDoesNotOpen(t *testing.T) {
	dir := t.TempDir()
	mgr := newCatalogManager(nil, dir)
	_, err := mgr.Create(DatabaseConfig{Name: "live", Backend: BackendPebble})
	require.NoError(t, err)
	data := filepath.Join(mgr.dbDir("", "live"), dataSubDir)
	require.NoError(t, mgr.Close())
	require.NoError(t, os.RemoveAll(data))
	require.NoError(t, os.WriteFile(data, []byte("not a store"), 0o600))

	restarted := newCatalogManager(nil, dir)
	t.Cleanup(func() { _ = restarted.Close() })
	meta, err := recordOf(t, restarted, "live")
	require.NoError(t, err)
	_, err = restarted.openRecord(keyFor("", "live"), meta)
	require.Error(t, err, "a database not being dropped must not open as a remnant")
	_, statErr := os.Stat(data)
	assert.NoError(t, statErr, "a failed open must leave the store alone")
}

func TestOpenRecord_RemnantRefusesAnUnresolvableRoot(t *testing.T) {
	rootErr := errors.New("root unresolvable")
	bindErr := errors.New("binding unresolvable")
	for _, tc := range []struct {
		name string
		f    *remnantFactory
		want error
	}{
		{"root", &remnantFactory{rootErr: rootErr}, rootErr},
		{"binding", &remnantFactory{bindErr: bindErr}, bindErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			fenceUnopenableStore(t, dir, "gone")
			restarted := newCatalogManager(nil, dir, WithBackendFactory(tc.f))
			t.Cleanup(func() { _ = restarted.Close() })
			meta, err := recordOf(t, restarted, "gone")
			require.NoError(t, err)
			require.True(t, meta.Dropping)

			_, err = restarted.openRecord(keyFor("", "gone"), meta)
			require.ErrorIs(t, err, tc.want, "an unresolvable remnant root must refuse the open")
			_, err = restarted.GetIgnoringFence("gone")
			assert.Error(t, err, "the refused remnant must not be left open")
		})
	}
}

func TestNodeMemoryDatabases(t *testing.T) {
	ctx := context.Background()
	got, err := NodeMemoryDatabases(ctx, nil)
	require.NoError(t, err)
	assert.Nil(t, got, "a nil manager has no databases")

	f := &migrationFactory{
		bindings: map[string]*Binding{
			"mem":    {TenantID: "acme", Database: "mem", Backend: BackendMemory},
			"peb":    {TenantID: "acme", Database: "peb", Backend: BackendPebble, DataRoot: t.TempDir()},
			"remote": {TenantID: "acme", Database: "remote", Backend: BackendMemory},
		},
		described: map[string]*Binding{
			"rmem": {TenantID: "acme", Database: "rmem", Backend: BackendRaft, Raft: &RaftBinding{StateStorage: BackendMemory}},
			"rpeb": {TenantID: "acme", Database: "rpeb", Backend: BackendRaft, Raft: &RaftBinding{StateStorage: BackendPebble}},
		},
	}
	m := newMigrationManager(t, f, nil, nil)
	m.SetLocalNode("node-a")
	cat, err := m.catalog("test")
	require.NoError(t, err)
	for _, meta := range []DatabaseMeta{
		{TenantID: "acme", Name: "mem", Backend: BackendMemory},
		{TenantID: "acme", Name: "peb", Backend: BackendPebble},
		{TenantID: "acme", Name: "remote", Backend: BackendMemory, OwnerNode: "node-b"},
		{TenantID: "acme", Name: "rmem", Backend: BackendRaft, Raft: &DatabaseRaftConfig{StateStorage: BackendMemory}},
		{TenantID: "acme", Name: "rpeb", Backend: BackendRaft, Raft: &DatabaseRaftConfig{StateStorage: BackendPebble}},
		{TenantID: "acme", Name: "rnil", Backend: BackendRaft},
		{TenantID: "acme", Name: "leaving", Backend: BackendMemory, Dropping: true},
		{Name: "unbound", Backend: BackendMemory},
	} {
		meta.Incarnation = "i-" + meta.Name
		require.NoError(t, cat.Create(ctx, meta), "record %s", meta.Name)
	}

	got, err = NodeMemoryDatabases(ctx, m)
	require.NoError(t, err)
	assert.Equal(t, []string{"/unbound", "acme/leaving", "acme/mem", "acme/rmem"}, got,
		"every in-memory database this node holds, a dropping one included, once each; never a pebble store, a raft group on disk, or another node's database")

	f.errs = map[string]error{"peb": errors.New("unresolvable")}
	_, err = NodeMemoryDatabases(ctx, m)
	var unresolved *RecordRootUnresolvedError
	require.ErrorAs(t, err, &unresolved, "a record that cannot resolve must refuse the listing")
	assert.Equal(t, "peb", unresolved.Name)
}

func TestNodeMemoryDatabases_NoCatalogRefuses(t *testing.T) {
	m := NewManager(nil, t.TempDir())
	t.Cleanup(func() { _ = m.Close() })
	_, err := NodeMemoryDatabases(context.Background(), m)
	require.Error(t, err, "a manager without a catalog cannot list its databases")
}

func TestManager_ConfiguredBackend(t *testing.T) {
	var nilMgr *Manager
	assert.Equal(t, BackendType(""), nilMgr.ConfiguredBackend())

	m := NewManager(nil, t.TempDir(), WithDefaults(Defaults{Backend: BackendPebble}))
	t.Cleanup(func() { _ = m.Close() })
	assert.Equal(t, BackendPebble, m.ConfiguredBackend())

	bare := NewManager(nil, t.TempDir())
	t.Cleanup(func() { _ = bare.Close() })
	assert.Equal(t, BackendType(""), bare.ConfiguredBackend(), "no configured default names no backend")
}
