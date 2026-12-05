package lifecycle

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// listTenantSvc lists a fixed set of tenants, or fails.
type listTenantSvc struct {
	tenant.TenantServicer
	infos []tenant.TenantInfo
	err   error
}

func (s listTenantSvc) ListTenants(context.Context) ([]tenant.TenantInfo, error) {
	return s.infos, s.err
}

// staticRootLister resolves each volume tenant to a fixed local root.
type staticRootLister struct {
	roots map[string][]string
	err   error
}

func (s staticRootLister) TenantDataRootCandidates(_ context.Context, id string) ([]string, error) {
	return s.roots[id], s.err
}

// TestLocalBindingFactory_TenantHomeRootsIncludeVolumePoolRoot proves an
// isolated tenant with a volume-pool data root and no databases has that
// root, and its default node home, reported as tenant homes (go-qrdb#1673).
func TestLocalBindingFactory_TenantHomeRootsIncludeVolumePoolRoot(t *testing.T) {
	dir := t.TempDir()
	pool := filepath.Join(t.TempDir(), "external-pool", "acme")
	svc := listTenantSvc{infos: []tenant.TenantInfo{
		{ID: "acme", IsolationType: tenant.IsolationVolume},
		{ID: "beta"},
	}}
	f := NewLocalBindingFactory(database.BindingNode{DataDir: dir}, nil, qrdbconfig.StorageConfig{}, nil).
		WithTenantHomeRoots(NodeTenantHomeRoots(dir,
			func() tenant.TenantServicer { return svc },
			func() TenantDataRootLister { return staticRootLister{roots: map[string][]string{"acme": {pool}}} }))
	homes, err := f.TenantHomeRoots()
	if err != nil {
		t.Fatalf("TenantHomeRoots: %v", err)
	}
	want := map[database.TenantHomeRoot]bool{
		{TenantID: "acme", Root: pool}:                                  false,
		{TenantID: "acme", Root: filepath.Join(dir, "tenants", "acme")}: false,
		{TenantID: "beta", Root: filepath.Join(dir, "tenants", "beta")}: false,
	}
	for _, h := range homes {
		if _, ok := want[h]; !ok {
			t.Fatalf("unexpected home %+v", h)
		}
		want[h] = true
	}
	for h, seen := range want {
		if !seen {
			t.Fatalf("home %+v not reported; got %+v", h, homes)
		}
	}
}

// TestNodeTenantHomeRoots_FailsClosed proves every lookup that cannot
// complete is an error, never an empty list that would let a data
// directory over a tenant's home through.
func TestNodeTenantHomeRoots_FailsClosed(t *testing.T) {
	down := errors.New("tenant store down")
	volume := []tenant.TenantInfo{{ID: "acme", IsolationType: tenant.IsolationVolume}}
	cases := map[string]func() ([]database.TenantHomeRoot, error){
		"no tenant service": NodeTenantHomeRoots("/n", nil, nil),
		"tenant service not built": NodeTenantHomeRoots("/n",
			func() tenant.TenantServicer { return nil }, nil),
		"list fails": NodeTenantHomeRoots("/n",
			func() tenant.TenantServicer { return listTenantSvc{err: down} }, nil),
		"no registry for a volume tenant": NodeTenantHomeRoots("/n",
			func() tenant.TenantServicer { return listTenantSvc{infos: volume} },
			func() TenantDataRootLister { return nil }),
		"volume root fails": NodeTenantHomeRoots("/n",
			func() tenant.TenantServicer { return listTenantSvc{infos: volume} },
			func() TenantDataRootLister { return staticRootLister{err: down} }),
	}
	for name, homes := range cases {
		t.Run(name, func(t *testing.T) {
			if got, err := homes(); err == nil {
				t.Fatalf("homes = %v, nil; want an error", got)
			}
		})
	}
	if homes, err := NewLocalBindingFactory(database.BindingNode{DataDir: "/n"}, nil, qrdbconfig.StorageConfig{}, nil).TenantHomeRoots(); err != nil || homes != nil {
		t.Fatalf("factory without a source = %v, %v; want nil, nil", homes, err)
	}
	if lister := registryRootLister(nil)(); lister != nil {
		t.Fatalf("nil registry getter = %v, want nil", lister)
	}
}

// TestLocalBindingFactory_TenantWithoutDatabasesKeepsItsHome checks that an
// existing volume tenant that holds no database, and whose homes (the
// default one and its pool root outside the node's data dir) are not yet
// on disk, still has them reserved: a database the manager creates
// through this factory may neither take that home as its data_dir nor sit
// inside it, and no database record or directory is left by the refusal.
func TestLocalBindingFactory_TenantWithoutDatabasesKeepsItsHome(t *testing.T) {
	// Tenant creation reserves a pool root for volume and Raft tenants
	// alike, so a Raft tenant's pool home with no database record is
	// guarded too.
	for _, iso := range []tenant.IsolationType{tenant.IsolationVolume, tenant.IsolationRaft} {
		t.Run(string(iso), func(t *testing.T) {
			testTenantWithoutDatabasesKeepsItsHome(t, iso)
		})
	}
}

func testTenantWithoutDatabasesKeepsItsHome(t *testing.T, iso tenant.IsolationType) {
	dir := t.TempDir()
	pool := filepath.Join(t.TempDir(), "external-pool", "idle")
	svc := listTenantSvc{infos: []tenant.TenantInfo{{ID: "idle", IsolationType: iso}}}
	f := NewLocalBindingFactory(database.BindingNode{DataDir: dir}, nil, qrdbconfig.StorageConfig{}, nil).
		WithTenantHomeRoots(NodeTenantHomeRoots(dir,
			func() tenant.TenantServicer { return svc },
			func() TenantDataRootLister { return staticRootLister{roots: map[string][]string{"idle": {pool}}} }))
	mgr := database.NewManager(slog.Default(), dir, database.WithBackendFactory(f))
	cat, err := database.NewKVCatalog(kvstore.NewMemoryKVStore(), nil)
	if err != nil {
		t.Fatalf("NewKVCatalog: %v", err)
	}
	mgr.SetCatalog(cat)
	t.Cleanup(func() { _ = mgr.Close() })

	home := filepath.Join(dir, "tenants", "idle")
	if _, err := os.Stat(home); !os.IsNotExist(err) {
		t.Fatalf("idle's home exists before any database: %v", err)
	}
	for _, dataDir := range []string{home, filepath.Join(home, "db"), pool, filepath.Join(pool, "db"), filepath.Dir(pool)} {
		_, err := mgr.Create(database.DatabaseConfig{Name: "evil", Backend: database.BackendMemory, DataDir: dataDir})
		var reserved *database.DataDirReservedPathError
		var conflict *database.DataDirConflictError
		if !errors.As(err, &reserved) && !errors.As(err, &conflict) {
			t.Fatalf("Create evil at %s: err = %v, want a reserved-path refusal", dataDir, err)
		}
		if _, err := mgr.Get("evil"); err == nil {
			t.Fatalf("the database refused at %s is registered", dataDir)
		}
	}
	for _, h := range []string{home, pool} {
		if _, err := os.Stat(h); !os.IsNotExist(err) {
			t.Fatalf("a refused create left idle's home %s on disk: %v", h, err)
		}
	}
}
