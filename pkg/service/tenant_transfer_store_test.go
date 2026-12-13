package service

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cert/certtest"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// fakeTransferTenants is an in-memory TenantTransferTenants that records
// undone creates.
type fakeTransferTenants struct {
	mu      sync.Mutex
	tenants map[string]*tenant.TenantInfo
	undone  []string
	deleted []string
	noUndo  bool
	// floor is the cluster isolation-policy floor; floorErr fails its
	// read.
	floor    tenant.ClusterIsolationPolicy
	floorErr error
}

func (f *fakeTransferTenants) ClusterIsolationPolicy(context.Context) (tenant.ClusterIsolationPolicy, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.floorErr != nil {
		return "", f.floorErr
	}
	if f.floor == tenant.ClusterIsolationPolicyUnset {
		return tenant.ClusterIsolationPolicyOperatorAccess, nil
	}
	return f.floor, nil
}

func newFakeTransferTenants(infos ...*tenant.TenantInfo) *fakeTransferTenants {
	f := &fakeTransferTenants{tenants: map[string]*tenant.TenantInfo{}}
	for _, info := range infos {
		f.tenants[info.ID] = info
	}
	return f
}

func (f *fakeTransferTenants) GetTenant(_ context.Context, id string) (*tenant.TenantInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	info, ok := f.tenants[id]
	if !ok {
		return nil, tenant.ErrTenantNotFound
	}
	return info, nil
}

func (f *fakeTransferTenants) CreateTenant(_ context.Context, id, name string, iso tenant.IsolationType, _ ...tenant.CreateTenantOption) (*tenant.TenantInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.tenants[id]; ok {
		return nil, errors.New("tenant exists")
	}
	info := &tenant.TenantInfo{ID: id, Name: name, IsolationType: iso}
	f.tenants[id] = info
	return info, nil
}

func (f *fakeTransferTenants) DeleteTenant(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.tenants, id)
	f.deleted = append(f.deleted, id)
	return nil
}

// undoingTransferTenants adds UndoCreateTenant.
type undoingTransferTenants struct{ *fakeTransferTenants }

func (f undoingTransferTenants) UndoCreateTenant(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.tenants, id)
	f.undone = append(f.undone, id)
	return nil
}

func (undoingTransferTenants) UndoAvailable() error { return nil }

func newTransferManager(t *testing.T) *database.Manager {
	t.Helper()
	mgr := databasetest.NewManager(slog.New(slog.NewTextHandler(io.Discard, nil)), t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	return mgr
}

// onboardingFunc adapts a function to a TenantOnboardingServicer.
type onboardingFunc func(ctx context.Context, req *OnboardTenantRequest) (*OnboardTenantResult, error)

func (f onboardingFunc) OnboardTenant(ctx context.Context, req *OnboardTenantRequest) (*OnboardTenantResult, error) {
	return f(ctx, req)
}

// fakeTransferOnboarding creates an imported tenant on tenants with a
// first-admin binder that binds nothing, for the tests that are not about
// the first admin.
func fakeTransferOnboarding(tenants TenantTransferTenants) TenantTransferStoreOption {
	return WithTenantImportOnboarding(func() TenantOnboardingServicer {
		return onboardingFunc(func(ctx context.Context, req *OnboardTenantRequest) (*OnboardTenantResult, error) {
			info, err := tenants.CreateTenant(ctx, req.ID, req.Name, req.IsolationType, tenanttest.FirstAdmin())
			if err != nil {
				return nil, err
			}
			if req.beforeActivate != nil {
				if err := req.beforeActivate(ctx, info); err != nil {
					if u, ok := tenants.(tenantUndoer); ok {
						_ = u.UndoCreateTenant(ctx, req.ID)
					}
					return nil, err
				}
			}
			return &OnboardTenantResult{Tenant: info, Admin: TenantAdminCredential{Username: req.AdminUsername}}, nil
		})
	})
}

func seedTransferDatabase(t *testing.T, mgr *database.Manager, tenantID, name string, kvs map[string]string) {
	t.Helper()
	db, err := mgr.Create(database.DatabaseConfig{TenantID: tenantID, Name: name, Backend: database.BackendMemory})
	if err != nil {
		t.Fatalf("create %s/%s: %v", tenantID, name, err)
	}
	for k, v := range kvs {
		if err := db.Backend().Put(context.Background(), []byte(k), []byte(v)); err != nil {
			t.Fatalf("put %s: %v", k, err)
		}
	}
}

func readTransferDatabase(t *testing.T, mgr *database.Manager, tenantID, name string) map[string]string {
	t.Helper()
	db, err := mgr.GetOwned(name, tenantID)
	if err != nil {
		t.Fatalf("get %s/%s: %v", tenantID, name, err)
	}
	kvs, err := db.Backend().Range(context.Background(), []byte{}, nil, 0)
	if err != nil {
		t.Fatalf("range %s/%s: %v", tenantID, name, err)
	}
	out := make(map[string]string, len(kvs))
	for _, kv := range kvs {
		out[string(kv.Key)] = string(kv.Value)
	}
	return out
}

func equalStringMaps(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if w, ok := b[k]; !ok || w != v {
			return false
		}
	}
	return true
}

// TestTenantTransferStore_ExportImportRoundTrip exports a tenant's real
// databases from one manager and imports them into another: the
// importing side holds the same tenant, the same databases and the same
// pairs.
func TestTenantTransferStore_ExportImportRoundTrip(t *testing.T) {
	ctx := context.Background()
	orders := map[string]string{"o/1": "widget", "o/2": "gadget", "o/\x00bin": "\x00\xff"}
	users := map[string]string{"u/alice": "admin"}

	srcMgr := newTransferManager(t)
	seedTransferDatabase(t, srcMgr, "acme", "orders", orders)
	seedTransferDatabase(t, srcMgr, "acme", "users", users)
	seedTransferDatabase(t, srcMgr, "other", "secret", map[string]string{"k": "not acme's"})
	srcTenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix})
	exporter := newTenantExportService(t)
	srcStore := NewTenantTransferStore(srcMgr, srcTenants, withBackendViews(srcMgr))
	SetTenantTransferStore(exporter, srcStore, srcStore)

	keyRef := writeTestKeyFile(t, 0xE1)
	exported, err := exporter.ExportTenantBundle(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: keyRef})
	if err != nil {
		t.Fatalf("ExportTenantBundle: %v", err)
	}
	if got := exported.Databases; len(got) != 2 || got[0] != "orders" || got[1] != "users" {
		t.Fatalf("exported databases = %v, want [orders users]", got)
	}

	dstMgr := newTransferManager(t)
	dstTenants := undoingTransferTenants{newFakeTransferTenants()}
	importer := newTenantExportService(t)
	dstStore := NewTenantTransferStore(dstMgr, dstTenants, withBackendViews(dstMgr), fakeTransferOnboarding(dstTenants))
	SetTenantTransferStore(importer, dstStore, dstStore)
	imported, err := importer.ImportTenantBundle(ctx, ImportTenantOptions{Bundle: exported.Bundle, Isolation: tenant.IsolationBarrier, FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin", BarrierAutoUnseal: true}})
	if err != nil {
		t.Fatalf("ImportTenantBundle: %v", err)
	}
	if imported.TenantID != "acme" || imported.Isolation != tenant.IsolationBarrier {
		t.Fatalf("imported = %+v, want acme on barrier", imported)
	}
	info, err := dstTenants.GetTenant(ctx, "acme")
	if err != nil || info.Name != "Acme" || info.IsolationType != tenant.IsolationBarrier {
		t.Fatalf("imported tenant = %+v (%v), want Acme on barrier", info, err)
	}
	names, err := dstMgr.TenantDatabases(ctx, "acme")
	if err != nil {
		t.Fatalf("TenantDatabases: %v", err)
	}
	sort.Strings(names)
	if len(names) != 2 || names[0] != "orders" || names[1] != "users" {
		t.Fatalf("imported databases = %v, want [orders users]", names)
	}
	if got := readTransferDatabase(t, dstMgr, "acme", "orders"); !equalStringMaps(got, orders) {
		t.Fatalf("orders = %v, want %v", got, orders)
	}
	if got := readTransferDatabase(t, dstMgr, "acme", "users"); !equalStringMaps(got, users) {
		t.Fatalf("users = %v, want %v", got, users)
	}
	if others, _ := dstMgr.TenantDatabases(ctx, "other"); len(others) != 0 {
		t.Fatalf("another tenant's databases were imported: %v", others)
	}
}

// fakeDatabaseViews is a TenantDatabaseViews over in-memory revisioned
// stores shaped as the server's registry shapes them: every
// prefix-isolated database is a "<tenant>/<db>/" namespace of one shared
// store, and every raft-isolated database is its own store with no
// prefix. Every write takes the next store-global revision, so a read at
// a revision sees the store as it was then; leases expire on expire().
type fakeDatabaseViews struct {
	mu        sync.Mutex
	raft      map[string]bool // tenant -> served from per-database shards
	stores    map[string]map[string][]fakeVersion
	rev       int64
	compacted int64
	leases    map[int64]int64 // lease id -> remaining TTL
	nextLease int64
	// onRevision runs once, unlocked, after CurrentRevision answers: a
	// write a concurrent client makes while a snapshot is being read.
	onRevision func()
}

type fakeVersion struct {
	rev     int64
	value   []byte
	deleted bool
	lease   int64
}

func newFakeDatabaseViews() *fakeDatabaseViews {
	return &fakeDatabaseViews{raft: map[string]bool{}, stores: map[string]map[string][]fakeVersion{}, leases: map[int64]int64{}, nextLease: 100}
}

func (v *fakeDatabaseViews) view(tenantID, db string) *fakeDatabaseView {
	v.mu.Lock()
	defer v.mu.Unlock()
	store, prefix := "shared", tenant.ComposeNamespace(tenantID, db)
	if v.raft[tenantID] {
		store, prefix = "shard:"+tenantID+"/"+db, ""
	}
	if v.stores[store] == nil {
		v.stores[store] = map[string][]fakeVersion{}
	}
	return &fakeDatabaseView{views: v, store: store, prefix: prefix}
}

func (v *fakeDatabaseViews) MVCCService(tenantID, db string) (MVCCKVServicer, error) {
	if err := v.refuseRaftDefault(tenantID, db); err != nil {
		return nil, err
	}
	return v.view(tenantID, db), nil
}

func (v *fakeDatabaseViews) KVService(tenantID, db string) (KVServicer, error) {
	if err := v.refuseRaftDefault(tenantID, db); err != nil {
		return nil, err
	}
	return v.view(tenantID, db), nil
}

// errFakeRaftDefault is what the server's registry answers for the empty
// database name of a raft-isolated tenant: every database there is its
// own shard, and no shard is placed under the empty name.
var errFakeRaftDefault = errors.New("placement: database name must not be empty")

func (v *fakeDatabaseViews) refuseRaftDefault(tenantID, db string) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.raft[tenantID] && db == "" {
		return errFakeRaftDefault
	}
	return nil
}

func (v *fakeDatabaseViews) LeaseService(string, string) (LeaseServicer, error) {
	return fakeLeases{views: v}, nil
}

// expire ends lease id as its TTL running out would: every key attached
// to it is deleted.
func (v *fakeDatabaseViews) expire(id int64) {
	v.mu.Lock()
	defer v.mu.Unlock()
	delete(v.leases, id)
	for _, keys := range v.stores {
		for k, versions := range keys {
			last := versions[len(versions)-1]
			if !last.deleted && last.lease == id {
				v.rev++
				keys[k] = append(versions, fakeVersion{rev: v.rev, deleted: true})
			}
		}
	}
}

type fakeLeases struct {
	LeaseServicer
	views *fakeDatabaseViews
}

func (l fakeLeases) Grant(_ context.Context, ttl int64) (*lease.Lease, error) {
	l.views.mu.Lock()
	defer l.views.mu.Unlock()
	l.views.nextLease++
	l.views.leases[l.views.nextLease] = ttl
	return &lease.Lease{ID: l.views.nextLease, TTL: ttl, GrantedTTL: ttl, RemainingTTL: ttl}, nil
}

func (l fakeLeases) TimeToLive(_ context.Context, id int64) (*lease.Lease, error) {
	l.views.mu.Lock()
	defer l.views.mu.Unlock()
	ttl, ok := l.views.leases[id]
	if !ok {
		return nil, &lease.NotFoundError{ID: id}
	}
	return &lease.Lease{ID: id, TTL: ttl, RemainingTTL: ttl}, nil
}

// fakeDatabaseView is one database's view. Only the calls the transfer
// store makes are implemented; any other panics on the nil embedded
// interface.
type fakeDatabaseView struct {
	MVCCKVServicer
	views  *fakeDatabaseViews
	store  string
	prefix string
}

func (f *fakeDatabaseView) Put(ctx context.Context, key string, value []byte) error {
	_, err := f.PutWithLease(ctx, key, value, 0)
	return err
}

func (f *fakeDatabaseView) PutWithLease(_ context.Context, key string, value []byte, leaseID int64) (*KeyValue, error) {
	f.views.mu.Lock()
	defer f.views.mu.Unlock()
	if _, ok := f.views.leases[leaseID]; leaseID != 0 && !ok {
		return nil, &lease.NotFoundError{ID: leaseID}
	}
	f.views.rev++
	k := f.prefix + key
	f.views.stores[f.store][k] = append(f.views.stores[f.store][k], fakeVersion{rev: f.views.rev, value: append([]byte(nil), value...), lease: leaseID})
	return &KeyValue{Key: []byte(key), Value: value, ModRevision: f.views.rev, LeaseID: leaseID}, nil
}

// at returns key's version as of rev; ok is false when it did not exist.
func (f *fakeDatabaseView) at(k string, rev int64) (fakeVersion, bool) {
	var found fakeVersion
	ok := false
	for _, ver := range f.views.stores[f.store][k] {
		if ver.rev <= rev {
			found, ok = ver, !ver.deleted
		}
	}
	return found, ok
}

func (f *fakeDatabaseView) Get(_ context.Context, key string) ([]byte, error) {
	f.views.mu.Lock()
	defer f.views.mu.Unlock()
	ver, ok := f.at(f.prefix+key, f.views.rev)
	if !ok {
		return nil, &KeyNotFoundError{Key: key}
	}
	return append([]byte(nil), ver.value...), nil
}

func (f *fakeDatabaseView) ListAll(_ context.Context, prefix string) ([]string, error) {
	f.views.mu.Lock()
	defer f.views.mu.Unlock()
	var keys []string
	for k := range f.views.stores[f.store] {
		if _, ok := f.at(k, f.views.rev); ok && strings.HasPrefix(k, f.prefix+prefix) {
			keys = append(keys, k[len(f.prefix):])
		}
	}
	sort.Strings(keys)
	return keys, nil
}

func (f *fakeDatabaseView) CurrentRevision(context.Context) (int64, error) {
	f.views.mu.Lock()
	rev, hook := f.views.rev, f.views.onRevision
	f.views.onRevision = nil
	f.views.mu.Unlock()
	if hook != nil {
		hook()
	}
	return rev, nil
}

func (f *fakeDatabaseView) Range(_ context.Context, start, end []byte, opts ...RangeOption) ([]*KeyValue, int64, int64, error) {
	ro := ApplyRangeOptions(opts)
	f.views.mu.Lock()
	defer f.views.mu.Unlock()
	rev := f.views.rev
	if ro.Revision != 0 {
		rev = ro.Revision
	}
	if rev < f.views.compacted {
		return nil, 0, 0, &RevisionCompactedError{Requested: rev, Compacted: f.views.compacted}
	}
	var out []*KeyValue
	for k := range f.views.stores[f.store] {
		if !strings.HasPrefix(k, f.prefix) {
			continue
		}
		rel := k[len(f.prefix):]
		if rel < string(start) || (end == nil && rel != string(start)) || (end != nil && rel >= string(end)) {
			continue
		}
		if ver, ok := f.at(k, rev); ok {
			out = append(out, &KeyValue{Key: []byte(rel), Value: append([]byte(nil), ver.value...), ModRevision: ver.rev, LeaseID: ver.lease})
		}
	}
	sort.Slice(out, func(i, j int) bool { return string(out[i].Key) < string(out[j].Key) })
	return out, int64(len(out)), rev, nil
}

// TestTenantTransferStore_ExportImportThroughDatabaseViews puts pairs
// through each database's data-plane view, exports, imports into a fresh
// tenant on another node, and reads them back through that node's views,
// for a prefix-isolated and a raft-isolated tenant on either side. The
// databases' own backends hold none of the data, as on a real node; a
// pair seeded only there is not exported.
func TestTenantTransferStore_ExportImportThroughDatabaseViews(t *testing.T) {
	for _, tc := range []struct {
		name     string
		src, dst tenant.IsolationType
	}{
		{name: "prefix to raft", src: tenant.IsolationPrefix, dst: tenant.IsolationRaft},
		{name: "raft to prefix", src: tenant.IsolationRaft, dst: tenant.IsolationPrefix},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			orders := map[string]string{"o/1": "widget", "o/2": "gadget", "o/\x00bin": "\x00\xff"}
			users := map[string]string{"u/alice": "admin"}

			srcViews := newFakeDatabaseViews()
			srcViews.raft["acme"] = tc.src == tenant.IsolationRaft
			srcMgr := newTransferManager(t)
			seedTransferDatabase(t, srcMgr, "acme", "orders", map[string]string{"backend-only": "not served"})
			seedTransferDatabase(t, srcMgr, "acme", "users", nil)
			seedTransferDatabase(t, srcMgr, "other", "orders", nil)
			putThroughView(t, srcViews, "acme", "orders", orders)
			putThroughView(t, srcViews, "acme", "users", users)
			putThroughView(t, srcViews, "other", "orders", map[string]string{"o/1": "not acme's"})

			srcTenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tc.src})
			exporter := newTenantExportService(t)
			srcStore := NewTenantTransferStore(srcMgr, srcTenants, withBackendViews(srcMgr))
			SetTenantTransferStore(exporter, srcStore, srcStore)
			SetTenantTransferViews(exporter, srcViews)
			exported, err := exporter.ExportTenantBundle(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE3)})
			if err != nil {
				t.Fatalf("ExportTenantBundle: %v", err)
			}

			dstViews := newFakeDatabaseViews()
			dstViews.raft["acme"] = tc.dst == tenant.IsolationRaft
			dstMgr := newTransferManager(t)
			dstTenants := undoingTransferTenants{newFakeTransferTenants()}
			importer := newTenantExportService(t)
			provisioned := &recordingProvisioner{mgr: dstMgr}
			dstStore := NewTenantTransferStore(dstMgr, dstTenants, withBackendViews(dstMgr), fakeTransferOnboarding(dstTenants),
				WithTenantDatabaseProvisioner(func() TenantDatabaseProvisioner { return provisioned }))
			dstStore.SetDatabaseViews(dstViews)
			SetTenantTransferStore(importer, dstStore, dstStore)
			if _, err := importer.ImportTenantBundle(ctx, ImportTenantOptions{Bundle: exported.Bundle, Isolation: tc.dst, FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin", BarrierAutoUnseal: tc.dst != tenant.IsolationPrefix}}); err != nil {
				t.Fatalf("ImportTenantBundle: %v", err)
			}

			if got := readThroughView(t, dstViews, "acme", "orders"); !equalStringMaps(got, orders) {
				t.Fatalf("orders = %v, want %v", got, orders)
			}
			if got := readThroughView(t, dstViews, "acme", "users"); !equalStringMaps(got, users) {
				t.Fatalf("users = %v, want %v", got, users)
			}
			if got := readTransferDatabase(t, dstMgr, "acme", "orders"); len(got) != 0 {
				t.Fatalf("the import wrote the backend, not the view: %v", got)
			}
			sort.Strings(provisioned.created)
			if got := provisioned.created; len(got) != 2 || got[0] != "orders" || got[1] != "users" {
				t.Fatalf("databases created through the provisioner = %v, want [orders users]", got)
			}
		})
	}
}

func putThroughView(t *testing.T, views *fakeDatabaseViews, tenantID, db string, kvs map[string]string) {
	t.Helper()
	view, err := views.MVCCService(tenantID, db)
	if err != nil {
		t.Fatalf("MVCCService(%s, %s): %v", tenantID, db, err)
	}
	for k, v := range kvs {
		if err := view.Put(context.Background(), k, []byte(v)); err != nil {
			t.Fatalf("put %s: %v", k, err)
		}
	}
}

func readThroughView(t *testing.T, views *fakeDatabaseViews, tenantID, db string) map[string]string {
	t.Helper()
	view, err := views.MVCCService(tenantID, db)
	if err != nil {
		t.Fatalf("MVCCService(%s, %s): %v", tenantID, db, err)
	}
	keys, err := view.ListAll(context.Background(), "")
	if err != nil {
		t.Fatalf("ListAll: %v", err)
	}
	got := make(map[string]string, len(keys))
	for _, k := range keys {
		v, err := view.Get(context.Background(), k)
		if err != nil {
			t.Fatalf("get %s: %v", k, err)
		}
		got[k] = string(v)
	}
	return got
}

// recordingProvisioner is a TenantDatabaseProvisioner over a manager that
// records what it created and dropped.
type recordingProvisioner struct {
	mgr     *database.Manager
	created []string
	dropped []string
}

func (p *recordingProvisioner) CreateForTenant(ctx context.Context, cfg database.DatabaseConfig) (*database.DatabaseInfo, error) {
	if _, err := p.mgr.CreateForTenant(ctx, cfg); err != nil {
		return nil, err
	}
	p.created = append(p.created, cfg.Name)
	return &database.DatabaseInfo{}, nil
}

func (p *recordingProvisioner) DropForTenant(ctx context.Context, name string) error {
	if err := p.mgr.DropForTenant(ctx, name); err != nil {
		return err
	}
	p.dropped = append(p.dropped, name)
	return nil
}

// TestTenantTransferStore_DropImportedDatabasesDropsThroughProvisioner
// drops only the named databases, through the provisioner that created
// them; the tenant's other databases stay.
func TestTenantTransferStore_DropImportedDatabasesDropsThroughProvisioner(t *testing.T) {
	ctx := context.Background()
	mgr := newTransferManager(t)
	tenants := undoingTransferTenants{newFakeTransferTenants()}
	provisioned := &recordingProvisioner{mgr: mgr}
	store := NewTenantTransferStore(mgr, tenants, withBackendViews(mgr), fakeTransferOnboarding(tenants),
		WithTenantDatabaseProvisioner(func() TenantDatabaseProvisioner { return provisioned }))
	if _, err := store.CreateImportedTenant(ctx, "acme", "Acme", tenant.IsolationPrefix, &OnboardTenantRequest{AdminUsername: "admin"}, nil); err != nil {
		t.Fatalf("CreateImportedTenant: %v", err)
	}
	seedTransferDatabase(t, mgr, "acme", "keep", map[string]string{"k": "v"})
	snapshot, err := encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{Backend: database.BackendMemory}, nil)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if err := store.RestoreTenantDatabase(ctx, "acme", "orders", snapshot); err != nil {
		t.Fatalf("RestoreTenantDatabase: %v", err)
	}
	if err := store.DropImportedDatabases(ctx, "acme", []string{"orders"}); err != nil {
		t.Fatalf("DropImportedDatabases: %v", err)
	}
	if len(provisioned.dropped) != 1 || provisioned.dropped[0] != "orders" {
		t.Fatalf("dropped through the provisioner = %v, want [orders]", provisioned.dropped)
	}
	if names, _ := mgr.TenantDatabases(ctx, "acme"); len(names) != 1 || names[0] != "keep" {
		t.Fatalf("databases of acme = %v, want [keep]", names)
	}
}

// TestTenantTransferStore_FailedRestoreUndoesCreate fails the restore run
// inside the create: the create is undone, never deleted, so the same id
// can be imported again.
func TestTenantTransferStore_FailedRestoreUndoesCreate(t *testing.T) {
	ctx := context.Background()
	mgr := newTransferManager(t)
	fake := newFakeTransferTenants()
	tenants := undoingTransferTenants{fake}
	store := NewTenantTransferStore(mgr, tenants, withBackendViews(mgr), fakeTransferOnboarding(tenants))
	boom := errors.New("restore failed")
	_, err := store.CreateImportedTenant(ctx, "acme", "Acme", tenant.IsolationPrefix, &OnboardTenantRequest{AdminUsername: "admin"},
		func(context.Context) error { return boom })
	if !errors.Is(err, boom) {
		t.Fatalf("CreateImportedTenant = %v, want the restore failure", err)
	}
	if _, err := fake.GetTenant(ctx, "acme"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("tenant left behind (err=%v)", err)
	}
	if len(fake.undone) != 1 || len(fake.deleted) != 0 {
		t.Fatalf("undone=%v deleted=%v, want the create undone", fake.undone, fake.deleted)
	}
	if _, err := store.CreateImportedTenant(ctx, "acme", "Acme", tenant.IsolationPrefix, &OnboardTenantRequest{AdminUsername: "admin"}, nil); err != nil {
		t.Fatalf("second CreateImportedTenant: %v", err)
	}
}

// TestTenantTransferStore_FailedRestoreDropsItsDatabase fails a restore
// after it created its database: the restore drops that database itself.
func TestTenantTransferStore_FailedRestoreDropsItsDatabase(t *testing.T) {
	ctx := context.Background()
	mgr := newTransferManager(t)
	store := NewTenantTransferStore(mgr, newFakeTransferTenants(), withBackendViews(mgr))
	snap, err := encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{Backend: database.BackendMemory, Leases: map[int64]int64{7: 60}},
		[]tenantDatabasePair{{Key: []byte("k"), Value: []byte("v"), Lease: 7}})
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	// The backend view has no MVCC state machine, so the leased pair is
	// refused after the database was created.
	if err := store.RestoreTenantDatabase(ctx, "acme", "orders", snap); err == nil {
		t.Fatal("RestoreTenantDatabase of a leased pair without an MVCC view succeeded")
	}
	if names, _ := mgr.TenantDatabases(ctx, "acme"); len(names) != 0 {
		t.Fatalf("databases left behind: %v", names)
	}
}

// errTransferAdminRefused is what refusingAdminUsers answers CreateUser with.
var errTransferAdminRefused = errors.New("admin account refused")

// refusingAdminUsers refuses every CreateUser: the first-admin binder of a
// create over it fails.
type refusingAdminUsers struct{ user.UserServicer }

func (refusingAdminUsers) CreateUser(context.Context, *user.CreateUserRequest) (*user.User, error) {
	return nil, errTransferAdminRefused
}

// importTransferFixture exports acme (two databases) from a source store
// and returns the bundle and an importer whose store creates tenants
// through a real tenant-create service over deps.
func importTransferFixture(t *testing.T, deps TenantOnboardingDeps) ([]byte, *BackupService, *database.Manager) {
	t.Helper()
	// The tenant-undo feature is active on a one-node roster, so an undone
	// create leaves the id free to be created again: an import refuses a
	// target whose undo would retire it.
	undo := deps.Tenants.(tenant.UndoWiring)
	undo.SetTenantUndoGate(func() error { return nil })
	undo.SetUndoCleanupRoster("node-1", func(context.Context) ([]string, error) { return []string{"node-1"}, nil })
	srcMgr := newTransferManager(t)
	seedTransferDatabase(t, srcMgr, "acme", "orders", map[string]string{"o/1": "widget"})
	seedTransferDatabase(t, srcMgr, "acme", "users", map[string]string{"u/alice": "admin"})
	srcTenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix})
	exporter := newTenantExportService(t)
	srcStore := NewTenantTransferStore(srcMgr, srcTenants, withBackendViews(srcMgr))
	SetTenantTransferStore(exporter, srcStore, srcStore)
	exported, err := exporter.ExportTenantBundle(context.Background(), ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE2)})
	if err != nil {
		t.Fatalf("ExportTenantBundle: %v", err)
	}

	onboarding := NewTenantOnboardingService(deps)
	dstMgr := newTransferManager(t)
	importer := newTenantExportService(t)
	dstStore := NewTenantTransferStore(dstMgr, deps.Tenants, withBackendViews(dstMgr),
		WithTenantImportOnboarding(func() TenantOnboardingServicer { return onboarding }))
	SetTenantTransferStore(importer, dstStore, dstStore)
	return exported.Bundle, importer, dstMgr
}

// TestTenantTransferStore_ImportBindsFirstAdmin imports a tenant through
// the tenant-create service: the import's first admin is bound, with the
// certificate a create answers, and the tenant is active with its data.
func TestTenantTransferStore_ImportBindsFirstAdmin(t *testing.T) {
	ctx := context.Background()
	deps := newOnboardingDeps(t)
	bundle, importer, dstMgr := importTransferFixture(t, deps)
	_, csrPEM, err := certtest.NewCSR("imported-admin")
	if err != nil {
		t.Fatal(err)
	}

	imported, err := importer.ImportTenantBundle(ctx, ImportTenantOptions{
		Bundle:    bundle,
		Isolation: tenant.IsolationPrefix,
		// The request's id, name and rung are the import's, not these.
		FirstAdmin: &OnboardTenantRequest{ID: "other", Name: "Other", IsolationType: tenant.IsolationRaft, AdminUsername: "admin", AdminCSRPEM: csrPEM},
	})
	if err != nil {
		t.Fatalf("ImportTenantBundle: %v", err)
	}
	if imported.Admin == nil || imported.Admin.Username != "admin" || imported.Admin.UserID == 0 || len(imported.Admin.CertPEM) == 0 {
		t.Fatalf("imported admin = %+v, want admin bound with a certificate", imported.Admin)
	}
	info, err := deps.Tenants.GetTenant(ctx, "acme")
	if err != nil || info.Name != "Acme" || info.IsolationType != tenant.IsolationPrefix || info.Status != tenant.StatusActive {
		t.Fatalf("imported tenant = %+v (%v), want Acme on prefix, active", info, err)
	}
	if _, err := deps.Tenants.GetTenant(ctx, "other"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("the request's own id was created (err=%v)", err)
	}
	if got := readTransferDatabase(t, dstMgr, "acme", "orders"); got["o/1"] != "widget" {
		t.Fatalf("orders = %v, want the bundle's pair", got)
	}
}

// TestTenantTransferStore_ImportRefusesNoFirstAdmin refuses an import that
// names no first admin, as a create that names none is, and writes nothing.
func TestTenantTransferStore_ImportRefusesNoFirstAdmin(t *testing.T) {
	ctx := context.Background()
	deps := newOnboardingDeps(t)
	bundle, importer, dstMgr := importTransferFixture(t, deps)
	for _, admin := range []*OnboardTenantRequest{nil, {}} {
		_, err := importer.ImportTenantBundle(ctx, ImportTenantOptions{Bundle: bundle, Isolation: tenant.IsolationPrefix, FirstAdmin: admin})
		var field *TenantOnboardingFieldError
		if !errors.As(err, &field) || field.Field != "admin_username" {
			t.Fatalf("import with first admin %+v: err = %v, want the create's admin_username refusal", admin, err)
		}
	}
	if _, err := deps.Tenants.GetTenant(ctx, "acme"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("tenant left behind (err=%v)", err)
	}
	if names, _ := dstMgr.TenantDatabases(ctx, "acme"); len(names) != 0 {
		t.Fatalf("databases left behind: %v", names)
	}
}

// TestTenantTransferStore_ImportAdminBindFails imports through a create
// whose first-admin binder fails: the import fails with the binder's cause
// and leaves no tenant and no database behind.
func TestTenantTransferStore_ImportAdminBindFails(t *testing.T) {
	ctx := context.Background()
	deps := newOnboardingDeps(t)
	users := deps.Users
	deps.Users = refusingAdminUsers{users}
	bundle, importer, dstMgr := importTransferFixture(t, deps)
	_, csrPEM, err := certtest.NewCSR("imported-admin")
	if err != nil {
		t.Fatal(err)
	}
	opts := ImportTenantOptions{Bundle: bundle, Isolation: tenant.IsolationPrefix, FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin", AdminCSRPEM: csrPEM}}

	if _, err := importer.ImportTenantBundle(ctx, opts); !errors.Is(err, errTransferAdminRefused) {
		t.Fatalf("ImportTenantBundle err = %v, want the binder's cause", err)
	}
	if _, err := deps.Tenants.GetTenant(ctx, "acme"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("tenant left behind (err=%v)", err)
	}
	if names, _ := dstMgr.TenantDatabases(ctx, "acme"); len(names) != 0 {
		t.Fatalf("databases left behind: %v", names)
	}
}

// TestTenantTransferStore_ListRefusesUnknownTenant refuses to export a
// tenant the tenant service does not know.
func TestTenantTransferStore_ListRefusesUnknownTenant(t *testing.T) {
	store := NewTenantTransferStore(newTransferManager(t), newFakeTransferTenants())
	if _, err := store.ListTenantDatabases(context.Background(), "ghost"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("ListTenantDatabases(ghost) err = %v, want ErrTenantNotFound", err)
	}
}

// TestTenantTransfer_NotConfigured refuses both verbs on a service with
// no store installed.
func TestTenantTransfer_NotConfigured(t *testing.T) {
	svc := newTenantExportService(t)
	var notConfigured *TenantTransferNotConfiguredError
	if _, err := svc.ExportTenantBundle(context.Background(), ExportTenantOptions{TenantID: "acme", KeyRef: "k"}); !errors.As(err, &notConfigured) {
		t.Fatalf("ExportTenantBundle err = %v, want *TenantTransferNotConfiguredError", err)
	}
	if _, err := svc.ImportTenantBundle(context.Background(), ImportTenantOptions{Isolation: tenant.IsolationPrefix}); !errors.As(err, &notConfigured) {
		t.Fatalf("ImportTenantBundle err = %v, want *TenantTransferNotConfiguredError", err)
	}
}

// TestTenantDatabaseSnapshot_Codec round-trips a snapshot and refuses a
// malformed one.
func TestTenantDatabaseSnapshot_Codec(t *testing.T) {
	cfg := tenantDatabaseSnapshotConfig{Backend: database.BackendMemory, Mode: database.DatabaseMode("kv"), StorageCodec: "raw", Leases: map[int64]int64{7: 30}}
	kvs := []tenantDatabasePair{{Key: []byte("a"), Value: []byte("1"), Lease: 7}, {Key: []byte("b"), Value: nil}}
	data, err := encodeTenantDatabaseSnapshot(cfg, kvs)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	gotCfg, gotKVs, err := decodeTenantDatabaseSnapshot(data)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if gotCfg.Backend != cfg.Backend || gotCfg.StorageCodec != cfg.StorageCodec || gotCfg.Leases[7] != 30 || len(gotKVs) != 2 ||
		!bytes.Equal(gotKVs[0].Key, []byte("a")) || !bytes.Equal(gotKVs[0].Value, []byte("1")) || gotKVs[0].Lease != 7 || gotKVs[1].Lease != 0 || len(gotKVs[1].Value) != 0 {
		t.Fatalf("decode = %+v %+v, want %+v %+v", gotCfg, gotKVs, cfg, kvs)
	}
	bad := map[string][]byte{
		"empty":         nil,
		"wrong version": append([]byte{9}, data[1:]...),
		"version 1":     append([]byte{1}, data[1:]...),
		"lease not carried": func() []byte {
			b, err := encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{}, []tenantDatabasePair{{Key: []byte("a"), Lease: 7}})
			if err != nil {
				t.Fatal(err)
			}
			return b
		}(),
		"truncated": data[:len(data)-1],
		"trailing":  append(append([]byte(nil), data...), 0),
	}
	for name, b := range bad {
		var snapErr *TenantDatabaseSnapshotError
		if _, _, err := decodeTenantDatabaseSnapshot(b); !errors.As(err, &snapErr) {
			t.Fatalf("%s: err = %v, want *TenantDatabaseSnapshotError", name, err)
		}
	}
}
