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
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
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

// TestTenantTransferStore_RefusesRemoteDatabase refuses, at export, a
// database that proxies to a remote server: the bundle carries no
// connection, so the destination could not create it.
func TestTenantTransferStore_RefusesRemoteDatabase(t *testing.T) {
	ctx := context.Background()
	mgr := newTransferManager(t)
	if _, err := mgr.Create(database.DatabaseConfig{
		TenantID: "acme", Name: "proxied", Backend: database.BackendMemory, Mode: database.ModeRemote,
		Connection: &database.DatabaseConnectionConfig{Transport: "grpc", Address: "db.example:7443"},
	}); err != nil {
		t.Fatalf("create remote database: %v", err)
	}
	tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix})
	store := NewTenantTransferStore(mgr, tenants, withBackendViews(mgr))
	exporter := newTenantExportService(t)
	SetTenantTransferStore(exporter, store, store)

	_, err := exporter.ExportTenantBundle(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE5)})
	var remote *TenantDatabaseRemoteError
	if !errors.As(err, &remote) || remote.TenantID != "acme" || remote.Database != "proxied" {
		t.Fatalf("ExportTenantBundle = %v, want a TenantDatabaseRemoteError for acme/proxied", err)
	}
}

// dedicatedWALSnapshot exports acme/orders, created with a dedicated WAL.
func dedicatedWALSnapshot(t *testing.T) []byte {
	t.Helper()
	mgr := newTransferManager(t)
	if _, err := mgr.Create(database.DatabaseConfig{TenantID: "acme", Name: "orders", Backend: database.BackendMemory, DedicatedWAL: true}); err != nil {
		t.Fatalf("create: %v", err)
	}
	tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationRaft})
	store := NewTenantTransferStore(mgr, tenants, withBackendViews(mgr))
	snap, err := store.SnapshotTenantDatabase(context.Background(), "acme", "orders")
	if err != nil {
		t.Fatalf("SnapshotTenantDatabase: %v", err)
	}
	cfg, _, err := decodeTenantDatabaseSnapshot(snap)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !cfg.DedicatedWAL {
		t.Fatal("the snapshot dropped the database's dedicated WAL")
	}
	return snap
}

// clearingProvisioner creates a database but reports it without the
// dedicated WAL asked for, as a destination that cannot place one does.
type clearingProvisioner struct{ recordingProvisioner }

func (p *clearingProvisioner) CreateForTenant(ctx context.Context, cfg database.DatabaseConfig) (*database.DatabaseInfo, error) {
	if _, err := p.recordingProvisioner.CreateForTenant(ctx, cfg); err != nil {
		return nil, err
	}
	return &database.DatabaseInfo{Name: cfg.Name, DedicatedWAL: false}, nil
}

// TestTenantTransferStore_DedicatedWAL carries a database's dedicated WAL
// through the snapshot, restores it on a destination that honours it, and
// refuses one that cannot: a tenant off the raft rung, or a provisioner
// that clears the flag (whose database is dropped again).
func TestTenantTransferStore_DedicatedWAL(t *testing.T) {
	ctx := context.Background()
	snap := dedicatedWALSnapshot(t)

	t.Run("raft destination", func(t *testing.T) {
		mgr := newTransferManager(t)
		tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", IsolationType: tenant.IsolationRaft})
		store := NewTenantTransferStore(mgr, tenants, withBackendViews(mgr))
		if err := store.RestoreTenantDatabase(ctx, "acme", "orders", snap); err != nil {
			t.Fatalf("RestoreTenantDatabase: %v", err)
		}
		db, err := mgr.GetOwned("orders", "acme")
		if err != nil || !db.Config().DedicatedWAL {
			t.Fatalf("restored database = %v (%v), want a dedicated WAL", db, err)
		}
	})

	t.Run("barrier destination", func(t *testing.T) {
		mgr := newTransferManager(t)
		tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", IsolationType: tenant.IsolationBarrier})
		store := NewTenantTransferStore(mgr, tenants, withBackendViews(mgr))
		err := store.RestoreTenantDatabase(ctx, "acme", "orders", snap)
		var wal *TenantDatabaseDedicatedWALError
		if !errors.As(err, &wal) || wal.Database != "orders" {
			t.Fatalf("RestoreTenantDatabase = %v, want a TenantDatabaseDedicatedWALError", err)
		}
		if names, _ := mgr.TenantDatabases(ctx, "acme"); len(names) != 0 {
			t.Fatalf("a refused restore created %v", names)
		}
	})

	t.Run("flag cleared", func(t *testing.T) {
		mgr := newTransferManager(t)
		tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", IsolationType: tenant.IsolationRaft})
		prov := &clearingProvisioner{recordingProvisioner{mgr: mgr}}
		store := NewTenantTransferStore(mgr, tenants, withBackendViews(mgr),
			WithTenantDatabaseProvisioner(func() TenantDatabaseProvisioner { return prov }))
		err := store.RestoreTenantDatabase(ctx, "acme", "orders", snap)
		var wal *TenantDatabaseDedicatedWALError
		if !errors.As(err, &wal) {
			t.Fatalf("RestoreTenantDatabase = %v, want a TenantDatabaseDedicatedWALError", err)
		}
		if len(prov.dropped) != 1 || prov.dropped[0] != "orders" {
			t.Fatalf("dropped = %v, want the database without its dedicated WAL dropped", prov.dropped)
		}
	})
}

// exportAcmeViews exports tenant acme from a store over srcViews, whose
// catalog holds the databases named in catalogued.
func exportAcmeViews(t *testing.T, srcViews TenantDatabaseViews, catalogued ...string) (*TenantExportResult, error) {
	t.Helper()
	srcMgr := newTransferManager(t)
	for _, name := range catalogued {
		seedTransferDatabase(t, srcMgr, "acme", name, nil)
	}
	exporter := newTenantExportService(t)
	srcStore := NewTenantTransferStore(srcMgr, newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix}))
	SetTenantTransferStore(exporter, srcStore, srcStore)
	SetTenantTransferViews(exporter, srcViews)
	return exporter.ExportTenantBundle(context.Background(), ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE4)})
}

// TestTenantTransferStore_DefaultDatabaseRoundTrip proves the tenant's
// default database, which a client writes by naming no database and which
// has no catalog record, is exported and imported with the catalogued
// ones, and that the import creates no catalog record for it.
func TestTenantTransferStore_DefaultDatabaseRoundTrip(t *testing.T) {
	ctx := context.Background()
	srcViews := newFakeDatabaseViews()
	defaults := map[string]string{"settings/theme": "dark", "k": "v"}
	orders := map[string]string{"o/1": "widget"}
	putThroughView(t, srcViews, "acme", "", defaults)
	putThroughView(t, srcViews, "acme", "orders", orders)
	exported, err := exportAcmeViews(t, srcViews, "orders")
	if err != nil {
		t.Fatalf("ExportTenantBundle: %v", err)
	}
	if got := exported.Databases; len(got) != 2 || got[0] != "orders" || got[1] != tenant.DefaultDatabase {
		t.Fatalf("exported databases = %v, want [orders %s]", got, tenant.DefaultDatabase)
	}

	dstViews := newFakeDatabaseViews()
	dstMgr := newTransferManager(t)
	dstTenants := undoingTransferTenants{newFakeTransferTenants()}
	importer := newTenantExportService(t)
	provisioned := &recordingProvisioner{mgr: dstMgr}
	dstStore := NewTenantTransferStore(dstMgr, dstTenants, fakeTransferOnboarding(dstTenants),
		WithTenantDatabaseProvisioner(func() TenantDatabaseProvisioner { return provisioned }))
	dstStore.SetDatabaseViews(dstViews)
	SetTenantTransferStore(importer, dstStore, dstStore)
	if _, err := importer.ImportTenantBundle(ctx, ImportTenantOptions{Bundle: exported.Bundle, Isolation: tenant.IsolationPrefix, FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin"}}); err != nil {
		t.Fatalf("ImportTenantBundle: %v", err)
	}
	if got := readThroughView(t, dstViews, "acme", ""); !equalStringMaps(got, defaults) {
		t.Fatalf("default database = %v, want %v", got, defaults)
	}
	if got := readThroughView(t, dstViews, "acme", "orders"); !equalStringMaps(got, orders) {
		t.Fatalf("orders = %v, want %v", got, orders)
	}
	if got := provisioned.created; len(got) != 1 || got[0] != "orders" {
		t.Fatalf("databases created = %v, want [orders]", got)
	}
}

// TestTenantTransferStore_EmptyDefaultDatabaseNotExported proves a tenant
// that never wrote its default database exports only its catalogued ones.
func TestTenantTransferStore_EmptyDefaultDatabaseNotExported(t *testing.T) {
	srcViews := newFakeDatabaseViews()
	putThroughView(t, srcViews, "acme", "orders", map[string]string{"o/1": "widget"})
	exported, err := exportAcmeViews(t, srcViews, "orders")
	if err != nil {
		t.Fatalf("ExportTenantBundle: %v", err)
	}
	if got := exported.Databases; len(got) != 1 || got[0] != "orders" {
		t.Fatalf("exported databases = %v, want [orders]", got)
	}
}

// TestTenantTransferStore_DefaultDatabaseRefusedOnRaft proves a bundle
// carrying the tenant's default database is refused on the raft rung,
// where every database is its own shard and none is placed under the
// default's empty name, and that the refusal leaves no tenant behind.
func TestTenantTransferStore_DefaultDatabaseRefusedOnRaft(t *testing.T) {
	ctx := context.Background()
	srcViews := newFakeDatabaseViews()
	putThroughView(t, srcViews, "acme", "", map[string]string{"k": "v"})
	putThroughView(t, srcViews, "acme", "orders", map[string]string{"o/1": "widget"})
	exported, err := exportAcmeViews(t, srcViews, "orders")
	if err != nil {
		t.Fatalf("ExportTenantBundle: %v", err)
	}

	dstViews := newFakeDatabaseViews()
	dstViews.raft["acme"] = true
	dstMgr := newTransferManager(t)
	dstTenants := undoingTransferTenants{newFakeTransferTenants()}
	importer := newTenantExportService(t)
	provisioned := &recordingProvisioner{mgr: dstMgr}
	dstStore := NewTenantTransferStore(dstMgr, dstTenants, fakeTransferOnboarding(dstTenants),
		WithTenantDatabaseProvisioner(func() TenantDatabaseProvisioner { return provisioned }))
	dstStore.SetDatabaseViews(dstViews)
	SetTenantTransferStore(importer, dstStore, dstStore)
	_, err = importer.ImportTenantBundle(ctx, ImportTenantOptions{Bundle: exported.Bundle, Isolation: tenant.IsolationRaft, FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin", BarrierAutoUnseal: true}})
	var refused *TenantDatabaseDefaultUnsupportedError
	if !errors.As(err, &refused) {
		t.Fatalf("ImportTenantBundle err = %v, want *TenantDatabaseDefaultUnsupportedError", err)
	}
	if _, err := dstTenants.GetTenant(ctx, "acme"); err == nil {
		t.Fatal("the refused import left tenant acme behind")
	}
	if names, _ := dstMgr.TenantDatabases(ctx, "acme"); len(names) != 0 {
		t.Fatalf("the refused import left databases %v behind", names)
	}
}

// engineContentViews adds index and time-series engines to the fake
// views, holding the named indexes and metrics for every database.
type engineContentViews struct {
	*fakeDatabaseViews
	indexes []string
	metrics []string
}

func (v engineContentViews) IndexService(string, string) (IndexServicer, error) {
	return listedIndexes{names: v.indexes}, nil
}

func (v engineContentViews) TimeSeriesService(string, string) (TimeSeriesServicer, error) {
	if v.metrics == nil {
		return nil, &CapabilityUnsupportedError{Message: "timeseries: not implemented on this server"}
	}
	return listedMetrics{names: v.metrics}, nil
}

type listedIndexes struct {
	IndexServicer
	names []string
}

func (l listedIndexes) ListIndexes(context.Context) ([]string, error) { return l.names, nil }

type listedMetrics struct {
	TimeSeriesServicer
	names []string
}

func (l listedMetrics) ListMetricsWithConsistency(context.Context, string, int, consistency.ReadOptions) ([]string, error) {
	return l.names, nil
}

// TestTenantTransferStore_RefusesEngineContent proves a database holding
// secondary indexes or time-series points, which live outside the
// namespace a snapshot reads, is refused with a typed error before any
// bundle is made, and that engines holding nothing, or not served, let
// the export through.
func TestTenantTransferStore_RefusesEngineContent(t *testing.T) {
	for _, tc := range []struct {
		name             string
		indexes, metrics []string
		refused          string
	}{
		{name: "index", indexes: []string{"by_email"}, refused: "secondary indexes"},
		{name: "time series", metrics: []string{"cpu"}, refused: "time-series points"},
		{name: "empty engines", metrics: []string{}},
		{name: "no time series engine"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			views := newFakeDatabaseViews()
			putThroughView(t, views, "acme", "orders", map[string]string{"o/1": "widget"})
			res, err := exportAcmeViews(t, engineContentViews{fakeDatabaseViews: views, indexes: tc.indexes, metrics: tc.metrics}, "orders")
			if tc.refused == "" {
				if err != nil {
					t.Fatalf("ExportTenantBundle: %v", err)
				}
				return
			}
			var refused *TenantDatabaseEngineContentError
			if !errors.As(err, &refused) || refused.Content != tc.refused || refused.Database != "orders" {
				t.Fatalf("ExportTenantBundle = %v, want *TenantDatabaseEngineContentError for %s", err, tc.refused)
			}
			if res != nil {
				t.Fatal("a refused export returned a bundle")
			}
		})
	}
}

// importAdminRequest names an imported tenant's first admin by a fresh CSR.
func importAdminRequest(t *testing.T) *OnboardTenantRequest {
	t.Helper()
	_, csrPEM, err := certtest.NewCSR("imported-admin")
	if err != nil {
		t.Fatal(err)
	}
	return &OnboardTenantRequest{AdminUsername: "admin", AdminCSRPEM: csrPEM}
}

var errInjectedCreate = errors.New("injected database create failure")

// failOnceProvisioner creates through the manager, records the importing
// tenant's status at each create, and fails the first create of failOn.
type failOnceProvisioner struct {
	recordingProvisioner
	tenants  TenantTransferTenants
	failOn   string
	failed   bool
	statuses []tenant.Status
}

func (p *failOnceProvisioner) CreateForTenant(ctx context.Context, cfg database.DatabaseConfig) (*database.DatabaseInfo, error) {
	if info, err := p.tenants.GetTenant(ctx, "acme"); err == nil {
		p.statuses = append(p.statuses, info.Status)
	}
	if cfg.Name == p.failOn && !p.failed {
		p.failed = true
		return nil, errInjectedCreate
	}
	return p.recordingProvisioner.CreateForTenant(ctx, cfg)
}

// TestTenantTransferStore_FailedImportRetries fails an import's second
// database restore: the tenant stayed provisioning while its databases
// were written, the rollback drops only the database the import created
// and undoes the tenant create, and the same bundle then imports.
func TestTenantTransferStore_FailedImportRetries(t *testing.T) {
	ctx := context.Background()
	deps := newOnboardingDeps(t)
	bundle, _, _ := importTransferFixture(t, deps)

	dstMgr := newTransferManager(t)
	prov := &failOnceProvisioner{recordingProvisioner: recordingProvisioner{mgr: dstMgr}, tenants: deps.Tenants, failOn: "users"}
	onboarding := NewTenantOnboardingService(deps)
	importer := newTenantExportService(t)
	dstStore := NewTenantTransferStore(dstMgr, deps.Tenants, withBackendViews(dstMgr),
		WithTenantImportOnboarding(func() TenantOnboardingServicer { return onboarding }),
		WithTenantDatabaseProvisioner(func() TenantDatabaseProvisioner { return prov }))
	SetTenantTransferStore(importer, dstStore, dstStore)
	opts := ImportTenantOptions{Bundle: bundle, Isolation: tenant.IsolationPrefix, FirstAdmin: importAdminRequest(t)}

	_, err := importer.ImportTenantBundle(ctx, opts)
	if !errors.Is(err, errInjectedCreate) {
		t.Fatalf("ImportTenantBundle = %v, want the injected create failure", err)
	}
	var importErr *TenantImportError
	if !errors.As(err, &importErr) || importErr.Database != "users" {
		t.Fatalf("ImportTenantBundle = %v, want a TenantImportError naming users", err)
	}
	for i, st := range prov.statuses {
		if st != tenant.StatusProvisioning {
			t.Fatalf("restore %d saw the tenant %q, want it provisioning until every restore commits", i, st)
		}
	}
	if len(prov.statuses) != 2 {
		t.Fatalf("restores seen = %d, want 2", len(prov.statuses))
	}
	if len(prov.dropped) != 1 || prov.dropped[0] != "orders" {
		t.Fatalf("dropped = %v, want only the database the import created", prov.dropped)
	}
	if _, err := deps.Tenants.GetTenant(ctx, "acme"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("tenant left behind (err=%v)", err)
	}
	if names, _ := dstMgr.TenantDatabases(ctx, "acme"); len(names) != 0 {
		t.Fatalf("databases left behind: %v", names)
	}

	opts.FirstAdmin = importAdminRequest(t)
	imported, err := importer.ImportTenantBundle(ctx, opts)
	if err != nil {
		t.Fatalf("second ImportTenantBundle: %v", err)
	}
	if imported.TenantID != "acme" {
		t.Fatalf("imported = %+v", imported)
	}
	info, err := deps.Tenants.GetTenant(ctx, "acme")
	if err != nil || info.Status != tenant.StatusActive {
		t.Fatalf("imported tenant = %+v (%v), want active", info, err)
	}
	names, _ := dstMgr.TenantDatabases(ctx, "acme")
	sort.Strings(names)
	if len(names) != 2 || names[0] != "orders" || names[1] != "users" {
		t.Fatalf("imported databases = %v, want [orders users]", names)
	}
	if got := readTransferDatabase(t, dstMgr, "acme", "users"); got["u/alice"] != "admin" {
		t.Fatalf("users = %v, want the bundle's pair", got)
	}
}

// TestTenantTransferStore_ImportRefusesWithoutUndo refuses an import, before
// any tenant is created, on a tenant service that cannot undo a create: a
// rollback would otherwise have to delete the tenant, which retires its ID.
func TestTenantTransferStore_ImportRefusesWithoutUndo(t *testing.T) {
	ctx := context.Background()
	srcMgr := newTransferManager(t)
	seedTransferDatabase(t, srcMgr, "acme", "orders", map[string]string{"o/1": "widget"})
	srcTenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix})
	exporter := newTenantExportService(t)
	srcStore := NewTenantTransferStore(srcMgr, srcTenants, withBackendViews(srcMgr))
	SetTenantTransferStore(exporter, srcStore, srcStore)
	exported, err := exporter.ExportTenantBundle(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE6)})
	if err != nil {
		t.Fatalf("ExportTenantBundle: %v", err)
	}

	dstMgr := newTransferManager(t)
	dstTenants := newFakeTransferTenants()
	onboarded := false
	importer := newTenantExportService(t)
	dstStore := NewTenantTransferStore(dstMgr, dstTenants, withBackendViews(dstMgr),
		WithTenantImportOnboarding(func() TenantOnboardingServicer {
			return onboardingFunc(func(context.Context, *OnboardTenantRequest) (*OnboardTenantResult, error) {
				onboarded = true
				return nil, errors.New("onboarding must not run")
			})
		}))
	SetTenantTransferStore(importer, dstStore, dstStore)
	_, err = importer.ImportTenantBundle(ctx, ImportTenantOptions{Bundle: exported.Bundle, Isolation: tenant.IsolationPrefix, FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin"}})
	var undo *TenantImportUndoUnavailableError
	if !errors.As(err, &undo) {
		t.Fatalf("ImportTenantBundle = %v, want a TenantImportUndoUnavailableError", err)
	}
	if onboarded || len(dstTenants.deleted) != 0 {
		t.Fatalf("onboarded=%t deleted=%v, want nothing created and nothing deleted", onboarded, dstTenants.deleted)
	}
}

// TestTenantTransferStore_RefusesSelfManagedDedicatedImport refuses, before
// any tenant is created, an import onto a dedicated rung whose barrier
// would be self-managed: that barrier is created sealed and uninitialised,
// so nothing could be restored into it until its admin initialises it. The
// refusal names the staged import such a tenant needs.
func TestTenantTransferStore_RefusesSelfManagedDedicatedImport(t *testing.T) {
	ctx := context.Background()
	srcMgr := newTransferManager(t)
	seedTransferDatabase(t, srcMgr, "acme", "orders", map[string]string{"o/1": "widget"})
	srcTenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix})
	exporter := newTenantExportService(t)
	srcStore := NewTenantTransferStore(srcMgr, srcTenants, withBackendViews(srcMgr))
	SetTenantTransferStore(exporter, srcStore, srcStore)
	exported, err := exporter.ExportTenantBundle(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE7)})
	if err != nil {
		t.Fatalf("ExportTenantBundle: %v", err)
	}

	for _, iso := range []tenant.IsolationType{tenant.IsolationBarrier, tenant.IsolationVolume, tenant.IsolationRaft} {
		t.Run(string(iso), func(t *testing.T) {
			dstMgr := newTransferManager(t)
			dstTenants := undoingTransferTenants{newFakeTransferTenants()}
			onboarded := 0
			importer := newTenantExportService(t)
			base := fakeTransferOnboarding(dstTenants)
			dstStore := NewTenantTransferStore(dstMgr, dstTenants, withBackendViews(dstMgr), base)
			inner := dstStore.onboarding
			dstStore.onboarding = func() TenantOnboardingServicer {
				return onboardingFunc(func(ctx context.Context, req *OnboardTenantRequest) (*OnboardTenantResult, error) {
					onboarded++
					return inner().OnboardTenant(ctx, req)
				})
			}
			SetTenantTransferStore(importer, dstStore, dstStore)

			_, err := importer.ImportTenantBundle(ctx, ImportTenantOptions{Bundle: exported.Bundle, Isolation: iso,
				FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin"}})
			var selfManaged *TenantImportSelfManagedBarrierError
			if !errors.As(err, &selfManaged) || selfManaged.TenantID != "acme" || selfManaged.Isolation != iso {
				t.Fatalf("ImportTenantBundle = %v, want a TenantImportSelfManagedBarrierError for %s", err, iso)
			}
			if !strings.Contains(err.Error(), "staged import") {
				t.Fatalf("refusal %q does not name the staged import", err)
			}
			if onboarded != 0 {
				t.Fatalf("onboarding ran %d times, want the refusal before any create", onboarded)
			}
			if _, err := dstTenants.GetTenant(ctx, "acme"); !errors.Is(err, tenant.ErrTenantNotFound) {
				t.Fatalf("tenant created (err=%v)", err)
			}

			// With a system-managed barrier the same bundle imports.
			if _, err := importer.ImportTenantBundle(ctx, ImportTenantOptions{Bundle: exported.Bundle, Isolation: iso,
				FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin", BarrierAutoUnseal: true}}); err != nil {
				t.Fatalf("auto-unseal ImportTenantBundle: %v", err)
			}
			if onboarded != 1 {
				t.Fatalf("onboarding ran %d times, want 1", onboarded)
			}
		})
	}
}

// backendViews is a TenantDatabaseViews over each database's own backend
// in a manager, for the store tests that seed and read the backend.
type backendViews struct {
	mgr *database.Manager
}

// MVCCService refuses as a node whose state machine is not MVCC does
// (--sm pebble): the store reads and writes through the KV view instead.
func (v backendViews) MVCCService(string, string) (MVCCKVServicer, error) {
	return nil, &MVCCBackendRequiredError{}
}

func (v backendViews) LeaseService(string, string) (LeaseServicer, error) {
	return nil, &MVCCBackendRequiredError{}
}

func (v backendViews) KVService(tenantID, db string) (KVServicer, error) {
	if db == "" {
		// The tenant's default database: never written in these tests.
		return &backendView{db: nil}, nil
	}
	d, err := v.mgr.GetOwned(db, tenantID)
	if err != nil {
		return nil, err
	}
	return &backendView{db: d}, nil
}

// withBackendViews installs backendViews over mgr on the store.
func withBackendViews(mgr *database.Manager) TenantTransferStoreOption {
	return func(s *TenantTransferStore) { s.SetDatabaseViews(backendViews{mgr: mgr}) }
}

type backendView struct {
	MVCCKVServicer
	db *database.Database
}

func (b *backendView) Put(ctx context.Context, key string, value []byte) error {
	return b.db.Backend().Put(ctx, []byte(key), value)
}

func (b *backendView) Get(ctx context.Context, key string) ([]byte, error) {
	v, err := b.db.Backend().Get(ctx, []byte(key))
	if err != nil || v == nil {
		return nil, &KeyNotFoundError{Key: key}
	}
	return v, nil
}

func (b *backendView) ListAll(ctx context.Context, prefix string) ([]string, error) {
	if b.db == nil {
		return nil, nil
	}
	kvs, err := b.db.Backend().Range(ctx, []byte{}, nil, 0)
	if err != nil {
		return nil, err
	}
	var keys []string
	for _, kv := range kvs {
		if strings.HasPrefix(string(kv.Key), prefix) {
			keys = append(keys, string(kv.Key))
		}
	}
	sort.Strings(keys)
	return keys, nil
}

func TestTenantTransferStore_RefusesWithoutViews(t *testing.T) {
	ctx := context.Background()
	mgr := newTransferManager(t)
	seedTransferDatabase(t, mgr, "acme", "orders", map[string]string{"k": "v"})
	store := NewTenantTransferStore(mgr, newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix}))
	var refused *TenantTransferViewsNotInstalledError
	if _, err := store.SnapshotTenantDatabase(ctx, "acme", "orders"); !errors.As(err, &refused) {
		t.Fatalf("SnapshotTenantDatabase err = %v, want *TenantTransferViewsNotInstalledError", err)
	}
	empty, err := encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{Backend: database.BackendMemory}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.RestoreTenantDatabase(ctx, "acme", "fresh", empty); !errors.As(err, &refused) {
		t.Fatalf("RestoreTenantDatabase err = %v, want *TenantTransferViewsNotInstalledError", err)
	}
	if names, _ := mgr.TenantDatabases(ctx, "acme"); len(names) != 1 {
		t.Fatalf("a refused restore created a database: %v", names)
	}
}

// vanishingView lists a key its Get then reports missing: a delete
// between the listing and the read.
type vanishingView struct{ backendView }

func (v *vanishingView) ListAll(context.Context, string) ([]string, error) {
	return []string{"a", "gone"}, nil
}

func (v *vanishingView) Get(_ context.Context, key string) ([]byte, error) {
	if key == "gone" {
		return nil, &KeyNotFoundError{Key: key}
	}
	return []byte("1"), nil
}

type vanishingViews struct{}

func (vanishingViews) MVCCService(string, string) (MVCCKVServicer, error) {
	return nil, &MVCCBackendRequiredError{}
}

func (vanishingViews) LeaseService(string, string) (LeaseServicer, error) {
	return nil, &MVCCBackendRequiredError{}
}

func (vanishingViews) KVService(string, string) (KVServicer, error) {
	return &vanishingView{}, nil
}

func TestTenantTransferStore_KeyDeletedDuringSnapshotIsAnError(t *testing.T) {
	mgr := newTransferManager(t)
	seedTransferDatabase(t, mgr, "acme", "orders", nil)
	store := NewTenantTransferStore(mgr, newFakeTransferTenants())
	store.SetDatabaseViews(vanishingViews{})
	_, err := store.SnapshotTenantDatabase(context.Background(), "acme", "orders")
	var changed *TenantDatabaseChangedError
	if !errors.As(err, &changed) {
		t.Fatalf("err = %v, want *TenantDatabaseChangedError", err)
	}
}

// snapshotThroughFake reads acme/orders from views after seed puts its
// pairs through the database's view.
func snapshotThroughFake(t *testing.T, views *fakeDatabaseViews, seed func(view *fakeDatabaseView)) ([]byte, error) {
	t.Helper()
	mgr := newTransferManager(t)
	seedTransferDatabase(t, mgr, "acme", "orders", nil)
	store := NewTenantTransferStore(mgr, newFakeTransferTenants())
	store.SetDatabaseViews(views)
	seed(views.view("acme", "orders"))
	return store.SnapshotTenantDatabase(context.Background(), "acme", "orders")
}

// TestTenantTransferStore_SnapshotIsOnePointInTime updates two keys
// together while the snapshot is being read: the snapshot holds both old
// values, never one old and one new.
func TestTenantTransferStore_SnapshotIsOnePointInTime(t *testing.T) {
	ctx := context.Background()
	views := newFakeDatabaseViews()
	data, err := snapshotThroughFake(t, views, func(view *fakeDatabaseView) {
		for _, k := range []string{"a", "b"} {
			if err := view.Put(ctx, k, []byte("old")); err != nil {
				t.Fatal(err)
			}
		}
		views.onRevision = func() {
			for _, k := range []string{"a", "b"} {
				if err := view.Put(ctx, k, []byte("new")); err != nil {
					t.Error(err)
				}
			}
		}
	})
	if err != nil {
		t.Fatalf("SnapshotTenantDatabase: %v", err)
	}
	_, pairs, err := decodeTenantDatabaseSnapshot(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(pairs) != 2 || string(pairs[0].Value) != "old" || string(pairs[1].Value) != "old" {
		t.Fatalf("snapshot = %+v, want both keys at their old value", pairs)
	}
}

// TestTenantTransferStore_SnapshotOfCompactedRevisionFails fails the
// export when its pinned revision is compacted under the read.
func TestTenantTransferStore_SnapshotOfCompactedRevisionFails(t *testing.T) {
	views := newFakeDatabaseViews()
	_, err := snapshotThroughFake(t, views, func(view *fakeDatabaseView) {
		if err := view.Put(context.Background(), "a", []byte("1")); err != nil {
			t.Fatal(err)
		}
		views.onRevision = func() {
			views.mu.Lock()
			views.compacted = views.rev + 1
			views.mu.Unlock()
		}
	})
	var compacted *RevisionCompactedError
	if !errors.As(err, &compacted) {
		t.Fatalf("err = %v, want *RevisionCompactedError", err)
	}
}

// TestTenantTransferStore_ImportedLeasedKeyExpires exports a key attached
// to a lease and imports it: the imported key is attached to a lease with
// the TTL it had left, and is gone once that lease expires. A key with
// no lease is still there.
func TestTenantTransferStore_ImportedLeasedKeyExpires(t *testing.T) {
	ctx := context.Background()
	src := newFakeDatabaseViews()
	data, err := snapshotThroughFake(t, src, func(view *fakeDatabaseView) {
		l, err := fakeLeases{views: src}.Grant(ctx, 45)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := view.PutWithLease(ctx, "session", []byte("s"), l.ID); err != nil {
			t.Fatal(err)
		}
		if err := view.Put(ctx, "durable", []byte("d")); err != nil {
			t.Fatal(err)
		}
	})
	if err != nil {
		t.Fatalf("SnapshotTenantDatabase: %v", err)
	}

	dst := newFakeDatabaseViews()
	dstMgr := newTransferManager(t)
	tenants := undoingTransferTenants{newFakeTransferTenants()}
	store := NewTenantTransferStore(dstMgr, tenants, fakeTransferOnboarding(tenants))
	store.SetDatabaseViews(dst)
	if _, err := store.CreateImportedTenant(ctx, "acme", "Acme", tenant.IsolationPrefix, &OnboardTenantRequest{AdminUsername: "admin"}, nil); err != nil {
		t.Fatalf("CreateImportedTenant: %v", err)
	}
	if err := store.RestoreTenantDatabase(ctx, "acme", "orders", data); err != nil {
		t.Fatalf("RestoreTenantDatabase: %v", err)
	}
	view := dst.view("acme", "orders")
	kvs, _, _, err := view.Range(ctx, []byte("session"), nil)
	if err != nil || len(kvs) != 1 || kvs[0].LeaseID == 0 {
		t.Fatalf("imported leased key = %+v, %v; want one key attached to a lease", kvs, err)
	}
	if l, err := (fakeLeases{views: dst}).TimeToLive(ctx, kvs[0].LeaseID); err != nil || l.RemainingTTL != 45 {
		t.Fatalf("imported lease = %+v, %v; want 45s remaining", l, err)
	}
	dst.expire(kvs[0].LeaseID)
	if _, err := view.Get(ctx, "session"); err == nil {
		t.Fatal("the imported leased key outlived its lease")
	}
	if v, err := view.Get(ctx, "durable"); err != nil || string(v) != "d" {
		t.Fatalf("unleased key = %q, %v", v, err)
	}
}

// TestTenantTransferStore_KVOnlyViewRoundTrip exports and imports through
// a node whose state machine is not MVCC (--sm pebble): the store reads
// and writes through the KV view.
func TestTenantTransferStore_KVOnlyViewRoundTrip(t *testing.T) {
	ctx := context.Background()
	srcMgr := newTransferManager(t)
	seedTransferDatabase(t, srcMgr, "acme", "orders", map[string]string{"k1": "v1", "k2": "v2"})
	src := NewTenantTransferStore(srcMgr, newFakeTransferTenants(), withBackendViews(srcMgr))
	data, err := src.SnapshotTenantDatabase(ctx, "acme", "orders")
	if err != nil {
		t.Fatalf("SnapshotTenantDatabase: %v", err)
	}
	dstMgr := newTransferManager(t)
	tenants := undoingTransferTenants{newFakeTransferTenants()}
	dst := NewTenantTransferStore(dstMgr, tenants, withBackendViews(dstMgr), fakeTransferOnboarding(tenants))
	if _, err := dst.CreateImportedTenant(ctx, "acme", "Acme", tenant.IsolationPrefix, &OnboardTenantRequest{AdminUsername: "admin"}, nil); err != nil {
		t.Fatalf("CreateImportedTenant: %v", err)
	}
	if err := dst.RestoreTenantDatabase(ctx, "acme", "orders", data); err != nil {
		t.Fatalf("RestoreTenantDatabase: %v", err)
	}
	d, err := dstMgr.GetOwned("orders", "acme")
	if err != nil {
		t.Fatal(err)
	}
	for k, want := range map[string]string{"k1": "v1", "k2": "v2"} {
		if v, err := d.Backend().Get(ctx, []byte(k)); err != nil || string(v) != want {
			t.Fatalf("%s = %q, %v; want %q", k, v, err, want)
		}
	}
}
