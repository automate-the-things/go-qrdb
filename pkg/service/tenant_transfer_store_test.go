// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/bootstrap"
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/firstboot"
	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/lock"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantadmin"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

var errTransferTest = errors.New("test: refused")

// countingDatabaseViews serves each database from a state machine of its own,
// and the default database from the system group. It counts the views it
// hands out: zero means that a tenant's data was not reached.
type countingDatabaseViews struct {
	resolved atomic.Int32
	system   *lateApplyHost

	mu     sync.Mutex
	groups map[string]*lateApplyHost
	// unenforced makes the groups opened from now on run without guards.
	unenforced bool

	// Hooks of a test; each may be nil.
	onRevision func()                   // after a snapshot pinned its revision
	onRange    func(page int)           // after a snapshot read a page
	beforePut  func(db, k string) error // before a restore writes a pair
	mvccErr    error                    // the answer for every MVCC view
	kvErr      error                    // the answer for every KV view

	// What the other engines hold. A nil list is an engine the node does
	// not serve, but an index service is always there.
	indexes    []string
	metrics    []string
	namespaces []string
	engineErr  error

	// sealed holds the tenants whose barrier is sealed. Like a node's, every
	// view of such a tenant is refused before the database is looked at.
	sealed sync.Map
}

// refused is the answer for every view of a sealed tenant.
func (v *countingDatabaseViews) refused(tenantID string) error {
	if _, sealed := v.sealed.Load(tenantID); sealed {
		return &BarrierSealedError{TenantID: tenantID}
	}
	return nil
}

func newCountingDatabaseViews(system *lateApplyHost) *countingDatabaseViews {
	return &countingDatabaseViews{system: system, groups: map[string]*lateApplyHost{}}
}

func (v *countingDatabaseViews) host(tenantID, db string) *lateApplyHost {
	v.resolved.Add(1)
	if db == "" {
		return v.system
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	key := tenantID + "/" + db
	if v.groups[key] == nil {
		v.groups[key] = newTransferGroup()
		v.groups[key].unenforced = v.unenforced
	}
	return v.groups[key]
}

// newTransferGroup is a data group that keeps revisions and leases. The
// machine is the real one; the two stores behind it are the test's, since
// pkg/mvcc and pkg/store import this package.
func newTransferGroup() *lateApplyHost {
	ctx := context.Background()
	m := statemachine.NewFastStateMachine(1, 1, memory.NewStorage(),
		statemachine.WithMVCCStore(&revisionedStore{history: map[string][]*KeyValue{}}),
		statemachine.WithLeaseManager(&grantedLeases{leases: map[int64]int64{}}))
	return newLateApplyHost(groupMachine{
		update: func(e []sm.Entry, r []sm.Result) error { return m.Update(ctx, e, r) },
		lookup: func(q interface{}) (interface{}, error) { return m.Lookup(ctx, q) },
	})
}

// revisionedStore keeps every version of every key. A version without a
// value is a delete.
type revisionedStore struct {
	mu      sync.Mutex
	rev     int64
	history map[string][]*KeyValue
}

func (r *revisionedStore) Put(key, value []byte, leaseID int64, revision uint64) (interface{}, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.rev = int64(revision)
	kv := &KeyValue{Key: bytes.Clone(key), Value: append([]byte{}, value...), ModRevision: r.rev, LeaseID: leaseID}
	r.history[string(key)] = append(r.history[string(key)], kv)
	return kv, nil
}

func (r *revisionedStore) Delete(key []byte, revision uint64) (interface{}, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.rev = int64(revision)
	r.history[string(key)] = append(r.history[string(key)], &KeyValue{Key: bytes.Clone(key), ModRevision: r.rev})
	return nil, nil
}

// at returns the key as of the revision, or nil. The caller holds r.mu.
func (r *revisionedStore) at(key string, revision int64) *KeyValue {
	for _, kv := range slices.Backward(r.history[key]) {
		if kv.ModRevision <= revision {
			if kv.Value == nil {
				return nil
			}
			found := *kv
			return &found
		}
	}
	return nil
}

func (r *revisionedStore) Range(start, end []byte, revision, limit int64, countOnly, keysOnly bool) (interface{}, int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if revision == 0 {
		revision = r.rev
	}
	if end == nil && !countOnly {
		kv := r.at(string(start), revision)
		if kv == nil {
			return nil, r.rev, &KeyNotFoundError{Key: string(start)}
		}
		return kv, r.rev, nil
	}
	res := &MVCCRangeResult{Revision: r.rev}
	for _, key := range slices.Sorted(maps.Keys(r.history)) {
		if key < string(start) || (end != nil && key >= string(end)) {
			continue
		}
		kv := r.at(key, revision)
		if kv == nil {
			continue
		}
		res.Count++
		if countOnly || (limit > 0 && res.Count > limit) {
			continue
		}
		if keysOnly {
			kv.Value = nil
		}
		res.KeyValues = append(res.KeyValues, kv)
	}
	return res, r.rev, nil
}

func (*revisionedStore) Transaction([]statemachine.MVCCCompare, []statemachine.MVCCOp, []statemachine.MVCCOp) (bool, int64, interface{}, error) {
	return false, 0, nil, errors.ErrUnsupported
}

func (*revisionedStore) ScanChanges(int64, int64, []byte, int64) (interface{}, error) {
	return nil, errors.ErrUnsupported
}

// grantedLeases holds each lease's granted time to live. No time passes.
type grantedLeases struct {
	mu     sync.Mutex
	last   int64
	leases map[int64]int64
}

func (g *grantedLeases) Grant(ttl int64) (int64, int64, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.last++
	g.leases[g.last] = ttl
	return g.last, ttl, nil
}

func (g *grantedLeases) Revoke(id int64) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.leases, id)
	return nil
}

func (g *grantedLeases) KeepAlive(id int64) (int64, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.leases[id], nil
}

func (g *grantedLeases) TimeToLive(id int64) (interface{}, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	ttl, ok := g.leases[id]
	if !ok {
		return nil, &LeaseNotFoundError{LeaseID: id}
	}
	return &Lease{ID: id, TTL: ttl, GrantedTTL: ttl, RemainingTTL: ttl}, nil
}

func (g *grantedLeases) Leases() (interface{}, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	var all []*Lease
	for _, id := range slices.Sorted(maps.Keys(g.leases)) {
		all = append(all, &Lease{ID: id, TTL: g.leases[id], GrantedTTL: g.leases[id], RemainingTTL: g.leases[id]})
	}
	return all, nil
}

func (v *countingDatabaseViews) KVService(tenantID, db string) (KVServicer, error) {
	if err := v.refused(tenantID); err != nil {
		return nil, err
	}
	if v.kvErr != nil {
		return nil, v.kvErr
	}
	return NewKVService(v.host(tenantID, db), 1), nil
}

func (v *countingDatabaseViews) MVCCService(tenantID, db string) (MVCCKVServicer, error) {
	if err := v.refused(tenantID); err != nil {
		return nil, err
	}
	if v.mvccErr != nil {
		return nil, v.mvccErr
	}
	return &hookedMVCC{MVCCKVServicer: NewMVCCKVService(v.host(tenantID, db), 1), views: v, db: db}, nil
}

func (v *countingDatabaseViews) LeaseService(tenantID, db string) (LeaseServicer, error) {
	if err := v.refused(tenantID); err != nil {
		return nil, err
	}
	return NewLeaseService(v.host(tenantID, db), 1), nil
}

func (v *countingDatabaseViews) IndexService(tenantID, _ string) (IndexServicer, error) {
	if err := v.refused(tenantID); err != nil {
		return nil, err
	}
	return listedIndexes{names: v.indexes, err: v.engineErr}, nil
}

func (v *countingDatabaseViews) TimeSeriesService(tenantID, _ string) (TimeSeriesServicer, error) {
	if err := v.refused(tenantID); err != nil {
		return nil, err
	}
	if v.metrics == nil {
		return nil, &CapabilityUnsupportedError{Message: "time series: not served"}
	}
	return listedMetrics{names: v.metrics}, nil
}

func (v *countingDatabaseViews) VectorService(tenantID, _ string) (VectorServicer, error) {
	if err := v.refused(tenantID); err != nil {
		return nil, err
	}
	if v.namespaces == nil {
		return nil, &SubsystemNotConfiguredError{Subsystem: "vector"}
	}
	return listedNamespaces{names: v.namespaces}, nil
}

type listedIndexes struct {
	IndexServicer
	names []string
	err   error
}

func (l listedIndexes) ListIndexes(context.Context) ([]string, error) { return l.names, l.err }

type listedMetrics struct {
	TimeSeriesServicer
	names []string
}

func (l listedMetrics) ListMetricsWithConsistency(context.Context, string, int, consistency.ReadOptions) ([]string, error) {
	return l.names, nil
}

type listedNamespaces struct {
	VectorServicer
	names []string
}

func (l listedNamespaces) ListNamespaces(context.Context, *ListNamespacesRequest) (*ListNamespacesResponse, error) {
	return &ListNamespacesResponse{TotalCount: len(l.names)}, nil
}

type listedLogs struct {
	LogService
	ids []vlog.LogID
	err error
}

func (l listedLogs) ListLogs(context.Context, *ListLogsRequest) (*ListLogsResponse, error) {
	return &ListLogsResponse{Logs: l.ids}, l.err
}

// hookedMVCC runs its views' hooks around the calls a transfer makes.
type hookedMVCC struct {
	MVCCKVServicer
	views *countingDatabaseViews
	db    string
	pages int
}

func (m *hookedMVCC) CurrentRevision(ctx context.Context) (int64, error) {
	rev, err := m.MVCCKVServicer.CurrentRevision(ctx)
	if m.views.onRevision != nil {
		m.views.onRevision()
	}
	return rev, err
}

func (m *hookedMVCC) Range(ctx context.Context, start, end []byte, opts ...RangeOption) ([]*KeyValue, int64, int64, error) {
	kvs, count, rev, err := m.MVCCKVServicer.Range(ctx, start, end, opts...)
	m.pages++
	if m.views.onRange != nil {
		m.views.onRange(m.pages)
	}
	return kvs, count, rev, err
}

func (m *hookedMVCC) Put(ctx context.Context, key string, value []byte) error {
	if m.views.beforePut != nil {
		if err := m.views.beforePut(m.db, key); err != nil {
			return err
		}
	}
	return m.MVCCKVServicer.Put(ctx, key, value)
}

// transferDatabases is a database manager with hooks, and with databases a
// test makes up.
type transferDatabases struct {
	*database.Manager
	made     map[string]*database.Database
	lookups  int
	onLookup func(lookup int)
	onCreate func(cfg database.DatabaseConfig) error
}

func (d *transferDatabases) GetOwned(name, tenantID string) (*database.Database, error) {
	d.lookups++
	if d.onLookup != nil {
		d.onLookup(d.lookups)
	}
	if db, ok := d.made[name]; ok {
		return db, nil
	}
	return d.Manager.GetOwned(name, tenantID)
}

// transferTenants is a tenant service with hooks and a cluster floor.
type transferTenants struct {
	tenant.TenantServicer
	floor    tenant.ClusterIsolationPolicy
	floorErr error
	info     *tenant.TenantInfo // answered in place of the record

	afterCheck   func() // once, after an id was found free
	beforeCreate func() // once, before a create reaches the service
}

func (s *transferTenants) ClusterIsolationPolicy(context.Context) (tenant.ClusterIsolationPolicy, error) {
	return s.floor, s.floorErr
}

func (s *transferTenants) ProvisionCleanupRefused(ctx context.Context, id string) error {
	return s.TenantServicer.(interface {
		ProvisionCleanupRefused(ctx context.Context, id string) error
	}).ProvisionCleanupRefused(ctx, id)
}

func (s *transferTenants) UndoCreateTenant(ctx context.Context, id string) error {
	return s.TenantServicer.(tenant.CreateUndoer).UndoCreateTenant(ctx, id)
}

func (s *transferTenants) GetTenant(ctx context.Context, id string) (*tenant.TenantInfo, error) {
	if s.info != nil && s.info.ID == id {
		return s.info, nil
	}
	info, err := s.TenantServicer.GetTenant(ctx, id)
	if hook := s.afterCheck; hook != nil && errors.Is(err, tenant.ErrTenantNotFound) {
		s.afterCheck = nil
		hook()
	}
	return info, err
}

func (s *transferTenants) CreateTenant(ctx context.Context, id, name string, iso tenant.IsolationType, opts ...tenant.CreateTenantOption) (*tenant.TenantInfo, error) {
	if hook := s.beforeCreate; hook != nil {
		s.beforeCreate = nil
		hook()
	}
	return s.TenantServicer.CreateTenant(ctx, id, name, iso, opts...)
}

// transferNode is one node: a tenant service, a database manager with its
// catalog, an onboarding service, and one state machine per data group.
type transferNode struct {
	store     *TenantTransferStore
	tenants   *transferTenants
	databases *transferDatabases
	views     *countingDatabaseViews
	system    *KVService
	catalog   *kvstoretest.GuardedMemoryStore
	deps      TenantOnboardingDeps
}

// transferReclaimer is the data plane of a node as its database manager sees
// it. With one attached every database created has an incarnation of its own,
// as on a serving node. The drops in these tests reclaim nothing: what a drop
// deletes is not what they are about.
type transferReclaimer struct{}

func (transferReclaimer) ReclaimDatabaseKeyspace(context.Context, string, string, string, string) error {
	return nil
}

func (transferReclaimer) FenceDatabaseKeyspace(context.Context, string, string, string, string) error {
	return nil
}

func (transferReclaimer) UnfenceDatabaseKeyspace(context.Context, string, string, string, string) error {
	return nil
}

func newTransferNode(t *testing.T) *transferNode {
	t.Helper()
	logger := slog.New(slog.DiscardHandler)
	svc, err := tenant.NewKVTenantService(kvstoretest.NewGuardedMemoryStore(), logger)
	require.NoError(t, err)
	undo, ok := svc.(tenant.UndoWiring)
	require.True(t, ok)
	undo.SetTenantUndoGate(func() error { return nil })
	undo.SetUndoCleanupRoster("node-1", func(context.Context) ([]string, error) { return []string{"node-1"}, nil })

	n := &transferNode{
		tenants: &transferTenants{TenantServicer: svc, floor: tenant.ClusterIsolationPolicyOperatorAccess},
		catalog: kvstoretest.NewGuardedMemoryStore(),
	}
	cat, err := database.NewKVCatalog(n.catalog, nil)
	require.NoError(t, err)
	mgr := database.NewManager(logger, t.TempDir())
	mgr.SetCatalog(cat)
	mgr.SetKeyspaceReclaimer(transferReclaimer{})
	t.Cleanup(func() { _ = mgr.Close() })
	n.databases = &transferDatabases{Manager: mgr, made: map[string]*database.Database{}}

	host := newTransferGroup()
	n.views = newCountingDatabaseViews(host)
	n.system, ok = NewKVService(host, 1).(*KVService)
	require.True(t, ok)

	n.deps = newOnboardingDeps(t)
	n.deps.Tenants = n.tenants
	n.store = &TenantTransferStore{
		Tenants:      n.tenants,
		Databases:    n.databases,
		Catalog:      cat,
		CatalogStore: n.catalog,
		Onboarding:   NewTenantOnboardingService(n.deps),
		Views:        n.views,
		System:       n.system,
	}
	return n
}

func (d *transferDatabases) CreateForTenant(ctx context.Context, cfg database.DatabaseConfig) (*database.Database, error) {
	if d.onCreate != nil {
		if err := d.onCreate(cfg); err != nil {
			return nil, err
		}
	}
	return d.Manager.CreateForTenant(ctx, cfg)
}

// addTenant records an active tenant.
func (n *transferNode) addTenant(t *testing.T, id string) {
	t.Helper()
	_, err := n.store.Onboarding.OnboardTenant(t.Context(), &OnboardTenantRequest{
		ID: id, Name: "Acme", IsolationType: tenant.IsolationPrefix, AdminUsername: "source-admin", AdminCSRPEM: onboardingCSR(t),
	})
	require.NoError(t, err)
}

func (n *transferNode) addDatabase(t *testing.T, tenantID, name string, pairs map[string]string) {
	t.Helper()
	_, err := n.databases.Manager.CreateForTenant(tenant.WithTenantID(t.Context(), tenantID),
		database.DatabaseConfig{Name: name, Backend: database.BackendMemory, Replicas: 3})
	require.NoError(t, err)
	n.put(t, tenantID, name, pairs)
}

func (n *transferNode) mvcc(tenantID, name string) MVCCKVServicer {
	return NewMVCCKVService(n.views.host(tenantID, viewDatabase(name)), 1)
}

func (n *transferNode) put(t *testing.T, tenantID, name string, pairs map[string]string) {
	t.Helper()
	for _, key := range slices.Sorted(maps.Keys(pairs)) {
		require.NoError(t, n.mvcc(tenantID, name).Put(t.Context(), key, []byte(pairs[key])))
		if name == tenant.DefaultDatabase {
			// A node's machine lists the same keys through either service;
			// the test's machine keeps them apart.
			require.NoError(t, n.system.Put(t.Context(), key, []byte(pairs[key])))
		}
	}
}

// putLeased attaches a key to a new lease and returns the lease's id.
func (n *transferNode) putLeased(t *testing.T, tenantID, name, key string, ttl int64) int64 {
	t.Helper()
	l, err := NewLeaseService(n.views.host(tenantID, viewDatabase(name)), 1).Grant(t.Context(), ttl)
	require.NoError(t, err)
	_, err = n.mvcc(tenantID, name).PutWithLease(t.Context(), key, []byte("leased"), l.ID)
	require.NoError(t, err)
	return l.ID
}

// read returns every pair of the database, and the lease of each leased key.
func (n *transferNode) read(t *testing.T, tenantID, name string) (map[string]string, map[string]int64) {
	t.Helper()
	kvs, _, _, err := n.mvcc(tenantID, name).Range(t.Context(), nil, tenantSnapshotKeyEnd)
	require.NoError(t, err)
	pairs, leases := map[string]string{}, map[string]int64{}
	for _, kv := range kvs {
		pairs[string(kv.Key)] = string(kv.Value)
		if kv.LeaseID != 0 {
			leases[string(kv.Key)] = kv.LeaseID
		}
	}
	return pairs, leases
}

func (n *transferNode) stamp(t *testing.T, tenantID string) string {
	t.Helper()
	value, present, err := readMarker(t.Context(), n.system, ProvisionStampKey(tenantID))
	require.NoError(t, err)
	require.True(t, present, "the system group has no stamp")
	return string(value)
}

func importAdmin(t *testing.T) *OnboardTenantRequest {
	t.Helper()
	return &OnboardTenantRequest{AdminUsername: "admin", AdminCSRPEM: onboardingCSR(t)}
}

// importTenant imports acme with the given restore.
func (n *transferNode) importTenant(t *testing.T, restore func(ctx context.Context) error) (*OnboardTenantResult, error) {
	t.Helper()
	return n.store.CreateImportedTenant(t.Context(), "acme", "Acme", tenant.IsolationPrefix, importAdmin(t), restore)
}

// requireNoTenant proves that acme was not recorded and owns nothing.
func (n *transferNode) requireNoTenant(t *testing.T) {
	t.Helper()
	_, err := n.tenants.GetTenant(t.Context(), "acme")
	require.ErrorIs(t, err, tenant.ErrTenantNotFound)
	require.NoError(t, n.tenants.ProvisionCleanupRefused(t.Context(), "acme"), "acme is fenced")
}

func (n *transferNode) requireProvisioning(t *testing.T) {
	t.Helper()
	info, err := n.tenants.GetTenant(t.Context(), "acme")
	require.NoError(t, err)
	require.Equal(t, tenant.StatusProvisioning, info.Status)
	var fenced *tenant.ProvisionCleanupRefusedError
	require.ErrorAs(t, n.tenants.ProvisionCleanupRefused(t.Context(), "acme"), &fenced, "acme lost its fence")
}

func (n *transferNode) requireActive(t *testing.T) {
	t.Helper()
	info, err := n.tenants.GetTenant(t.Context(), "acme")
	require.NoError(t, err)
	require.Equal(t, tenant.StatusActive, info.Status)
	require.NoError(t, n.tenants.ProvisionCleanupRefused(t.Context(), "acme"), "acme is still fenced")
}

func noRestore(context.Context) error { return nil }

func TestTenantTransferStore_ExportImportRoundTrip(t *testing.T) {
	ctx := t.Context()
	src, dst := newTransferNode(t), newTransferNode(t)
	src.addTenant(t, "acme")
	orders := map[string]string{
		"o/1": "widget", "o/2": "", "o/\x00bin": "\x00\xff",
		InternalKeyPrefixSystem + "collections/users": "a collection",
	}
	src.addDatabase(t, "acme", "orders", orders)
	src.putLeased(t, "acme", "orders", "session", 600)
	src.addDatabase(t, "acme", "users", map[string]string{"u/alice": "admin"})
	src.addDatabase(t, "acme", "empty", nil)
	src.put(t, "acme", tenant.DefaultDatabase, map[string]string{"plain": "value"})
	src.addDatabase(t, "other", "secret", map[string]string{"k": "not acme's"})
	// Records about the source's store stay with it.
	src.put(t, "acme", "orders", map[string]string{
		DropFencePrefix + "acme/orders": "incarnation",
		provisionStampPrefix + "acme":   "stamp",
		leaseOwnerPrefix + "7":          "acme/orders",
	})

	signer := newTestTenantBundleSigner(t)
	src.answerTenantKeys(t)
	exported, err := newTenantExportService(t, signer).ExportTenant(ctx, src.store, ExportTenantOptions{
		TenantID: "acme", TenantName: "Acme", Isolation: tenant.IsolationPrefix, KeyRef: writeTenantKeyFile(t, "acme"),
	})
	require.NoError(t, err)
	names := []string{tenant.DefaultDatabase, "empty", "orders", "users"}
	slices.Sort(names)
	require.Equal(t, names, exported.Databases)

	imported, err := newTenantExportService(t, signer).ImportTenant(ctx, dst.store, ImportTenantOptions{
		Bundle: exported.Bundle, Isolation: tenant.IsolationPrefix, FirstAdmin: importAdmin(t),
	})
	require.NoError(t, err)
	require.Equal(t, names, imported.Databases)
	dst.requireActive(t)

	recorded, err := dst.databases.TenantDatabases(ctx, "acme")
	require.NoError(t, err)
	require.Equal(t, []string{"empty", "orders", "users"}, recorded, "the default database had no record")
	db, err := dst.databases.GetOwned("orders", "acme")
	require.NoError(t, err)
	assert.Equal(t, database.BackendMemory, db.Config().Backend)
	assert.Equal(t, 3, db.Config().Replicas)

	got, leases := dst.read(t, "acme", "orders")
	want := maps.Clone(orders)
	want["session"] = "leased"
	assert.Equal(t, want, got)
	require.Len(t, leases, 1)
	l, err := NewLeaseService(dst.views.host("acme", "orders"), 1).TimeToLive(ctx, leases["session"])
	require.NoError(t, err)
	assert.EqualValues(t, 600, l.GrantedTTL)

	got, _ = dst.read(t, "acme", "users")
	assert.Equal(t, map[string]string{"u/alice": "admin"}, got)
	got, _ = dst.read(t, "acme", "empty")
	assert.Empty(t, got)
	got, _ = dst.read(t, "acme", tenant.DefaultDatabase)
	assert.Equal(t, "value", got["plain"])
	others, err := dst.databases.TenantDatabases(ctx, "other")
	require.NoError(t, err)
	assert.Empty(t, others)
}

// RowLockPrefix is rowLockPrefix for the external test package, which can
// import pkg/rowlock.
const RowLockPrefix = rowLockPrefix

// A row lock belongs to a transaction on the source. Neither its record nor
// its session's lease is in the snapshot, and it does not refuse the export.
func TestTenantTransferStore_RowLocksStayWithTheSource(t *testing.T) {
	n := newTransferNode(t)
	n.addTenant(t, "acme")
	n.addDatabase(t, "acme", "orders", map[string]string{"o/1": "widget"})
	n.putLeased(t, "acme", "orders", rowLockPrefix+"00000003o/1/session/x", 600)

	data, err := n.store.SnapshotTenantDatabase(t.Context(), "acme", "orders")
	require.NoError(t, err)
	cfg, pairs, err := decodeTenantDatabaseSnapshot(data)
	require.NoError(t, err)
	assert.Equal(t, []tenantDatabasePair{{Key: []byte("o/1"), Value: []byte("widget")}}, pairs)
	assert.Empty(t, cfg.Leases)
}

// Writes that land while a database is read, before its first page and
// between two pages, are not in its snapshot.
func TestTenantTransferStore_SnapshotIsOnePointInTime(t *testing.T) {
	n := newTransferNode(t)
	n.addTenant(t, "acme")
	want := map[string]string{}
	for i := range tenantSnapshotPageKeys + 10 {
		want[fmt.Sprintf("k/%06d", i)] = "before"
	}
	n.addDatabase(t, "acme", "orders", want)
	last := fmt.Sprintf("k/%06d", tenantSnapshotPageKeys+9)
	n.views.onRevision = func() {
		n.views.onRevision = nil
		n.put(t, "acme", "orders", map[string]string{"k/000000": "after", "a": "after"})
	}
	pages := 0
	n.views.onRange = func(page int) {
		if pages = page; page == 1 {
			n.put(t, "acme", "orders", map[string]string{last: "after", "z": "after"})
			require.NoError(t, n.mvcc("acme", "orders").Delete(t.Context(), fmt.Sprintf("k/%06d", tenantSnapshotPageKeys+5)))
		}
	}

	data, err := n.store.SnapshotTenantDatabase(t.Context(), "acme", "orders")
	require.NoError(t, err)
	require.Equal(t, 2, pages)
	_, pairs, err := decodeTenantDatabaseSnapshot(data)
	require.NoError(t, err)
	got := map[string]string{}
	for _, pair := range pairs {
		got[string(pair.Key)] = string(pair.Value)
	}
	require.Len(t, pairs, len(want))
	require.True(t, maps.Equal(want, got), "the snapshot mixes two points in time")
	now, _ := n.read(t, "acme", "orders")
	require.Equal(t, "after", now[last], "the test wrote nothing during the read")
}

func TestTenantTransferStore_ImportBindsFirstAdmin(t *testing.T) {
	n := newTransferNode(t)
	req := importAdmin(t)
	// The request's own id, name and rung are not the import's.
	req.ID, req.Name, req.IsolationType = "other", "Other", tenant.IsolationRaft

	created, err := n.store.CreateImportedTenant(t.Context(), "acme", "Acme", tenant.IsolationPrefix, req, func(ctx context.Context) error {
		// The first admin is bound before anything is restored, and the
		// tenant is not served yet.
		n.requireProvisioning(t)
		_, err := n.deps.Users.GetUserByUsername(ctx, "acme", "admin")
		return err
	})
	require.NoError(t, err)
	assert.Equal(t, "admin", created.Admin.Username)
	assert.NotZero(t, created.Admin.UserID)
	assert.NotEmpty(t, created.Admin.CertPEM)
	n.requireActive(t)
	info, err := n.tenants.GetTenant(t.Context(), "acme")
	require.NoError(t, err)
	assert.Equal(t, "Acme", info.Name)
	assert.Equal(t, tenant.IsolationPrefix, info.IsolationType)
	_, err = n.tenants.GetTenant(t.Context(), "other")
	assert.ErrorIs(t, err, tenant.ErrTenantNotFound)
	assert.Equal(t, "other", req.ID, "the caller's request was changed")
}

func TestTenantTransferStore_RefusesEngineContent(t *testing.T) {
	audit := vlog.LogID{TenantID: "acme", Database: vlog.AuditDatabase, Log: vlog.AuditLog}
	for _, tc := range []struct {
		name    string
		hold    func(n *transferNode)
		refused string
	}{
		{"index", func(n *transferNode) { n.views.indexes = []string{"by_email"} }, "secondary indexes"},
		{"time series", func(n *transferNode) { n.views.metrics = []string{"cpu"} }, "time series"},
		{"vectors", func(n *transferNode) { n.views.namespaces = []string{"embeddings"} }, "vectors"},
		{"client log", func(n *transferNode) {
			n.store.Logs = listedLogs{ids: []vlog.LogID{audit, {TenantID: "acme", Database: "orders", Log: "receipts"}}}
		}, "verifiable logs"},
		{"client log named like the audit log", func(n *transferNode) {
			n.store.Logs = listedLogs{ids: []vlog.LogID{{TenantID: "acme", Database: "orders", Log: vlog.AuditLog}}}
		}, "verifiable logs"},
		{"index made during the export", func(n *transferNode) {
			n.views.onRevision = func() { n.views.indexes = []string{"by_email"} }
		}, "secondary indexes"},
		{"engines that hold nothing", func(n *transferNode) {
			n.views.metrics, n.views.namespaces = []string{}, []string{}
			n.store.Logs = listedLogs{ids: []vlog.LogID{audit}}
		}, ""},
		{"a dedicated audit log", func(n *transferNode) {
			n.store.Logs = listedLogs{err: &DedicatedTenantAuditNotSupportedError{}}
		}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := newTransferNode(t)
			n.addTenant(t, "acme")
			n.addDatabase(t, "acme", "orders", map[string]string{"o/1": "widget"})
			tc.hold(n)
			data, err := n.store.SnapshotTenantDatabase(t.Context(), "acme", "orders")
			if tc.refused == "" {
				require.NoError(t, err)
				return
			}
			var refused *TenantDatabaseEngineContentError
			require.ErrorAs(t, err, &refused)
			assert.Equal(t, TenantDatabaseEngineContentError{TenantID: "acme", Database: "orders", Content: tc.refused}, *refused)
			assert.Contains(t, err.Error(), "orders")
			assert.Contains(t, err.Error(), tc.refused)
			assert.Nil(t, data)
		})
	}

	t.Run("an engine that cannot be read", func(t *testing.T) {
		n := newTransferNode(t)
		n.addTenant(t, "acme")
		n.addDatabase(t, "acme", "orders", nil)
		n.views.engineErr = errTransferTest
		_, err := n.store.SnapshotTenantDatabase(t.Context(), "acme", "orders")
		require.ErrorIs(t, err, errTransferTest)
	})
}

// writeTenantKeyFile writes a key file of the tenant's own, named by the
// tenant's id, and returns the reference.
func writeTenantKeyFile(t *testing.T, tenantID string) string {
	t.Helper()
	path := filepath.Join(sharedKeyDir, tenantID)
	require.NoError(t, os.WriteFile(path, bytes.Repeat([]byte{0xA0}, 32), 0o600))
	t.Cleanup(func() { _ = os.Remove(path) })
	return tenantID
}

// answerTenantKeys makes the node answer each tenant's own key: the one
// writeTenantKeyFile wrote for the tenant.
func (n *transferNode) answerTenantKeys(t *testing.T) {
	t.Helper()
	provider, err := keywrap.NewSoftwareProvider(sharedKeyDir)
	require.NoError(t, err)
	t.Cleanup(func() { _ = provider.Close() })
	n.store.ExportKey = func(_ context.Context, tenantID string) (keywrap.Provider, string, error) {
		return provider, tenantID, nil
	}
}

// exportTenant exports the tenant on the given rung with keyRef.
func (n *transferNode) exportTenant(t *testing.T, tenantID string, iso tenant.IsolationType, keyRef string) (*TenantExportResult, error) {
	t.Helper()
	return newTenantExportService(t, newTestTenantBundleSigner(t)).ExportTenant(t.Context(), n.store, ExportTenantOptions{
		TenantID: tenantID, TenantName: "Acme", Isolation: iso, KeyRef: keyRef,
	})
}

// exportTenancy is a kind of tenant as its export sees it.
type exportTenancy struct {
	iso           tenant.IsolationType
	floor         tenant.ClusterIsolationPolicy
	policy        tenant.TenantIsolationPolicy
	systemManaged bool
}

// export exports acme, a tenant of this kind with one database, with keyRef.
// It returns the views the export resolved.
func (k exportTenancy) export(t *testing.T, keyRef string) (*TenantExportResult, int32, error) {
	t.Helper()
	n := newTransferNode(t)
	n.tenants.floor = k.floor
	n.tenants.info = &tenant.TenantInfo{
		ID: "acme", Name: "Acme", IsolationType: k.iso, IsolationPolicy: k.policy, BarrierAutoUnseal: k.systemManaged,
	}
	n.addDatabase(t, "acme", "orders", map[string]string{"o/1": "widget"})
	n.answerTenantKeys(t)
	n.views.resolved.Store(0)
	res, err := n.exportTenant(t, "acme", k.iso, keyRef)
	return res, n.views.resolved.Load(), err
}

// ownKeyTenancies are the tenants whose export is sealed only under their own
// key: every one but a system-managed tenant that is not strict.
func ownKeyTenancies() map[string]exportTenancy {
	const operatorAccess, strict = tenant.ClusterIsolationPolicyOperatorAccess, tenant.ClusterIsolationPolicyStrict
	return map[string]exportTenancy{
		"strict by its own policy":             {iso: tenant.IsolationBarrier, floor: operatorAccess, policy: tenant.TenantIsolationPolicyStrict},
		"strict by the cluster's floor":        {iso: tenant.IsolationRaft, floor: strict},
		"strict and system-managed":            {iso: tenant.IsolationVolume, floor: strict, systemManaged: true},
		"not strict, behind its own barrier":   {iso: tenant.IsolationBarrier, floor: operatorAccess},
		"not strict, on the shared store":      {iso: tenant.IsolationPrefix, floor: operatorAccess},
		"shared store, under a strict floor":   {iso: tenant.IsolationPrefix, floor: strict},
		"not strict, on dedicated raft groups": {iso: tenant.IsolationRaft, floor: operatorAccess},
	}
}

func TestTenantTransferStore_ExportRefusesOperatorKey(t *testing.T) {
	operatorKey := writeTestKeyFile(t, 0xE7)
	writeTenantKeyFile(t, "acme")
	for name, kind := range ownKeyTenancies() {
		t.Run(name, func(t *testing.T) {
			res, resolved, err := kind.export(t, operatorKey)
			var refused *TenantExportStrictKeyError
			require.ErrorAs(t, err, &refused)
			assert.Equal(t, "acme", refused.TenantID)
			assert.NotContains(t, err.Error(), operatorKey)
			assert.Nil(t, res)
			// A tenant behind its own barrier is asked for one view, which
			// tells whether it is sealed and is not read.
			var asked int32
			if behindOwnBarrier(kind.iso) {
				asked = 1
			}
			assert.Equal(t, asked, resolved, "the refused export reached the tenant's data")
		})
	}
}

func TestTenantTransferStore_ExportUnderTenantKey(t *testing.T) {
	keyRef := writeTenantKeyFile(t, "acme")
	for name, kind := range ownKeyTenancies() {
		t.Run(name, func(t *testing.T) {
			res, _, err := kind.export(t, keyRef)
			require.NoError(t, err)
			assert.Equal(t, []string{"orders"}, res.Databases)
			bundle, err := DecodeTenantBundle(res.Bundle)
			require.NoError(t, err)
			assert.Equal(t, keyRef, bundle.KeyRef)
		})
	}
}

// A system-managed tenant that is not strict has no key of its own that a
// bundle can rest on: its request names the key.
func TestTenantTransferStore_SystemManagedExportNamesItsKey(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xE8)
	res, _, err := exportTenancy{
		iso: tenant.IsolationBarrier, floor: tenant.ClusterIsolationPolicyOperatorAccess, systemManaged: true,
	}.export(t, keyRef)
	require.NoError(t, err)
	assert.Equal(t, []string{"orders"}, res.Databases)
	bundle, err := DecodeTenantBundle(res.Bundle)
	require.NoError(t, err)
	assert.Equal(t, keyRef, bundle.KeyRef)
}

// A sealed tenant is refused for its seal, whatever it holds and whichever key
// the request names, and no other tenant's export is held up by it.
func TestTenantTransferStore_SealedTenantExportRefused(t *testing.T) {
	keyRef := writeTenantKeyFile(t, "acme")
	sealedNode := func(t *testing.T, iso tenant.IsolationType) *transferNode {
		t.Helper()
		n := newTransferNode(t)
		n.tenants.info = &tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: iso}
		n.answerTenantKeys(t)
		n.views.sealed.Store("acme", true)
		return n
	}
	for _, iso := range []tenant.IsolationType{tenant.IsolationBarrier, tenant.IsolationVolume, tenant.IsolationRaft} {
		t.Run(string(iso), func(t *testing.T) {
			n := sealedNode(t, iso)
			res, err := n.exportTenant(t, "acme", iso, keyRef)
			require.ErrorIs(t, err, tenant.ErrTenantSealed, "a tenant without a database")
			assert.Nil(t, res)

			n.addDatabase(t, "acme", "orders", map[string]string{"o/1": "widget"})
			for _, ref := range []string{keyRef, writeTestKeyFile(t, 0xE9)} {
				res, err = n.exportTenant(t, "acme", iso, ref)
				require.ErrorIs(t, err, tenant.ErrTenantSealed)
				assert.Nil(t, res)
			}
			_, err = n.store.ListTenantDatabases(t.Context(), "acme")
			require.ErrorIs(t, err, tenant.ErrTenantSealed)
			_, err = n.store.SnapshotTenantDatabase(t.Context(), "acme", "orders")
			require.ErrorIs(t, err, tenant.ErrTenantSealed)
		})
	}
	t.Run("refused by the tenant's store", func(t *testing.T) {
		n := newTransferNode(t)
		n.tenants.info = &tenant.TenantInfo{ID: "acme", IsolationType: tenant.IsolationVolume}
		for _, sealed := range []error{seal.ErrSealed, seal.ErrTenantSealed, tenant.ErrTenantSealed} {
			n.views.kvErr = sealed
			_, err := n.store.TenantExportStrict(t.Context(), "acme")
			require.ErrorIs(t, err, tenant.ErrTenantSealed)
		}
	})
	t.Run("sealed while it is read", func(t *testing.T) {
		n := sealedNode(t, tenant.IsolationBarrier)
		n.views.sealed.Delete("acme")
		n.addDatabase(t, "acme", "orders", map[string]string{"o/1": "widget"})
		n.views.onRevision = func() { n.views.sealed.Store("acme", true) }
		res, err := n.exportTenant(t, "acme", tenant.IsolationBarrier, keyRef)
		require.ErrorIs(t, err, tenant.ErrTenantSealed)
		assert.Nil(t, res)
	})
	t.Run("another tenant", func(t *testing.T) {
		n := sealedNode(t, tenant.IsolationBarrier)
		n.addTenant(t, "other")
		n.addDatabase(t, "other", "orders", map[string]string{"o/1": "widget"})
		res, err := n.exportTenant(t, "other", tenant.IsolationPrefix, writeTenantKeyFile(t, "other"))
		require.NoError(t, err)
		assert.Equal(t, []string{"orders"}, res.Databases)
	})
}

// A seal that cannot be told is no export either.
func TestTenantTransferStore_UnknownSealRefusesExport(t *testing.T) {
	n := newTransferNode(t)
	n.tenants.info = &tenant.TenantInfo{ID: "acme", IsolationType: tenant.IsolationRaft}
	n.views.kvErr = errTransferTest
	_, err := n.store.TenantExportStrict(t.Context(), "acme")
	require.ErrorIs(t, err, errTransferTest)
	_, err = n.store.ListTenantDatabases(t.Context(), "acme")
	require.ErrorIs(t, err, errTransferTest)

	// A tenant on dedicated groups need not have a default database.
	n.views.kvErr = &DatabaseNotFoundError{TenantID: "acme"}
	strict, err := n.store.TenantExportStrict(t.Context(), "acme")
	require.NoError(t, err)
	assert.True(t, strict)
}

// tenantsWithoutFloor is a tenant service that cannot read the cluster's
// isolation policy.
type tenantsWithoutFloor struct{ tenantTransferTenants }

func TestTenantTransferStore_StrictnessFailsClosed(t *testing.T) {
	n := newTransferNode(t)
	_, err := n.store.TenantExportStrict(t.Context(), "acme")
	require.ErrorIs(t, err, tenant.ErrTenantNotFound)

	n.tenants.info = &tenant.TenantInfo{ID: "acme", IsolationType: tenant.IsolationVolume, BarrierAutoUnseal: true}
	n.tenants.floorErr = errTransferTest
	_, err = n.store.TenantExportStrict(t.Context(), "acme")
	require.ErrorIs(t, err, errTransferTest)

	n.store.Tenants = tenantsWithoutFloor{n.tenants}
	_, err = n.store.TenantExportStrict(t.Context(), "acme")
	var unsupported *CapabilityUnsupportedError
	require.ErrorAs(t, err, &unsupported)

	_, _, err = n.store.tenantExportKey(t.Context(), "acme")
	var strict *TenantExportStrictKeyError
	require.ErrorAs(t, err, &strict)
	assert.Equal(t, "acme", strict.TenantID)
}

// snapshotOf encodes a snapshot of a memory database.
func snapshotOf(t *testing.T, leases map[int64]tenantSnapshotLease, pairs ...tenantDatabasePair) []byte {
	t.Helper()
	data, err := encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{Backend: database.BackendMemory, Leases: leases}, pairs)
	require.NoError(t, err)
	return data
}

// The second database's second write fails. Everything the import made is
// still there, and the tenant is not served.
func TestTenantTransferStore_FailedRestoreLeavesTenantProvisioningAndDropsNothing(t *testing.T) {
	n := newTransferNode(t)
	first := snapshotOf(t, map[int64]tenantSnapshotLease{7: {TTL: 600}},
		tenantDatabasePair{Key: []byte("a"), Value: []byte("1")},
		tenantDatabasePair{Key: []byte("b"), Value: []byte("2"), Lease: 7})
	second := snapshotOf(t, map[int64]tenantSnapshotLease{9: {TTL: 300}},
		tenantDatabasePair{Key: []byte("c"), Value: []byte("3"), Lease: 9},
		tenantDatabasePair{Key: []byte("d"), Value: []byte("4")})
	n.views.beforePut = func(_, key string) error {
		if key == "d" {
			return errTransferTest
		}
		return nil
	}

	_, err := n.importTenant(t, func(ctx context.Context) error {
		if err := n.store.RestoreTenantDatabase(ctx, "acme", "first", first); err != nil {
			return err
		}
		return n.store.RestoreTenantDatabase(ctx, "acme", "second", second)
	})
	require.ErrorIs(t, err, errTransferTest)

	n.requireProvisioning(t)
	names, err := n.databases.TenantDatabases(t.Context(), "acme")
	require.NoError(t, err)
	assert.Equal(t, []string{"first", "second"}, names)
	for name, want := range map[string]map[string]string{
		"first":  {"a": "1", "b": "2"},
		"second": {"c": "3"},
	} {
		got, leases := n.read(t, "acme", name)
		assert.Equal(t, want, got)
		require.Len(t, leases, 1)
		for _, id := range leases {
			l, err := NewLeaseService(n.views.host("acme", name), 1).TimeToLive(t.Context(), id)
			require.NoError(t, err, "the lease of %s is gone", name)
			assert.Positive(t, l.RemainingTTL)
		}
	}
	_, err = n.deps.Users.GetUserByUsername(t.Context(), "acme", "admin")
	require.NoError(t, err, "the first admin is gone")

	// The id stays the failed import's: another one is refused.
	_, err = n.importTenant(t, noRestore)
	var held *tenant.ProvisionFenceHeldError
	require.ErrorAs(t, err, &held)
	n.requireProvisioning(t)
}

// refusingUsers binds no admin.
type refusingUsers struct{ user.UserServicer }

func (refusingUsers) CreateUser(context.Context, *user.CreateUserRequest) (*user.User, error) {
	return nil, errTransferTest
}

// An import that fails between its tenant's record and its restore says that
// the tenant is incomplete.
func TestTenantTransferStore_FailureBeforeRestoreIsIncomplete(t *testing.T) {
	restore := func(context.Context) error {
		t.Error("the restore ran")
		return nil
	}
	requireIncomplete := func(t *testing.T, n *transferNode, err, cause error) {
		t.Helper()
		var incomplete *TenantImportIncompleteError
		require.ErrorAs(t, err, &incomplete)
		assert.Equal(t, "acme", incomplete.TenantID)
		assert.Empty(t, incomplete.Database)
		assert.ErrorIs(t, err, cause)
		n.requireProvisioning(t)
	}
	t.Run("the first admin is refused", func(t *testing.T) {
		n := newTransferNode(t)
		n.deps.Users = refusingUsers{n.deps.Users}
		n.store.Onboarding = NewTenantOnboardingService(n.deps)
		_, err := n.importTenant(t, restore)
		requireIncomplete(t, n, err, errTransferTest)
	})
	t.Run("the home cannot be reached", func(t *testing.T) {
		n := newTransferNode(t)
		n.store.Home = func(context.Context, string) (ReclaimKV, error) { return nil, errTransferTest }
		_, err := n.importTenant(t, restore)
		requireIncomplete(t, n, err, errTransferTest)
	})
	t.Run("the outcome of the create is unknown", func(t *testing.T) {
		n := newTransferNode(t)
		n.store.Tenants = &unreadableTenants{tenantTransferTenants: n.tenants}
		err := n.store.beforeRestore(t.Context(), "acme", context.DeadlineExceeded)
		var incomplete *TenantImportIncompleteError
		require.ErrorAs(t, err, &incomplete)
		assert.ErrorIs(t, err, errTransferTest)
		assert.ErrorIs(t, err, context.DeadlineExceeded)
	})
	t.Run("nothing was recorded", func(t *testing.T) {
		n := newTransferNode(t)
		require.Equal(t, errTransferTest, n.store.beforeRestore(t.Context(), "acme", errTransferTest))
	})
}

type unreadableTenants struct{ tenantTransferTenants }

func (*unreadableTenants) GetTenant(context.Context, string) (*tenant.TenantInfo, error) {
	return nil, errTransferTest
}

func TestTenantTransferStore_ImportRefusedWhenGuardsNotEnforced(t *testing.T) {
	restore := func(context.Context) error {
		t.Error("the restore ran")
		return nil
	}
	for name, weaken := range map[string]func(n *transferNode){
		"the system group":               func(n *transferNode) { n.views.system.unenforced = true },
		"a system store without a gate":  func(n *transferNode) { n.store.System = struct{ ReclaimKV }{n.system} },
		"no system store":                func(n *transferNode) { n.store.System = nil },
		"the catalog's store":            func(n *transferNode) { n.store.CatalogStore = kvstore.NewMemoryKVStore() },
		"no store of the catalog at all": func(n *transferNode) { n.store.CatalogStore = nil },
	} {
		t.Run(name, func(t *testing.T) {
			n := newTransferNode(t)
			weaken(n)
			_, err := n.importTenant(t, restore)
			var unavailable *tenant.ProvisionFenceUnavailableError
			require.ErrorAs(t, err, &unavailable)
			assert.Equal(t, "acme", unavailable.TenantID)
			n.requireNoTenant(t)
			_, present, err := readMarker(t.Context(), n.system, ProvisionStampKey("acme"))
			require.NoError(t, err)
			assert.False(t, present, "a refused import wrote its stamp")
		})
	}

	t.Run("a tenant's home group", func(t *testing.T) {
		n := newTransferNode(t)
		home := newTransferGroup()
		home.unenforced = true
		n.store.Home = func(context.Context, string) (ReclaimKV, error) { return NewKVService(home, 1), nil }
		_, err := n.importTenant(t, restore)
		var unavailable *tenant.ProvisionFenceUnavailableError
		require.ErrorAs(t, err, &unavailable)
		n.requireProvisioning(t)
	})

	t.Run("a database's group", func(t *testing.T) {
		n := newTransferNode(t)
		n.views.unenforced = true
		_, err := n.importTenant(t, func(ctx context.Context) error {
			return n.store.RestoreTenantDatabase(ctx, "acme", "orders", snapshotOf(t, nil, tenantDatabasePair{Key: []byte("a")}))
		})
		var unavailable *tenant.ProvisionFenceUnavailableError
		require.ErrorAs(t, err, &unavailable)
		got, _ := n.read(t, "acme", "orders")
		assert.Empty(t, got, "a pair was written without its guard")
		n.requireProvisioning(t)
	})
}

func TestTenantTransferStore_ImportRefusesNonEmptyCatalog(t *testing.T) {
	restore := func(context.Context) error {
		t.Error("the restore ran")
		return nil
	}
	t.Run("before the create", func(t *testing.T) {
		n := newTransferNode(t)
		n.addDatabase(t, "acme", "left-behind", map[string]string{"k": "v"})
		_, err := n.importTenant(t, restore)
		var held *tenant.ImportTargetNotEmptyError
		require.ErrorAs(t, err, &held)
		assert.Equal(t, tenant.ImportTargetNotEmptyError{TenantID: "acme", Databases: []string{"left-behind"}}, *held)
		n.requireNoTenant(t)
		got, _ := n.read(t, "acme", "left-behind")
		assert.Equal(t, map[string]string{"k": "v"}, got)
	})
	t.Run("in the home, which only the create makes readable", func(t *testing.T) {
		n := newTransferNode(t)
		n.tenants.beforeCreate = func() { n.addDatabase(t, "acme", "left-behind", nil) }
		_, err := n.importTenant(t, restore)
		var held *tenant.ImportTargetNotEmptyError
		require.ErrorAs(t, err, &held)
		n.requireProvisioning(t)
	})
}

// A second import of the id starts at each point where the first can be
// caught. The first finishes, with its data; the second is refused.
func TestTenantTransferStore_SecondImportIsRefusedAndTheRunningOneFinishes(t *testing.T) {
	data := snapshotOf(t, nil, tenantDatabasePair{Key: []byte("k"), Value: []byte("first")})
	requireFirstFinished := func(t *testing.T, n *transferNode, err error) {
		t.Helper()
		require.NoError(t, err, "the running import")
		n.requireActive(t)
		got, _ := n.read(t, "acme", "orders")
		require.Equal(t, map[string]string{"k": "first"}, got)
	}
	secondRestore := func(context.Context) error {
		t.Error("the second import restored")
		return nil
	}

	t.Run("while the first restores", func(t *testing.T) {
		n := newTransferNode(t)
		restoring, resume := make(chan struct{}), make(chan struct{})
		first := make(chan error, 1)
		admin := importAdmin(t)
		go func() {
			_, err := n.store.CreateImportedTenant(context.Background(), "acme", "Acme", tenant.IsolationPrefix, admin, func(ctx context.Context) error {
				close(restoring)
				<-resume
				return n.store.RestoreTenantDatabase(ctx, "acme", "orders", data)
			})
			first <- err
		}()
		select {
		case <-restoring:
		case err := <-first:
			t.Fatalf("the running import ended before its restore: %v", err)
		}
		_, second := n.importTenant(t, secondRestore)
		close(resume)
		err := <-first
		var held *tenant.ProvisionFenceHeldError
		require.ErrorAs(t, second, &held)
		requireFirstFinished(t, n, err)
	})

	// The second import read the stamps and found the id free, and is held
	// there until the first restores.
	t.Run("the second found the id free before the first took it", func(t *testing.T) {
		n := newTransferNode(t)
		var first error
		n.tenants.afterCheck = func() {
			_, first = n.importTenant(t, func(ctx context.Context) error {
				return n.store.RestoreTenantDatabase(ctx, "acme", "orders", data)
			})
		}
		_, second := n.importTenant(t, secondRestore)
		var superseded *tenant.ProvisionSupersededError
		require.ErrorAs(t, second, &superseded)
		requireFirstFinished(t, n, first)
	})

	// The second import replaces the stamp of the first before the first
	// creates the tenant, and then waits behind it.
	t.Run("the second replaces the first's stamp", func(t *testing.T) {
		n := newTransferNode(t)
		var firsts string
		n.tenants.beforeCreate = func() {
			firsts = n.stamp(t, "acme")
			require.NoError(t, n.store.stampBeforeCreate(t.Context(), "acme"))
			require.NotEqual(t, firsts, n.stamp(t, "acme"))
		}
		var second error
		_, err := n.importTenant(t, func(ctx context.Context) error {
			// Its create comes now.
			_, second = n.tenants.CreateTenant(ctx, "acme", "Acme", tenant.IsolationPrefix, tenant.WithProvisionFence(),
				tenant.WithFirstAdmin(tenant.FirstAdminBinderFunc(func(context.Context, *tenant.TenantInfo) error { return nil })))
			return n.store.RestoreTenantDatabase(ctx, "acme", "orders", data)
		})
		var held *tenant.ProvisionFenceHeldError
		require.ErrorAs(t, second, &held)
		requireFirstFinished(t, n, err)
	})
}

// A holder of another kind that took the fence over keeps its stamp.
func TestTenantTransferStore_ImportStopsForAnotherHoldersStamp(t *testing.T) {
	n := newTransferNode(t)
	n.tenants.beforeCreate = func() {
		require.NoError(t, NewProvisionStampService(n.system).Stamp(t.Context(), "acme", []byte(newerFence)))
	}
	_, err := n.importTenant(t, func(context.Context) error {
		t.Error("the restore ran")
		return nil
	})
	var superseded *tenant.ProvisionSupersededError
	require.ErrorAs(t, err, &superseded)
	assert.Equal(t, newerFence, n.stamp(t, "acme"))
	n.requireProvisioning(t)
}

// A stamp swapped during the restore stops the next database's create, and
// the next write into the default database.
func TestTenantTransferStore_SupersededRestoreWritesNothing(t *testing.T) {
	data := snapshotOf(t, nil, tenantDatabasePair{Key: []byte("k"), Value: []byte("late")})
	unrecorded, err := encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{Unrecorded: true}, []tenantDatabasePair{{Key: []byte("k"), Value: []byte("late")}})
	require.NoError(t, err)

	t.Run("a recorded database", func(t *testing.T) {
		n := newTransferNode(t)
		_, err := n.importTenant(t, func(ctx context.Context) error {
			require.NoError(t, n.catalog.Put(ctx, ProvisionStampKey("acme"), []byte(newerFence)))
			return n.store.RestoreTenantDatabase(ctx, "acme", "orders", data)
		})
		var superseded *tenant.ProvisionSupersededError
		require.ErrorAs(t, err, &superseded)
		names, err := n.databases.TenantDatabases(t.Context(), "acme")
		require.NoError(t, err)
		assert.Empty(t, names)
	})
	t.Run("the default database", func(t *testing.T) {
		n := newTransferNode(t)
		_, err := n.importTenant(t, func(ctx context.Context) error {
			require.NoError(t, NewProvisionStampService(n.system).Stamp(ctx, "acme", []byte(newerFence)))
			return n.store.RestoreTenantDatabase(ctx, "acme", tenant.DefaultDatabase, unrecorded)
		})
		var refused *WriteGuardRefusedError
		require.ErrorAs(t, err, &refused)
		got, _ := n.read(t, "acme", tenant.DefaultDatabase)
		assert.NotContains(t, got, "k")
	})
}

// Every store the import writes gets the same stamp, the home included.
func TestTenantTransferStore_ImportStampsTheHome(t *testing.T) {
	n := newTransferNode(t)
	home, ok := NewKVService(newTransferGroup(), 1).(*KVService)
	require.True(t, ok)
	n.store.Home = func(_ context.Context, tenantID string) (ReclaimKV, error) {
		assert.Equal(t, "acme", tenantID)
		return home, nil
	}
	_, err := n.importTenant(t, noRestore)
	require.NoError(t, err)
	stamp := n.stamp(t, "acme")
	value, _, err := readMarker(t.Context(), home, ProvisionStampKey("acme"))
	require.NoError(t, err)
	assert.Equal(t, stamp, string(value))
	value, err = n.catalog.Get(t.Context(), ProvisionStampKey("acme"))
	require.NoError(t, err)
	assert.Equal(t, stamp, string(value))

	n = newTransferNode(t)
	n.store.Home = func(context.Context, string) (ReclaimKV, error) { return nil, nil }
	_, err = n.importTenant(t, noRestore)
	require.NoError(t, err, "a tenant without a home")
}

// failingStampStore is a catalog store whose calls on a stamp fail.
type failingStampStore struct {
	*kvstoretest.GuardedMemoryStore
	getErr, casErr error
}

func (s *failingStampStore) Get(ctx context.Context, key string) ([]byte, error) {
	if s.getErr != nil {
		return nil, s.getErr
	}
	return s.GuardedMemoryStore.Get(ctx, key)
}

func (s *failingStampStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if s.casErr != nil {
		return false, s.casErr
	}
	return s.GuardedMemoryStore.PutIfAbsent(ctx, key, value)
}

func TestTenantTransferStore_ImportRefusedBeforeTheCreate(t *testing.T) {
	restore := func(context.Context) error {
		t.Error("the restore ran")
		return nil
	}
	var field *TenantOnboardingFieldError
	n := newTransferNode(t)
	_, err := n.store.CreateImportedTenant(t.Context(), "", "Acme", tenant.IsolationPrefix, importAdmin(t), restore)
	require.ErrorAs(t, err, &field)
	assert.Equal(t, "id", field.Field)
	for _, admin := range []*OnboardTenantRequest{nil, {}} {
		_, err := n.store.CreateImportedTenant(t.Context(), "acme", "Acme", tenant.IsolationPrefix, admin, restore)
		require.ErrorAs(t, err, &field)
		assert.Equal(t, "admin_username", field.Field)
	}
	for _, iso := range []tenant.IsolationType{tenant.IsolationBarrier, tenant.IsolationVolume, tenant.IsolationRaft} {
		_, err := n.store.CreateImportedTenant(t.Context(), "acme", "Acme", iso, importAdmin(t), restore)
		var unsupported *CapabilityUnsupportedError
		require.ErrorAs(t, err, &unsupported, "a sealed barrier on %s", iso)
	}
	n.requireNoTenant(t)

	n.store.CatalogStore = &failingStampStore{GuardedMemoryStore: n.catalog, getErr: errTransferTest}
	_, err = n.importTenant(t, restore)
	require.ErrorIs(t, err, errTransferTest)
	n.store.CatalogStore = &failingStampStore{GuardedMemoryStore: n.catalog, casErr: errTransferTest}
	_, err = n.importTenant(t, restore)
	require.ErrorIs(t, err, errTransferTest)
	n.requireNoTenant(t)

	n = newTransferNode(t)
	n.addTenant(t, "acme")
	_, err = n.importTenant(t, restore)
	require.ErrorIs(t, err, tenant.ErrTenantAlreadyExists)
	n.requireActive(t)

	var missing *TenantOnboardingNotConfiguredError
	n.store.Onboarding = nil
	_, err = n.importTenant(t, restore)
	require.ErrorAs(t, err, &missing)
	n.store.Onboarding = &TenantOnboardingService{}
	_, err = n.importTenant(t, restore)
	require.ErrorAs(t, err, &missing)
}

// everyCollaborator stands in for each optional collaborator of an onboarding
// service.
type everyCollaborator struct {
	bootstrap.HomeEnsurer
	bootstrap.FirstAdminPinner
	audit.AuditLogger
	tenantadmin.Store
	firstboot.CertSigner
	firstboot.SOPINSetter
	ClientTrustRefresher
	PlacementPolicyCreator
}

// The import's copy of the onboarding service carries every field of the
// node's: a field added there and forgotten here would drop a check.
func TestTenantTransferStore_ImportOnboardingCopiesEveryField(t *testing.T) {
	n := newTransferNode(t)
	from, all := n.store.Onboarding, everyCollaborator{}
	from.homes, from.audit, from.auditPolicy = all, all, audit.FailurePolicy(1)
	from.pending, from.pendingSOs = all, all
	from.barrierPins, from.pendingSign, from.clientTrust, from.policies = all, all, all, all
	from.strictSoD = true
	from.AttachSOPINs(all)
	v := reflect.ValueOf(from).Elem()
	for i := range v.NumField() {
		require.False(t, v.Field(i).IsZero(), "set %s here, and copy it in importOnboarding", v.Type().Field(i).Name)
	}
	copied, err := n.store.importOnboarding()
	require.NoError(t, err)
	got := reflect.ValueOf(copied).Elem()
	for i := range v.NumField() {
		switch name := v.Type().Field(i).Name; name {
		case "tenants", "timeout", "soPINs":
		default:
			assert.True(t, v.Field(i).Equal(got.Field(i)), "importOnboarding does not copy %s", name)
		}
	}
	assert.Equal(t, everyCollaborator{}, copied.SOPINs())
	assert.Equal(t, tenantImportTimeout, copied.timeout)
	assert.Greater(t, tenantImportTimeout, DefaultTenantOnboardingTimeout)
}

func TestTenantTransferStore_ListsTheDatabases(t *testing.T) {
	n := newTransferNode(t)
	list := func(t *testing.T) []string {
		t.Helper()
		names, err := n.store.ListTenantDatabases(t.Context(), "acme")
		require.NoError(t, err)
		return names
	}
	_, err := n.store.ListTenantDatabases(t.Context(), "acme")
	require.ErrorIs(t, err, tenant.ErrTenantNotFound)
	n.addTenant(t, "acme")
	n.addDatabase(t, "acme", "orders", nil)
	assert.Equal(t, []string{"orders"}, list(t), "the default database holds nothing")

	// Content the snapshot will refuse is not passed over.
	n.views.indexes = []string{"by_email"}
	assert.Equal(t, []string{"orders", tenant.DefaultDatabase}, list(t))
	_, err = n.store.SnapshotTenantDatabase(t.Context(), "acme", tenant.DefaultDatabase)
	var refused *TenantDatabaseEngineContentError
	require.ErrorAs(t, err, &refused)
	n.views.indexes = nil

	n.put(t, "acme", tenant.DefaultDatabase, map[string]string{"k": "v"})
	assert.Equal(t, []string{"orders", tenant.DefaultDatabase}, list(t))
	n.tenants.info = &tenant.TenantInfo{ID: "acme", IsolationType: tenant.IsolationRaft}
	assert.Equal(t, []string{"orders"}, list(t), "every database on dedicated groups has a record")
	n.tenants.info = nil
	n.addDatabase(t, "acme", tenant.DefaultDatabase, nil)
	assert.Equal(t, []string{"orders", tenant.DefaultDatabase}, list(t))
}

func TestTenantTransferStore_RefusesDatabasesItCannotCarry(t *testing.T) {
	n := newTransferNode(t)
	n.addTenant(t, "acme")
	for name, cfg := range map[string]database.DatabaseConfig{
		"remote":  {Mode: database.ModeRemote},
		"sealed":  {Backend: database.BackendMemory, Barrier: &database.DatabaseBarrierConfig{Enabled: true}},
		"objects": {Backend: database.BackendObjstore},
	} {
		cfg.Name, cfg.TenantID = name, "acme"
		n.databases.made[name] = database.NewDatabase(cfg, nil, t.TempDir())
	}
	_, err := n.store.SnapshotTenantDatabase(t.Context(), "acme", "remote")
	var remote *TenantDatabaseRemoteError
	require.ErrorAs(t, err, &remote)
	assert.Equal(t, TenantDatabaseRemoteError{TenantID: "acme", Database: "remote"}, *remote)
	assert.Contains(t, err.Error(), "database remote")
	var unsupported *CapabilityUnsupportedError
	for _, name := range []string{"sealed", "objects"} {
		_, err := n.store.SnapshotTenantDatabase(t.Context(), "acme", name)
		require.ErrorAs(t, err, &unsupported)
		assert.Contains(t, err.Error(), "database "+name)
	}

	_, err = n.store.SnapshotTenantDatabase(t.Context(), "acme", "missing")
	var missing *database.NotFoundError
	require.ErrorAs(t, err, &missing)

	n.addDatabase(t, "acme", "locked", map[string]string{lock.RecordKey("jobs/nightly"): `{"lease_id":7}`})
	_, err = n.store.SnapshotTenantDatabase(t.Context(), "acme", "locked")
	require.ErrorAs(t, err, &unsupported)
	assert.Contains(t, err.Error(), `"jobs/nightly"`)

	// Without revisions there is no single point in time to read.
	n.addDatabase(t, "acme", "orders", nil)
	n.views.mvccErr = &MVCCBackendRequiredError{}
	_, err = n.store.SnapshotTenantDatabase(t.Context(), "acme", "orders")
	var backend *MVCCBackendRequiredError
	require.ErrorAs(t, err, &backend)
}

func TestTenantTransferStore_RefusesADatabaseThatChanged(t *testing.T) {
	requireChanged := func(t *testing.T, err error) {
		t.Helper()
		var changed *TenantDatabaseChangedError
		require.ErrorAs(t, err, &changed)
		assert.Equal(t, TenantDatabaseChangedError{TenantID: "acme", Database: "orders"}, *changed)
		assert.Contains(t, err.Error(), "run the export again")
	}
	t.Run("a lease ended", func(t *testing.T) {
		n := newTransferNode(t)
		n.addTenant(t, "acme")
		n.addDatabase(t, "acme", "orders", nil)
		id := n.putLeased(t, "acme", "orders", "session", 600)
		n.views.onRevision = func() {
			require.NoError(t, NewLeaseService(n.views.host("acme", "orders"), 1).Revoke(t.Context(), id))
		}
		_, err := n.store.SnapshotTenantDatabase(t.Context(), "acme", "orders")
		requireChanged(t, err)
	})
	t.Run("the database was dropped and created again", func(t *testing.T) {
		n := newTransferNode(t)
		n.addTenant(t, "acme")
		n.addDatabase(t, "acme", "orders", nil)
		n.databases.onLookup = func(lookup int) {
			if lookup == 2 {
				require.NoError(t, n.databases.DropForTenant(tenant.WithTenantID(t.Context(), "acme"), "orders"))
				n.addDatabase(t, "acme", "orders", nil)
			}
		}
		_, err := n.store.SnapshotTenantDatabase(t.Context(), "acme", "orders")
		requireChanged(t, err)
	})
}

func TestTenantTransferStore_LeaseEnded(t *testing.T) {
	for _, err := range []error{&lease.NotFoundError{}, &lease.ExpiredError{}, &LeaseNotFoundError{}, &LeaseExpiredError{}} {
		assert.True(t, leaseEnded(nil, err), "%T", err)
	}
	assert.True(t, leaseEnded(nil, nil))
	assert.True(t, leaseEnded(&Lease{GrantedTTL: 5}, nil))
	assert.False(t, leaseEnded(&Lease{RemainingTTL: 1}, nil))
	assert.False(t, leaseEnded(nil, errTransferTest), "a failed read is not an ended lease")
}

func TestTenantTransferStore_RestoreOnlyInsideAnImport(t *testing.T) {
	n := newTransferNode(t)
	data := snapshotOf(t, nil)
	var unsupported *CapabilityUnsupportedError
	require.ErrorAs(t, n.store.RestoreTenantDatabase(t.Context(), "acme", "orders", data), &unsupported)
	_, err := n.importTenant(t, func(ctx context.Context) error {
		require.ErrorAs(t, n.store.RestoreTenantDatabase(ctx, "other", "orders", data), &unsupported)
		return nil
	})
	require.NoError(t, err)
	names, err := n.databases.TenantDatabases(t.Context(), "other")
	require.NoError(t, err)
	assert.Empty(t, names)
}

func TestTenantTransferStore_RestoreRefusals(t *testing.T) {
	encode := func(cfg tenantDatabaseSnapshotConfig, pairs ...tenantDatabasePair) []byte {
		data, err := encodeTenantDatabaseSnapshot(cfg, pairs)
		require.NoError(t, err)
		return data
	}
	restore := func(t *testing.T, n *transferNode, name string, data []byte) error {
		t.Helper()
		_, err := n.importTenant(t, func(ctx context.Context) error {
			return n.store.RestoreTenantDatabase(ctx, "acme", name, data)
		})
		return err
	}
	var malformed *TenantBundleMalformedError
	var unsupported *CapabilityUnsupportedError
	require.ErrorAs(t, restore(t, newTransferNode(t), "orders", []byte("x")), &malformed)
	require.ErrorAs(t, restore(t, newTransferNode(t), "orders", encode(tenantDatabaseSnapshotConfig{Unrecorded: true})), &malformed,
		"only the default database can be without a record")
	require.ErrorAs(t, restore(t, newTransferNode(t), "orders", encode(tenantDatabaseSnapshotConfig{Backend: database.BackendMemory},
		tenantDatabasePair{Key: []byte(lock.RecordKey("jobs"))})), &unsupported)

	n := newTransferNode(t)
	n.databases.onCreate = func(database.DatabaseConfig) error { return errTransferTest }
	require.ErrorIs(t, restore(t, n, "orders", snapshotOf(t, nil)), errTransferTest)

	for iso, refused := range map[tenant.IsolationType]bool{
		tenant.IsolationPrefix: false, tenant.IsolationBarrier: false, tenant.IsolationVolume: true, tenant.IsolationRaft: true,
	} {
		run := &importRun{tenantID: "acme", isolation: iso, stamp: newImportStamp()}
		ctx, err := run.unrecordedContext(t.Context(), tenant.DefaultDatabase)
		if refused {
			require.ErrorAs(t, err, &unsupported, "%s", iso)
			continue
		}
		require.NoError(t, err)
		assert.False(t, WriteGuardFrom(ctx).IsZero(), "%s: the default database is written unguarded", iso)
	}
}

// logKeyCreates creates databases whose dedicated log is cleared.
type logKeyCreates struct{ tenantTransferDatabases }

func (d logKeyCreates) CreateForTenant(ctx context.Context, cfg database.DatabaseConfig) (*database.Database, error) {
	cfg.DedicatedWAL = false
	return d.tenantTransferDatabases.CreateForTenant(ctx, cfg)
}

func TestTenantTransferStore_RestoreRefusesALostLogKey(t *testing.T) {
	n := newTransferNode(t)
	n.store.Databases = logKeyCreates{n.databases}
	data, err := encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{Backend: database.BackendMemory, DedicatedWAL: true},
		[]tenantDatabasePair{{Key: []byte("k"), Value: []byte("v")}})
	require.NoError(t, err)
	_, err = n.importTenant(t, func(ctx context.Context) error {
		return n.store.RestoreTenantDatabase(ctx, "acme", "orders", data)
	})
	var unsupported *CapabilityUnsupportedError
	require.ErrorAs(t, err, &unsupported)
	got, _ := n.read(t, "acme", "orders")
	assert.Empty(t, got)
}

func TestTenantTransferStore_SnapshotCodec(t *testing.T) {
	cfg := tenantDatabaseSnapshotConfig{
		Backend: database.BackendRaft, StorageCodec: "zstd", DedicatedWAL: true, Replicas: 5,
		Leases: map[int64]tenantSnapshotLease{-3: {TTL: 60}},
	}
	pairs := []tenantDatabasePair{
		{Key: []byte("a"), Value: []byte("1"), Lease: -3},
		{Key: []byte{0, 0xff}, Value: []byte{}},
	}
	data, err := encodeTenantDatabaseSnapshot(cfg, pairs)
	require.NoError(t, err)
	gotCfg, gotPairs, err := decodeTenantDatabaseSnapshot(data)
	require.NoError(t, err)
	assert.Equal(t, cfg, gotCfg)
	assert.Equal(t, pairs, gotPairs)

	refused := func(t *testing.T, data []byte) {
		t.Helper()
		_, _, err := decodeTenantDatabaseSnapshot(data)
		var malformed *TenantBundleMalformedError
		require.ErrorAs(t, err, &malformed)
	}
	for n := range data {
		refused(t, data[:n])
	}
	refused(t, append(slices.Clone(data), 0))
	refused(t, append([]byte{tenantDatabaseSnapshotVersion + 1}, data[1:]...))
	refused(t, append([]byte{tenantDatabaseSnapshotVersion, 0, 0, 0, 1, '{'}, make([]byte, 8)...))
	refused(t, append([]byte{tenantDatabaseSnapshotVersion, 0, 0, 0, 2, '{', '}'}, bytes.Repeat([]byte{0xff}, 8)...))

	for _, leases := range []map[int64]tenantSnapshotLease{nil, {-3: {TTL: 0}}} {
		data, err := encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{Leases: leases}, pairs)
		require.NoError(t, err)
		refused(t, data)
	}
	assert.False(t, strings.Contains(string(data), "unrecorded"))
}

// The stamp is one no other import writes, and says who holds it.
func TestTenantTransferStore_ImportStampIsUnique(t *testing.T) {
	a, b := newImportStamp(), newImportStamp()
	assert.NotEqual(t, a, b)
	assert.Contains(t, string(a), `"holder":"import"`)
	assert.Less(t, DefaultTenantOnboardingTimeout, 30*time.Minute)
}
