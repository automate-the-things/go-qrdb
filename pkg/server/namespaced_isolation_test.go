// Copyright (c) 2026 Jeremy Hahn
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

package server

import (
	"bytes"
	"context"
	"errors"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// ---------------------------------------------------------------------------
// C-1 — cross-tenant data exposure via nil/empty range lower bound
//
// These tests drive the namespaced wrappers through an inner servicer that
// stores keys from two namespaces and ranges over them with the exact
// pkg/mvcc.IsInRange semantics (nil start = start of the whole store, nil end =
// end of the whole store). Before the fix, a namespaced Range with a nil/empty
// start (and/or end) forwarded nil bounds to the inner store and returned the
// foreign namespace's keys; the strip step left those foreign keys intact. The
// tests assert the wrapper NEVER returns a foreign namespace's keys.
// ---------------------------------------------------------------------------

// seededMVCC is an inner MVCCKVServicer holding keys across namespaces. Its
// Range/RangeWithConsistency replicate pkg/mvcc.IsInRange so that an unconfined
// nil bound observably escapes the namespace, making the leak reproducible.
type seededMVCC struct {
	service.MVCCKVServicer
	store map[string][]byte
}

// inRange mirrors pkg/mvcc.IsInRange: [start, end) with nil start = open lower,
// nil end = open upper.
func inRange(key, start, end []byte) bool {
	if bytes.Compare(key, start) < 0 {
		return false
	}
	if end != nil && bytes.Compare(key, end) >= 0 {
		return false
	}
	return true
}

func (m *seededMVCC) scan(start, end []byte) []*service.KeyValue {
	keys := make([]string, 0, len(m.store))
	for k := range m.store {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var out []*service.KeyValue
	for _, k := range keys {
		kb := []byte(k)
		if inRange(kb, start, end) {
			out = append(out, &kv.KeyValue{Key: kb, Value: m.store[k]})
		}
	}
	return out
}

func (m *seededMVCC) Range(_ context.Context, start, end []byte, _ ...service.RangeOption) ([]*service.KeyValue, int64, int64, error) {
	out := m.scan(start, end)
	return out, int64(len(out)), 0, nil
}

func (m *seededMVCC) RangeWithConsistency(_ context.Context, start, end []byte, _ consistency.ReadOptions, _ ...service.RangeOption) ([]*service.KeyValue, int64, int64, error) {
	out := m.scan(start, end)
	return out, int64(len(out)), 0, nil
}

func newTwoTenantStore() *seededMVCC {
	return &seededMVCC{store: map[string][]byte{
		"tenantA/db/k1": []byte("a1"),
		"tenantA/db/k2": []byte("a2"),
		"tenantB/db/k1": []byte("b1"),
		"tenantB/db/k2": []byte("b2"),
	}}
}

func TestNamespacedMVCC_RangeNeverLeaksForeignNamespace(t *testing.T) {
	inner := newTwoTenantStore()
	wA := newNamespacedMVCCService(inner, "tenantA/db/", nil)
	ctx := context.Background()

	bounds := []struct {
		name       string
		start, end []byte
	}{
		{"nil_start_nil_end", nil, nil},
		{"empty_start_empty_end", []byte{}, []byte{}},
		{"nil_start_explicit_end", nil, []byte("k9")},
		{"explicit_start_nil_end", []byte("k0"), nil},
	}

	assertOnlyTenantA := func(t *testing.T, kvs []*service.KeyValue) {
		t.Helper()
		got := map[string]bool{}
		for _, k := range kvs {
			ks := string(k.Key)
			if strings.Contains(ks, "tenantB") {
				t.Fatalf("CROSS-TENANT LEAK: foreign namespace key returned: %q", ks)
			}
			got[ks] = true
		}
		// tenantA's own keys (prefix-stripped) must still be returned, proving
		// the assertion is not vacuously satisfied by an empty result.
		if !got["k1"] || !got["k2"] {
			t.Fatalf("expected tenantA keys k1,k2 (stripped), got %v", got)
		}
		if len(got) != 2 {
			t.Fatalf("expected exactly 2 keys, got %v", got)
		}
	}

	for _, b := range bounds {
		t.Run("Range/"+b.name, func(t *testing.T) {
			kvs, _, _, err := wA.Range(ctx, b.start, b.end)
			if err != nil {
				t.Fatal(err)
			}
			assertOnlyTenantA(t, kvs)
		})
		t.Run("RangeWithConsistency/"+b.name, func(t *testing.T) {
			kvs, _, _, err := wA.RangeWithConsistency(ctx, b.start, b.end, consistency.ReadOptions{})
			if err != nil {
				t.Fatal(err)
			}
			assertOnlyTenantA(t, kvs)
		})
	}
}

// opRec captures the bounds the namespaced batch/transaction wrappers forward to
// the inner servicer, so range-op lower/upper bound confinement can be asserted.
type opRec struct {
	service.BatchServicer
	keys     []string
	rangeEnd []string
	cmpKeys  []string
}

func (m *opRec) record(ops []service.Op) {
	for _, op := range ops {
		m.keys = append(m.keys, string(op.Key))
		m.rangeEnd = append(m.rangeEnd, string(op.RangeEnd))
	}
}

func (m *opRec) Execute(_ context.Context, ops []service.Op) (*service.BatchResponse, error) {
	m.record(ops)
	return &service.BatchResponse{}, nil
}

func (m *opRec) txExecute(cmp []service.Compare, ok []service.Op) {
	for _, c := range cmp {
		m.cmpKeys = append(m.cmpKeys, string(c.Key))
	}
	m.record(ok)
}

// executeTxn records a transaction's compares and success ops. A distinct name
// avoids colliding with the batch Execute above.
func (m *opRec) executeTxn(cmp []service.Compare, ok []service.Op) (*service.TransactionResponse, error) {
	m.txExecute(cmp, ok)
	return &service.TransactionResponse{}, nil
}

func TestNamespacedBatch_RangeOpLowerBoundConfined(t *testing.T) {
	rec := &opRec{}
	w := newNamespacedBatchService(rec, "tenantA/db/")
	// A range op (OpRange) with an absent lower bound and absent end. Before the
	// fix the lower bound stayed nil (whole-store start) and the end stayed nil
	// (whole-store end), scanning every namespace.
	if _, err := w.Execute(context.Background(), []service.Op{{Type: service.OpRange}}); err != nil {
		t.Fatal(err)
	}
	if rec.keys[0] != "tenantA/db/" {
		t.Errorf("range-op lower bound = %q, want confined to %q", rec.keys[0], "tenantA/db/")
	}
	if rec.rangeEnd[0] != "tenantA/db0" {
		t.Errorf("range-op upper bound = %q, want namespace successor %q", rec.rangeEnd[0], "tenantA/db0")
	}
}

func TestNamespacedBatch_SingleKeyOpNilEndPreserved(t *testing.T) {
	rec := &opRec{}
	w := newNamespacedBatchService(rec, "tenantA/db/")
	// A single-key put must keep a nil RangeEnd so it is not misread as a range.
	if _, err := w.Execute(context.Background(), []service.Op{{Type: service.OpPut, Key: []byte("k"), Value: []byte("v")}}); err != nil {
		t.Fatal(err)
	}
	if rec.keys[0] != "tenantA/db/k" {
		t.Errorf("single-key op key = %q", rec.keys[0])
	}
	if rec.rangeEnd[0] != "" {
		t.Errorf("single-key op RangeEnd = %q, want empty (nil preserved)", rec.rangeEnd[0])
	}
}

// TestNamespacedTransaction_RangeOpConfined proves a delete-range op with an
// absent lower bound is confined to the namespace prefix, exactly like the
// batch service (TestNamespacedBatch_RangeOpLowerBoundConfined).
func TestNamespacedTransaction_RangeOpConfined(t *testing.T) {
	rec := &opRec{}
	w := newNamespacedTransactionService(txnAdapter{rec}, "tenantA/db/")
	_, err := w.Execute(context.Background(),
		nil,
		[]service.Op{{Type: service.OpDelete, RangeEnd: []byte("z")}},
		nil)
	if err != nil {
		t.Fatal(err)
	}
	if rec.keys[0] != "tenantA/db/" {
		t.Errorf("range-op lower bound = %q, want confined to namespace prefix", rec.keys[0])
	}
	if rec.rangeEnd[0] != "tenantA/db/z" {
		t.Errorf("range-op upper bound = %q, want prefixed end", rec.rangeEnd[0])
	}
}

// TestNamespacedTransaction_NilCompareKeyRejected proves a nil Compare key is
// REJECTED rather than silently confined to the bare namespace-prefix literal
// key (L4): unlike a Put/Delete/Get's empty key (which has a well-defined
// "the namespace root key itself" meaning, see prefixKeyBytes), an absent
// compare key has no such target and the un-namespaced state machine rejects
// it outright — namespacing it to a real, almost-certainly-nonexistent key
// would silently change what the malformed request means instead of
// preserving that rejection. See ErrEmptyCompareKey.
func TestNamespacedTransaction_NilCompareKeyRejected(t *testing.T) {
	rec := &opRec{}
	w := newNamespacedTransactionService(txnAdapter{rec}, "tenantA/db/")
	_, err := w.Execute(context.Background(),
		[]service.Compare{{Key: nil}},
		[]service.Op{{Type: service.OpDelete, RangeEnd: []byte("z")}},
		nil)
	if !errors.Is(err, ErrEmptyCompareKey) {
		t.Fatalf("err = %v, want ErrEmptyCompareKey", err)
	}
	if len(rec.cmpKeys) != 0 || len(rec.keys) != 0 {
		t.Fatalf("inner Execute must not be called on a rejected compare, got cmpKeys=%v keys=%v", rec.cmpKeys, rec.keys)
	}
}

// txnAdapter adapts opRec to the TransactionServicer interface.
type txnAdapter struct{ rec *opRec }

func (a txnAdapter) Execute(_ context.Context, cmp []service.Compare, ok, _ []service.Op) (*service.TransactionResponse, error) {
	return a.rec.executeTxn(cmp, ok)
}

func (a txnAdapter) ExecuteWithMode(_ context.Context, cmp []service.Compare, ok, _ []service.Op, _ writemode.Mode) (*service.TransactionResponse, error) {
	return a.rec.executeTxn(cmp, ok)
}

func (a txnAdapter) ExecuteEntity(_ context.Context, _ *service.TransactionEntityRequest) (*service.TransactionEntityResponse, error) {
	return &service.TransactionEntityResponse{}, nil
}

// ---------------------------------------------------------------------------
// The namespace the wrapper writes is the namespace the engine reads back
// (go-qrdb#410)
// ---------------------------------------------------------------------------

// recCreateIndex records the name and config an index create reaches the
// inner servicer with.
type recCreateIndex struct {
	service.IndexServicer
	lastName string
	lastCfg  index.IndexConfig
}

func (m *recCreateIndex) CreateIndex(_ context.Context, name, _ string, cfg index.IndexConfig) error {
	m.lastName = name
	m.lastCfg = cfg
	return nil
}

// TestNamespacedIndex_NameCarriesTheKeyNamespace is the load-bearing
// agreement between two packages. namespacedIndexService prefixes an index
// NAME with tenant.ComposeNamespace, and the engine derives an index's key
// scope by reading that namespace back off the name
// (engine.IndexNamespace). If either side changed its formula, index
// maintenance would silently widen to the whole shard again -- which is the
// defect go-qrdb#410 reported -- or narrow to nothing.
//
// The composite prefix is also what namespacedKVService applies to every KEY,
// so asserting the round trip here asserts that an index's scope is exactly
// its own (tenant, database) keyspace.
func TestNamespacedIndex_NameCarriesTheKeyNamespace(t *testing.T) {
	tests := []struct {
		name     string
		tenantID string
		database string
	}{
		{name: "ordinary pair", tenantID: "acme", database: "sales"},
		{name: "bootstrap pair", tenantID: tenantid.System, database: tenant.DefaultDatabase},
		{name: "empty falls back to the bootstrap pair", tenantID: "", database: ""},
		{name: "dotted database name", tenantID: "acme", database: "sales.v2"},
		{name: "index name shape a collection produces", tenantID: "acme", database: "sales"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			prefix := tenant.ComposeNamespace(tt.tenantID, tt.database)
			rec := &recCreateIndex{}
			w := newNamespacedIndexService(rec, prefix)

			if err := w.CreateIndex(context.Background(), "sales.users.email", "email", index.IndexConfig{
				Name:          "sales.users.email",
				CaseSensitive: true,
			}); err != nil {
				t.Fatalf("CreateIndex: %v", err)
			}

			got := engine.IndexNamespace(rec.lastName)
			if got != prefix {
				t.Fatalf("engine.IndexNamespace(%q) = %q; want the wrapper's prefix %q",
					rec.lastName, got, prefix)
			}
		})
	}
}

// TestNamespacedIndex_ScopeAdmitsOwnKeysOnly observes the same agreement from
// the key side: the scope the engine composes for a namespaced index admits
// the keys namespacedKVService writes for that (tenant, database) pair and no
// other pair's.
func TestNamespacedIndex_ScopeAdmitsOwnKeysOnly(t *testing.T) {
	prefix := tenant.ComposeNamespace("acme", "sales")
	rec := &recCreateIndex{}
	w := newNamespacedIndexService(rec, prefix)
	if err := w.CreateIndex(context.Background(), "users.email", "email", index.IndexConfig{}); err != nil {
		t.Fatalf("CreateIndex: %v", err)
	}

	scope := engine.ComposeIndexScope(rec.lastName, rec.lastCfg.KeyPrefix)

	own := prefix + "__col:sales:users/1"
	if !engine.KeyInScope(scope, []byte(own)) {
		t.Errorf("scope %q excludes its own key %q", scope, own)
	}

	for _, foreign := range []string{
		tenant.ComposeNamespace("evil", "sales") + "__col:sales:users/1",
		tenant.ComposeNamespace("acme", "hr") + "__col:hr:people/1",
		"__col:sales:users/1",
	} {
		if engine.KeyInScope(scope, []byte(foreign)) {
			t.Errorf("scope %q admits foreign key %q", scope, foreign)
		}
	}
}

// TestNamespacedIndex_CreateIndexKeepsDeclaredKeyPrefix states that the
// wrapper does NOT touch a declared key prefix. The prefix is relative to the
// namespace and the engine composes the two, so prefixing it here would apply
// the namespace twice.
func TestNamespacedIndex_CreateIndexKeepsDeclaredKeyPrefix(t *testing.T) {
	prefix := tenant.ComposeNamespace("acme", "sales")
	rec := &recCreateIndex{}
	w := newNamespacedIndexService(rec, prefix)

	if err := w.CreateIndex(context.Background(), "sales.users.email", "email", index.IndexConfig{
		KeyPrefix: "__col:sales:users/",
	}); err != nil {
		t.Fatalf("CreateIndex: %v", err)
	}

	if rec.lastCfg.KeyPrefix != "__col:sales:users/" {
		t.Fatalf("declared KeyPrefix = %q; want it passed through unchanged", rec.lastCfg.KeyPrefix)
	}
	scope := string(engine.ComposeIndexScope(rec.lastName, rec.lastCfg.KeyPrefix))
	if want := prefix + "__col:sales:users/"; scope != want {
		t.Fatalf("composed scope = %q; want %q", scope, want)
	}
}

// newNamespacedKVService is a test fixture: a namespacedKVService that
// prefixes all keys with "{namespace}/" and carries no database guard. The
// server builds its views as literals (see rest_registry.go and
// namespaced_mvcc.go), so this lives beside the tests that use it.
func newNamespacedKVService(inner service.KVServicer, namespace string) *namespacedKVService {
	return &namespacedKVService{
		inner:  inner,
		prefix: namespace + "/",
	}
}

// PutWithLeaseAndMode attaches like PutWithLease; the mode is not modelled.
func (l *sharedLessor) PutWithLeaseAndMode(ctx context.Context, key string, value []byte, id int64, _ writemode.Mode) (*service.KeyValue, error) {
	return l.PutWithLease(ctx, key, value, id)
}

// leaseRegistry resolves (tenant, database) the way the server does -- the
// composite namespace over one shared lessor that serves both the lease
// verbs and the MVCC writes -- for two tenants that each own a database
// named "app".
func leaseRegistry(t *testing.T, lessor *sharedLessor) *restServiceRegistry {
	t.Helper()
	mgr := databasetest.NewManager(nil, t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	for _, owner := range []string{"acme", "globex"} {
		if _, err := mgr.Create(database.DatabaseConfig{TenantID: owner, Name: owner + "app", Backend: database.BackendMemory}); err != nil {
			t.Fatalf("Create: %v", err)
		}
	}
	dbReg := NewDatabaseServiceRegistry("default")
	dbReg.Register("default", &DatabaseServices{Name: "default", MVCC: lessor, Lease: lessor})
	reg, ok := NewRESTServiceRegistry(dbReg, nil, tenantid.System,
		WithRegistryDatabaseManager(mgr),
	).(*restServiceRegistry)
	if !ok {
		t.Fatal("NewRESTServiceRegistry did not return *restServiceRegistry")
	}
	return reg
}

// A write may attach only a lease its own namespace granted. Lease IDs are
// global, so another tenant could attach its key to a lease it does not
// control -- learning the ID is live and tying its key to the owner's revoke
// and expiry -- through every transport's MVCC write and the etcd Put that
// rides on it.
func TestNamespacedMVCC_AttachesOnlyOwnedLeases(t *testing.T) {
	lessor := newSharedLessor()
	reg := leaseRegistry(t, lessor)
	ctx := context.Background()

	acmeLeases, err := reg.LeaseService("acme", "acmeapp")
	if err != nil {
		t.Fatalf("LeaseService(acme): %v", err)
	}
	granted, err := acmeLeases.Grant(ctx, 30)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	globexMVCC, err := reg.MVCCService("globex", "globexapp")
	if err != nil {
		t.Fatalf("MVCCService(globex): %v", err)
	}

	var notFound *service.LeaseNotFoundError
	if _, err := globexMVCC.PutWithLease(ctx, "k", []byte("v"), granted.ID); !errors.As(err, &notFound) {
		t.Errorf("another tenant's PutWithLease = %v, want *service.LeaseNotFoundError", err)
	}
	if _, err := globexMVCC.PutWithLeaseAndMode(ctx, "k", []byte("v"), granted.ID, writemode.Mode(0)); !errors.As(err, &notFound) {
		t.Errorf("another tenant's PutWithLeaseAndMode = %v, want *service.LeaseNotFoundError", err)
	}
	if _, attached := lessor.kv["globex/globexapp/k"]; attached {
		t.Fatal("another tenant's key was attached to the lease")
	}

	// The owner attaches, and no lease (0) needs no ownership.
	acmeMVCC, err := reg.MVCCService("acme", "acmeapp")
	if err != nil {
		t.Fatalf("MVCCService(acme): %v", err)
	}
	if _, err := acmeMVCC.PutWithLease(ctx, "k", []byte("v"), granted.ID); err != nil {
		t.Fatalf("owner PutWithLease: %v", err)
	}
	if lessor.kv["acme/acmeapp/k"] != granted.ID {
		t.Fatalf("the owner's key is not attached: %v", lessor.kv)
	}
	if _, err := acmeMVCC.PutWithLeaseAndMode(ctx, "k2", []byte("v"), granted.ID, writemode.Mode(0)); err != nil {
		t.Fatalf("owner PutWithLeaseAndMode: %v", err)
	}
}

// Without a lease view no lease can be attached; no lease still writes.
func TestNamespacedMVCC_NoLeaseViewRefusesALease(t *testing.T) {
	lessor := newSharedLessor()
	w := newNamespacedMVCCService(lessor, "acme/app/", nil)
	var notFound *service.LeaseNotFoundError
	if _, err := w.PutWithLease(context.Background(), "k", nil, 7); !errors.As(err, &notFound) {
		t.Fatalf("PutWithLease with no lease view = %v, want *service.LeaseNotFoundError", err)
	}
}

// ---------------------------------------------------------------------------
// Tenant / database confinement of a selective restore
//
// The namespaced wrapper is where a restore is bound to one tenant and
// database. These tests pin the two properties that make the binding
// unbypassable: every key the request reaches is derived from the namespace
// prefix, and the guards that prefixing would defeat are evaluated on the
// caller's own request first.
// ---------------------------------------------------------------------------

func TestNamespacedMVCC_RestoreToRevision_PrefixesScopeAndStripsPlan(t *testing.T) {
	rec := newMVCCRec()
	w := newNamespacedMVCCService(rec, "acme/reports/", nil)

	result, err := w.RestoreToRevision(context.Background(), &service.RestoreRevisionRequest{
		Revision: 7,
		Prefix:   "daily/",
	})
	if err != nil {
		t.Fatalf("RestoreToRevision: %v", err)
	}

	if rec.restoreReq.Prefix != "acme/reports/daily/" {
		t.Fatalf("inner prefix = %q, want acme/reports/daily/", rec.restoreReq.Prefix)
	}
	if len(result.Changes) != 1 || result.Changes[0].Key != "daily/x" {
		t.Fatalf("plan keys not stripped to the caller's view: %+v", result.Changes)
	}
}

func TestNamespacedMVCC_RestoreToRevision_PrefixesEveryExplicitKey(t *testing.T) {
	rec := newMVCCRec()
	w := newNamespacedMVCCService(rec, "acme/reports/", nil)

	result, err := w.RestoreToRevision(context.Background(), &service.RestoreRevisionRequest{
		Revision: 7,
		Keys:     []string{"a", "b/c"},
	})
	if err != nil {
		t.Fatalf("RestoreToRevision: %v", err)
	}

	want := []string{"acme/reports/a", "acme/reports/b/c"}
	if len(rec.restoreReq.Keys) != len(want) {
		t.Fatalf("inner keys = %v, want %v", rec.restoreReq.Keys, want)
	}
	for i := range want {
		if rec.restoreReq.Keys[i] != want[i] {
			t.Fatalf("inner keys = %v, want %v", rec.restoreReq.Keys, want)
		}
	}
	for i, expected := range []string{"a", "b/c"} {
		if result.Changes[i].Key != expected {
			t.Fatalf("change %d key = %q, want %q", i, result.Changes[i].Key, expected)
		}
	}
}

// TestNamespacedMVCC_RestoreToRevision_DoesNotMutateCallerRequest proves the
// wrapper builds a new scoped request rather than rewriting the caller's, so a
// caller that reuses a request does not accumulate namespace prefixes.
func TestNamespacedMVCC_RestoreToRevision_DoesNotMutateCallerRequest(t *testing.T) {
	rec := newMVCCRec()
	w := newNamespacedMVCCService(rec, "acme/reports/", nil)

	req := &service.RestoreRevisionRequest{Revision: 7, Keys: []string{"a"}}
	if _, err := w.RestoreToRevision(context.Background(), req); err != nil {
		t.Fatalf("RestoreToRevision: %v", err)
	}
	if req.Keys[0] != "a" {
		t.Fatalf("caller request was mutated: %v", req.Keys)
	}

	if _, err := w.RestoreToRevision(context.Background(), req); err != nil {
		t.Fatalf("second RestoreToRevision: %v", err)
	}
	if rec.restoreReq.Keys[0] != "acme/reports/a" {
		t.Fatalf("prefix accumulated across calls: %q", rec.restoreReq.Keys[0])
	}
}

// TestNamespacedMVCC_RestoreToRevision_RejectsEmptyScopeBeforePrefixing is the
// reason validation precedes prefixing. "acme/reports/" + "" is a non-empty
// prefix the inner service would accept, and it spans this tenant and
// database's entire keyspace — a whole-database rollback reached by supplying
// no scope at all.
func TestNamespacedMVCC_RestoreToRevision_RejectsEmptyScopeBeforePrefixing(t *testing.T) {
	rec := newMVCCRec()
	w := newNamespacedMVCCService(rec, "acme/reports/", nil)

	_, err := w.RestoreToRevision(context.Background(), &service.RestoreRevisionRequest{Revision: 7})
	var empty *service.RestoreScopeEmptyError
	if !errors.As(err, &empty) {
		t.Fatalf("expected *service.RestoreScopeEmptyError, got %#v", err)
	}
	if rec.restoreReq != nil {
		t.Fatalf("an unscoped request reached the inner service: %+v", rec.restoreReq)
	}
}

// TestNamespacedMVCC_RestoreToRevision_RejectsInternalScopeBeforePrefixing is
// the other guard prefixing would defeat: once "__sys:roles/x" has become
// "acme/reports/__sys:roles/x" it is an ordinary user key, and the inner
// service's internal-key guard admits it.
func TestNamespacedMVCC_RestoreToRevision_RejectsInternalScopeBeforePrefixing(t *testing.T) {
	cases := []struct {
		name string
		req  *service.RestoreRevisionRequest
	}{
		{"system prefix", &service.RestoreRevisionRequest{Revision: 7, Prefix: "__sys:"}},
		{"system role prefix", &service.RestoreRevisionRequest{Revision: 7, Prefix: "__sys:roles/"}},
		{"system key", &service.RestoreRevisionRequest{Revision: 7, Keys: []string{"__sys:users/root"}}},
		{"timeseries key", &service.RestoreRevisionRequest{Revision: 7, Keys: []string{"ts:cpu/1"}}},
		{"metric index key", &service.RestoreRevisionRequest{Revision: 7, Keys: []string{"idx:metric:cpu"}}},
		{"tag index key", &service.RestoreRevisionRequest{Revision: 7, Keys: []string{"idx:tag:host"}}},
		{"retention key", &service.RestoreRevisionRequest{Revision: 7, Keys: []string{"retention:cpu"}}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := newMVCCRec()
			w := newNamespacedMVCCService(rec, "acme/reports/", nil)

			_, err := w.RestoreToRevision(context.Background(), tc.req)
			var internal *service.RestoreInternalKeyError
			if !errors.As(err, &internal) {
				t.Fatalf("expected *service.RestoreInternalKeyError, got %#v", err)
			}
			if rec.restoreReq != nil {
				t.Fatalf("an internal-namespace request reached the inner service: %+v", rec.restoreReq)
			}
		})
	}
}

func TestNamespacedMVCC_RestoreToRevision_PropagatesInnerError(t *testing.T) {
	rec := newMVCCRec()
	rec.err = errBoom
	w := newNamespacedMVCCService(rec, "acme/reports/", nil)

	_, err := w.RestoreToRevision(context.Background(), &service.RestoreRevisionRequest{
		Revision: 7, Prefix: "daily/",
	})
	if !errors.Is(err, errBoom) {
		t.Fatalf("expected the inner error, got %#v", err)
	}
}

func TestStripRestoreResult_HandlesNil(t *testing.T) {
	if got := stripRestoreResult(nil, "acme/"); got != nil {
		t.Fatalf("stripRestoreResult(nil) = %v, want nil", got)
	}
}

// TestNamespacedMVCC_RestoreToRevision_ForwardsForce checks the override
// reaches the inner service. A Force flag silently dropped by a wrapper would
// turn an operator's deliberate overwrite into a silent no-op on every
// conflicting key.
func TestNamespacedMVCC_RestoreToRevision_ForwardsForce(t *testing.T) {
	for _, force := range []bool{true, false} {
		rec := newMVCCRec()
		w := newNamespacedMVCCService(rec, "acme/reports/", nil)

		if _, err := w.RestoreToRevision(context.Background(), &service.RestoreRevisionRequest{
			Revision: 7, Prefix: "daily/", Force: force,
		}); err != nil {
			t.Fatalf("force=%v: %v", force, err)
		}
		if rec.restoreReq.Force != force {
			t.Fatalf("force=%v was not forwarded (inner saw %v)", force, rec.restoreReq.Force)
		}
	}
}

// TestNamespacedMVCC_RestoreToRevision_StripsConflictKeys checks conflicts are
// namespaced back to the caller's view like the applied changes are. An
// operator shown a conflict on "acme/reports/daily/x" could not re-issue a
// restore for it: that key does not exist in their namespace.
func TestNamespacedMVCC_RestoreToRevision_StripsConflictKeys(t *testing.T) {
	rec := newMVCCRec()
	rec.conflictKeys = []string{"acme/reports/daily/conflicted"}
	w := newNamespacedMVCCService(rec, "acme/reports/", nil)

	result, err := w.RestoreToRevision(context.Background(), &service.RestoreRevisionRequest{
		Revision: 7, Prefix: "daily/",
	})
	if err != nil {
		t.Fatalf("RestoreToRevision: %v", err)
	}
	if len(result.Conflicts) != 1 || result.Conflicts[0].Key != "daily/conflicted" {
		t.Fatalf("conflicts not stripped to the caller's view: %+v", result.Conflicts)
	}
}

// recordingVectorLocker stands in for a real service.VectorNamespaceLocker,
// recording the order in which locks are acquired and released so a test
// can assert that a write holds its lock across the check AND the write.
type recordingVectorLocker struct {
	mu     sync.Mutex
	events []string
}

func (l *recordingVectorLocker) record(event string) {
	l.mu.Lock()
	l.events = append(l.events, event)
	l.mu.Unlock()
}

func (l *recordingVectorLocker) LockVectorNamespaceWrite(namespace string) func() {
	l.record("write-lock:" + namespace)
	return func() { l.record("write-unlock:" + namespace) }
}

func (l *recordingVectorLocker) LockVectorNamespaceReclaim(namespace string) func() {
	l.record("reclaim-lock:" + namespace)
	return func() { l.record("reclaim-unlock:" + namespace) }
}

// recordingVectorServicer records which mutating call ran and lets the test
// control its outcome. Only the methods a test exercises are overridden;
// every other call panics via the nil embedded VectorServicer.
type recordingVectorServicer struct {
	service.VectorServicer
	called    []string
	upsertErr error
}

func (s *recordingVectorServicer) UpsertVector(ctx context.Context, req *service.UpsertVectorRequest) (*service.UpsertVectorResponse, error) {
	s.called = append(s.called, "UpsertVector")
	if s.upsertErr != nil {
		return nil, s.upsertErr
	}
	return &service.UpsertVectorResponse{ID: req.ID, Success: true}, nil
}

// lockingVectorServicer composes a VectorServicer with a VectorNamespaceLocker
// so newNamespacedVectorService's type assertion finds the locker.
type lockingVectorServicer struct {
	service.VectorServicer
	*recordingVectorLocker
}

func TestNamespacedVectorService_WriteLocksAcrossTheCheckAndTheWrite(t *testing.T) {
	locker := &recordingVectorLocker{}
	inner := &recordingVectorServicer{}
	checked := false
	view := &namespacedVectorService{
		dropFence: dropFence{check: func() error { checked = true; return nil }},
		inner:     inner,
		prefix:    "acme/orders/",
		locker:    locker,
	}

	resp, err := view.UpsertVector(context.Background(), &service.UpsertVectorRequest{ID: 1, Namespace: "default"})
	require.NoError(t, err)
	assert.True(t, resp.Success)
	assert.True(t, checked)
	assert.Equal(t, []string{"UpsertVector"}, inner.called)
	assert.Equal(t, []string{"write-lock:acme/orders/", "write-unlock:acme/orders/"}, locker.events)
}

func TestNamespacedVectorService_RefusalNeverReachesTheInnerWrite(t *testing.T) {
	locker := &recordingVectorLocker{}
	inner := &recordingVectorServicer{}
	refusal := errors.New("dropping")
	view := &namespacedVectorService{
		dropFence: dropFence{check: func() error { return refusal }},
		inner:     inner,
		prefix:    "acme/orders/",
		locker:    locker,
	}

	_, err := view.UpsertVector(context.Background(), &service.UpsertVectorRequest{ID: 1, Namespace: "default"})
	require.ErrorIs(t, err, refusal)
	assert.Empty(t, inner.called)
	// The lock is still released even though the write never ran: a
	// refusal must not leak the namespace lock.
	assert.Equal(t, []string{"write-lock:acme/orders/", "write-unlock:acme/orders/"}, locker.events)
}

func TestNamespacedVectorService_UnlocksEvenWhenTheInnerWriteFails(t *testing.T) {
	locker := &recordingVectorLocker{}
	writeErr := errors.New("storage unavailable")
	inner := &recordingVectorServicer{upsertErr: writeErr}
	view := &namespacedVectorService{
		dropFence: dropFence{check: func() error { return nil }},
		inner:     inner,
		prefix:    "acme/orders/",
		locker:    locker,
	}

	_, err := view.UpsertVector(context.Background(), &service.UpsertVectorRequest{ID: 1, Namespace: "default"})
	require.ErrorIs(t, err, writeErr)
	assert.Equal(t, []string{"write-lock:acme/orders/", "write-unlock:acme/orders/"}, locker.events)
}

func TestNewNamespacedVectorService_DetectsALocker(t *testing.T) {
	locker := &recordingVectorLocker{}
	inner := &lockingVectorServicer{VectorServicer: &recordingVectorServicer{}, recordingVectorLocker: locker}

	view := newNamespacedVectorService(inner, "acme/orders/")
	assert.NotNil(t, view.locker)
}

func TestNewNamespacedVectorService_NoLockerIsFine(t *testing.T) {
	view := newNamespacedVectorService(&recordingVectorServicer{}, "acme/orders/")
	assert.Nil(t, view.locker)

	// A write still works -- guardedWrite with no locker just skips locking.
	resp, err := view.UpsertVector(context.Background(), &service.UpsertVectorRequest{ID: 1, Namespace: "default"})
	require.NoError(t, err)
	assert.True(t, resp.Success)
}
