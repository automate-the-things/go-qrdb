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

package tenant

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// countingAdmission is a HomeAdmission that refuses with err when set and
// otherwise counts admissions, releases and the operations in flight. Its
// release is idempotent, as the contract allows a caller to rely on.
type countingAdmission struct {
	err error

	mu       sync.Mutex
	tenants  []string
	admitted int
	released int
	inflight int
}

var _ HomeAdmission = (*countingAdmission)(nil)

func (a *countingAdmission) AdmitHome(tenantID string) (func(), error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.tenants = append(a.tenants, tenantID)
	if a.err != nil {
		return nil, a.err
	}
	a.admitted++
	a.inflight++
	var once sync.Once
	return func() {
		once.Do(func() {
			a.mu.Lock()
			defer a.mu.Unlock()
			a.released++
			a.inflight--
		})
	}, nil
}

func (a *countingAdmission) counts() (admitted, released, inflight int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.admitted, a.released, a.inflight
}

// admittedHomeFixture returns an isolated tenant's home store from a
// LocalHomes gated by admission, and the fixture holding its barrier.
func admittedHomeFixture(t *testing.T, admission HomeAdmission) (*homeFixture, kvstore.KVStore) {
	t.Helper()
	f := newHomeFixture(t)
	f.createIsolated(t, "vault", TenantIsolationPolicyInherit)
	homes := newTestLocalHomes(t, f.reg, WithHomeAdmission(admission))
	store, err := homes.HomeStore(context.Background(), "vault")
	if err != nil {
		t.Fatalf("HomeStore: %v", err)
	}
	return f, store
}

// homeStoreOps is every data operation of a home store, each named, run
// against store; the index operations run before any registration, so the
// namespaced store above delegates them rather than refusing them itself.
func homeStoreOps(t *testing.T, store kvstore.KVStore) map[string]func() error {
	t.Helper()
	return homeStoreOpsWithContext(context.Background(), t, store)
}

// homeStoreOpsWithContext is homeStoreOps with every operation made under
// ctx, so a ContextHomeAdmission can be shown the operation's own context.
func homeStoreOpsWithContext(ctx context.Context, t *testing.T, store kvstore.KVStore) map[string]func() error {
	t.Helper()
	atomicStore, ok := store.(kvstore.AtomicKVStore)
	if !ok {
		t.Fatal("an admitted home store must keep the barrier's atomic capability")
	}
	guarded, ok := store.(kvstore.MultiGuardedBatchKVStore)
	if !ok {
		t.Fatal("an admitted home store must keep the barrier's guarded-batch capability")
	}
	return map[string]func() error{
		"Put":    func() error { return store.Put(ctx, "users/alice", []byte("v")) },
		"Get":    func() error { _, err := store.Get(ctx, "users/alice"); return err },
		"Delete": func() error { return store.Delete(ctx, "users/gone") },
		"Scan": func() error {
			return store.Scan(ctx, "users/", func(string, []byte) error { return nil })
		},
		"List":       func() error { _, err := store.List(ctx, "users/"); return err },
		"Exists":     func() error { _, err := store.Exists(ctx, "users/alice"); return err },
		"QueryIndex": func() error { _, err := store.QueryIndex(ctx, "by-name", []byte("a")); return err },
		"ScanIndex":  func() error { _, err := store.ScanIndex(ctx, "by-name", nil, nil); return err },
		"QueryCompoundIndex": func() error {
			_, err := store.QueryCompoundIndex(ctx, "by-pair", [][]byte{[]byte("a")})
			return err
		},
		"ScanCompoundIndex": func() error {
			_, err := store.ScanCompoundIndex(ctx, "by-pair", [][]byte{[]byte("a")}, nil, nil)
			return err
		},
		"PutIfAbsent": func() error { _, err := atomicStore.PutIfAbsent(ctx, "users/bob", []byte("b")); return err },
		"CompareAndDelete": func() error {
			_, err := atomicStore.CompareAndDelete(ctx, "users/carol", []byte("c"))
			return err
		},
		"CompareAndSwap": func() error {
			_, err := atomicStore.CompareAndSwap(ctx, "users/alice", []byte("v"), []byte("w"))
			return err
		},
		"SwapErasingHistory": func() error {
			_, err := kvstore.SwapErasingHistory(ctx, store, "users/alice", []byte("w"), []byte("x"))
			return err
		},
		"PutAllIfUnchanged": func() error {
			_, err := guarded.PutAllIfUnchanged(ctx, "users/guard", nil, []kvstore.KV{{Key: "users/dave", Value: []byte("d")}})
			return err
		},
		"PutAllIfAllUnchanged": func() error {
			_, err := guarded.PutAllIfAllUnchanged(ctx, []kvstore.Guard{{Key: "users/guard"}}, []kvstore.KV{{Key: "users/erin", Value: []byte("e")}})
			return err
		},
	}
}

// compoundIndexOps are the homeStoreOps this package's in-memory test home
// answers as unsupported once admitted (kvstore.MemoryKVStore keeps no
// compound indexes): that is the home's answer, not the admission's. The
// standalone engine's own indexes are covered in pkg/server/lifecycle.
var compoundIndexOps = map[string]bool{"QueryCompoundIndex": true, "ScanCompoundIndex": true}

// A refused admission refuses every data operation with its own error,
// unchanged, and nothing reaches the barrier.
func TestLocalHomes_WithHomeAdmission_RefusesEveryOperation(t *testing.T) {
	errFenced := errors.New("fenced")
	admission := &countingAdmission{err: errFenced}
	f, store := admittedHomeFixture(t, admission)

	ops := homeStoreOps(t, store)
	for name, op := range ops {
		if err := op(); !errors.Is(err, errFenced) {
			t.Errorf("%s under a refused admission = %v, want the admission's error", name, err)
		}
	}
	if got := len(admission.tenants); got != len(ops) {
		t.Fatalf("admission asked %d times, want once per operation (%d)", got, len(ops))
	}
	for _, id := range admission.tenants {
		if id != "vault" {
			t.Fatalf("admission asked for tenant %q, want vault", id)
		}
	}
	tb, err := f.reg.GetTenant("vault")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	keys, err := tb.List(context.Background(), HomeName+"/")
	if err != nil || len(keys) != 0 {
		t.Fatalf("barrier holds %v (%v) under a refused admission; want nothing", keys, err)
	}
	if home := homeOpenerOf(f.reg).home(tb); home != nil {
		keys, err := home.List(context.Background(), "")
		if err != nil || len(keys) != 0 {
			t.Fatalf("home holds %v (%v) under a refused admission; want nothing", keys, err)
		}
	}
}

// An admitted operation runs against the barrier and releases its admission
// exactly once, whatever the operation returns.
func TestLocalHomes_WithHomeAdmission_AdmitsAndReleasesEachOperation(t *testing.T) {
	admission := &countingAdmission{}
	f, store := admittedHomeFixture(t, admission)

	// The index the index operations name, declared on an entity type the
	// operations never write: the declaration takes no admission and reaches
	// the home inside the first admitted operation.
	if err := store.RegisterEntityIndexes("groups", []kvstore.EntityIndex{{FieldName: "Name", JSONFieldName: "name", IndexName: "by-name"}}); err != nil {
		t.Fatalf("RegisterEntityIndexes: %v", err)
	}
	ops := homeStoreOps(t, store)
	for _, name := range []string{"Put", "Get", "Exists", "List", "Scan", "PutIfAbsent", "CompareAndSwap", "SwapErasingHistory",
		"CompareAndDelete", "Delete", "PutAllIfUnchanged", "PutAllIfAllUnchanged",
		"QueryIndex", "ScanIndex", "QueryCompoundIndex", "ScanCompoundIndex"} {
		err := ops[name]()
		if compoundIndexOps[name] {
			if !errors.Is(err, kvstore.ErrIndexUnsupported) {
				t.Errorf("%s admitted = %v, want the test home's kvstore.ErrIndexUnsupported", name, err)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s admitted = %v, want success", name, err)
		}
	}
	admitted, released, inflight := admission.counts()
	if admitted != len(ops) || released != admitted || inflight != 0 {
		t.Fatalf("admitted %d, released %d, in flight %d; want %d, %d, 0", admitted, released, inflight, len(ops), len(ops))
	}
	home := tenantHome(t, f, "vault")
	ctx := context.Background()
	for key, want := range map[string]string{"users/alice": "x", "users/bob": "b", "users/dave": "d", "users/erin": "e"} {
		got, err := home.Get(ctx, key)
		if err != nil || string(got) != want {
			t.Errorf("home Get(%s) = (%q, %v), want %q", key, got, err, want)
		}
	}
}

// A Scan holds its admission while its callback runs, so a drain waiting on
// the admission waits for the whole scan.
func TestLocalHomes_WithHomeAdmission_ScanHoldsAdmissionThroughCallbacks(t *testing.T) {
	admission := &countingAdmission{}
	_, store := admittedHomeFixture(t, admission)
	ctx := context.Background()
	if err := store.Put(ctx, "users/alice", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	called := false
	err := store.Scan(ctx, "users/", func(string, []byte) error {
		called = true
		if _, _, inflight := admission.counts(); inflight != 1 {
			t.Errorf("in flight during the Scan callback = %d, want 1", inflight)
		}
		return nil
	})
	if err != nil || !called {
		t.Fatalf("Scan = %v, callback called %v; want success with one record", err, called)
	}
	if _, _, inflight := admission.counts(); inflight != 0 {
		t.Fatalf("in flight after the Scan = %d, want 0", inflight)
	}
}

// RegisterEntityIndexes reads and writes no record and so asks no
// admission; it answers with the home's own capability: the home indexes,
// so the registration succeeds.
func TestLocalHomes_WithHomeAdmission_RegisterEntityIndexesNeedsNoAdmission(t *testing.T) {
	admission := &countingAdmission{err: errors.New("fenced")}
	_, store := admittedHomeFixture(t, admission)
	err := store.RegisterEntityIndexes("user", []kvstore.EntityIndex{{FieldName: "Name", JSONFieldName: "name"}})
	if err != nil {
		t.Fatalf("RegisterEntityIndexes = %v, want success on an indexing home", err)
	}
	if n := len(admission.tenants); n != 0 {
		t.Fatalf("RegisterEntityIndexes asked admission %d times, want 0", n)
	}
}

// An index declared while the home is fenced reaches the home inside the
// first operation admitted after the fence, before that operation runs: the
// records it writes are indexed.
func TestLocalHomes_WithHomeAdmission_DeclaredIndexReachesTheHomeWhenAdmitted(t *testing.T) {
	ctx := context.Background()
	admission := &switchAdmission{}
	admission.refuse.Store(true)
	_, store := admittedHomeFixture(t, admission)
	if err := store.RegisterEntityIndexes("groups", []kvstore.EntityIndex{{FieldName: "Name", JSONFieldName: "name", IndexName: "by-name"}}); err != nil {
		t.Fatalf("RegisterEntityIndexes while fenced: %v", err)
	}
	if err := store.Put(ctx, "groups/1", []byte(`{"name":"ops"}`)); err == nil {
		t.Fatal("Put while fenced = nil, want the refusal")
	}

	admission.refuse.Store(false)
	if err := store.Put(ctx, "groups/1", []byte(`{"name":"ops"}`)); err != nil {
		t.Fatalf("Put admitted: %v", err)
	}
	got, err := store.QueryIndex(ctx, "by-name", []byte("ops"))
	if err != nil {
		t.Fatalf("QueryIndex(by-name): %v", err)
	}
	if len(got) != 1 || string(got[0]) != "groups/1" {
		t.Fatalf("QueryIndex(by-name, ops) = %q, want the record written after the fence", got)
	}
}

// TestLocalHomes_MigrationKeepsTheHandleAndItsDeclarations: a barrier a
// migration installs (ReplaceTenantBarrier) serves the same incarnation of
// the tenant, so HomeStore keeps handing out the store the declarations
// were made on, and the first write through the replacement barrier takes
// them (review finding 9).
func TestLocalHomes_MigrationKeepsTheHandleAndItsDeclarations(t *testing.T) {
	ctx := context.Background()
	admission := &switchAdmission{}
	admission.refuse.Store(true)
	f := newHomeFixture(t)
	f.createIsolated(t, "vault", TenantIsolationPolicyInherit)
	homes := newTestLocalHomes(t, f.reg, WithHomeAdmission(admission))
	store, err := homes.HomeStore(ctx, "vault")
	if err != nil {
		t.Fatalf("HomeStore: %v", err)
	}
	if err := store.RegisterEntityIndexes("groups", []kvstore.EntityIndex{{FieldName: "Name", JSONFieldName: "name", IndexName: "by-name"}}); err != nil {
		t.Fatalf("RegisterEntityIndexes while fenced: %v", err)
	}
	tb, err := f.reg.GetTenant("vault")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if err := f.reg.ReplaceTenantBarrier("vault", seal.WrapTenantBarrier("vault", tb.Barrier())); err != nil {
		t.Fatalf("ReplaceTenantBarrier: %v", err)
	}
	again, err := homes.HomeStore(ctx, "vault")
	if err != nil {
		t.Fatalf("HomeStore after the migration: %v", err)
	}
	if again != store {
		t.Fatal("the migration's barrier got a new home store, without the declarations made on the first")
	}
	admission.refuse.Store(false)
	if err := again.Put(ctx, "groups/1", []byte(`{"name":"ops"}`)); err != nil {
		t.Fatalf("Put admitted: %v", err)
	}
	got, err := again.QueryIndex(ctx, "by-name", []byte("ops"))
	if err != nil || len(got) != 1 {
		t.Fatalf("QueryIndex(by-name, ops) = %q, %v; want the record written through the replacement barrier", got, err)
	}
}

// TestLocalHomes_WithHomeIndexCheck_RefusesUnsupportedIndexAtTheCall pins
// the kvstore.KVStore contract under an admission: registration is where a
// caller learns the capability, so an unsupported definition is refused at
// the call, with the home's typed error and no admission, and is never
// recorded; a supported one passes the same check and is recorded.
func TestLocalHomes_WithHomeIndexCheck_RefusesUnsupportedIndexAtTheCall(t *testing.T) {
	ctx := context.Background()
	f := newHomeFixture(t)
	f.createIsolated(t, "vault", TenantIsolationPolicyInherit)
	admission := &countingAdmission{}
	var checked int
	check := func(_ string, indexes []kvstore.EntityIndex) error {
		checked++
		for _, ei := range indexes {
			if ei.IsCompound() {
				return kvstore.ErrIndexUnsupported
			}
		}
		return nil
	}
	homes := newTestLocalHomes(t, f.reg, WithHomeAdmission(admission), WithHomeIndexCheck(check))
	store, err := homes.HomeStore(ctx, "vault")
	if err != nil {
		t.Fatalf("HomeStore: %v", err)
	}
	admitted, ok := store.(*admittedHomeStore)
	if !ok {
		t.Fatalf("HomeStore = %T, want *admittedHomeStore", store)
	}

	compound := []kvstore.EntityIndex{{FieldNames: []string{"Team", "Name"}, JSONFieldNames: []string{"team", "name"}}}
	if err := store.RegisterEntityIndexes("groups", compound); !errors.Is(err, kvstore.ErrIndexUnsupported) {
		t.Fatalf("RegisterEntityIndexes(compound) = %v, want kvstore.ErrIndexUnsupported at the call", err)
	}
	if checked != 1 {
		t.Fatalf("capability checked %d times, want 1", checked)
	}
	if n := len(admission.tenants); n != 0 {
		t.Fatalf("RegisterEntityIndexes asked admission %d times, want 0", n)
	}
	admitted.indexes.mu.Lock()
	recorded := len(admitted.indexes.decls)
	admitted.indexes.mu.Unlock()
	if recorded != 0 {
		t.Fatalf("refused declaration recorded: %d declarations, want 0", recorded)
	}
	if err := store.Put(ctx, "groups/1", []byte(`{"name":"ops"}`)); err != nil {
		t.Fatalf("Put after the refused registration: %v", err)
	}

	if err := store.RegisterEntityIndexes("groups", []kvstore.EntityIndex{{FieldName: "Name", JSONFieldName: "name", IndexName: "by-name"}}); err != nil {
		t.Fatalf("RegisterEntityIndexes(supported) = %v, want nil", err)
	}
	admitted.indexes.mu.Lock()
	recorded = len(admitted.indexes.decls)
	admitted.indexes.mu.Unlock()
	if recorded != 1 {
		t.Fatalf("supported declaration: %d declarations recorded, want 1", recorded)
	}
}

// An admitted store re-resolves the tenant's barrier for each operation: one
// the registry no longer holds fails the operation instead of serving a
// barrier that was replaced.
func TestLocalHomes_WithHomeAdmission_ResolvesTheCurrentBarrier(t *testing.T) {
	admission := &countingAdmission{}
	f, store := admittedHomeFixture(t, admission)
	ctx := context.Background()
	if err := store.Put(ctx, "users/alice", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := f.reg.UnregisterTenant("vault"); err != nil {
		t.Fatalf("UnregisterTenant: %v", err)
	}
	if _, err := store.Get(ctx, "users/alice"); err == nil {
		t.Fatal("Get after the barrier left the registry must fail, not read the old barrier")
	}
	if err := store.RegisterEntityIndexes("user", nil); err == nil {
		t.Fatal("RegisterEntityIndexes after the barrier left the registry must fail")
	}
	if _, released, inflight := admission.counts(); inflight != 0 || released == 0 {
		t.Fatalf("released %d, in flight %d after a failed resolution; want every admission released", released, inflight)
	}
}

// Without WithHomeAdmission no admission is asked: the home store runs each
// operation on the tenant's home directly.
func TestLocalHomes_WithoutAdmission_StoreIsUnadmitted(t *testing.T) {
	f := newHomeFixture(t)
	f.createIsolated(t, "vault", TenantIsolationPolicyInherit)
	homes := newTestLocalHomes(t, f.reg)
	if homes.admission != nil {
		t.Fatal("LocalHomes without WithHomeAdmission holds an admission")
	}
	ctx := context.Background()
	store, err := homes.HomeStore(ctx, "vault")
	if err != nil {
		t.Fatalf("HomeStore: %v", err)
	}
	if err := store.Put(ctx, "users/alice", []byte("v")); err != nil {
		t.Fatalf("Put without admission: %v", err)
	}
	if got, err := tenantHome(t, f, "vault").Get(ctx, "users/alice"); err != nil || string(got) != "v" {
		t.Fatalf("home Get(users/alice) = (%q, %v), want the record written without admission", got, err)
	}
}

type opMarkKey struct{}

// markingAdmission is a ContextHomeAdmission that admits an operation only
// when its context carries the test's mark, recording each call.
type markingAdmission struct {
	mu        sync.Mutex
	ctxCalls  []any
	plain     int
	inflight  int
	completed int
}

func (a *markingAdmission) AdmitHome(string) (func(), error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.plain++
	return nil, errors.New("AdmitHome called on a ContextHomeAdmission")
}

func (a *markingAdmission) AdmitHomeContext(ctx context.Context, tenantID string) (func(), error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	mark := ctx.Value(opMarkKey{})
	a.ctxCalls = append(a.ctxCalls, mark)
	if mark == nil {
		return nil, &homeRefusedError{tenantID: tenantID}
	}
	a.inflight++
	return func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		a.inflight--
		a.completed++
	}, nil
}

func (a *markingAdmission) snapshot() (ctxCalls []any, plain, inflight, completed int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]any(nil), a.ctxCalls...), a.plain, a.inflight, a.completed
}

var _ ContextHomeAdmission = (*markingAdmission)(nil)

// An admission that implements ContextHomeAdmission is asked through
// AdmitHomeContext with the operation's own context on every method, never
// through AdmitHome: a context-marked operation is admitted, an unmarked
// one refused, on the real local home store.
func TestAdmittedHomeStore_ContextAdmissionSeesTheOperationContext(t *testing.T) {
	admission := &markingAdmission{}
	_, store := admittedHomeFixture(t, admission)

	marked := context.WithValue(context.Background(), opMarkKey{}, "op")
	ops := homeStoreOpsWithContext(marked, t, store)
	for name, op := range ops {
		var refused *homeRefusedError
		if err := op(); errors.As(err, &refused) {
			t.Errorf("%s under a marked context refused: %v", name, err)
		}
	}
	calls, plain, inflight, completed := admission.snapshot()
	if len(calls) != len(ops) {
		t.Fatalf("AdmitHomeContext called %d times, want once per operation (%d)", len(calls), len(ops))
	}
	for i, mark := range calls {
		if mark != "op" {
			t.Fatalf("call %d saw mark %v, want the operation's context", i, mark)
		}
	}
	if plain != 0 {
		t.Fatalf("AdmitHome called %d times on a ContextHomeAdmission, want 0", plain)
	}
	if inflight != 0 || completed != len(ops) {
		t.Fatalf("in flight %d, completed %d; want every admission released (%d)", inflight, completed, len(ops))
	}

	for name, op := range homeStoreOpsWithContext(context.Background(), t, store) {
		var refused *homeRefusedError
		if err := op(); !errors.As(err, &refused) {
			t.Errorf("%s under an unmarked context = %v, want the typed refusal", name, err)
		}
	}
	if calls, plain, _, _ = admission.snapshot(); len(calls) != 2*len(ops) || plain != 0 {
		t.Fatalf("after unmarked ops: %d context calls, %d plain; want %d and 0", len(calls), plain, 2*len(ops))
	}
}

// A plain HomeAdmission (no AdmitHomeContext) is still asked through
// AdmitHome, once per operation.
func TestAdmittedHomeStore_PlainAdmissionCalledThroughAdmitHome(t *testing.T) {
	admission := &countingAdmission{}
	_, store := admittedHomeFixture(t, admission)
	if _, ok := HomeAdmission(admission).(ContextHomeAdmission); ok {
		t.Fatal("countingAdmission must be a plain HomeAdmission for this test")
	}
	ops := homeStoreOpsWithContext(context.WithValue(context.Background(), opMarkKey{}, "op"), t, store)
	for _, op := range ops {
		_ = op()
	}
	admitted, released, inflight := admission.counts()
	if admitted != len(ops) || released != len(ops) || inflight != 0 {
		t.Fatalf("AdmitHome admitted %d, released %d, in flight %d; want %d, %d, 0", admitted, released, inflight, len(ops), len(ops))
	}
}
