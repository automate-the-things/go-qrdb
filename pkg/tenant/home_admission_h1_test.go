package tenant

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"sort"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// homeRefusedError is the typed refusal the test admissions return: the
// error a sealed barrier or a tenant being dropped would hand back.
type homeRefusedError struct{ tenantID string }

func (e *homeRefusedError) Error() string { return "home of " + e.tenantID + " refused" }

// switchAdmission is a plain HomeAdmission whose refusal the test turns on
// and off between operations.
type switchAdmission struct{ refuse atomic.Bool }

func (a *switchAdmission) AdmitHome(tenantID string) (func(), error) {
	if a.refuse.Load() {
		return nil, &homeRefusedError{tenantID: tenantID}
	}
	return func() {}, nil
}

// tenantBarrierSnapshot reads every record of the home keyspace in the
// tenant's own barrier (the home store's underlying store), under the
// tenant's key.
func tenantBarrierSnapshot(t *testing.T, f *homeFixture, tenantID string) map[string][]byte {
	t.Helper()
	ctx := context.Background()
	tb, err := f.reg.GetTenant(tenantID)
	if err != nil {
		t.Fatalf("GetTenant(%s): %v", tenantID, err)
	}
	keys, err := tb.List(ctx, HomeName+"/")
	if err != nil {
		t.Fatalf("List tenant barrier: %v", err)
	}
	snap := make(map[string][]byte, len(keys))
	for _, k := range keys {
		v, err := tb.Get(ctx, k)
		if err != nil {
			t.Fatalf("Get tenant barrier %q: %v", k, err)
		}
		snap[k] = bytes.Clone(v)
	}
	return snap
}

func assertSnapshotUnchanged(t *testing.T, step string, before, after map[string][]byte) {
	t.Helper()
	if len(before) != len(after) {
		t.Fatalf("%s: tenant barrier holds %d keys, want %d unchanged", step, len(after), len(before))
	}
	for k, v := range before {
		got, ok := after[k]
		if !ok || !bytes.Equal(got, v) {
			t.Fatalf("%s: tenant barrier key %q = %q (present %v), want %q unchanged", step, k, got, ok, v)
		}
	}
}

// homeStoreMethodsExempt are the methods of the admitted home store that
// are not operations on the home's data: RegisterEntityIndexes declares
// index metadata in memory, takes no admission (see
// TestLocalHomes_WithHomeAdmission_RegisterEntityIndexesNeedsNoAdmission)
// and writes nothing; the test below shows it leaves the store unchanged.
// Namespace is the namespaced wrapper's accessor for its key prefix, a
// constant that reads and writes no record.
var homeStoreMethodsExempt = map[string]bool{"RegisterEntityIndexes": true, "Namespace": true}

// Invariant H1 (docs/plans/923.md, Tests > Group 2): a home whose admission
// refuses fails with the typed refusal on every method and writes nothing;
// it never answers "not found" or an empty result. Admitted again, every
// key it held reads back. Standalone over LocalHomes on a real barrier
// registry; the raft path is pkg/server/rest_registry_home_test.go (group 4).
func TestAdmittedHomeStore_RefusedHomeFailsClosedOnEveryMethod(t *testing.T) {
	ctx := context.Background()
	admission := &switchAdmission{}
	f, store := admittedHomeFixture(t, admission)

	seed := map[string][]byte{
		"users/alice": []byte("v"),
		"users/carol": []byte("c"),
		"users/guard": []byte("g"),
	}
	for k, v := range seed {
		if err := store.Put(ctx, k, v); err != nil {
			t.Fatalf("Put(%s) while admitted: %v", k, err)
		}
	}
	before := tenantBarrierSnapshot(t, f, "vault")

	admission.refuse.Store(true)
	ops := homeStoreOps(t, store)

	// Every method of the admitted store at this head is either an
	// operation in ops or a named exemption: a method added later without a
	// refusal case fails here.
	// Both the store handed out and the admitted layer under it are checked.
	for _, typ := range []reflect.Type{reflect.TypeOf(store), reflect.TypeOf((*admittedHomeStore)(nil))} {
		for i := range typ.NumMethod() {
			name := typ.Method(i).Name
			if _, ok := ops[name]; !ok && !homeStoreMethodsExempt[name] {
				t.Errorf("%s method %s has no refusal case", typ, name)
			}
		}
	}

	names := make([]string, 0, len(ops))
	for name := range ops {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		err := ops[name]()
		var refused *homeRefusedError
		if !errors.As(err, &refused) {
			t.Errorf("%s on a refused home = %v, want the typed refusal (never not-found or empty)", name, err)
			continue
		}
		if refused.tenantID != "vault" {
			t.Errorf("%s refused for tenant %q, want vault", name, refused.tenantID)
		}
		assertSnapshotUnchanged(t, name+" on a refused home", before, tenantBarrierSnapshot(t, f, "vault"))
	}
	if err := store.RegisterEntityIndexes("user", []kvstore.EntityIndex{{FieldName: "Name", JSONFieldName: "name"}}); err == nil {
		t.Error("RegisterEntityIndexes on a barrier home store = nil, want the barrier's refusal of indexes")
	}
	assertSnapshotUnchanged(t, "RegisterEntityIndexes on a refused home", before, tenantBarrierSnapshot(t, f, "vault"))

	admission.refuse.Store(false)
	for k, want := range seed {
		got, err := store.Get(ctx, k)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("Get(%s) admitted again = (%q, %v), want %q", k, got, err, want)
		}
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
