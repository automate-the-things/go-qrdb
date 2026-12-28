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

package tenant

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"sort"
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

// tenantBarrierSnapshot reads every record of the tenant's home (the home
// store's underlying store, opened over the tenant's barrier).
func tenantBarrierSnapshot(t *testing.T, f *homeFixture, tenantID string) map[string][]byte {
	t.Helper()
	ctx := context.Background()
	tb, err := f.reg.GetTenant(tenantID)
	if err != nil {
		t.Fatalf("GetTenant(%s): %v", tenantID, err)
	}
	if barrierKeys, err := tb.List(ctx, HomeName+"/"); err != nil || len(barrierKeys) != 0 {
		t.Fatalf("tenant barrier holds home records %v (%v); want none", barrierKeys, err)
	}
	home := homeOpenerOf(f.reg).home(tb)
	if home == nil {
		return map[string][]byte{}
	}
	keys, err := home.List(ctx, "")
	if err != nil {
		t.Fatalf("List tenant home: %v", err)
	}
	snap := make(map[string][]byte, len(keys))
	for _, k := range keys {
		v, err := home.Get(ctx, k)
		if err != nil {
			t.Fatalf("Get tenant home %q: %v", k, err)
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
// constant that reads and writes no record. HasGuardedBatch reports whether
// the tenant barrier applies a guarded batch atomically
// (kvstore.GuardedBatchReporter), a capability of the store, not a record;
// the test below shows it leaves the store unchanged.
var homeStoreMethodsExempt = map[string]bool{"RegisterEntityIndexes": true, "Namespace": true, "HasGuardedBatch": true}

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
	watchable, ok := store.(kvstore.WatchableKVStore)
	if !ok {
		t.Fatal("an admitted home store must offer a watch")
	}
	ops["WatchPrefix"] = func() error { _, err := watchable.WatchPrefix(ctx, "users/", 0); return err }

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
	// RegisterEntityIndexes takes no admission and answers with the home's
	// own capability (the home indexes); it declares in memory and writes
	// nothing to the refused home.
	if err := store.RegisterEntityIndexes("user", []kvstore.EntityIndex{{FieldName: "Name", JSONFieldName: "name"}}); err != nil {
		t.Errorf("RegisterEntityIndexes on a refused home = %v, want the indexing home's success", err)
	}
	assertSnapshotUnchanged(t, "RegisterEntityIndexes on a refused home", before, tenantBarrierSnapshot(t, f, "vault"))
	_ = kvstore.HasGuardedBatch(store)
	assertSnapshotUnchanged(t, "HasGuardedBatch on a refused home", before, tenantBarrierSnapshot(t, f, "vault"))

	admission.refuse.Store(false)
	for k, want := range seed {
		got, err := store.Get(ctx, k)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("Get(%s) admitted again = (%q, %v), want %q", k, got, err, want)
		}
	}
}
