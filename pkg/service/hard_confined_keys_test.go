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

package service

import (
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/holds"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// delegationPolicyKey is a standing delegation policy's record, as pkg/cert writes
// it for a shared tenant: confined whole, whatever its suffix.
const delegationPolicyKey = delegationPolicyConfinedPrefix + "acme/billing"

// TestHardConfinedKV_RefusesEveryVerbOnADelegationPolicy: an embedded
// caller holding kv:put cannot forge, read, delete or enumerate a
// delegation policy (go-qrdb#1187).
func TestHardConfinedKV_RefusesEveryVerbOnADelegationPolicy(t *testing.T) {
	ctx := context.Background()
	fake := newFakeKV()
	fake.store[delegationPolicyKey] = []byte(`{"principal":"billing"}`)
	kv := NewHardConfinedKV(fake)

	if err := kv.Put(ctx, delegationPolicyKey, []byte(`{"principal":"billing","scope":["*"]}`)); err == nil {
		t.Fatal("Put on a policy key succeeded")
	} else {
		assertHardConfinedError(t, err)
		if strings.Contains(err.Error(), "billing") {
			t.Fatalf("the refusal echoes the key: %v", err)
		}
	}
	if _, err := kv.Get(ctx, delegationPolicyKey); err == nil {
		t.Fatal("Get on a policy key succeeded")
	} else {
		assertHardConfinedError(t, err)
	}
	if err := kv.Delete(ctx, delegationPolicyKey); err == nil {
		t.Fatal("Delete on a policy key succeeded")
	} else {
		assertHardConfinedError(t, err)
	}
	for _, root := range []string{delegationPolicyConfinedPrefix, delegationPolicyConfinedPrefix + "acme/"} {
		if _, err := kv.List(ctx, root); err == nil {
			t.Fatalf("List(%q) succeeded", root)
		} else {
			assertHardConfinedError(t, err)
		}
		if _, err := kv.ListAll(ctx, root); err == nil {
			t.Fatalf("ListAll(%q) succeeded", root)
		} else {
			assertHardConfinedError(t, err)
		}
		if _, err := kv.Scan(ctx, root); err == nil {
			t.Fatalf("Scan(%q) succeeded", root)
		} else {
			assertHardConfinedError(t, err)
		}
	}
	if string(fake.store[delegationPolicyKey]) != `{"principal":"billing"}` {
		t.Fatalf("the policy record changed: %s", fake.store[delegationPolicyKey])
	}

	// A broader sweep does not surface it either.
	data, err := kv.Scan(ctx, InternalKeyPrefixSystem)
	if err != nil {
		t.Fatalf("Scan(%q): %v", InternalKeyPrefixSystem, err)
	}
	if _, ok := data[delegationPolicyKey]; ok {
		t.Fatal("a __sys: sweep returned the policy record")
	}
}

// TestHardConfinedTransaction_RefusesADelegationPolicy: a transaction
// cannot write or compare against a policy either.
func TestHardConfinedTransaction_RefusesADelegationPolicy(t *testing.T) {
	ctx := context.Background()
	fake := &fakeTxn{}
	txn := NewHardConfinedTransaction(fake)
	ops := []Op{{Type: OpPut, Key: []byte(delegationPolicyKey), Value: []byte("x")}}
	if _, err := txn.Execute(ctx, nil, ops, nil); err == nil {
		t.Fatal("a transaction writing a policy succeeded")
	} else {
		assertHardConfinedError(t, err)
	}
	ranged := []Op{{Type: OpDelete, Key: []byte(delegationPolicyConfinedPrefix), RangeEnd: []byte(delegationPolicyConfinedPrefix + "\xff")}}
	if _, err := txn.Execute(ctx, nil, ranged, nil); err == nil {
		t.Fatal("a transaction deleting the policy range succeeded")
	} else {
		assertHardConfinedError(t, err)
	}
	if fake.called {
		t.Fatal("a refused transaction reached the underlying servicer")
	}
}

// TestHardConfinedKeys_PolicyPrefixIsWholeAndCAPrefixesStayMaterialOnly
// pins the two rules side by side, and pkg/cert's own narrow self-scan.
func TestHardConfinedKeys_PolicyPrefixIsWholeAndCAPrefixesStayMaterialOnly(t *testing.T) {
	for key, want := range map[string]bool{
		delegationPolicyKey:                                  true,
		delegationPolicyConfinedPrefix:                       true,
		delegationPolicyConfinedPrefix + "acme/x/cert":       true,
		InternalKeyPrefixSystem + "cert_ca/acme/material":    true,
		InternalKeyPrefixSystem + "cert_ca/acme/certificate": false,
		InternalKeyPrefixSystem + "cert_delegation":          false,
	} {
		if got := isHardConfinedKey(key); got != want {
			t.Errorf("isHardConfinedKey(%q) = %v, want %v", key, got, want)
		}
	}
	if !isHardConfinedRoot(delegationPolicyConfinedPrefix) {
		t.Error("the policy prefix is not a confined root")
	}
	if !hardConfinedPrefixOverlaps(InternalKeyPrefixSystem) || !hardConfinedRangeOverlaps(delegationPolicyConfinedPrefix+"a", delegationPolicyConfinedPrefix+"b") {
		t.Error("a sweep over the policy prefix does not overlap it")
	}
	if !isHardConfinedKeyForScan(delegationPolicyKey, InternalKeyPrefixSystem) {
		t.Error("a __sys: sweep keeps the policy record")
	}
	if isHardConfinedKeyForScan(delegationPolicyKey, delegationPolicyConfinedPrefix+"acme/") {
		t.Error("pkg/cert's own narrow self-scan loses the policy record")
	}
	if got := (&HardConfinedKeyError{Key: delegationPolicyKey}).Error(); strings.Contains(got, "acme") || !strings.Contains(got, delegationPolicyConfinedPrefix) {
		t.Errorf("refusal = %q, want the namespace and not the key", got)
	}
}

// TestHardConfinedKV_RefusesEveryVerbOnTheFirstBootHandoffs: the pending
// system SO and pending admin certificate records authorize an enrolment,
// so an embedded caller holding kv:put can neither forge, read, replace
// nor delete them, and a broader sweep does not surface them (PR #1579
// review round 2, P0).
func TestHardConfinedKV_RefusesEveryVerbOnTheFirstBootHandoffs(t *testing.T) {
	for _, key := range []string{pendingSystemSOConfinedKey, pendingAdminCertConfinedKey} {
		t.Run(key, func(t *testing.T) {
			ctx := context.Background()
			fake := newFakeKV()
			fake.store[key] = []byte(`{"username":"so"}`)
			fake.store["system/user/1"] = []byte(`{}`)
			kv := NewHardConfinedKV(fake)

			if err := kv.Put(ctx, key, []byte(`{"username":"forged"}`)); err == nil {
				t.Fatal("Put on the handoff record succeeded")
			} else {
				assertHardConfinedError(t, err)
			}
			if _, err := kv.Get(ctx, key); err == nil {
				t.Fatal("Get on the handoff record succeeded")
			} else {
				assertHardConfinedError(t, err)
			}
			if err := kv.Delete(ctx, key); err == nil {
				t.Fatal("Delete on the handoff record succeeded")
			} else {
				assertHardConfinedError(t, err)
			}
			if _, err := kv.List(ctx, key); err == nil {
				t.Fatal("List rooted at the handoff record succeeded")
			} else {
				assertHardConfinedError(t, err)
			}
			if _, err := kv.ListAll(ctx, key); err == nil {
				t.Fatal("ListAll rooted at the handoff record succeeded")
			} else {
				assertHardConfinedError(t, err)
			}
			if _, err := kv.Scan(ctx, key); err == nil {
				t.Fatal("Scan rooted at the handoff record succeeded")
			} else {
				assertHardConfinedError(t, err)
			}
			if string(fake.store[key]) != `{"username":"so"}` {
				t.Fatalf("the handoff record changed: %s", fake.store[key])
			}
			for _, root := range []string{"system/", ""} {
				data, err := kv.Scan(ctx, root)
				if err != nil {
					t.Fatalf("Scan(%q): %v", root, err)
				}
				if _, ok := data[key]; ok {
					t.Fatalf("a Scan(%q) sweep returned the handoff record", root)
				}
			}
		})
	}
}

// TestHardConfinedTransaction_RefusesTheFirstBootHandoffs: neither a
// transaction write of a handoff record nor a ranged delete over "system/"
// reaches the underlying servicer.
func TestHardConfinedTransaction_RefusesTheFirstBootHandoffs(t *testing.T) {
	ctx := context.Background()
	for _, key := range []string{pendingSystemSOConfinedKey, pendingAdminCertConfinedKey} {
		fake := &fakeTxn{}
		txn := NewHardConfinedTransaction(fake)
		ops := []Op{{Type: OpPut, Key: []byte(key), Value: []byte("x")}}
		if _, err := txn.Execute(ctx, nil, ops, nil); err == nil {
			t.Fatalf("a transaction writing %q succeeded", key)
		} else {
			assertHardConfinedError(t, err)
		}
		if fake.called {
			t.Fatal("a refused transaction reached the underlying servicer")
		}
	}
	fake := &fakeTxn{}
	txn := NewHardConfinedTransaction(fake)
	ranged := []Op{{Type: OpDelete, Key: []byte("system/"), RangeEnd: []byte("system0")}}
	if _, err := txn.Execute(ctx, nil, ranged, nil); err == nil {
		t.Fatal("a transaction deleting the system/ range succeeded")
	} else {
		assertHardConfinedError(t, err)
	}
	if fake.called {
		t.Fatal("a refused transaction reached the underlying servicer")
	}
}

// TestHardConfinedKeys_FirstBootHandoffsAreExactKeys: only the two
// handoff records are confined in "system/"; every other identity key
// stays reachable.
func TestHardConfinedKeys_FirstBootHandoffsAreExactKeys(t *testing.T) {
	for key, want := range map[string]bool{
		pendingSystemSOConfinedKey:  true,
		pendingAdminCertConfinedKey: true,
		"system/user/1":             false,
		"system/pending":            false,
		"system/":                   false,
	} {
		if got := isHardConfinedKey(key); got != want {
			t.Errorf("isHardConfinedKey(%q) = %v, want %v", key, got, want)
		}
	}
	if !hardConfinedPrefixOverlaps("system/") {
		t.Error("a system/ sweep does not overlap the handoff records")
	}
	if !isHardConfinedRoot(pendingSystemSOConfinedKey) || !isHardConfinedRoot(pendingAdminCertConfinedKey) {
		t.Error("a handoff record is not a confined root")
	}
	if hardConfinedRangeOverlaps("system/user/", "system/user0") {
		t.Error("a range over system/user/ is treated as reaching a handoff record")
	}
}

// A database catalog record drives every node's catalog watch: a write opens
// or reconfigures the database it names and a delete releases it and removes
// its directory. The embedded decorators refuse every write to one.
func TestHardConfined_RefusesClientWritesToTheDatabaseCatalog(t *testing.T) {
	ctx := context.Background()
	record := database.CatalogKey("acme", "orders")
	if !isHardConfinedKey(record) {
		t.Fatalf("isHardConfinedKey(%q) = false, want true", record)
	}

	fake := newFakeKV()
	fake.store[record] = []byte("{}")
	kvSvc := NewHardConfinedKV(fake)
	if err := kvSvc.Put(ctx, record, []byte(`{"name":"../x"}`)); err == nil {
		t.Fatal("Put of a catalog record succeeded, want a refusal")
	} else {
		assertHardConfinedError(t, err)
	}
	if err := kvSvc.Delete(ctx, record); err == nil {
		t.Fatal("Delete of a catalog record succeeded, want a refusal")
	} else {
		assertHardConfinedError(t, err)
	}
	if string(fake.store[record]) != "{}" {
		t.Fatalf("catalog record changed to %q despite every write being refused", fake.store[record])
	}

	mvcc := NewHardConfinedMVCC(newFakeMVCC())
	if _, err := mvcc.PutWithLease(ctx, record, []byte("{}"), 0); err == nil {
		t.Fatal("an MVCC put of a catalog record succeeded, want a refusal")
	} else {
		assertHardConfinedError(t, err)
	}

	txnFake := &fakeTxn{}
	txn := NewHardConfinedTransaction(txnFake)
	for _, ops := range [][]Op{
		{{Type: OpPut, Key: []byte(record), Value: []byte("{}")}},
		{{Type: OpDelete, Key: []byte(record)}},
		{{Type: OpDelete, Key: []byte(database.CatalogKeyPrefix), RangeEnd: []byte(database.CatalogKeyPrefix + "\xff")}},
		{{Type: OpDelete, Key: []byte("__sys:"), RangeEnd: []byte("__sys;")}},
	} {
		if _, err := txn.Execute(ctx, nil, ops, nil); err == nil {
			t.Fatalf("a transaction %v on the catalog succeeded, want a refusal", ops)
		} else {
			assertHardConfinedError(t, err)
		}
	}
	if txnFake.called {
		t.Fatal("the transaction reached the underlying servicer despite the refusal")
	}

	batchFake := &fakeBatch{}
	batch := NewHardConfinedBatch(batchFake)
	if _, err := batch.Execute(ctx, []Op{{Type: OpPut, Key: []byte(record), Value: []byte("{}")}}); err == nil {
		t.Fatal("a batch put of a catalog record succeeded, want a refusal")
	} else {
		assertHardConfinedError(t, err)
	}
	if batchFake.called {
		t.Fatal("the batch reached the underlying servicer despite the refusal")
	}
}

// Every key the database catalog writes for a database is confined: the
// record and each record kept beside it.
func TestHardConfined_CoversEveryRecordTheCatalogWrites(t *testing.T) {
	ctx := context.Background()
	store := kvstoretest.NewGuardedMemoryStore()
	catalog, err := database.NewKVCatalog(store, nil)
	if err != nil {
		t.Fatalf("NewKVCatalog: %v", err)
	}
	if err := catalog.Create(ctx, database.DatabaseMeta{
		TenantID:    "acme",
		Name:        "orders",
		Incarnation: "inc-1",
		Backend:     database.BackendPebble,
		DataDir:     "/var/lib/qrdb/orders",
	}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	keys, err := store.List(ctx, "")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	for _, key := range keys {
		if !isHardConfinedKey(key) {
			t.Errorf("isHardConfinedKey(%q) = false, want true", key)
		}
	}
	for _, prefix := range []string{
		database.CatalogKeyPrefix,
		catalogExtensionConfinedPrefix,
		catalogGenerationConfinedPrefix,
		catalogRevisionConfinedPrefix,
	} {
		if !slices.ContainsFunc(keys, func(key string) bool { return strings.HasPrefix(key, prefix) }) {
			t.Errorf("the catalog wrote no key under %q: %q", prefix, keys)
		}
	}
}

// The embedded decorators refuse a write to each record the catalog keeps
// beside a database's record.
func TestHardConfined_RefusesClientWritesBesideTheCatalogRecord(t *testing.T) {
	ctx := context.Background()
	for _, key := range []string{
		catalogExtensionConfinedPrefix + "acme/orders",
		catalogGenerationConfinedPrefix + "acme/orders",
		catalogRevisionConfinedPrefix + "acme/orders",
		database.RootClaimKeyPrefix + "acme/inc-1",
		database.RootClaimIndexedPrefix + "acme",
	} {
		t.Run(key, func(t *testing.T) {
			fake := newFakeKV()
			fake.store[key] = []byte("before")
			kvSvc := NewHardConfinedKV(fake)
			if err := kvSvc.Put(ctx, key, []byte("after")); err == nil {
				t.Error("Put succeeded, want a refusal")
			} else {
				assertHardConfinedError(t, err)
			}
			if err := kvSvc.Delete(ctx, key); err == nil {
				t.Error("Delete succeeded, want a refusal")
			} else {
				assertHardConfinedError(t, err)
			}
			if got := string(fake.store[key]); got != "before" {
				t.Errorf("the record holds %q after refused writes, want %q", got, "before")
			}
		})
	}
}

// interfaceMethodNames returns every method name an interface declares,
// discovered via reflection on a nil pointer typed to that interface (e.g.
// (*KVServicer)(nil)).
func interfaceMethodNames(t *testing.T, nilIfacePtr any) map[string]bool {
	t.Helper()
	typ := reflect.TypeOf(nilIfacePtr).Elem()
	if typ.Kind() != reflect.Interface {
		t.Fatalf("interfaceMethodNames: %v is not an interface type", typ)
	}
	names := make(map[string]bool, typ.NumMethod())
	for i := 0; i < typ.NumMethod(); i++ {
		names[typ.Method(i).Name] = true
	}
	return names
}

// declaredMethodsWithReceiver parses file and returns the set of method
// names declared with a receiver named receiverType (pointer or value
// receiver). A method promoted onto receiverType through an embedded
// field never appears here, because it has no FuncDecl of its own in this
// file -- which is exactly the property this file's tests need: a
// promoted method is invisible to this scan, so an interface method
// missing from the result means it would reach the decorator only by
// promotion.
func declaredMethodsWithReceiver(t *testing.T, file, receiverType string) map[string]bool {
	t.Helper()
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, file, nil, 0)
	if err != nil {
		t.Fatalf("parsing %s: %v", file, err)
	}
	names := make(map[string]bool)
	for _, decl := range f.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Recv == nil || len(fn.Recv.List) == 0 {
			continue
		}
		recvType := fn.Recv.List[0].Type
		if star, ok := recvType.(*ast.StarExpr); ok {
			if ident, ok := star.X.(*ast.Ident); ok && ident.Name == receiverType {
				names[fn.Name.Name] = true
			}
			continue
		}
		if ident, ok := recvType.(*ast.Ident); ok && ident.Name == receiverType {
			names[fn.Name.Name] = true
		}
	}
	return names
}

// TestHardConfinedDecorators_OverrideEveryInterfaceMethod guards against
// go-qrdb#555's B2b class of bug: each of these decorators embeds a bare
// SERVICER INTERFACE anonymously (not a concrete, already-confined type),
// so any method of that interface the decorator does not declare for
// itself is promoted straight through to the raw, unconfined wrapped
// value -- exactly what happened to KVServicer's four entity methods,
// TransactionServicer/BatchServicer's ExecuteEntity, BatchServicer's
// Import, and WatchServicer's two entity-watch methods before this fix.
// A newly added interface method is, by default, exactly that kind of
// promoted method, so this parses each decorator's own source file and
// fails the moment an interface gains a method the decorator's file does
// not declare a FuncDecl for.
//
// hardConfinedMVCC is the one exception worth naming: it embeds
// hardConfinedKV (a concrete, already-confined type) rather than a bare
// KVServicer, and holds its own MVCCKVServicer in a NAMED (not embedded)
// field, so none of that field's methods promote onto hardConfinedMVCC at
// all -- every MVCCKVServicer method not covered by the embedded
// hardConfinedKV must already be declared directly on hardConfinedMVCC
// itself for the type to satisfy the interface, which the compiler
// enforces independently of this test. Its case below checks the union of
// hard_confined_mvcc.go's own declarations and hardConfinedKV's (the
// KVServicer portion, verified by its own case here too).
func TestHardConfinedDecorators_OverrideEveryInterfaceMethod(t *testing.T) {
	cases := []struct {
		name  string
		iface any
		union []struct {
			file         string
			receiverType string
		}
	}{
		{
			name:  "hardConfinedKV/KVServicer",
			iface: (*KVServicer)(nil),
			union: []struct{ file, receiverType string }{
				{"hard_confined_kv.go", "hardConfinedKV"},
			},
		},
		{
			name:  "hardConfinedMVCC/MVCCKVServicer",
			iface: (*MVCCKVServicer)(nil),
			union: []struct{ file, receiverType string }{
				{"hard_confined_mvcc.go", "hardConfinedMVCC"},
				{"hard_confined_kv.go", "hardConfinedKV"},
			},
		},
		{
			name:  "hardConfinedWatch/WatchServicer",
			iface: (*WatchServicer)(nil),
			union: []struct{ file, receiverType string }{
				{"hard_confined_watch.go", "hardConfinedWatch"},
			},
		},
		{
			name:  "hardConfinedTxn/TransactionServicer",
			iface: (*TransactionServicer)(nil),
			union: []struct{ file, receiverType string }{
				{"hard_confined_txn.go", "hardConfinedTxn"},
			},
		},
		{
			name:  "hardConfinedBatch/BatchServicer",
			iface: (*BatchServicer)(nil),
			union: []struct{ file, receiverType string }{
				{"hard_confined_txn.go", "hardConfinedBatch"},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want := interfaceMethodNames(t, tc.iface)
			got := make(map[string]bool)
			for _, u := range tc.union {
				for name := range declaredMethodsWithReceiver(t, u.file, u.receiverType) {
					got[name] = true
				}
			}
			for name := range want {
				if !got[name] {
					t.Errorf("interface method %q is not declared directly on any of %v -- it would be promoted through an embedded interface field, bypassing confinement", name, tc.union)
				}
			}
		})
	}
}

// A hold record keeps its target out of service until its source lifts it: a
// delete through the embedded KV would lift another source's hold, and a put
// would place one no source asked for. The embedded decorators refuse every
// read and write of one.
func TestHardConfined_RefusesClientAccessToHolds(t *testing.T) {
	ctx := context.Background()
	record, err := holds.ID{Kind: "tenant", Target: "acme", Source: "billing"}.Key()
	if err != nil {
		t.Fatalf("Key: %v", err)
	}
	requireConfinedWhole(t, holds.KeyPrefix, record)

	fake := newFakeKV()
	fake.store[record] = []byte("{}")
	if err := NewHardConfinedKV(fake).Delete(ctx, record); err == nil {
		t.Fatal("Delete of a hold succeeded, want a refusal")
	} else {
		assertHardConfinedError(t, err)
	}
	if string(fake.store[record]) != "{}" {
		t.Fatalf("the hold changed to %q despite the delete being refused", fake.store[record])
	}

	mvcc := NewHardConfinedMVCC(newFakeMVCC())
	if _, err := mvcc.PutWithLease(ctx, record, []byte("{}"), 0); err == nil {
		t.Fatal("an MVCC put of a hold succeeded, want a refusal")
	} else {
		assertHardConfinedError(t, err)
	}

	ops := [][]Op{
		{{Type: OpPut, Key: []byte(record), Value: []byte("{}")}},
		{{Type: OpDelete, Key: []byte(record)}},
		{{Type: OpDelete, Key: []byte(holds.KeyPrefix), RangeEnd: []byte(holds.KeyPrefix + "\xff")}},
		{{Type: OpDelete, Key: []byte("__sys:"), RangeEnd: []byte("__sys;")}},
	}
	txnFake, batchFake := &fakeTxn{}, &fakeBatch{}
	txn, batch := NewHardConfinedTransaction(txnFake), NewHardConfinedBatch(batchFake)
	for _, op := range ops {
		if _, err := txn.Execute(ctx, nil, op, nil); err == nil {
			t.Fatalf("a transaction %v on the holds succeeded, want a refusal", op)
		} else {
			assertHardConfinedError(t, err)
		}
		if _, err := batch.Execute(ctx, op); err == nil {
			t.Fatalf("a batch %v on the holds succeeded, want a refusal", op)
		} else {
			assertHardConfinedError(t, err)
		}
	}
	if txnFake.called || batchFake.called {
		t.Fatal("an operation on the holds reached the underlying servicer despite the refusal")
	}
}

// A service principal's record and its name decide which policies admit the
// service, and every change of one is audited. Each key the store writes is
// refused to the embedded decorators, which audit no principal.
func TestHardConfined_CoversEveryServicePrincipalKey(t *testing.T) {
	kv := kvstoretest.NewGuardedMemoryStore()
	principals, err := serviceprincipal.NewStore(kv)
	if err != nil {
		t.Fatal(err)
	}
	ctx := tenant.WithTenantID(context.Background(), "acme")
	if _, err := principals.Create(ctx, &serviceprincipal.CreateRequest{Name: "billing"}); err != nil {
		t.Fatal(err)
	}
	written := map[string]string{}
	if err := kv.Scan(ctx, "", func(key string, _ []byte) error {
		written[hardConfinedWholePrefix(key)] = key
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(written) != 2 {
		t.Fatalf("keys by confined prefix = %v, want a record and a name, each under its own", written)
	}
	for _, root := range []string{servicePrincipalConfinedPrefix, servicePrincipalIndexConfinedPrefix} {
		requireConfinedWhole(t, root, written[root])
	}
}
