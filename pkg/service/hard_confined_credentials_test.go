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
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// The credential service's replicated store keeps every record under
// "__sys:credentials/": a value, a retained version and the metadata. The
// embedded decorators confine every one of them, not only a "material"
// record.
const credentialsRoot = InternalKeyPrefixSystem + "credentials/"

var credentialRecords = []string{
	credentialsRoot + "db-pass",
	credentialsRoot + "db-pass#meta",
	credentialsRoot + "db-pass#v1",
}

func TestHardConfinedKeys_TheCredentialPrefixIsConfinedWhole(t *testing.T) {
	for _, key := range credentialRecords {
		if !isHardConfinedKey(key) {
			t.Errorf("isHardConfinedKey(%q) = false, want true", key)
		}
	}
	if !isHardConfinedRoot(credentialsRoot) {
		t.Errorf("isHardConfinedRoot(%q) = false, want true", credentialsRoot)
	}
	if isHardConfinedKey(InternalKeyPrefixSystem + "credentialsX/db-pass") {
		t.Error("a sibling of the credential prefix is confined")
	}
	// A CA's certificate record stays public: whole-prefix confinement does
	// not widen the CA prefixes.
	if isHardConfinedKey(hardConfinedMaterialPrefixes[0] + "certificate") {
		t.Error("a CA certificate record is confined")
	}
}

func TestHardConfinedKV_RefusesACredentialPointReadAndWrite(t *testing.T) {
	ctx := context.Background()
	fake := newFakeKV()
	for _, key := range credentialRecords {
		fake.store[key] = []byte("secret")
	}
	confined := NewHardConfinedKV(fake)
	for _, key := range credentialRecords {
		if _, err := confined.Get(ctx, key); err == nil {
			t.Fatalf("Get(%q) succeeded, want a refusal", key)
		} else {
			assertHardConfinedError(t, err)
		}
		if err := confined.Put(ctx, key, []byte("replaced")); err == nil {
			t.Fatalf("Put(%q) succeeded, want a refusal", key)
		} else {
			assertHardConfinedError(t, err)
		}
		if err := confined.Delete(ctx, key); err == nil {
			t.Fatalf("Delete(%q) succeeded, want a refusal", key)
		} else {
			assertHardConfinedError(t, err)
		}
		if string(fake.store[key]) != "secret" {
			t.Fatalf("%q changed to %q despite every write being refused", key, fake.store[key])
		}
	}
}

func TestHardConfinedKV_RefusesAndFiltersACredentialScan(t *testing.T) {
	ctx := context.Background()
	fake := newFakeKV()
	for _, key := range credentialRecords {
		fake.store[key] = []byte("secret")
	}
	fake.store["ordinary/a"] = []byte("1")
	confined := NewHardConfinedKV(fake)
	for _, prefix := range []string{credentialsRoot, credentialsRoot + "db"} {
		if _, err := confined.Scan(ctx, prefix); err == nil {
			t.Fatalf("Scan(%q) succeeded, want a refusal", prefix)
		} else {
			assertHardConfinedError(t, err)
		}
		if _, err := confined.List(ctx, prefix); err == nil {
			t.Fatalf("List(%q) succeeded, want a refusal", prefix)
		} else {
			assertHardConfinedError(t, err)
		}
	}
	for _, prefix := range []string{"", InternalKeyPrefixSystem} {
		pairs, err := confined.Scan(ctx, prefix)
		if err != nil {
			t.Fatalf("Scan(%q): %v", prefix, err)
		}
		for _, key := range credentialRecords {
			if _, ok := pairs[key]; ok {
				t.Fatalf("Scan(%q) returned the credential record %q", prefix, key)
			}
		}
	}
}

func TestHardConfinedMVCC_FiltersCredentialsFromARange(t *testing.T) {
	ctx := context.Background()
	fake := newFakeMVCC()
	for _, key := range credentialRecords {
		fake.store[key] = []byte("secret")
	}
	fake.store["ordinary/a"] = []byte("1")
	mvcc := NewHardConfinedMVCC(fake)

	if _, _, _, err := mvcc.Range(ctx, []byte(credentialRecords[0]), nil); err == nil {
		t.Fatal("a point Range on a credential record succeeded, want a refusal")
	} else {
		assertHardConfinedError(t, err)
	}
	kvs, count, _, err := mvcc.Range(ctx, []byte(""), []byte("\xff"), WithRevision(1))
	if err != nil {
		t.Fatalf("Range: %v", err)
	}
	if count != 1 || len(kvs) != 1 || string(kvs[0].Key) != "ordinary/a" {
		t.Fatalf("Range = %v (count %d), want exactly the non-credential key", kvs, count)
	}
}

func TestHardConfinedBatch_RefusesACredentialOp(t *testing.T) {
	ctx := context.Background()
	fake := &fakeBatch{}
	batch := NewHardConfinedBatch(fake)
	for _, ops := range [][]Op{
		{{Type: OpGet, Key: []byte(credentialRecords[0])}},
		{{Type: OpPut, Key: []byte(credentialRecords[1]), Value: []byte("{}")}},
	} {
		if _, err := batch.Execute(ctx, ops); err == nil {
			t.Fatal("a batch op against a credential record succeeded, want a refusal")
		} else {
			assertHardConfinedError(t, err)
		}
	}
	if fake.called {
		t.Fatal("the batch reached the underlying servicer despite the refusal")
	}
}

func TestHardConfinedTransaction_RefusesACredentialCompareOrOp(t *testing.T) {
	ctx := context.Background()
	fake := &fakeTxn{}
	txn := NewHardConfinedTransaction(fake)
	compares := []Compare{{Key: []byte(credentialRecords[1]), Target: CompareVersion, Result: CompareEqual}}
	if _, err := txn.Execute(ctx, compares, nil, nil); err == nil {
		t.Fatal("a compare against a credential record succeeded, want a refusal")
	} else {
		assertHardConfinedError(t, err)
	}
	ops := []Op{{Type: OpPut, Key: []byte(credentialRecords[0]), Value: []byte("replaced")}}
	if _, err := txn.Execute(ctx, nil, ops, nil); err == nil {
		t.Fatal("an op against a credential record succeeded, want a refusal")
	} else {
		assertHardConfinedError(t, err)
	}
	if fake.called {
		t.Fatal("the transaction reached the underlying servicer despite the refusal")
	}
}

func TestHardConfinedWatch_RefusesAndFiltersCredentials(t *testing.T) {
	ctx := context.Background()
	fake := &fakeWatch{}
	w := NewHardConfinedWatch(fake)
	if _, err := w.Watch(ctx, credentialRecords[0]); err == nil {
		t.Fatal("Watch on a credential record succeeded, want a refusal")
	} else {
		assertHardConfinedError(t, err)
	}
	if fake.calledWatch {
		t.Fatal("Watch delegated to the underlying servicer despite the refusal")
	}

	watcher, err := w.WatchPrefix(ctx, "")
	if err != nil {
		t.Fatalf("WatchPrefix(\"\"): %v", err)
	}
	fake.prefixWatcher.events <- watch.WatchResponse{
		WatchID:  1,
		Revision: 1,
		Events: []*watch.Event{
			{Type: watch.EventPut, Kv: &kv.KeyValue{Key: []byte(credentialRecords[0]), Value: []byte("secret")}},
			{Type: watch.EventPut, Kv: &kv.KeyValue{Key: []byte("ordinary/a"), Value: []byte("1")}},
		},
	}
	fake.prefixWatcher.Close()
	select {
	case resp, ok := <-watcher.Events():
		if !ok {
			t.Fatal("Events() closed before delivering the one response pushed")
		}
		if len(resp.Events) != 1 || string(resp.Events[0].Kv.Key) != "ordinary/a" {
			t.Fatalf("WatchPrefix delivered %v, want exactly the non-credential event", resp.Events)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for the filtered watch event")
	}
	if err := watcher.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// The credential migration claims sit beside the credential store, under
// "__sys:credential-migrations/". A claim names the copy a migration settled
// on, so a write through the embedded KV would redirect or replay a
// migration: the prefix is refused exactly as a credential value key is.
const credentialMigrationsRoot = InternalKeyPrefixSystem + "credential-migrations/"

func TestHardConfinedKeys_TheCredentialMigrationPrefixIsConfinedWhole(t *testing.T) {
	requireConfinedWhole(t, credentialMigrationsRoot, credentialMigrationsRoot+"db-pass")
}

const credentialMigrationImportsRoot = InternalKeyPrefixSystem + "credential-migration-imports/"

// TestHardConfinedKeys_TheCredentialMigrationImportPrefixIsConfinedWhole
// verifies the import records are confined as the claims are: one deleted
// through the embedded KV would let a retried conflict import write a stale
// legacy copy over a newer credential.
func TestHardConfinedKeys_TheCredentialMigrationImportPrefixIsConfinedWhole(t *testing.T) {
	if credentials.MigrationImportPrefix != credentialMigrationImportsRoot {
		t.Fatalf("MigrationImportPrefix = %q, want %q", credentials.MigrationImportPrefix, credentialMigrationImportsRoot)
	}
	requireConfinedWhole(t, credentialMigrationImportsRoot, credentialMigrationImportsRoot+"ZGItcGFzcw/0123abcd")
}

// TestHardConfinedKV_FiltersMigrationImportRecordsFromAScan verifies a scan
// over the system prefix returns no import record.
func TestHardConfinedKV_FiltersMigrationImportRecordsFromAScan(t *testing.T) {
	ctx := context.Background()
	fake := newFakeKV()
	key := credentialMigrationImportsRoot + "ZGItcGFzcw/0123abcd"
	fake.store[key] = []byte("1")
	fake.store["ordinary/a"] = []byte("1")
	confined := NewHardConfinedKV(fake)
	for _, prefix := range []string{"", InternalKeyPrefixSystem} {
		pairs, err := confined.Scan(ctx, prefix)
		if err != nil {
			t.Fatalf("Scan(%q): %v", prefix, err)
		}
		if _, ok := pairs[key]; ok {
			t.Fatalf("Scan(%q) returned the import record %q", prefix, key)
		}
	}
	if err := confined.Delete(ctx, key); err == nil {
		t.Fatalf("Delete(%q) succeeded, want a refusal", key)
	} else {
		assertHardConfinedError(t, err)
	}
}

// TestHardConfinedKeys_TheCredentialSidecarPrefixesAreConfinedWhole verifies
// the prefixes holding a credential's metadata, retained versions and staged
// values are confined exactly as the migration prefix is. The version and
// staged keys carry the name in unpadded URL-safe base64.
func TestHardConfinedKeys_TheCredentialSidecarPrefixesAreConfinedWhole(t *testing.T) {
	for _, tc := range []struct{ root, key string }{
		{InternalKeyPrefixSystem + "credential-meta/", InternalKeyPrefixSystem + "credential-meta/db-pass"},
		{InternalKeyPrefixSystem + "credential-versions/", InternalKeyPrefixSystem + "credential-versions/ZGItcGFzcw/1"},
		{InternalKeyPrefixSystem + "credential-staged/", InternalKeyPrefixSystem + "credential-staged/ZGItcGFzcw/2"},
	} {
		t.Run(tc.root, func(t *testing.T) {
			requireConfinedWhole(t, tc.root, tc.key)
		})
	}
}

// A forged store-move marker would make the next move pass delete the
// source credential records without copying them.
func TestHardConfinedKeys_TheCredentialLayoutMoveMarkerIsConfinedWhole(t *testing.T) {
	root := InternalKeyPrefixSystem + "credential-layout-moved/"
	requireConfinedWhole(t, root, root+"0123abcd/db-pass")
	// A forged or replaced source identity would let a move pass claim
	// another source's markers.
	source := InternalKeyPrefixSystem + "credential-layout-source/"
	requireConfinedWhole(t, source, source+"id")
}

// The credential keyring holds the wrapped data key and the default
// software key-encryption key: reading either through the embedded KV
// hands out key material, and replacing or deleting either leaves every
// sealed credential unreadable.
func TestHardConfinedKeys_TheCredentialKeyringIsConfinedWhole(t *testing.T) {
	root := InternalKeyPrefixSystem + "credential-keys/"
	if credentials.KeyringKeyPrefix != root {
		t.Fatalf("KeyringKeyPrefix = %q, want %q", credentials.KeyringKeyPrefix, root)
	}
	requireConfinedWhole(t, root, root+"data")
	requireConfinedWhole(t, root, root+"software-kek")
}

func TestHardConfinedKeys_TheTenantWrappingKeyIsConfined(t *testing.T) {
	root := InternalKeyPrefixSystem + "dek/wrapping-key"
	if dek.WrappingKeyStoreKey != root {
		t.Fatalf("WrappingKeyStoreKey = %q, want %q", dek.WrappingKeyStoreKey, root)
	}
	requireConfinedWhole(t, root, root)

	// A prefix tenant's record sits under the tenant's namespace.
	ctx := context.Background()
	key := "acme/" + root
	fake := newFakeKV()
	fake.store[key] = []byte("key")
	confined := NewHardConfinedKV(fake)
	if _, err := confined.Get(ctx, key); err == nil {
		t.Fatalf("Get(%q) succeeded, want a refusal", key)
	} else {
		assertHardConfinedError(t, err)
	}
	if err := confined.Put(ctx, key, []byte("replaced")); err == nil {
		t.Fatalf("Put(%q) succeeded, want a refusal", key)
	} else {
		assertHardConfinedError(t, err)
	}
	pairs, err := confined.Scan(ctx, "acme/")
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if _, ok := pairs[key]; ok {
		t.Fatalf("Scan returned %q", key)
	}
}

// requireConfinedWhole asserts key, a record under root, is refused to the
// embedded KV, transaction and watch surfaces and filtered from broad reads.
func requireConfinedWhole(t *testing.T, root, key string) {
	t.Helper()
	ctx := context.Background()
	if !isHardConfinedKey(key) {
		t.Errorf("isHardConfinedKey(%q) = false, want true", key)
	}
	if !isHardConfinedRoot(root) {
		t.Errorf("isHardConfinedRoot(%q) = false, want true", root)
	}

	fake := newFakeKV()
	fake.store[key] = []byte("claim")
	confined := NewHardConfinedKV(fake)
	if _, err := confined.Get(ctx, key); err == nil {
		t.Fatalf("Get(%q) succeeded, want a refusal", key)
	} else {
		assertHardConfinedError(t, err)
	}
	if err := confined.Put(ctx, key, []byte("replaced")); err == nil {
		t.Fatalf("Put(%q) succeeded, want a refusal", key)
	} else {
		assertHardConfinedError(t, err)
	}
	if string(fake.store[key]) != "claim" {
		t.Fatalf("%q changed to %q despite the write being refused", key, fake.store[key])
	}
	if _, err := confined.Scan(ctx, root); err == nil {
		t.Fatalf("Scan(%q) succeeded, want a refusal", root)
	} else {
		assertHardConfinedError(t, err)
	}
	pairs, err := confined.Scan(ctx, InternalKeyPrefixSystem)
	if err != nil {
		t.Fatalf("Scan(%q): %v", InternalKeyPrefixSystem, err)
	}
	if _, ok := pairs[key]; ok {
		t.Fatalf("Scan(%q) returned the migration claim %q", InternalKeyPrefixSystem, key)
	}

	fakeTx := &fakeTxn{}
	txn := NewHardConfinedTransaction(fakeTx)
	compares := []Compare{{Key: []byte(key), Target: CompareVersion, Result: CompareEqual}}
	if _, err := txn.Execute(ctx, compares, nil, nil); err == nil {
		t.Fatal("a compare against a migration claim succeeded, want a refusal")
	} else {
		assertHardConfinedError(t, err)
	}
	ops := []Op{{Type: OpPut, Key: []byte(key), Value: []byte("replaced")}}
	if _, err := txn.Execute(ctx, nil, ops, nil); err == nil {
		t.Fatal("an op against a migration claim succeeded, want a refusal")
	} else {
		assertHardConfinedError(t, err)
	}
	if fakeTx.called {
		t.Fatal("the transaction reached the underlying servicer despite the refusal")
	}

	fakeW := &fakeWatch{}
	w := NewHardConfinedWatch(fakeW)
	if _, err := w.Watch(ctx, key); err == nil {
		t.Fatal("Watch on a migration claim succeeded, want a refusal")
	} else {
		assertHardConfinedError(t, err)
	}
	if fakeW.calledWatch {
		t.Fatal("Watch delegated to the underlying servicer despite the refusal")
	}

	// A prefix watch is filtered, as it is for a credential record.
	watcher, err := w.WatchPrefix(ctx, root)
	if err != nil {
		t.Fatalf("WatchPrefix(%q): %v", root, err)
	}
	fakeW.prefixWatcher.events <- watch.WatchResponse{
		WatchID:  1,
		Revision: 1,
		Events: []*watch.Event{
			{Type: watch.EventPut, Kv: &kv.KeyValue{Key: []byte(key), Value: []byte("claim")}},
			{Type: watch.EventPut, Kv: &kv.KeyValue{Key: []byte("ordinary/a"), Value: []byte("1")}},
		},
	}
	fakeW.prefixWatcher.Close()
	select {
	case resp, ok := <-watcher.Events():
		if !ok {
			t.Fatal("Events() closed before delivering the one response pushed")
		}
		if len(resp.Events) != 1 || string(resp.Events[0].Kv.Key) != "ordinary/a" {
			t.Fatalf("WatchPrefix delivered %v, want exactly the non-claim event", resp.Events)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for the filtered watch event")
	}
	if err := watcher.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// The credential service's own store lists and scans its prefix through the
// node's KV service, whose internal-key filter keeps the records for a scan
// rooted at the prefix and strips them from a broader "__sys:" sweep.
func TestFilterInternalKeys_KeepsCredentialsForTheStoresOwnScan(t *testing.T) {
	got := FilterInternalKeys(append([]string(nil), credentialRecords...), credentialsRoot)
	if len(got) != len(credentialRecords) {
		t.Fatalf("FilterInternalKeys(%q) = %v, want every credential record", credentialsRoot, got)
	}
	keys := append([]string{InternalKeyPrefixSystem + "roles/admin"}, credentialRecords...)
	got = FilterInternalKeys(append([]string(nil), keys...), InternalKeyPrefixSystem)
	if len(got) != 1 || got[0] != InternalKeyPrefixSystem+"roles/admin" {
		t.Fatalf("FilterInternalKeys(%q) = %v, want the credential records stripped", InternalKeyPrefixSystem, got)
	}

	data := map[string][]byte{}
	for _, key := range credentialRecords {
		data[key] = []byte("v")
	}
	if m := FilterInternalMap(data, credentialsRoot); len(m) != len(credentialRecords) {
		t.Fatalf("FilterInternalMap(%q) kept %d records, want %d", credentialsRoot, len(m), len(credentialRecords))
	}
}
