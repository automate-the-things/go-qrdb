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

package database

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// refusingStore refuses every conditional write as if another writer had won
// it, and calls refused first, so a test decides what the loser sees next.
type refusingStore struct {
	*faultStore
	refused func()
}

func (s *refusingStore) lose() (bool, error) {
	if s.refused != nil {
		s.refused()
	}
	return false, nil
}

func (s *refusingStore) CompareAndSwap(context.Context, string, []byte, []byte) (bool, error) {
	return s.lose()
}

func (s *refusingStore) CompareAndDelete(context.Context, string, []byte) (bool, error) {
	return s.lose()
}

func (s *refusingStore) PutAllIfAllUnchanged(context.Context, []kvstore.Guard, []kvstore.KV) (bool, error) {
	return s.lose()
}

// secondGetStore answers the first Get of key with "absent" and calls
// between before the next one, as a write that lands between two reads does.
type secondGetStore struct {
	*faultStore
	key     string
	between func()
	seen    bool
}

func (s *secondGetStore) Get(ctx context.Context, key string) ([]byte, error) {
	if key == s.key && !s.seen {
		s.seen = true
		return nil, nil
	}
	if key == s.key && s.between != nil {
		s.between()
	}
	return s.faultStore.Get(ctx, key)
}

func mustPut(t *testing.T, store kvstore.KVStore, key string, value []byte) {
	t.Helper()
	if err := store.Put(context.Background(), key, value); err != nil {
		t.Fatalf("Put(%s): %v", key, err)
	}
}

// requireCatalogError fails unless err carries the catalog's typed read or
// write error for key and, when cause is set, wraps it.
func requireCatalogError(t *testing.T, err error, write bool, key string, cause error) {
	t.Helper()
	got := ""
	var readErr *CatalogReadError
	var writeErr *CatalogWriteError
	switch {
	case write && errors.As(err, &writeErr):
		got = writeErr.Key
	case !write && errors.As(err, &readErr):
		got = readErr.Key
	default:
		t.Fatalf("error = %v (%T), want a catalog error (write %v)", err, err, write)
	}
	if got != key {
		t.Fatalf("error names key %q, want %q: %v", got, key, err)
	}
	if cause != nil && !errors.Is(err, cause) {
		t.Fatalf("error = %v, want it to wrap %v", err, cause)
	}
}

func isoMeta() DatabaseMeta {
	return DatabaseMeta{
		TenantID: "iso", Name: "app", Incarnation: "inc-1", Generation: 1,
		Backend: BackendPebble, DataDir: "/var/lib/qrdb/app",
	}
}

// TestRequireCounterPresent_Failures: a counter read as absent is trusted
// only once the store confirms it, and a store that cannot confirm it fails
// the caller.
func TestRequireCounterPresent_Failures(t *testing.T) {
	ctx := context.Background()
	const key = "counter"

	store := newFaultStore()
	store.failOn("Exists", key, errInjected)
	if err := requireCounterPresent(ctx, store, key, []byte{1}); err != nil {
		t.Fatalf("a counter that was read asks the store nothing, got %v", err)
	}
	if err := requireCounterPresent(ctx, store, key, nil); !errors.Is(err, errInjected) {
		t.Fatalf("Exists failure = %v, want %v", err, errInjected)
	}

	store = newFaultStore()
	mustPut(t, store, key, []byte("x"))
	store.failOn("Get", key, errInjected)
	if err := requireCounterPresent(ctx, store, key, nil); !errors.Is(err, errInjected) {
		t.Fatalf("re-read failure = %v, want %v", err, errInjected)
	}
}

// TestReadRevision_Failures: a revision that cannot be read, or holds the
// wrong number of bytes, fails the writer that would fence on it.
func TestReadRevision_Failures(t *testing.T) {
	ctx := context.Background()
	const key = "rev"
	for _, method := range []string{"Get", "Exists"} {
		store := newFaultStore()
		store.failOn(method, key, errInjected)
		_, _, err := readRevision(ctx, store, key)
		requireCatalogError(t, err, false, key, errInjected)
	}

	between := newFaultStore()
	mustPut(t, between, key, make([]byte, 8))
	_, _, err := readRevision(ctx, &secondGetStore{
		faultStore: between, key: key,
		between: func() { between.failOn("Get", key, errInjected) },
	}, key)
	requireCatalogError(t, err, false, key, errInjected)

	short := newFaultStore()
	mustPut(t, short, key, []byte("abc"))
	_, _, err = readRevision(ctx, short, key)
	requireCatalogError(t, err, false, key, nil)
	if !strings.Contains(err.Error(), "holds 3 bytes, want 8") {
		t.Fatalf("error = %v, want the size it holds", err)
	}
}

// TestFenceRecordWriter_Failures: a store without the guarded batch fences
// nothing and says so, and an unreadable revision fails the fence.
func TestFenceRecordWriter_Failures(t *testing.T) {
	ctx := context.Background()
	store := newFaultStore()
	fenced, err := fenceRecordWriter(ctx, plainKVStore{store}, "iso", "app", "record", []byte("x"))
	if err != nil || fenced {
		t.Fatalf("fence without a guarded batch = %v, %v; want false, nil", fenced, err)
	}
	revKey := catalogRevisionKey("iso", "app")
	mustPut(t, store, revKey, []byte("abc"))
	fenced, err = fenceRecordWriter(ctx, store, "iso", "app", "record", []byte("x"))
	if fenced {
		t.Fatal("a fence on a corrupt revision was taken")
	}
	requireCatalogError(t, err, false, revKey, nil)
}

// TestDecodeRootClaim_UnknownState: a claim in a state this binary does not
// know is refused, never read as committed.
func TestDecodeRootClaim_UnknownState(t *testing.T) {
	data, err := rootClaim(isoMeta(), "parked", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	_, err = decodeRootClaim("claim", data)
	requireCatalogError(t, err, false, "claim", nil)
	if !strings.Contains(err.Error(), `unknown root claim state "parked"`) {
		t.Fatalf("error = %v, want the state named", err)
	}
}

// TestPublishNumbered_LostBatch: a create that loses its batch reads the
// record again; a failed read and a cancelled caller both end the retry.
func TestPublishNumbered_LostBatch(t *testing.T) {
	meta := isoMeta()
	key := CatalogKey(meta.TenantID, meta.Name)

	store := &refusingStore{faultStore: newFaultStore()}
	store.refused = func() { store.failOn("Get", key, errInjected) }
	_, applied, err := publishNumbered(context.Background(), store, key, meta)
	if applied {
		t.Fatal("a refused batch was reported applied")
	}
	requireCatalogError(t, err, true, key, errInjected)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, applied, err = publishNumbered(ctx, &refusingStore{faultStore: newFaultStore(), refused: cancel}, key, meta)
	if applied {
		t.Fatal("a refused batch was reported applied")
	}
	requireCatalogError(t, err, true, key, context.Canceled)
}

// TestReapStaleClaims_StaleClaim: a claim whose record was not listed is
// freed only after the record is read again: a failed or undecodable read
// keeps the claim, and so does a record of the claim's own incarnation.
func TestReapStaleClaims_StaleClaim(t *testing.T) {
	ctx := context.Background()
	meta := isoMeta()
	recordKey := CatalogKey(meta.TenantID, meta.Name)
	claimKey := rootClaimKey(meta.TenantID, meta.Incarnation, meta.Name)
	claim, err := rootClaim(meta, claimCommitted, time.Now().Add(-time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		arrange func(home *faultStore)
		check   func(err error)
	}{
		"record unreadable": {
			func(home *faultStore) { home.failOn("Get", recordKey, errInjected) },
			func(err error) { requireCatalogError(t, err, true, claimKey, errInjected) },
		},
		"record undecodable": {
			func(home *faultStore) { mustPut(t, home, recordKey, []byte("{")) },
			func(err error) {
				requireCatalogError(t, err, true, claimKey, nil)
				requireCatalogError(t, err, false, recordKey, nil)
			},
		},
		"record written since the listing": {
			func(home *faultStore) { putRecord(t, home, meta) },
			func(err error) {
				if err != nil {
					t.Fatalf("reapStaleClaims = %v, want the live claim kept", err)
				}
			},
		},
	} {
		cat, system, home, _ := newFaultCatalog(t)
		mustPut(t, system, claimKey, claim)
		tc.arrange(home)
		tc.check(cat.reapStaleClaims(ctx, "iso", home, nil))
		if got, err := system.MemoryKVStore.Get(ctx, claimKey); err != nil || !bytes.Equal(got, claim) {
			t.Fatalf("%s: claim = %q, %v; want it kept", name, got, err)
		}
	}
}

// TestReapStaleClaims_DriftedClaim: a claim that names another placement
// than its live record is settled only from a record read again and, for a
// claim of a move, only once the mover is fenced out.
func TestReapStaleClaims_DriftedClaim(t *testing.T) {
	ctx := context.Background()
	meta := isoMeta()
	moved := meta
	moved.DataDir = "/srv/moved/app"
	other := meta
	other.Incarnation = "inc-2"
	recordKey := CatalogKey(meta.TenantID, meta.Name)
	revKey := catalogRevisionKey(meta.TenantID, meta.Name)
	claimKey := rootClaimKey(meta.TenantID, meta.Incarnation, meta.Name)
	old := time.Now().Add(-time.Hour)
	drifted, err := rootClaim(moved, claimCommitted, old)
	if err != nil {
		t.Fatal(err)
	}
	moving, err := movingRootClaim(meta, moved, old)
	if err != nil {
		t.Fatal(err)
	}
	kept := func(t *testing.T, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("reapStaleClaims = %v, want the claim left", err)
		}
	}
	for name, tc := range map[string]struct {
		claim   []byte
		arrange func(t *testing.T, system, home *faultStore)
		plain   bool
		check   func(t *testing.T, err error)
	}{
		"record unreadable": {
			claim:   drifted,
			arrange: func(_ *testing.T, _, home *faultStore) { home.failOn("Get", recordKey, errInjected) },
			check:   func(t *testing.T, err error) { requireCatalogError(t, err, true, claimKey, errInjected) },
		},
		"record gone": {claim: drifted, check: kept},
		"record undecodable": {
			claim:   drifted,
			arrange: func(t *testing.T, _, home *faultStore) { mustPut(t, home, recordKey, []byte("{")) },
			check:   func(t *testing.T, err error) { requireCatalogError(t, err, true, claimKey, nil) },
		},
		"record of a successor": {
			claim:   drifted,
			arrange: func(t *testing.T, _, home *faultStore) { putRecord(t, home, other) },
			check:   kept,
		},
		"revision corrupt": {
			claim: moving,
			arrange: func(t *testing.T, _, home *faultStore) {
				putRecord(t, home, meta)
				mustPut(t, home, revKey, []byte("abc"))
			},
			check: func(t *testing.T, err error) { requireCatalogError(t, err, true, recordKey, nil) },
		},
		"no guarded batch": {
			claim:   moving,
			arrange: func(t *testing.T, _, home *faultStore) { putRecord(t, home, meta) },
			plain:   true,
			check:   kept,
		},
		"claim swap fails": {
			claim: drifted,
			arrange: func(t *testing.T, system, home *faultStore) {
				putRecord(t, home, meta)
				system.failOn("CompareAndSwap", claimKey, errInjected)
			},
			check: func(t *testing.T, err error) { requireCatalogError(t, err, true, claimKey, errInjected) },
		},
	} {
		t.Run(name, func(t *testing.T) {
			cat, system, home, _ := newFaultCatalog(t)
			mustPut(t, system, claimKey, tc.claim)
			if tc.arrange != nil {
				tc.arrange(t, system, home)
			}
			var store kvstore.KVStore = home
			if tc.plain {
				store = plainKVStore{home}
			}
			tc.check(t, cat.reapStaleClaims(ctx, "iso", store, []DatabaseMeta{meta}))
			if got, err := system.MemoryKVStore.Get(ctx, claimKey); err != nil || !bytes.Equal(got, tc.claim) {
				t.Fatalf("claim = %q, %v; want it unchanged", got, err)
			}
		})
	}
}

// TestSettleClaim_Failures: every store failure while a claim is settled is
// reported against the claim.
func TestSettleClaim_Failures(t *testing.T) {
	ctx := context.Background()
	meta := isoMeta()
	moved := meta
	moved.DataDir = "/srv/moved/app"
	claimKey := rootClaimKey(meta.TenantID, meta.Incarnation, meta.Name)
	drifted, err := rootClaim(moved, claimCommitted, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	for method, stored := range map[string][]byte{"Get": drifted, "PutIfAbsent": nil, "CompareAndSwap": drifted} {
		cat, system, _, _ := newFaultCatalog(t)
		if stored != nil {
			mustPut(t, system, claimKey, stored)
		}
		system.failOn(method, claimKey, errInjected)
		requireCatalogError(t, cat.settleClaim(ctx, meta, true), true, claimKey, errInjected)
	}

	cat, system, _, _ := newFaultCatalog(t)
	system.failOn("Get", claimKey, errInjected)
	_, _, err = cat.moveClaim(ctx, meta, moved, true)
	requireCatalogError(t, err, false, claimKey, errInjected)
}

// TestKVCatalogUpdate_Failures: an update reports an undecodable record, a
// claim it could neither put back nor settle, and a caller that gave up
// while it retried.
func TestKVCatalogUpdate_Failures(t *testing.T) {
	meta := isoMeta()
	recordKey := CatalogKey(meta.TenantID, meta.Name)
	claimKey := rootClaimKey(meta.TenantID, meta.Incarnation, meta.Name)
	keep := func(*DatabaseMeta) error { return nil }
	move := func(m *DatabaseMeta) error { m.DataDir = "/srv/moved/app"; return nil }

	t.Run("record undecodable", func(t *testing.T) {
		cat, system := faultSystemCatalog(t)
		mustPut(t, system, recordKey, []byte("{"))
		err := cat.Update(context.Background(), meta.TenantID, meta.Name, meta.Incarnation, keep)
		requireCatalogError(t, err, false, recordKey, nil)
	})
	t.Run("claim not put back", func(t *testing.T) {
		cat, system, home, homes := newFaultCatalog(t)
		putRecord(t, home, meta)
		homes.homes["iso"] = &refusingStore{
			faultStore: home,
			refused:    func() { system.failOn("Put", claimKey, errInjected) },
		}
		err := cat.Update(context.Background(), meta.TenantID, meta.Name, meta.Incarnation, move)
		requireCatalogError(t, err, true, claimKey, errInjected)
	})
	t.Run("claim not settled", func(t *testing.T) {
		cat, system, home, _ := newFaultCatalog(t)
		putRecord(t, home, meta)
		system.failOn("Get", claimKey, errInjected)
		err := cat.Update(context.Background(), meta.TenantID, meta.Name, meta.Incarnation, keep)
		requireCatalogError(t, err, true, claimKey, errInjected)
	})
	t.Run("caller gave up", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		store := &refusingStore{faultStore: newFaultStore(), refused: cancel}
		putRecord(t, store, meta)
		cat, err := NewKVCatalog(store, nil)
		if err != nil {
			t.Fatal(err)
		}
		err = cat.Update(ctx, meta.TenantID, meta.Name, meta.Incarnation, keep)
		requireCatalogError(t, err, true, recordKey, context.Canceled)

		ctx, cancelDelete := context.WithCancel(context.Background())
		defer cancelDelete()
		store.refused = cancelDelete
		err = cat.Delete(ctx, meta.TenantID, meta.Name, meta.Incarnation, "")
		requireCatalogError(t, err, true, recordKey, context.Canceled)
	})
}

func faultSystemCatalog(t *testing.T) (*KVCatalog, *faultStore) {
	t.Helper()
	system := newFaultStore()
	cat, err := NewKVCatalog(system, nil)
	if err != nil {
		t.Fatalf("NewKVCatalog: %v", err)
	}
	return cat, system
}

func neverStale(NamespaceClaim) (bool, error)  { return false, nil }
func alwaysStale(NamespaceClaim) (bool, error) { return true, nil }

// TestNamespaceClaim_StoreFailures: a claim or release of an object-storage
// namespace reports the store's failure and never reports success.
func TestNamespaceClaim_StoreFailures(t *testing.T) {
	ctx := context.Background()
	holder := NamespaceClaim{Namespace: "bucket/p", TenantID: "acme", Name: "old", Incarnation: "inc-1"}
	mine := NamespaceClaim{Namespace: "bucket/p", TenantID: "acme", Name: "new", Incarnation: "inc-2"}
	key := NamespaceClaimKey(holder.Namespace)
	for _, tc := range []struct {
		method string
		write  bool
		call   func(cat *KVCatalog) error
	}{
		{"PutIfAbsent", true, func(cat *KVCatalog) error { return cat.ClaimNamespace(ctx, mine, neverStale) }},
		{"Get", false, func(cat *KVCatalog) error { return cat.ClaimNamespace(ctx, mine, neverStale) }},
		{"CompareAndSwap", true, func(cat *KVCatalog) error { return cat.ClaimNamespace(ctx, mine, alwaysStale) }},
		{"Get", false, func(cat *KVCatalog) error { return cat.ReleaseNamespace(ctx, holder) }},
		{"CompareAndDelete", true, func(cat *KVCatalog) error { return cat.ReleaseNamespace(ctx, holder) }},
	} {
		cat, system := faultSystemCatalog(t)
		if err := cat.ClaimNamespace(ctx, holder, neverStale); err != nil {
			t.Fatal(err)
		}
		system.failOn(tc.method, key, errInjected)
		requireCatalogError(t, tc.call(cat), tc.write, key, errInjected)
		system.failOn("", "", nil)
		if _, got, err := cat.namespaceHolder(ctx, key); err != nil || !got.sameHolder(holder) {
			t.Fatalf("%s: holder = %+v, %v; want it unchanged", tc.method, got, err)
		}
	}

	cat, system := faultSystemCatalog(t)
	mustPut(t, system, key, []byte("{"))
	requireCatalogError(t, cat.ClaimNamespace(ctx, mine, alwaysStale), false, key, nil)
}

// TestNamespaceClaim_LostRaces: a claim whose holder released it meanwhile
// is taken on the retry, and a claim or release that keeps losing stops when
// its caller gives up.
func TestNamespaceClaim_LostRaces(t *testing.T) {
	holder := NamespaceClaim{Namespace: "bucket/p", TenantID: "acme", Name: "old", Incarnation: "inc-1"}
	mine := NamespaceClaim{Namespace: "bucket/p", TenantID: "acme", Name: "new", Incarnation: "inc-2"}
	key := NamespaceClaimKey(holder.Namespace)

	released := &releasingStore{faultStore: newFaultStore()}
	cat, err := NewKVCatalog(released, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := cat.ClaimNamespace(context.Background(), holder, neverStale); err != nil {
		t.Fatal(err)
	}
	released.release = true
	if err := cat.ClaimNamespace(context.Background(), mine, neverStale); err != nil {
		t.Fatalf("ClaimNamespace after a release = %v, want it taken", err)
	}
	if _, got, err := cat.namespaceHolder(context.Background(), key); err != nil || !got.sameHolder(mine) {
		t.Fatalf("holder = %+v, %v; want the new claim", got, err)
	}

	for name, call := range map[string]func(ctx context.Context, cat *KVCatalog) error{
		"claim":   func(ctx context.Context, cat *KVCatalog) error { return cat.ClaimNamespace(ctx, mine, alwaysStale) },
		"release": func(ctx context.Context, cat *KVCatalog) error { return cat.ReleaseNamespace(ctx, holder) },
	} {
		ctx, cancel := context.WithCancel(context.Background())
		cat, err := NewKVCatalog(&refusingStore{faultStore: newFaultStore(), refused: cancel}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := cat.ClaimNamespace(ctx, holder, neverStale); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		requireCatalogError(t, call(ctx, cat), true, key, context.Canceled)
		cancel()
	}
}

// releasingStore deletes a key right after a PutIfAbsent on it was refused,
// once, as a holder that releases between the two steps does.
type releasingStore struct {
	*faultStore
	release bool
}

func (s *releasingStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	stored, err := s.faultStore.PutIfAbsent(ctx, key, value)
	if err == nil && !stored && s.release {
		s.release = false
		err = s.Delete(ctx, key)
	}
	return stored, err
}
