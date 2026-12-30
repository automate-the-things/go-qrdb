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

package database

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
)

// fakeCatalogHomes routes the tenants in homes to their own store; every
// other tenant is not isolated.
type fakeCatalogHomes struct {
	homes     map[string]kvstore.KVStore
	locateErr error
	resolveEr error
}

var _ CatalogHomes = (*fakeCatalogHomes)(nil)

func (f *fakeCatalogHomes) InHome(_ context.Context, tenantID string) (bool, error) {
	if f.locateErr != nil {
		return false, f.locateErr
	}
	_, ok := f.homes[tenantID]
	return ok, nil
}

func (f *fakeCatalogHomes) Resolve(_ context.Context, tenantID string) (kvstore.KVStore, error) {
	if f.resolveEr != nil {
		return nil, f.resolveEr
	}
	return f.homes[tenantID], nil
}

// plainKVStore hides a store's atomic methods.
type plainKVStore struct{ kvstore.KVStore }

func newTestCatalog(t *testing.T, homes CatalogHomes) (*KVCatalog, *kvstoretest.GuardedMemoryStore) {
	t.Helper()
	system := kvstoretest.NewGuardedMemoryStore()
	cat, err := NewKVCatalog(system, homes)
	if err != nil {
		t.Fatalf("NewKVCatalog: %v", err)
	}
	return cat, system
}

func TestCatalogKey_SystemSpellingsShareAKey(t *testing.T) {
	if CatalogKey("", "db") != CatalogKey("system", "db") {
		t.Fatalf("CatalogKey(\"\") = %q, CatalogKey(system) = %q", CatalogKey("", "db"), CatalogKey("system", "db"))
	}
	if got, want := CatalogKey("acme", "orders"), "__sys:dbcatalog/acme/orders"; got != want {
		t.Fatalf("CatalogKey = %q, want %q", got, want)
	}
}

func TestNewKVCatalog_RequiresSystemStore(t *testing.T) {
	_, err := NewKVCatalog(nil, nil)
	var want *CatalogStoreRequiredError
	if !errors.As(err, &want) {
		t.Fatalf("err = %v, want *CatalogStoreRequiredError", err)
	}
}

func TestKVCatalog_RoundTrip(t *testing.T) {
	ctx := context.Background()
	cat, _ := newTestCatalog(t, nil)
	meta := DatabaseMeta{ID: "test-id", TenantID: "acme", Name: "orders", Backend: BackendMemory, Incarnation: "i1"}
	if err := cat.Create(ctx, meta); err != nil {
		t.Fatalf("Create: %v", err)
	}
	got, err := cat.Get(ctx, "acme", "orders")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.Name != "orders" || got.Incarnation != "i1" || got.Backend != BackendMemory {
		t.Fatalf("Get = %+v", got)
	}
	meta.Dropping = true
	if err := cat.Update(ctx, meta.TenantID, meta.Name, meta.Incarnation, replaceRecord(meta)); err != nil {
		t.Fatalf("Update: %v", err)
	}
	if got, _ = cat.Get(ctx, "acme", "orders"); !got.Dropping {
		t.Fatal("Update did not replace the record")
	}
	if err := cat.Delete(ctx, "acme", "orders", "i1", ""); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	var nf *NotFoundError
	if _, err := cat.Get(ctx, "acme", "orders"); !errors.As(err, &nf) {
		t.Fatalf("Get after Delete: err = %v, want *NotFoundError", err)
	}
	if err := cat.Delete(ctx, "acme", "orders", "i1", ""); err != nil {
		t.Fatalf("Delete of an absent record: %v", err)
	}
}

func TestKVCatalog_CreateRefusesAnExistingRecord(t *testing.T) {
	ctx := context.Background()
	cat, _ := newTestCatalog(t, nil)
	meta := DatabaseMeta{ID: "test-id", Name: "db", Backend: BackendMemory}
	if err := cat.Create(ctx, meta); err != nil {
		t.Fatalf("Create: %v", err)
	}
	var exists *AlreadyExistsError
	if err := cat.Create(ctx, meta); !errors.As(err, &exists) {
		t.Fatalf("second Create: err = %v, want *AlreadyExistsError", err)
	}
}

func TestKVCatalog_ConcurrentCreatesHaveOneWinner(t *testing.T) {
	ctx := context.Background()
	cat, _ := newTestCatalog(t, nil)
	var wins atomic.Int32
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if cat.Create(ctx, DatabaseMeta{ID: "test-id", Name: "db", Backend: BackendMemory}) == nil {
				wins.Add(1)
			}
		}()
	}
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatalf("%d creates succeeded, want 1", wins.Load())
	}
}

func TestKVCatalog_RefusesUnknownFields(t *testing.T) {
	ctx := context.Background()
	cat, system := newTestCatalog(t, nil)
	key := CatalogKey("", "db")
	if err := system.Put(ctx, key, []byte(`{"name":"db","backend":"memory","future":1}`)); err != nil {
		t.Fatal(err)
	}
	var readErr *CatalogReadError
	if _, err := cat.Get(ctx, "", "db"); !errors.As(err, &readErr) {
		t.Fatalf("Get: err = %v, want *CatalogReadError", err)
	}
	if _, err := cat.List(ctx); !errors.As(err, &readErr) {
		t.Fatalf("List: err = %v, want *CatalogReadError", err)
	}
}

func TestKVCatalog_IsolatedTenantLivesInItsHomeStore(t *testing.T) {
	ctx := context.Background()
	home := kvstoretest.NewGuardedMemoryStore()
	cat, system := newTestCatalog(t, &fakeCatalogHomes{homes: map[string]kvstore.KVStore{"iso": home}})
	if err := cat.Create(ctx, DatabaseMeta{ID: "test-id", TenantID: "iso", Name: "a", Incarnation: "i1", Backend: BackendMemory}); err != nil {
		t.Fatalf("Create isolated: %v", err)
	}
	if err := cat.Create(ctx, DatabaseMeta{ID: "test-id", TenantID: "shared", Name: "b", Backend: BackendMemory}); err != nil {
		t.Fatalf("Create shared: %v", err)
	}
	if v, _ := system.Get(ctx, CatalogKey("iso", "a")); v != nil {
		t.Fatal("an isolated tenant's record is in the system store")
	}
	if v, _ := home.Get(ctx, CatalogKey("iso", "a")); v == nil {
		t.Fatal("an isolated tenant's record is not in its home store")
	}
	all, err := cat.List(ctx)
	if err != nil || len(all) != 1 || all[0].Name != "b" {
		t.Fatalf("List = %+v, %v; want only the shared tenant's record", all, err)
	}
	iso, err := cat.ListTenant(ctx, "iso")
	if err != nil || len(iso) != 1 || iso[0].Name != "a" {
		t.Fatalf("ListTenant(iso) = %+v, %v", iso, err)
	}
}

func TestKVCatalog_ListTenantDoesNotMatchAPrefixTenant(t *testing.T) {
	ctx := context.Background()
	cat, _ := newTestCatalog(t, nil)
	for _, tid := range []string{"acme", "acme2"} {
		if err := cat.Create(ctx, DatabaseMeta{ID: "test-id", TenantID: tid, Name: "db", Backend: BackendMemory}); err != nil {
			t.Fatal(err)
		}
	}
	got, err := cat.ListTenant(ctx, "acme")
	if err != nil || len(got) != 1 || got[0].TenantID != "acme" {
		t.Fatalf("ListTenant(acme) = %+v, %v", got, err)
	}
}

func TestKVCatalog_HomeResolutionFailsClosed(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("sealed")
	meta := DatabaseMeta{ID: "test-id", TenantID: "iso", Name: "a", Backend: BackendMemory}
	cases := map[string]*fakeCatalogHomes{
		"locate":  {homes: map[string]kvstore.KVStore{"iso": nil}, locateErr: boom},
		"resolve": {homes: map[string]kvstore.KVStore{"iso": nil}, resolveEr: boom},
	}
	for name, homes := range cases {
		t.Run(name, func(t *testing.T) {
			cat, system := newTestCatalog(t, homes)
			var storeErr *CatalogStoreError
			if err := cat.Create(ctx, meta); !errors.As(err, &storeErr) || !errors.Is(err, boom) {
				t.Fatalf("Create: err = %v, want *CatalogStoreError wrapping the cause", err)
			}
			if _, err := cat.Get(ctx, "iso", "a"); !errors.As(err, &storeErr) {
				t.Fatalf("Get: err = %v", err)
			}
			if _, err := cat.ListTenant(ctx, "iso"); !errors.As(err, &storeErr) {
				t.Fatalf("ListTenant: err = %v", err)
			}
			if err := cat.Delete(ctx, "iso", "a", "", ""); !errors.As(err, &storeErr) {
				t.Fatalf("Delete: err = %v", err)
			}
			if err := cat.Update(ctx, meta.TenantID, meta.Name, meta.Incarnation, replaceRecord(meta)); !errors.As(err, &storeErr) {
				t.Fatalf("Update: err = %v", err)
			}
			if v, _ := system.Get(ctx, CatalogKey("iso", "a")); v != nil {
				t.Fatal("a failed home resolution fell back to the system store")
			}
		})
	}
}

func TestKVCatalog_HomeStoreWithoutPutIfAbsentIsRefused(t *testing.T) {
	ctx := context.Background()
	homes := &fakeCatalogHomes{homes: map[string]kvstore.KVStore{"iso": plainKVStore{kvstoretest.NewGuardedMemoryStore()}}}
	cat, _ := newTestCatalog(t, homes)
	var notAtomic *CatalogStoreNotAtomicError
	if err := cat.Create(ctx, DatabaseMeta{ID: "test-id", TenantID: "iso", Name: "a"}); !errors.As(err, &notAtomic) {
		t.Fatalf("Create: err = %v, want *CatalogStoreNotAtomicError", err)
	}
}

func TestManager_SetCatalog(t *testing.T) {
	m := NewManager(nil, t.TempDir())
	var required *CatalogRequiredError
	if _, err := m.catalog("Open"); !errors.As(err, &required) || required.Operation != "Open" {
		t.Fatalf("catalog() with none attached: err = %v, want *CatalogRequiredError", err)
	}
	cat, _ := newTestCatalog(t, nil)
	m.SetCatalog(cat)
	if got, err := m.catalog("Open"); err != nil || got != Catalog(cat) {
		t.Fatalf("catalog() = %v, %v; want the attached catalog", got, err)
	}
	m.SetCatalog(nil)
	if _, err := m.catalog("Open"); !errors.As(err, &required) {
		t.Fatalf("catalog() after detach: err = %v, want *CatalogRequiredError", err)
	}
}

func TestCatalogErrors_Messages(t *testing.T) {
	cause := errors.New("cause")
	errs := []error{
		&CatalogReadError{Key: "k", Err: cause},
		&CatalogWriteError{Key: "k", Err: cause},
		&CatalogStoreError{TenantID: "t", Err: cause},
	}
	for _, err := range errs {
		if !errors.Is(err, cause) || err.Error() == "" {
			t.Fatalf("%T: does not wrap its cause or has no message", err)
		}
	}
	for _, err := range []error{&CatalogStoreNotAtomicError{TenantID: "t"}, &CatalogStoreRequiredError{}, &CatalogRequiredError{Operation: "Open"}} {
		if err.Error() == "" {
			t.Fatalf("%T has no message", err)
		}
	}
}

func TestAmbiguousNameError_NamesTheDatabase(t *testing.T) {
	err := &AmbiguousNameError{Name: "orders"}
	if !strings.Contains(err.Error(), `"orders"`) {
		t.Fatalf("Error() = %q, want the database name", err.Error())
	}
}

// failingCatalogStore is an AtomicKVStore whose every read and write fails
// with err.
type failingCatalogStore struct {
	*kvstore.MemoryKVStore
	err error
}

func (s failingCatalogStore) Put(context.Context, string, []byte) error { return s.err }

func (s failingCatalogStore) PutIfAbsent(context.Context, string, []byte) (bool, error) {
	return false, s.err
}

func (s failingCatalogStore) Get(context.Context, string) ([]byte, error) { return nil, s.err }

func (s failingCatalogStore) Delete(context.Context, string) error { return s.err }

func (s failingCatalogStore) Scan(context.Context, string, func(string, []byte) error) error {
	return s.err
}

func TestKVCatalog_StoreFailuresAreTyped(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("store unavailable")
	cat, err := NewKVCatalog(failingCatalogStore{MemoryKVStore: kvstore.NewMemoryKVStore(), err: boom}, nil)
	if err != nil {
		t.Fatal(err)
	}
	meta := DatabaseMeta{ID: "test-id", Name: "orders", Backend: BackendMemory}
	var writeErr *CatalogWriteError
	var readErr *CatalogReadError
	writes := map[string]error{
		"Create": cat.Create(ctx, meta),
	}
	for op, err := range writes {
		if !errors.As(err, &writeErr) || !errors.Is(err, boom) || writeErr.Key != CatalogKey("", "orders") {
			t.Fatalf("%s: err = %v, want *CatalogWriteError for the record wrapping the cause", op, err)
		}
	}
	if _, err := cat.Get(ctx, "", "orders"); !errors.As(err, &readErr) || !errors.Is(err, boom) {
		t.Fatalf("Get: err = %v, want *CatalogReadError wrapping the cause", err)
	}
	// Update and Delete read the record they guard before they write.
	if err := cat.Update(ctx, meta.TenantID, meta.Name, meta.Incarnation, replaceRecord(meta)); !errors.As(err, &readErr) || !errors.Is(err, boom) {
		t.Fatalf("Update: err = %v, want *CatalogReadError wrapping the cause", err)
	}
	if err := cat.Delete(ctx, meta.TenantID, meta.Name, meta.Incarnation, ""); !errors.As(err, &readErr) || !errors.Is(err, boom) {
		t.Fatalf("Delete: err = %v, want *CatalogReadError wrapping the cause", err)
	}
	if _, err := cat.List(ctx); !errors.As(err, &readErr) || !errors.Is(err, boom) || readErr.Key != CatalogKeyPrefix {
		t.Fatalf("List: err = %v, want *CatalogReadError for the prefix wrapping the cause", err)
	}
}

// TestKVCatalog_DeleteRemovesOnlyTheNamedIncarnationUnderItsClaim checks
// Delete leaves a record of another incarnation (*NotFoundError) or under
// another drop's claim (*DropInProgressError), and removes the one it names.
func TestKVCatalog_DeleteRemovesOnlyTheNamedIncarnationUnderItsClaim(t *testing.T) {
	ctx := context.Background()
	cat, err := NewKVCatalog(kvstoretest.NewGuardedMemoryStore(), nil)
	if err != nil {
		t.Fatal(err)
	}
	meta := DatabaseMeta{ID: "test-id", Name: "orders", TenantID: "acme", Backend: BackendMemory, Incarnation: "i2", Dropping: true, DropClaim: "c2"}
	if err := cat.Create(ctx, meta); err != nil {
		t.Fatalf("Create: %v", err)
	}
	var nf *NotFoundError
	if err := cat.Delete(ctx, "acme", "orders", "i1", "c2"); !errors.As(err, &nf) {
		t.Fatalf("Delete of another incarnation: err = %v, want *NotFoundError", err)
	}
	var taken *DropInProgressError
	if err := cat.Delete(ctx, "acme", "orders", "i2", "c1"); !errors.As(err, &taken) {
		t.Fatalf("Delete under another claim: err = %v, want *DropInProgressError", err)
	}
	if _, err := cat.Get(ctx, "acme", "orders"); err != nil {
		t.Fatalf("a refused Delete removed the record: %v", err)
	}
	if err := cat.Delete(ctx, "acme", "orders", "i2", "c2"); err != nil {
		t.Fatalf("Delete under its own claim: %v", err)
	}
	if _, err := cat.Get(ctx, "acme", "orders"); !errors.As(err, &nf) {
		t.Fatalf("Get after Delete: err = %v, want *NotFoundError", err)
	}
}

// createGeneration creates (tenant, name) in a droppable state and returns
// the generation the catalog recorded for it.
func createGeneration(t *testing.T, cat *KVCatalog, tenant, name, incarnation string) uint64 {
	t.Helper()
	ctx := context.Background()
	meta := DatabaseMeta{ID: "test-id", Name: name, TenantID: tenant, Backend: BackendMemory, Incarnation: incarnation, Dropping: true, DropClaim: "c-" + incarnation}
	if err := cat.Create(ctx, meta); err != nil {
		t.Fatalf("Create %s/%s: %v", tenant, name, err)
	}
	got, err := cat.Get(ctx, tenant, name)
	if err != nil {
		t.Fatalf("Get %s/%s: %v", tenant, name, err)
	}
	return got.Generation
}

func dropGeneration(t *testing.T, cat *KVCatalog, tenant, name, incarnation string) {
	t.Helper()
	if err := cat.Delete(context.Background(), tenant, name, incarnation, "c-"+incarnation); err != nil {
		t.Fatalf("Delete %s/%s: %v", tenant, name, err)
	}
}

func TestKVCatalog_GenerationIncrementsAcrossDrop(t *testing.T) {
	cat, system := newTestCatalog(t, nil)
	if g := createGeneration(t, cat, "acme", "orders", "i1"); g != 1 {
		t.Fatalf("first create: generation = %d, want 1", g)
	}
	dropGeneration(t, cat, "acme", "orders", "i1")
	if v, _ := system.Get(context.Background(), catalogGenerationKey("acme", "orders")); v == nil {
		t.Fatal("Delete removed the generation counter")
	}
	if g := createGeneration(t, cat, "acme", "orders", "i2"); g != 2 {
		t.Fatalf("create after drop: generation = %d, want 2", g)
	}
}

func TestKVCatalog_GenerationPerName(t *testing.T) {
	cat, _ := newTestCatalog(t, nil)
	if g := createGeneration(t, cat, "acme", "a", "i1"); g != 1 {
		t.Fatalf("a: generation = %d, want 1", g)
	}
	dropGeneration(t, cat, "acme", "a", "i1")
	if g := createGeneration(t, cat, "acme", "a", "i2"); g != 2 {
		t.Fatalf("a again: generation = %d, want 2", g)
	}
	if g := createGeneration(t, cat, "acme", "b", "i3"); g != 1 {
		t.Fatalf("b: generation = %d, want 1 (names count independently)", g)
	}
	if g := createGeneration(t, cat, "other", "a", "i4"); g != 1 {
		t.Fatalf("other/a: generation = %d, want 1 (tenants count independently)", g)
	}
}

// TestKVCatalog_RefusedCreateNeverReusesAGeneration pins D3's numbering
// across a refused create: the counter moves only in the write that
// publishes a record, so a create refused as AlreadyExists neither changes
// the live record nor the counter, and the next create after a drop is
// numbered above every generation the name has held.
func TestKVCatalog_RefusedCreateNeverReusesAGeneration(t *testing.T) {
	ctx := context.Background()
	cat, system := newTestCatalog(t, nil)
	first := createGeneration(t, cat, "acme", "orders", "i1")
	genKey := catalogGenerationKey("acme", "orders")
	counter, err := system.Get(ctx, genKey)
	if err != nil {
		t.Fatalf("Get counter: %v", err)
	}
	var exists *AlreadyExistsError
	if err := cat.Create(ctx, DatabaseMeta{ID: "test-id", Name: "orders", TenantID: "acme", Backend: BackendMemory, Incarnation: "i9"}); !errors.As(err, &exists) {
		t.Fatalf("second create: err = %v, want *AlreadyExistsError", err)
	}
	got, err := cat.Get(ctx, "acme", "orders")
	if err != nil || got.Generation != first || got.Incarnation != "i1" {
		t.Fatalf("record after a refused create = %+v, %v; want generation %d, incarnation i1", got, err, first)
	}
	if after, err := system.Get(ctx, genKey); err != nil || string(after) != string(counter) {
		t.Fatalf("counter after a refused create = (%x, %v), want %x unchanged", after, err, counter)
	}
	dropGeneration(t, cat, "acme", "orders", "i1")
	if g := createGeneration(t, cat, "acme", "orders", "i2"); g <= first {
		t.Fatalf("create after drop: generation = %d, want above %d", g, first)
	}
}

func TestKVCatalog_IsolatedTenantGenerationInHome(t *testing.T) {
	ctx := context.Background()
	home := kvstoretest.NewGuardedMemoryStore()
	cat, system := newTestCatalog(t, &fakeCatalogHomes{homes: map[string]kvstore.KVStore{"iso": home}})
	if g := createGeneration(t, cat, "iso", "a", "i1"); g != 1 {
		t.Fatalf("generation = %d, want 1", g)
	}
	if v, _ := system.Get(ctx, catalogGenerationKey("iso", "a")); v != nil {
		t.Fatal("an isolated tenant's generation counter is in the system store")
	}
	if v, _ := home.Get(ctx, catalogGenerationKey("iso", "a")); v == nil {
		t.Fatal("an isolated tenant's generation counter is not in its home store")
	}
}

// releasedDatabaseMeta is the record form the released binaries read: a copy
// of DatabaseMeta as it was before DataDirDefault and Generation. They decode
// a record with DisallowUnknownFields, so a member still on one stops at the
// first record holding any other field. Do not add a field here.
type releasedDatabaseMeta struct {
	TenantID     string                    `json:"tenant_id,omitempty"`
	Name         string                    `json:"name"`
	Backend      BackendType               `json:"backend"`
	Protocol     ProtocolConfig            `json:"protocol,omitempty"`
	DataDir      string                    `json:"data_dir,omitempty"`
	Mode         DatabaseMode              `json:"mode,omitempty"`
	StorageCodec string                    `json:"storage_codec,omitempty"`
	Replicas     int                       `json:"replicas,omitempty"`
	DedicatedWAL bool                      `json:"dedicated_wal,omitempty"`
	Raft         *DatabaseRaftConfig       `json:"raft,omitempty"`
	Barrier      *DatabaseBarrierConfig    `json:"barrier,omitempty"`
	Connection   *DatabaseConnectionConfig `json:"connection,omitempty"`
	SQL          *SQLConfig                `json:"sql,omitempty"`
	Dropping     bool                      `json:"dropping,omitempty"`
	DropClaim    string                    `json:"drop_claim,omitempty"`
	Incarnation  string                    `json:"incarnation,omitempty"`
	OwnerNode    string                    `json:"owner_node,omitempty"`
	Objstore     *DatabaseObjstoreConfig   `json:"objstore,omitempty"`
}

// readAsReleased decodes the stored record of (tenant, name) the way a
// released binary does.
func readAsReleased(t *testing.T, store kvstore.KVStore, tenant, name string) releasedDatabaseMeta {
	t.Helper()
	data, err := store.Get(context.Background(), CatalogKey(tenant, name))
	if err != nil || data == nil {
		t.Fatalf("Get the record of %s/%s = (%q, %v)", tenant, name, data, err)
	}
	var meta releasedDatabaseMeta
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&meta); err != nil {
		t.Fatalf("a released binary cannot read the record of %s/%s: %v\n%s", tenant, name, err, data)
	}
	return meta
}

// writeAsReleased stores meta the way a released binary does: the record
// alone, nothing beside it.
func writeAsReleased(t *testing.T, store kvstore.KVStore, meta releasedDatabaseMeta) {
	t.Helper()
	data, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(context.Background(), CatalogKey(meta.TenantID, meta.Name), data); err != nil {
		t.Fatal(err)
	}
}

// TestKVCatalog_ReleasedBinaryReadsTheRecord pins that a record this binary
// creates or updates keeps the form released binaries read, while every
// reader here still gets the generation and the data_dir default.
func TestKVCatalog_ReleasedBinaryReadsTheRecord(t *testing.T) {
	ctx := context.Background()
	cat, system := newTestCatalog(t, nil)
	meta := DatabaseMeta{ID: "test-id", Name: "orders", TenantID: "acme", Backend: BackendMemory, Incarnation: "i1", DataDir: "/data/acme/orders", DataDirDefault: true}
	if err := cat.Create(ctx, meta); err != nil {
		t.Fatalf("Create: %v", err)
	}
	check := func(when, dataDir string) {
		t.Helper()
		if got := readAsReleased(t, system, "acme", "orders"); got.Incarnation != "i1" || got.DataDir != dataDir {
			t.Fatalf("%s: a released binary reads %+v, want incarnation i1 at %s", when, got, dataDir)
		}
		got, err := cat.Get(ctx, "acme", "orders")
		if err != nil {
			t.Fatalf("%s: Get: %v", when, err)
		}
		all, err := cat.List(ctx)
		if err != nil || len(all) != 1 {
			t.Fatalf("%s: List = (%+v, %v), want one record", when, all, err)
		}
		of, err := cat.ListTenant(ctx, "acme")
		if err != nil || len(of) != 1 {
			t.Fatalf("%s: ListTenant = (%+v, %v), want one record", when, of, err)
		}
		for _, m := range []DatabaseMeta{got, all[0], of[0]} {
			if m.Generation != 1 || !m.DataDirDefault || m.DataDir != dataDir {
				t.Fatalf("%s: read %+v, want generation 1 with the default data_dir %s", when, m, dataDir)
			}
		}
	}
	check("after create", "/data/acme/orders")
	if err := cat.Update(ctx, "acme", "orders", "i1", func(m *DatabaseMeta) error {
		m.DataDir = "/moved/acme/orders"
		return nil
	}); err != nil {
		t.Fatalf("Update: %v", err)
	}
	check("after a relocation", "/moved/acme/orders")
}

// TestKVCatalog_DeleteRemovesTheExtension pins that a drop leaves nothing
// beside the record for a later create of the name to find.
func TestKVCatalog_DeleteRemovesTheExtension(t *testing.T) {
	cat, system := newTestCatalog(t, nil)
	createGeneration(t, cat, "acme", "orders", "i1")
	extKey := catalogExtensionKey(CatalogKey("acme", "orders"))
	if v, err := system.Get(context.Background(), extKey); err != nil || v == nil {
		t.Fatalf("extension after create = (%q, %v), want it stored", v, err)
	}
	dropGeneration(t, cat, "acme", "orders", "i1")
	if v, err := system.Get(context.Background(), extKey); err != nil || v != nil {
		t.Fatalf("extension after drop = (%q, %v), want none", v, err)
	}
}

// TestKVCatalog_ReleasedBinaryWritesTheRecord pins what a reader makes of an
// extension a released binary's write left behind: a relocation loses the
// data_dir default but not the generation, another create of the name takes
// neither, and an update here keeps what was read.
func TestKVCatalog_ReleasedBinaryWritesTheRecord(t *testing.T) {
	ctx := context.Background()
	cat, system := newTestCatalog(t, nil)
	meta := DatabaseMeta{ID: "test-id", Name: "orders", TenantID: "acme", Backend: BackendMemory, Incarnation: "i1", DataDir: "/data/orders", DataDirDefault: true}
	if err := cat.Create(ctx, meta); err != nil {
		t.Fatalf("Create: %v", err)
	}
	check := func(when string, generation uint64) {
		t.Helper()
		got, err := cat.Get(ctx, "acme", "orders")
		if err != nil {
			t.Fatalf("%s: Get: %v", when, err)
		}
		all, err := cat.List(ctx)
		if err != nil || len(all) != 1 {
			t.Fatalf("%s: List = (%+v, %v), want one record", when, all, err)
		}
		for _, m := range []DatabaseMeta{got, all[0]} {
			if m.Generation != generation || m.DataDirDefault {
				t.Fatalf("%s: read %+v, want generation %d and no default data_dir", when, m, generation)
			}
		}
	}
	rec := readAsReleased(t, system, "acme", "orders")
	rec.DataDir = "/elsewhere/orders"
	writeAsReleased(t, system, rec)
	check("after its relocation", 1)
	if err := cat.Update(ctx, "acme", "orders", "i1", func(m *DatabaseMeta) error {
		m.Replicas = 3
		return nil
	}); err != nil {
		t.Fatalf("Update: %v", err)
	}
	check("after an update here", 1)

	rec = readAsReleased(t, system, "acme", "orders")
	rec.Incarnation, rec.DataDir = "i2", "/data/orders"
	writeAsReleased(t, system, rec)
	check("after its drop and create", 0)
}

// interposedStore runs between once, after the first read of key.
type interposedStore struct {
	*kvstoretest.GuardedMemoryStore
	key     string
	between func()
}

func (s *interposedStore) Get(ctx context.Context, key string) ([]byte, error) {
	v, err := s.GuardedMemoryStore.Get(ctx, key)
	if f := s.between; f != nil && key == s.key {
		s.between = nil
		f()
	}
	return v, err
}

// TestKVCatalog_ReadAcrossACreateIsSettled pins D3 for a reader whose two
// reads a drop and a create of the name land between: it returns the new
// record with its generation, never a record without its number.
func TestKVCatalog_ReadAcrossACreateIsSettled(t *testing.T) {
	store := &interposedStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore(), key: CatalogKey("acme", "orders")}
	cat, err := NewKVCatalog(store, nil)
	if err != nil {
		t.Fatalf("NewKVCatalog: %v", err)
	}
	createGeneration(t, cat, "acme", "orders", "i1")
	store.between = func() {
		dropGeneration(t, cat, "acme", "orders", "i1")
		createGeneration(t, cat, "acme", "orders", "i2")
	}
	got, err := cat.Get(context.Background(), "acme", "orders")
	if err != nil || got.Incarnation != "i2" || got.Generation != 2 {
		t.Fatalf("Get across a drop and create = (%+v, %v), want incarnation i2, generation 2", got, err)
	}
}

func TestManager_OpenAll_RequiresACatalog(t *testing.T) {
	m := NewManager(nil, t.TempDir())
	t.Cleanup(func() { _ = m.Close() })
	var required *CatalogRequiredError
	if err := m.OpenAll(context.Background()); !errors.As(err, &required) {
		t.Fatalf("OpenAll with no catalog: err = %v, want *CatalogRequiredError", err)
	}
}

func TestManager_OpenAll_UnreadableCatalogFails(t *testing.T) {
	m := NewManager(nil, t.TempDir())
	t.Cleanup(func() { _ = m.Close() })
	cat, system := newTestCatalog(t, nil)
	if err := system.Put(context.Background(), CatalogKey("", "orders"), []byte("{not json")); err != nil {
		t.Fatal(err)
	}
	m.SetCatalog(cat)
	var readErr *CatalogReadError
	if err := m.OpenAll(context.Background()); !errors.As(err, &readErr) || readErr.Key != CatalogKey("", "orders") {
		t.Fatalf("OpenAll over a corrupt record: err = %v, want *CatalogReadError naming it", err)
	}
	if _, err := m.Get("orders"); err == nil {
		t.Fatal("a database whose record could not be read was opened")
	}
}

func TestManager_OpenAll_KeepsTheOpenDatabase(t *testing.T) {
	m := newCatalogManager(nil, t.TempDir())
	t.Cleanup(func() { _ = m.Close() })
	created, err := m.Create(DatabaseConfig{Name: "orders", Backend: BackendMemory})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.OpenAll(context.Background()); err != nil {
		t.Fatalf("OpenAll: %v", err)
	}
	got, err := m.Get("orders")
	if err != nil || got != created {
		t.Fatalf("Get after OpenAll = %p, %v; want the database already open (%p)", got, err, created)
	}
}

func TestManager_UpdateWithoutACatalogIsRefused(t *testing.T) {
	m := newCatalogManager(nil, t.TempDir())
	t.Cleanup(func() { _ = m.Close() })
	if _, err := m.Create(DatabaseConfig{Name: "orders", Backend: BackendMemory}); err != nil {
		t.Fatal(err)
	}
	m.SetCatalog(nil)
	var required *CatalogRequiredError
	if err := m.UpdateReplicasForTenant(context.Background(), "orders", 3); !errors.As(err, &required) {
		t.Fatalf("UpdateReplicas with the catalog detached: err = %v, want *CatalogRequiredError", err)
	}
}

func (s failingCatalogStore) PutAllIfAllUnchanged(context.Context, []kvstore.Guard, []kvstore.KV) (bool, error) {
	return false, s.err
}

func (s failingCatalogStore) PutAllIfUnchanged(context.Context, string, []byte, []kvstore.KV) (bool, error) {
	return false, s.err
}

func (failingCatalogStore) HasGuardedBatch() bool { return true }
