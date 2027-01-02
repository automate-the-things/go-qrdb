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

package sdk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	qerrors "github.com/jeremyhahn/go-qrdb/pkg/errors"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	sdkstorage "github.com/jeremyhahn/go-qrdb/sdk/go/storage"
)

// embeddedWidget is an entity with a tagged single-field index and one
// compound index, the two kinds go-signal's DAOs declare.
type embeddedWidget struct {
	ID    uint64 `json:"id"`
	Name  string `json:"name" index:"true"`
	Team  string `json:"team"`
	State string `json:"state"`
}

func (w *embeddedWidget) EntityID() uint64      { return w.ID }
func (w *embeddedWidget) SetEntityID(id uint64) { w.ID = id }

func (w *embeddedWidget) CompoundIndexes() []CompoundIndexDef {
	return []CompoundIndexDef{{Fields: []string{"Team", "State"}}}
}

func newEmbeddedTestStore(t *testing.T) (KVStore, sdkstorage.Storage) {
	t.Helper()
	stg, err := sdkstorage.NewPebbleStorage(sdkstorage.DefaultPebbleConfig(t.TempDir()))
	if err != nil {
		t.Fatalf("NewPebbleStorage: %v", err)
	}
	t.Cleanup(func() { _ = stg.Close() })
	store, err := NewEmbeddedKVStore(stg)
	if err != nil {
		t.Fatalf("NewEmbeddedKVStore: %v", err)
	}
	return store, stg
}

func TestEmbeddedKVStore_RefusesNilStorage(t *testing.T) {
	store, err := NewEmbeddedKVStore(nil)
	if store != nil || err == nil || !strings.Contains(err.Error(), "storage engine") {
		t.Fatalf("NewEmbeddedKVStore(nil) = %v, %v; want nil and an error naming the storage engine", store, err)
	}
}

func TestEmbeddedKVStore_PutGetDeleteScanListExists(t *testing.T) {
	ctx := context.Background()
	store, _ := newEmbeddedTestStore(t)

	for k, v := range map[string]string{"a/1": "one", "a/2": "two", "b/1": "other"} {
		if err := store.Put(ctx, k, []byte(v)); err != nil {
			t.Fatalf("Put %s: %v", k, err)
		}
	}
	got, err := store.Get(ctx, "a/1")
	if err != nil || string(got) != "one" {
		t.Fatalf("Get a/1 = %q, %v; want one", got, err)
	}
	absent, err := store.Get(ctx, "a/9")
	if absent != nil || err != nil {
		t.Fatalf("absent Get = %q, %v; want nil, nil", absent, err)
	}
	ok, err := store.Exists(ctx, "a/2")
	if err != nil || !ok {
		t.Fatalf("Exists a/2 = %v, %v; want true", ok, err)
	}
	ok, err = store.Exists(ctx, "a/9")
	if err != nil || ok {
		t.Fatalf("Exists a/9 = %v, %v; want false", ok, err)
	}

	scanned := map[string]string{}
	if err := store.Scan(ctx, "a/", func(k string, v []byte) error {
		scanned[k] = string(v)
		return nil
	}); err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if len(scanned) != 2 || scanned["a/1"] != "one" || scanned["a/2"] != "two" {
		t.Fatalf("Scan a/ = %v", scanned)
	}
	stop := errors.New("stop")
	if err := store.Scan(ctx, "a/", func(string, []byte) error { return stop }); !errors.Is(err, stop) {
		t.Fatalf("Scan stop = %v, want the callback's error", err)
	}

	keys, err := store.List(ctx, "a/")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	sort.Strings(keys)
	if len(keys) != 2 || keys[0] != "a/1" || keys[1] != "a/2" {
		t.Fatalf("List a/ = %v", keys)
	}

	if err := store.Delete(ctx, "a/1"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if got, err := store.Get(ctx, "a/1"); got != nil || err != nil {
		t.Fatalf("Get after Delete = %q, %v; want nil, nil", got, err)
	}
}

func TestEmbeddedKVStore_ClosedStorageGetReturnsError(t *testing.T) {
	ctx := context.Background()
	store, stg := newEmbeddedTestStore(t)
	if err := store.Put(ctx, "k/1", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := stg.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	got, err := store.Get(ctx, "k/1")
	if err == nil {
		t.Fatalf("Get on closed storage = %q, nil; want an error", got)
	}
}

func TestEmbeddedKVStore_MissingIndexReportsAbsence(t *testing.T) {
	ctx := context.Background()
	store, _ := newEmbeddedTestStore(t)
	keys, err := store.QueryIndex(ctx, "nobody.Field", []byte("x"))
	if err != nil || len(keys) != 0 {
		t.Fatalf("QueryIndex missing = %v, %v; want no keys, nil", keys, err)
	}
	scan, err := store.ScanIndex(ctx, "nobody.Field", nil, nil)
	if err != nil || len(scan) != 0 {
		t.Fatalf("ScanIndex missing = %v, %v; want empty, nil", scan, err)
	}
	ckeys, err := store.QueryCompoundIndex(ctx, "nobody.A_B", [][]byte{[]byte("x"), []byte("y")})
	if err != nil || len(ckeys) != 0 {
		t.Fatalf("QueryCompoundIndex missing = %v, %v; want no keys, nil", ckeys, err)
	}
	cscan, err := store.ScanCompoundIndex(ctx, "nobody.A_B", [][]byte{[]byte("x")}, nil, nil)
	if err != nil || len(cscan) != 0 {
		t.Fatalf("ScanCompoundIndex missing = %v, %v; want empty, nil", cscan, err)
	}
}

func TestEmbeddedKVStore_UnsupportedDefinitionsDowngrade(t *testing.T) {
	store, _ := newEmbeddedTestStore(t)
	cases := map[string]EntityIndex{
		"foreign name":   {IndexName: "db.widget.Name", FieldName: "Name", JSONFieldName: "name"},
		"foreign prefix": {KeyPrefix: "tenant/widget/", FieldName: "Name", JSONFieldName: "name"},
		"numeric":        {FieldName: "Size", JSONFieldName: "size", Numeric: true},
	}
	for name, def := range cases {
		t.Run(name, func(t *testing.T) {
			err := store.RegisterEntityIndexes("widget", []EntityIndex{def})
			if !errors.Is(err, ErrKVIndexUnsupported) {
				t.Fatalf("RegisterEntityIndexes = %v, want ErrKVIndexUnsupported", err)
			}
		})
	}
}

// TestEmbeddedKVStore_NestedEntityTypeRefused pins that an entity type
// containing "/" is refused: the engine would compose its namespace twice
// (tenant/db/tenant/db/member/), so writes would never be indexed. A DAO over
// such a type falls back to scans and still finds its records.
func TestEmbeddedKVStore_NestedEntityTypeRefused(t *testing.T) {
	ctx := context.Background()
	store, _ := newEmbeddedTestStore(t)
	defs := []EntityIndex{{FieldName: "Email", JSONFieldName: "email"}}
	if err := store.RegisterEntityIndexes("tenant/db/member", defs); !errors.Is(err, ErrKVIndexUnsupported) {
		t.Fatalf("RegisterEntityIndexes(tenant/db/member) = %v, want ErrKVIndexUnsupported", err)
	}

	dao, err := NewDAO(store, "tenant/db/widget", func() *embeddedWidget { return &embeddedWidget{} })
	if err != nil {
		t.Fatalf("NewDAO: %v", err)
	}
	for i, w := range []*embeddedWidget{
		{ID: 1, Name: "alpha", Team: "red", State: "open"},
		{ID: 2, Name: "beta", Team: "blue", State: "open"},
	} {
		if err := dao.Save(ctx, w); err != nil {
			t.Fatalf("Save %d: %v", i, err)
		}
	}
	hits, err := dao.Find(ctx).Where("Name = ?", "beta").Execute()
	if err != nil || len(hits) != 1 || hits[0].ID != 2 {
		t.Fatalf("Where Name by scan = %+v, %v; want one record with ID 2", hits, err)
	}
	all, err := dao.Find(ctx).Execute()
	if err != nil || len(all) != 2 {
		t.Fatalf("Find = %+v, %v; want two records", all, err)
	}
}

func TestEmbeddedKVStore_DAOWithIndexes(t *testing.T) {
	ctx := context.Background()
	store, _ := newEmbeddedTestStore(t)
	dao, err := NewDAO(store, "widget", func() *embeddedWidget { return &embeddedWidget{} })
	if err != nil {
		t.Fatalf("NewDAO: %v", err)
	}
	for i, w := range []*embeddedWidget{
		{ID: 1, Name: "alpha", Team: "red", State: "open"},
		{ID: 2, Name: "beta", Team: "red", State: "closed"},
		{ID: 3, Name: "gamma", Team: "blue", State: "open"},
	} {
		if err := dao.Save(ctx, w); err != nil {
			t.Fatalf("Save %d: %v", i, err)
		}
	}

	hit, err := dao.QueryOneByIndex(ctx, "Name", "beta")
	if err != nil || hit.ID != 2 {
		t.Fatalf("QueryOneByIndex hit = %+v, %v; want ID 2", hit, err)
	}
	if _, err := dao.QueryOneByIndex(ctx, "Name", "delta"); !IsDAONotFound(err) {
		t.Fatalf("QueryOneByIndex miss = %v, want not found", err)
	}

	keys, err := store.QueryCompoundIndex(ctx, "widget.Team_State", [][]byte{[]byte("red"), []byte("open")})
	if err != nil || len(keys) != 1 {
		t.Fatalf("QueryCompoundIndex = %q, %v; want one key", keys, err)
	}

	sorted, err := dao.Find(ctx).OrderBy("Name", DAOSortDescending).Execute()
	if err != nil {
		t.Fatalf("OrderBy descending: %v", err)
	}
	if len(sorted) != 3 || sorted[0].Name != "gamma" || sorted[2].Name != "alpha" {
		t.Fatalf("OrderBy descending = %+v", sorted)
	}

	if err := dao.Delete(ctx, hit); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := dao.QueryOneByIndex(ctx, "Name", "beta"); !IsDAONotFound(err) {
		t.Fatalf("QueryOneByIndex after Delete = %v, want not found", err)
	}
}

// embeddedTriple carries a compound index over three string fields.
type embeddedTriple struct {
	ID uint64 `json:"id"`
	A  string `json:"a"`
	B  string `json:"b"`
	C  string `json:"c"`
}

func (e *embeddedTriple) EntityID() uint64      { return e.ID }
func (e *embeddedTriple) SetEntityID(id uint64) { e.ID = id }
func (e *embeddedTriple) CompoundIndexes() []CompoundIndexDef {
	return []CompoundIndexDef{{Fields: []string{"A", "B", "C"}}}
}

// TestEmbeddedKVStore_PartialCompoundEqualityReturnsRows runs planned queries
// that name some or all fields of a compound index: equality on the leading
// fields alone returns every record under them, and no record whose value only
// starts with theirs.
func TestEmbeddedKVStore_PartialCompoundEqualityReturnsRows(t *testing.T) {
	ctx := context.Background()
	store, _ := newEmbeddedTestStore(t)
	dao, err := NewDAO(store, "triple", func() *embeddedTriple { return &embeddedTriple{} })
	if err != nil {
		t.Fatalf("NewDAO: %v", err)
	}
	for _, e := range []*embeddedTriple{
		{ID: 1, A: "a", B: "b", C: "c"},
		{ID: 2, A: "a", B: "b", C: "d"},
		{ID: 3, A: "a", B: "bb", C: "c"},
		{ID: 4, A: "x", B: "b", C: "c"},
	} {
		if err := dao.Save(ctx, e); err != nil {
			t.Fatalf("Save %d: %v", e.ID, err)
		}
	}

	partial := dao.Find(ctx).Where("A = ?", "a").Where("B = ?", "b")
	full := dao.Find(ctx).Where("A = ?", "a").Where("B = ?", "b").Where("C = ?", "c")
	for _, tc := range []struct {
		name  string
		query interface {
			Execute() ([]*embeddedTriple, error)
		}
		want []uint64
	}{
		{"2 of 3 fields", partial, []uint64{1, 2}},
		{"all fields", full, []uint64{1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows, err := tc.query.Execute()
			if err != nil {
				t.Fatalf("Execute: %v", err)
			}
			got := make([]uint64, 0, len(rows))
			for _, r := range rows {
				got = append(got, r.ID)
			}
			sort.Slice(got, func(i, j int) bool { return got[i] < got[j] })
			if fmt.Sprint(got) != fmt.Sprint(tc.want) {
				t.Fatalf("IDs = %v, want %v", got, tc.want)
			}
		})
	}
}

// embeddedTimed has one compound index, whose last member is a time.
type embeddedTimed struct {
	ID uint64    `json:"id"`
	A  string    `json:"a"`
	B  string    `json:"b"`
	T  time.Time `json:"t"`
}

func (e *embeddedTimed) EntityID() uint64      { return e.ID }
func (e *embeddedTimed) SetEntityID(id uint64) { e.ID = id }

func (e *embeddedTimed) CompoundIndexes() []CompoundIndexDef {
	return []CompoundIndexDef{{Fields: []string{"A", "B", "T"}}}
}

// TestEmbeddedKVStore_CompoundEqualityBeforeTimeReturnsRows proves a query
// with a value for every field before the time member of a compound index
// returns the records that match, with and without a condition on the time.
func TestEmbeddedKVStore_CompoundEqualityBeforeTimeReturnsRows(t *testing.T) {
	ctx := context.Background()
	store, _ := newEmbeddedTestStore(t)
	dao, err := NewDAO(store, "timed", func() *embeddedTimed { return &embeddedTimed{} })
	if err != nil {
		t.Fatalf("NewDAO: %v", err)
	}
	base := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	for _, e := range []*embeddedTimed{
		{ID: 1, A: "a", B: "b", T: base},
		{ID: 2, A: "a", B: "b", T: base.Add(time.Hour)},
		{ID: 3, A: "a", B: "bb", T: base},
		{ID: 4, A: "x", B: "b", T: base},
	} {
		if err := dao.Save(ctx, e); err != nil {
			t.Fatalf("Save %d: %v", e.ID, err)
		}
	}

	// The same instant with another offset has another stored text.
	other := base.In(time.FixedZone("other", -5*3600))
	for _, tc := range []struct {
		name  string
		query interface {
			Execute() ([]*embeddedTimed, error)
		}
		want []uint64
	}{
		{"first field", dao.Find(ctx).Where("A = ?", "a"), []uint64{1, 2, 3}},
		{"every field before the time", dao.Find(ctx).Where("A = ?", "a").Where("B = ?", "b"), []uint64{1, 2}},
		{"no such value", dao.Find(ctx).Where("A = ?", "x").Where("B = ?", "bb"), []uint64{}},
		{"range on the field before the time", dao.Find(ctx).Where("A = ?", "a").Where("B <= ?", "b"), []uint64{1, 2}},
		{"equal time", dao.Find(ctx).Where("A = ?", "a").Where("B = ?", "b").Where("T = ?", other), []uint64{1}},
		{"range on the time", dao.Find(ctx).Where("A = ?", "a").Where("B = ?", "b").Where("T > ?", other), []uint64{2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows, err := tc.query.Execute()
			if err != nil {
				t.Fatalf("Execute: %v", err)
			}
			got := make([]uint64, 0, len(rows))
			for _, r := range rows {
				got = append(got, r.ID)
			}
			sort.Slice(got, func(i, j int) bool { return got[i] < got[j] })
			if fmt.Sprint(got) != fmt.Sprint(tc.want) {
				t.Fatalf("IDs = %v, want %v", got, tc.want)
			}
		})
	}
}

// embeddedMember carries a unique index, so a DAO over it registers a
// unique "member.Email" index at construction.
type embeddedMember struct {
	ID    uint64 `json:"id"`
	Email string `json:"email" index:"unique"`
}

func (m *embeddedMember) EntityID() uint64      { return m.ID }
func (m *embeddedMember) SetEntityID(id uint64) { m.ID = id }

// TestEmbeddedKVStore_RegisterUniqueIndexOverDuplicatesFails pins that a
// unique index whose backfill meets two records with the same value is not
// registered: the registration fails, the index stays absent, a retry fails
// again rather than reporting it already registered, and a DAO that needs the
// index refuses construction instead of advertising it.
func TestEmbeddedKVStore_RegisterUniqueIndexOverDuplicatesFails(t *testing.T) {
	ctx := context.Background()
	store, _ := newEmbeddedTestStore(t)
	const email = "dup@example.com"
	for _, key := range []string{"member/1", "member/2"} {
		if err := store.Put(ctx, key, embeddedEmailValue(email)); err != nil {
			t.Fatalf("Put %s: %v", key, err)
		}
	}

	defs := []kvstore.EntityIndex{{FieldName: "Email", JSONFieldName: "email", Unique: true}}
	err := store.RegisterEntityIndexes("member", defs)
	if err == nil || errors.Is(err, kvstore.ErrIndexUnsupported) {
		t.Fatalf("RegisterEntityIndexes over duplicates = %v; want a non-unsupported error", err)
	}

	keys, err := store.QueryIndex(ctx, "member.Email", []byte(email))
	if err != nil || len(keys) != 0 {
		t.Fatalf("QueryIndex after failed registration = %q, %v; want no keys, nil", keys, err)
	}

	if err := store.RegisterEntityIndexes("member", defs); err == nil || errors.Is(err, kvstore.ErrIndexUnsupported) {
		t.Fatalf("second RegisterEntityIndexes over duplicates = %v; want a non-unsupported error", err)
	}

	if _, err := NewDAO(store, "member", func() *embeddedMember { return &embeddedMember{} }); err == nil {
		t.Fatal("NewDAO over duplicate unique values succeeded; want a registration error")
	}
}

// registerEmbeddedEmailIndex registers an index on the JSON field "email" of
// entityType, named entityType+".Email".
func registerEmbeddedEmailIndex(t *testing.T, store KVStore, entityType string, unique bool) {
	t.Helper()
	err := store.RegisterEntityIndexes(entityType, []kvstore.EntityIndex{{
		FieldName:     "Email",
		JSONFieldName: "email",
		Unique:        unique,
	}})
	if err != nil {
		t.Fatalf("RegisterEntityIndexes(%s): %v", entityType, err)
	}
}

func embeddedEmailValue(email string) []byte {
	return []byte(fmt.Sprintf(`{"email":%q}`, email))
}

func TestEmbeddedKVStore_ConcurrentUpdatesLeaveNoStaleIndexEntry(t *testing.T) {
	const writers = 16
	ctx := context.Background()
	store, _ := newEmbeddedTestStore(t)
	registerEmbeddedEmailIndex(t, store, "acct", false)
	idx := store

	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, writers)
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			errs <- store.Put(ctx, "acct/1", embeddedEmailValue(fmt.Sprintf("user%d@example.com", i)))
		}(i)
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("Put: %v", err)
		}
	}

	raw, err := store.Get(ctx, "acct/1")
	if err != nil || raw == nil {
		t.Fatalf("Get = %q, %v", raw, err)
	}
	var final struct {
		Email string `json:"email"`
	}
	if err := json.Unmarshal(raw, &final); err != nil {
		t.Fatalf("decode final value: %v", err)
	}
	entries := 0
	for i := 0; i < writers; i++ {
		email := fmt.Sprintf("user%d@example.com", i)
		keys, err := idx.QueryIndex(ctx, "acct.Email", []byte(email))
		if err != nil {
			t.Fatalf("QueryIndex(%s): %v", email, err)
		}
		if email != final.Email {
			if len(keys) != 0 {
				t.Errorf("QueryIndex(%s) = %q, want no stale entry (final %s)", email, keys, final.Email)
			}
			continue
		}
		if len(keys) != 1 || string(keys[0]) != "acct/1" {
			t.Errorf("QueryIndex(%s) = %q, want [acct/1]", email, keys)
		}
		entries += len(keys)
	}
	if entries != 1 {
		t.Fatalf("index entries for the final value = %d, want 1", entries)
	}
}

func TestEmbeddedKVStore_ConcurrentUniqueInsertsAdmitOne(t *testing.T) {
	const writers = 16
	ctx := context.Background()
	store, _ := newEmbeddedTestStore(t)
	registerEmbeddedEmailIndex(t, store, "acct", true)

	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, writers)
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			errs <- store.Put(ctx, fmt.Sprintf("acct/%d", i), embeddedEmailValue("shared@example.com"))
		}(i)
	}
	close(start)
	wg.Wait()
	close(errs)

	admitted := 0
	for err := range errs {
		if err == nil {
			admitted++
			continue
		}
		var violation *qerrors.QRDBError
		if !errors.As(err, &violation) || violation.Code != qerrors.ErrConflict {
			t.Errorf("Put error = %v, want a unique-constraint violation", err)
		}
	}
	if admitted != 1 {
		t.Fatalf("admitted inserts = %d, want exactly 1", admitted)
	}
	keys, err := store.QueryIndex(ctx, "acct.Email", []byte("shared@example.com"))
	if err != nil || len(keys) != 1 {
		t.Fatalf("QueryIndex = %q, %v; want one key", keys, err)
	}
}

func TestEmbeddedKVStore_ConcurrentRegistrationWithWrites(t *testing.T) {
	const types = 4
	ctx := context.Background()
	store, _ := newEmbeddedTestStore(t)
	idx := store

	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, types*3)
	for i := 0; i < types; i++ {
		entityType := fmt.Sprintf("kind%d", i)
		wg.Add(3)
		go func() {
			defer wg.Done()
			<-start
			errs <- store.RegisterEntityIndexes(entityType, []kvstore.EntityIndex{{
				FieldName:     "Email",
				JSONFieldName: "email",
			}})
		}()
		go func() {
			defer wg.Done()
			<-start
			errs <- store.Put(ctx, entityType+"/1", embeddedEmailValue(entityType+"@example.com"))
		}()
		go func() {
			defer wg.Done()
			<-start
			_, err := idx.QueryIndex(ctx, entityType+".Email", []byte(entityType+"@example.com"))
			errs <- err
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent registration/write/query: %v", err)
		}
	}
	for i := 0; i < types; i++ {
		entityType := fmt.Sprintf("kind%d", i)
		keys, err := idx.QueryIndex(ctx, entityType+".Email", []byte(entityType+"@example.com"))
		if err != nil || len(keys) != 1 || string(keys[0]) != entityType+"/1" {
			t.Fatalf("QueryIndex(%s) = %q, %v; want [%s/1] after registration and write", entityType, keys, err, entityType)
		}
	}
}

func TestEmbeddedKVStore_CancelledContextRefusesEveryOperation(t *testing.T) {
	store, _ := newEmbeddedTestStore(t)
	if err := store.Put(context.Background(), "c/1", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cases := map[string]func() error{
		"Put":    func() error { return store.Put(ctx, "c/2", []byte("v")) },
		"Get":    func() error { _, err := store.Get(ctx, "c/1"); return err },
		"Delete": func() error { return store.Delete(ctx, "c/1") },
		"Scan": func() error {
			return store.Scan(ctx, "c/", func(string, []byte) error { return nil })
		},
		"List":       func() error { _, err := store.List(ctx, "c/"); return err },
		"Exists":     func() error { _, err := store.Exists(ctx, "c/1"); return err },
		"QueryIndex": func() error { _, err := store.QueryIndex(ctx, "c.Field", []byte("x")); return err },
		"ScanIndex":  func() error { _, err := store.ScanIndex(ctx, "c.Field", nil, nil); return err },
		"QueryCompoundIndex": func() error {
			_, err := store.QueryCompoundIndex(ctx, "c.A_B", [][]byte{[]byte("x"), []byte("y")})
			return err
		},
		"ScanCompoundIndex": func() error {
			_, err := store.ScanCompoundIndex(ctx, "c.A_B", [][]byte{[]byte("x")}, nil, nil)
			return err
		},
	}
	for name, op := range cases {
		t.Run(name, func(t *testing.T) {
			if err := op(); !errors.Is(err, context.Canceled) {
				t.Fatalf("%s on a cancelled context = %v, want context.Canceled", name, err)
			}
		})
	}
	got, err := store.Get(context.Background(), "c/1")
	if err != nil || string(got) != "v" {
		t.Fatalf("Get after cancelled Delete = %q, %v; want v (the cancelled Delete must not apply)", got, err)
	}
	if ok, err := store.Exists(context.Background(), "c/2"); err != nil || ok {
		t.Fatalf("Exists c/2 = %v, %v; the cancelled Put must not apply", ok, err)
	}
}

func TestEmbeddedKVStore_ScanStopsWhenContextCancelledMidway(t *testing.T) {
	store, _ := newEmbeddedTestStore(t)
	for _, k := range []string{"s/1", "s/2", "s/3"} {
		if err := store.Put(context.Background(), k, []byte(k)); err != nil {
			t.Fatalf("Put %s: %v", k, err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	visited := 0
	err := store.Scan(ctx, "s/", func(string, []byte) error {
		visited++
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Scan cancelled midway = %v, want context.Canceled", err)
	}
	if visited != 1 {
		t.Fatalf("Scan visited %d keys after cancel, want 1", visited)
	}
}

// TestEmbeddedKVStore_ScanCompoundIndexPrefixOnly scans a registered compound
// index with no range bounds, the pure leading-field prefix lookup the engine
// answers with entity keys alone.
func TestEmbeddedKVStore_ScanCompoundIndexPrefixOnly(t *testing.T) {
	ctx := context.Background()
	store, _ := newEmbeddedTestStore(t)
	dao, err := NewDAO(store, "widget", func() *embeddedWidget { return &embeddedWidget{} })
	if err != nil {
		t.Fatalf("NewDAO: %v", err)
	}
	for i, w := range []*embeddedWidget{
		{ID: 1, Name: "alpha", Team: "red", State: "open"},
		{ID: 2, Name: "beta", Team: "red", State: "closed"},
		{ID: 3, Name: "gamma", Team: "blue", State: "open"},
	} {
		if err := dao.Save(ctx, w); err != nil {
			t.Fatalf("Save %d: %v", i, err)
		}
	}
	cases := []struct {
		name   string
		prefix [][]byte
		want   int
	}{
		{name: "leading field", prefix: [][]byte{[]byte("red")}, want: 2},
		{name: "full prefix", prefix: [][]byte{[]byte("red"), []byte("open")}, want: 1},
		{name: "no match", prefix: [][]byte{[]byte("green")}, want: 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := store.ScanCompoundIndex(ctx, "widget.Team_State", tc.prefix, nil, nil)
			if err != nil {
				t.Fatalf("ScanCompoundIndex: %v", err)
			}
			keys := 0
			for _, entityKeys := range got {
				keys += len(entityKeys)
			}
			if keys != tc.want {
				t.Fatalf("ScanCompoundIndex = %q; want %d entity keys", got, tc.want)
			}
		})
	}
}

// embeddedCaseWidget is an entity whose (Team, State) compound index is
// case-sensitive.
type embeddedCaseWidget struct {
	ID    uint64 `json:"id"`
	Team  string `json:"team"`
	State string `json:"state"`
}

func (w *embeddedCaseWidget) EntityID() uint64      { return w.ID }
func (w *embeddedCaseWidget) SetEntityID(id uint64) { w.ID = id }

func (w *embeddedCaseWidget) CompoundIndexes() []CompoundIndexDef {
	return []CompoundIndexDef{{Fields: []string{"Team", "State"}, CaseSensitive: true}}
}

// TestEmbeddedKVStore_ScanCompoundIndex_CaseSensitiveRange pins that a range
// scan on a case-sensitive compound index keeps its bounds' case: (red, B)
// lies in [A, C) and (red, D) does not.
func TestEmbeddedKVStore_ScanCompoundIndex_CaseSensitiveRange(t *testing.T) {
	ctx := context.Background()
	store, _ := newEmbeddedTestStore(t)
	dao, err := NewDAO(store, "casewidget", func() *embeddedCaseWidget { return &embeddedCaseWidget{} })
	if err != nil {
		t.Fatalf("NewDAO: %v", err)
	}
	for i, w := range []*embeddedCaseWidget{
		{ID: 1, Team: "red", State: "B"},
		{ID: 2, Team: "red", State: "D"},
	} {
		if err := dao.Save(ctx, w); err != nil {
			t.Fatalf("Save %d: %v", i, err)
		}
	}
	got, err := store.ScanCompoundIndex(ctx, "casewidget.Team_State", [][]byte{[]byte("red")}, []byte("A"), []byte("C"))
	if err != nil {
		t.Fatalf("ScanCompoundIndex: %v", err)
	}
	keys := 0
	for _, entityKeys := range got {
		keys += len(entityKeys)
	}
	if keys != 1 {
		t.Fatalf("ScanCompoundIndex = %q; want 1 entity key", got)
	}
}

// TestEmbeddedKVStore_ScanCallbackMayReadWhileWriterPending runs a Scan whose
// callback waits for a concurrent writer to finish and then reads and writes
// the store: the callback runs outside the store lock, so nothing deadlocks.
func TestEmbeddedKVStore_ScanCallbackMayReadWhileWriterPending(t *testing.T) {
	ctx := context.Background()
	store, _ := newEmbeddedTestStore(t)
	if err := store.Put(ctx, "p/1", []byte("one")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	inCallback := make(chan struct{})
	writerDone := make(chan error, 1)
	go func() {
		<-inCallback
		writerDone <- store.Put(ctx, "w/1", []byte("written"))
	}()
	var read []byte
	err := store.Scan(ctx, "p/", func(key string, _ []byte) error {
		close(inCallback)
		if err := <-writerDone; err != nil {
			return err
		}
		got, err := store.Get(ctx, "w/1")
		if err != nil {
			return err
		}
		read = got
		return store.Put(ctx, "p/2", []byte("from callback"))
	})
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if string(read) != "written" {
		t.Fatalf("callback Get = %q, want %q", read, "written")
	}
	if got, err := store.Get(ctx, "p/2"); err != nil || string(got) != "from callback" {
		t.Fatalf("Get p/2 = %q, %v; want the callback's write", got, err)
	}
}

func TestEmbeddedKVStore_ClosedStorageListReturnsError(t *testing.T) {
	store, stg := newEmbeddedTestStore(t)
	if err := store.Put(context.Background(), "l/1", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := stg.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	keys, err := store.List(context.Background(), "l/")
	if err == nil {
		t.Fatalf("List on closed storage = %v, nil; want an error", keys)
	}
}

func TestEmbeddedKeysAndScanResults(t *testing.T) {
	boom := errors.New("boom")
	missing := &index.NotFoundError{Name: "x.Field"}
	keyCases := []struct {
		name    string
		result  interface{}
		err     error
		want    int
		wantErr error
		anyErr  bool
	}{
		{name: "engine error", err: boom, wantErr: boom},
		{name: "missing index", err: missing, want: 0},
		{name: "nil result", want: 0},
		{name: "wrong type", result: "nope", anyErr: true},
		{name: "keys", result: [][]byte{[]byte("a"), []byte("b")}, want: 2},
	}
	for _, tc := range keyCases {
		t.Run("keys/"+tc.name, func(t *testing.T) {
			got, err := embeddedKeys(tc.result, tc.err)
			switch {
			case tc.wantErr != nil:
				if !errors.Is(err, tc.wantErr) || got != nil {
					t.Fatalf("embeddedKeys = %q, %v; want nil, %v", got, err, tc.wantErr)
				}
			case tc.anyErr:
				if err == nil || got != nil {
					t.Fatalf("embeddedKeys = %q, %v; want nil, a type error", got, err)
				}
			default:
				if err != nil || got == nil || len(got) != tc.want {
					t.Fatalf("embeddedKeys = %q, %v; want %d keys, nil", got, err, tc.want)
				}
			}
		})
	}
	scanCases := []struct {
		name    string
		result  interface{}
		err     error
		want    int
		wantErr error
		anyErr  bool
	}{
		{name: "engine error", err: boom, wantErr: boom},
		{name: "missing index", err: missing, want: 0},
		{name: "nil result", want: 0},
		{name: "wrong type", result: "nope", anyErr: true},
		{name: "scan", result: map[string][][]byte{"v": {[]byte("k")}}, want: 1},
		{name: "prefix keys", result: [][]byte{[]byte("a"), []byte("b")}, want: 1},
		{name: "prefix no keys", result: [][]byte{}, want: 0},
	}
	for _, tc := range scanCases {
		t.Run("scan/"+tc.name, func(t *testing.T) {
			got, err := embeddedScan(tc.result, tc.err)
			switch {
			case tc.wantErr != nil:
				if !errors.Is(err, tc.wantErr) || got != nil {
					t.Fatalf("embeddedScan = %v, %v; want nil, %v", got, err, tc.wantErr)
				}
			case tc.anyErr:
				if err == nil || got != nil {
					t.Fatalf("embeddedScan = %v, %v; want nil, a type error", got, err)
				}
			default:
				if err != nil || got == nil || len(got) != tc.want {
					t.Fatalf("embeddedScan = %v, %v; want %d entries, nil", got, err, tc.want)
				}
			}
		})
	}
}

func TestPrefixUpperBound(t *testing.T) {
	cases := []struct {
		name   string
		prefix []byte
		want   []byte
	}{
		{name: "plain", prefix: []byte("a/"), want: []byte("a0")},
		{name: "trailing 0xff", prefix: []byte{'a', 0xff}, want: []byte("b")},
		{name: "all 0xff", prefix: []byte{0xff, 0xff}, want: nil},
		{name: "empty", prefix: nil, want: nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := prefixUpperBound(tc.prefix)
			if string(got) != string(tc.want) || (tc.want == nil) != (got == nil) {
				t.Fatalf("prefixUpperBound(%q) = %q, want %q", tc.prefix, got, tc.want)
			}
		})
	}
}

func embeddedGuarded(t *testing.T, store KVStore) MultiGuardedBatchKVStore {
	t.Helper()
	guarded, ok := store.(MultiGuardedBatchKVStore)
	if !ok {
		t.Fatalf("NewEmbeddedKVStore returned %T, want a MultiGuardedBatchKVStore", store)
	}
	return guarded
}

func embeddedGetString(t *testing.T, store KVStore, key string) string {
	t.Helper()
	v, err := store.Get(context.Background(), key)
	if err != nil {
		t.Fatalf("Get(%s): %v", key, err)
	}
	if v == nil {
		return "<absent>"
	}
	return string(v)
}

func TestEmbeddedKVStore_PutAllIfAllUnchanged_AppliesAndRefuses(t *testing.T) {
	ctx := context.Background()
	store, _ := newEmbeddedTestStore(t)
	guarded := embeddedGuarded(t, store)

	applied, err := guarded.PutAllIfAllUnchanged(ctx,
		[]kvstore.Guard{{Key: "claim"}},
		[]kvstore.KV{{Key: "claim", Value: []byte("held")}, {Key: "a", Value: []byte("1")}, {Key: "b", Value: []byte("2")}})
	if err != nil || !applied {
		t.Fatalf("fresh absence guard: applied = %v, err = %v; want applied", applied, err)
	}
	if got := embeddedGetString(t, store, "a") + embeddedGetString(t, store, "b"); got != "12" {
		t.Fatalf("after applied batch a+b = %q, want 12", got)
	}

	applied, err = guarded.PutAllIfAllUnchanged(ctx,
		[]kvstore.Guard{{Key: "claim"}},
		[]kvstore.KV{{Key: "c", Value: []byte("3")}})
	if err != nil || applied {
		t.Fatalf("stale absence guard: applied = %v, err = %v; want not applied, nil", applied, err)
	}
	if got := embeddedGetString(t, store, "c"); got != "<absent>" {
		t.Fatalf("refused batch wrote c = %q", got)
	}

	applied, err = guarded.PutAllIfAllUnchanged(ctx,
		[]kvstore.Guard{{Key: "missing", Value: []byte{}}},
		[]kvstore.KV{{Key: "d", Value: []byte("4")}})
	if err != nil || applied {
		t.Fatalf("non-nil empty guard on an absent key: applied = %v, err = %v; want not applied", applied, err)
	}

	applied, err = guarded.PutAllIfUnchanged(ctx, "claim", []byte("held"),
		[]kvstore.KV{{Key: "a", Delete: true}, {Key: "b", Value: []byte("22")}})
	if err != nil || !applied {
		t.Fatalf("value guard with a delete: applied = %v, err = %v; want applied", applied, err)
	}
	if got := embeddedGetString(t, store, "a"); got != "<absent>" {
		t.Fatalf("deleted key a = %q, want absent", got)
	}
	if got := embeddedGetString(t, store, "b"); got != "22" {
		t.Fatalf("b = %q, want 22", got)
	}

	applied, err = guarded.PutAllIfUnchanged(ctx, "claim", []byte("other"),
		[]kvstore.KV{{Key: "b", Value: []byte("x")}})
	if err != nil || applied {
		t.Fatalf("mismatched value guard: applied = %v, err = %v; want not applied", applied, err)
	}
}

func TestEmbeddedKVStore_PutAllIfAllUnchanged_MaintainsIndexes(t *testing.T) {
	ctx := context.Background()
	store, _ := newEmbeddedTestStore(t)
	guarded := embeddedGuarded(t, store)
	members, err := NewDAO(store, "member", func() *embeddedMember { return &embeddedMember{} })
	if err != nil {
		t.Fatalf("NewDAO: %v", err)
	}
	record := func(id uint64, email string) []byte {
		b, merr := json.Marshal(&embeddedMember{ID: id, Email: email})
		if merr != nil {
			t.Fatalf("Marshal: %v", merr)
		}
		return b
	}

	applied, err := guarded.PutAllIfAllUnchanged(ctx,
		[]kvstore.Guard{{Key: "member/1"}},
		[]kvstore.KV{{Key: "member/1", Value: record(1, "a@example.com")}})
	if err != nil || !applied {
		t.Fatalf("guarded insert: applied = %v, err = %v", applied, err)
	}
	if hit, qerr := members.QueryOneByIndex(ctx, "Email", "a@example.com"); qerr != nil || hit.ID != 1 {
		t.Fatalf("QueryOneByIndex after guarded insert = %+v, %v; want ID 1", hit, qerr)
	}

	applied, err = guarded.PutAllIfAllUnchanged(ctx, nil, []kvstore.KV{
		{Key: "member/2", Value: record(2, "b@example.com")},
		{Key: "member/3", Value: record(3, "a@example.com")},
	})
	if err == nil || applied {
		t.Fatalf("taken unique value: applied = %v, err = %v; want an error", applied, err)
	}
	var conflict *qerrors.QRDBError
	if !errors.As(err, &conflict) || conflict.Code != qerrors.ErrConflict {
		t.Fatalf("taken unique value: err = %v (%T), want a QRDBError ErrConflict", err, err)
	}
	var uce *engine.UniqueConstraintError
	if !errors.As(err, &uce) || uce.Field == "" {
		t.Fatalf("taken unique value: err = %v, want an *engine.UniqueConstraintError cause", err)
	}
	for _, key := range []string{"member/2", "member/3"} {
		if got := embeddedGetString(t, store, key); got != "<absent>" {
			t.Fatalf("refused batch wrote %s = %q", key, got)
		}
	}

	applied, err = guarded.PutAllIfAllUnchanged(ctx, nil, []kvstore.KV{
		{Key: "member/1", Delete: true},
		{Key: "member/4", Value: record(4, "a@example.com")},
	})
	if err != nil || !applied {
		t.Fatalf("moving the value from member/1 to member/4: applied = %v, err = %v", applied, err)
	}
	if hit, qerr := members.QueryOneByIndex(ctx, "Email", "a@example.com"); qerr != nil || hit.ID != 4 {
		t.Fatalf("QueryOneByIndex after the move = %+v, %v; want ID 4", hit, qerr)
	}
}

func TestEmbeddedKVStore_PutAllIfAllUnchanged_EmptyKeyRefused(t *testing.T) {
	ctx := context.Background()
	store, _ := newEmbeddedTestStore(t)
	guarded := embeddedGuarded(t, store)
	for _, tc := range []struct {
		name   string
		guards []kvstore.Guard
		writes []kvstore.KV
		field  string
		index  int
	}{
		{"guard", []kvstore.Guard{{Key: "ok"}, {Key: ""}}, []kvstore.KV{{Key: "k", Value: []byte("v")}}, "guard", 1},
		{"write", nil, []kvstore.KV{{Key: "k", Value: []byte("v")}, {Key: ""}}, "write", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			applied, err := guarded.PutAllIfAllUnchanged(ctx, tc.guards, tc.writes)
			var empty *kvstore.EmptyKeyError
			if applied || !errors.As(err, &empty) || empty.Field != tc.field || empty.Index != tc.index {
				t.Fatalf("applied = %v, err = %v; want EmptyKeyError{%s %d}", applied, err, tc.field, tc.index)
			}
			if got := embeddedGetString(t, store, "k"); got != "<absent>" {
				t.Fatalf("refused batch wrote k = %q", got)
			}
		})
	}
}

func TestEmbeddedKVStore_UnitOfWork(t *testing.T) {
	ctx := context.Background()
	store, _ := newEmbeddedTestStore(t)
	members, err := NewDAOTransactional(store, "member", func() *embeddedMember { return &embeddedMember{} })
	if err != nil {
		t.Fatalf("NewDAOTransactional: %v", err)
	}
	uow := NewDAOUnitOfWork(store)
	for _, m := range []*embeddedMember{{ID: 1, Email: "one@example.com"}, {ID: 2, Email: "two@example.com"}} {
		if err := RegisterDAOSave(uow, GenericDAO[*embeddedMember](members), m); err != nil {
			t.Fatalf("RegisterDAOSave %d: %v", m.ID, err)
		}
	}
	if err := uow.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	for _, id := range []uint64{1, 2} {
		got, err := members.Get(ctx, id)
		if err != nil || got.ID != id {
			t.Fatalf("Get(%d) after commit = %+v, %v", id, got, err)
		}
	}
}

// embeddedSeat declares a unique compound index (Team, Seat): one key per
// tuple.
type embeddedSeat struct {
	ID   uint64 `json:"id"`
	Team string `json:"team"`
	Seat string `json:"seat"`
}

func (s *embeddedSeat) EntityID() uint64      { return s.ID }
func (s *embeddedSeat) SetEntityID(id uint64) { s.ID = id }
func (s *embeddedSeat) CompoundIndexes() []CompoundIndexDef {
	return []CompoundIndexDef{{Fields: []string{"Team", "Seat"}, Unique: true}}
}

// TestEmbeddedKVStore_GuardedBatchUniqueCompoundTuple pins that a guarded
// batch and a DAO unit of work on the embedded store that save two
// entities sharing one unique compound tuple are refused with ErrConflict
// and write nothing (#1649, Codex P1 2 on PR #1706).
func TestEmbeddedKVStore_GuardedBatchUniqueCompoundTuple(t *testing.T) {
	ctx := context.Background()
	record := func(id uint64, team, seat string) []byte {
		b, err := json.Marshal(&embeddedSeat{ID: id, Team: team, Seat: seat})
		if err != nil {
			t.Fatalf("Marshal: %v", err)
		}
		return b
	}
	wantConflict := func(t *testing.T, err error) {
		t.Helper()
		var conflict *qerrors.QRDBError
		if !errors.As(err, &conflict) || conflict.Code != qerrors.ErrConflict {
			t.Fatalf("err = %v (%T), want a QRDBError ErrConflict", err, err)
		}
	}

	t.Run("guarded batch", func(t *testing.T) {
		store, _ := newEmbeddedTestStore(t)
		if _, err := NewDAO(store, "seat", func() *embeddedSeat { return &embeddedSeat{} }); err != nil {
			t.Fatalf("NewDAO: %v", err)
		}
		guarded := embeddedGuarded(t, store)
		applied, err := guarded.PutAllIfAllUnchanged(ctx,
			[]kvstore.Guard{{Key: "seat/1"}, {Key: "seat/2"}},
			[]kvstore.KV{
				{Key: "seat/1", Value: record(1, "red", "a1")},
				{Key: "seat/2", Value: record(2, "red", "a1")},
			})
		if err == nil || applied {
			t.Fatalf("two keys, one unique tuple: applied = %v, err = %v; want refused", applied, err)
		}
		wantConflict(t, err)
		for _, key := range []string{"seat/1", "seat/2"} {
			if got := embeddedGetString(t, store, key); got != "<absent>" {
				t.Fatalf("refused batch wrote %s = %q", key, got)
			}
		}
		hits, err := store.ScanCompoundIndex(ctx, "seat.Team_Seat", [][]byte{[]byte("red")}, nil, nil)
		if err != nil {
			t.Fatalf("ScanCompoundIndex: %v", err)
		}
		if len(hits) != 0 {
			t.Fatalf("refused batch left index entries %q", hits)
		}

		applied, err = guarded.PutAllIfAllUnchanged(ctx, nil, []kvstore.KV{
			{Key: "seat/1", Value: record(1, "red", "a1")},
			{Key: "seat/2", Value: record(2, "red", "a2")},
		})
		if err != nil || !applied {
			t.Fatalf("distinct tuples: applied = %v, err = %v", applied, err)
		}
	})

	t.Run("unit of work", func(t *testing.T) {
		store, _ := newEmbeddedTestStore(t)
		seats, err := NewDAOTransactional(store, "seat", func() *embeddedSeat { return &embeddedSeat{} })
		if err != nil {
			t.Fatalf("NewDAOTransactional: %v", err)
		}
		uow := NewDAOUnitOfWork(store)
		for _, s := range []*embeddedSeat{{ID: 1, Team: "red", Seat: "a1"}, {ID: 2, Team: "red", Seat: "a1"}} {
			if err := RegisterDAOSave(uow, GenericDAO[*embeddedSeat](seats), s); err != nil {
				t.Fatalf("RegisterDAOSave %d: %v", s.ID, err)
			}
		}
		err = uow.Commit(ctx)
		if err == nil {
			t.Fatal("Commit of two saves with one unique tuple succeeded; want refused")
		}
		wantConflict(t, err)
		for _, id := range []uint64{1, 2} {
			if got, gerr := seats.Get(ctx, id); gerr == nil {
				t.Fatalf("refused unit of work wrote seat %d = %+v", id, got)
			}
		}
	})
}

// assertEmbeddedOverwriteReleasesEmail drives one indexed record through an
// overwrite whose value carries no email and checks that the record's old
// unique entry is gone: the lookup is empty, another key takes the value, and a
// later Delete of the overwritten record leaves the new owner's entry alone.
func assertEmbeddedOverwriteReleasesEmail(t *testing.T, overwrite []byte) {
	t.Helper()
	ctx := context.Background()
	store, _ := newEmbeddedTestStore(t)
	registerEmbeddedEmailIndex(t, store, "member", true)
	if err := store.Put(ctx, "member/1", embeddedEmailValue("x")); err != nil {
		t.Fatalf("Put member/1: %v", err)
	}
	if err := store.Put(ctx, "member/1", overwrite); err != nil {
		t.Fatalf("overwrite member/1 with %q: %v", overwrite, err)
	}
	keys, err := store.QueryIndex(ctx, "member.Email", []byte("x"))
	if err != nil || len(keys) != 0 {
		t.Fatalf("QueryIndex after overwrite = %q, %v; want no keys", keys, err)
	}
	if err := store.Put(ctx, "member/2", embeddedEmailValue("x")); err != nil {
		t.Fatalf("Put member/2 with the released value: %v", err)
	}
	if err := store.Delete(ctx, "member/1"); err != nil {
		t.Fatalf("Delete member/1: %v", err)
	}
	keys, err = store.QueryIndex(ctx, "member.Email", []byte("x"))
	if err != nil || len(keys) != 1 || string(keys[0]) != "member/2" {
		t.Fatalf("QueryIndex after Delete = %q, %v; want [member/2]", keys, err)
	}
}

func TestEmbeddedKVStore_NonJSONOverwriteReleasesUniqueValue(t *testing.T) {
	assertEmbeddedOverwriteReleasesEmail(t, []byte("raw"))
}

func TestEmbeddedKVStore_FieldlessOverwriteReleasesUniqueValue(t *testing.T) {
	assertEmbeddedOverwriteReleasesEmail(t, []byte(`{"other":1}`))
}

func TestEmbeddedKVStore_NonJSONOverwriteReleasesCompoundTuple(t *testing.T) {
	ctx := context.Background()
	store, _ := newEmbeddedTestStore(t)
	if _, err := NewDAO(store, "seat", func() *embeddedSeat { return &embeddedSeat{} }); err != nil {
		t.Fatalf("NewDAO: %v", err)
	}
	record := func(id uint64) []byte {
		b, err := json.Marshal(&embeddedSeat{ID: id, Team: "red", Seat: "a1"})
		if err != nil {
			t.Fatalf("Marshal: %v", err)
		}
		return b
	}
	tuple := [][]byte{[]byte("red"), []byte("a1")}
	if err := store.Put(ctx, "seat/1", record(1)); err != nil {
		t.Fatalf("Put seat/1: %v", err)
	}
	if err := store.Put(ctx, "seat/1", []byte("raw")); err != nil {
		t.Fatalf("overwrite seat/1: %v", err)
	}
	keys, err := store.QueryCompoundIndex(ctx, "seat.Team_Seat", tuple)
	if err != nil || len(keys) != 0 {
		t.Fatalf("QueryCompoundIndex after overwrite = %q, %v; want no keys", keys, err)
	}
	if err := store.Put(ctx, "seat/2", record(2)); err != nil {
		t.Fatalf("Put seat/2 with the released tuple: %v", err)
	}
	if err := store.Delete(ctx, "seat/1"); err != nil {
		t.Fatalf("Delete seat/1: %v", err)
	}
	keys, err = store.QueryCompoundIndex(ctx, "seat.Team_Seat", tuple)
	if err != nil || len(keys) != 1 || string(keys[0]) != "seat/2" {
		t.Fatalf("QueryCompoundIndex after Delete = %q, %v; want [seat/2]", keys, err)
	}
}

func TestEmbeddedKVStore_ReopenOverwriteBeforeRegisterLeavesNoStaleEntry(t *testing.T) {
	cases := map[string]struct {
		def   kvstore.EntityIndex
		a, b  []byte
		query func(ctx context.Context, store KVStore, value string) ([][]byte, error)
	}{
		"single": {
			def: kvstore.EntityIndex{FieldName: "Email", JSONFieldName: "email", Unique: true},
			a:   []byte(`{"email":"a"}`),
			b:   []byte(`{"email":"b"}`),
			query: func(ctx context.Context, store KVStore, value string) ([][]byte, error) {
				return store.QueryIndex(ctx, "member.Email", []byte(value))
			},
		},
		"compound": {
			def: kvstore.EntityIndex{FieldNames: []string{"Team", "State"}, JSONFieldNames: []string{"team", "state"}, Unique: true},
			a:   []byte(`{"team":"t","state":"a"}`),
			b:   []byte(`{"team":"t","state":"b"}`),
			query: func(ctx context.Context, store KVStore, value string) ([][]byte, error) {
				return store.QueryCompoundIndex(ctx, "member.Team_State", [][]byte{[]byte("t"), []byte(value)})
			},
		},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			open := func() (KVStore, sdkstorage.Storage) {
				t.Helper()
				stg, err := sdkstorage.NewPebbleStorage(sdkstorage.DefaultPebbleConfig(dir))
				if err != nil {
					t.Fatalf("NewPebbleStorage: %v", err)
				}
				store, err := NewEmbeddedKVStore(stg)
				if err != nil {
					t.Fatalf("NewEmbeddedKVStore: %v", err)
				}
				return store, stg
			}
			register := func(store KVStore) {
				t.Helper()
				if err := store.RegisterEntityIndexes("member", []kvstore.EntityIndex{c.def}); err != nil {
					t.Fatalf("RegisterEntityIndexes: %v", err)
				}
			}

			store, stg := open()
			register(store)
			if err := store.Put(ctx, "member/1", c.a); err != nil {
				t.Fatalf("Put member/1 a: %v", err)
			}
			if err := stg.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			store, stg = open()
			t.Cleanup(func() { _ = stg.Close() })
			if err := store.Put(ctx, "member/1", c.b); err != nil {
				t.Fatalf("Put member/1 b: %v", err)
			}
			register(store)

			if keys, err := c.query(ctx, store, "a"); err != nil || len(keys) != 0 {
				t.Fatalf("query a = %q, %v; want no keys", keys, err)
			}
			if keys, err := c.query(ctx, store, "b"); err != nil || len(keys) != 1 || string(keys[0]) != "member/1" {
				t.Fatalf("query b = %q, %v; want [member/1]", keys, err)
			}
			if err := store.Put(ctx, "member/2", c.a); err != nil {
				t.Fatalf("Put member/2 a: %v; want the released value admitted", err)
			}
		})
	}
}
