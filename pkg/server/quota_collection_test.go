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
	"context"
	"encoding/json"
	"errors"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/dao"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// quotaBundle resolves a bundle for tenant t1 with a MaxStorageBytes limit
// through applyQuota, over one shared KV that the collection service writes
// documents to.
func quotaBundle(t *testing.T, limit int64) (*DatabaseServices, *quota.Accountant) {
	t.Helper()
	kv := newMockKVService()
	acct, _ := newTestAccountant(t, nil)
	r := &restServiceRegistry{accountant: acct, systemTenant: tenantid.System}
	svcs := &DatabaseServices{KV: kv, Collection: service.NewCollectionService(kv)}
	info := &tenant.TenantInfo{ID: "t1", Quotas: &quota.Quotas{MaxStorageBytes: limit}}
	return r.applyQuota(svcs, "t1", info), acct
}

// TestQuotaCollection_DocumentWriteMeetsTheLimitAKVWriteDoes is the
// measurement #456 asked for. A tenant at its MaxStorageBytes limit is
// refused a KV write; the same bytes written as a document were admitted,
// because the collection service wrote through the KV servicer it was built
// over, which the quota wrapper never wrapped.
//
// Mutation-checked: without the Collection wrap in applyQuota the document
// insert succeeds and this test fails.
func TestQuotaCollection_DocumentWriteMeetsTheLimitAKVWriteDoes(t *testing.T) {
	ctx := context.Background()
	out, _ := quotaBundle(t, 64)
	if _, err := out.Collection.CreateCollection(ctx, &service.CreateCollectionRequest{Database: "db", Name: "docs"}); err != nil {
		t.Fatalf("create: %v", err)
	}
	if err := out.KV.Put(ctx, "fill", make([]byte, 60)); err != nil {
		t.Fatalf("fill: %v", err)
	}

	var exceeded *quota.ExceededError
	if err := out.KV.Put(ctx, "more", make([]byte, 20)); !errors.As(err, &exceeded) {
		t.Fatalf("the KV write over the limit must be refused, got %v", err)
	}
	_, err := out.Collection.InsertDocument(ctx, &service.InsertDocumentRequest{
		Database: "db", Collection: "docs", Document: map[string]interface{}{"payload": "0123456789"},
	})
	if !errors.As(err, &exceeded) {
		t.Fatalf("the same bytes as a document must be refused too, got %v", err)
	}
}

// TestQuotaCollection_AccountsBodyBytes walks a document through its life
// and checks the tenant is charged its body bytes and no more.
func TestQuotaCollection_AccountsBodyBytes(t *testing.T) {
	ctx := context.Background()
	out, acct := quotaBundle(t, 1<<20)
	coll := out.Collection
	if _, err := coll.CreateCollection(ctx, &service.CreateCollectionRequest{Database: "db", Name: "docs"}); err != nil {
		t.Fatalf("create: %v", err)
	}

	small := map[string]interface{}{"v": "a"}
	large := map[string]interface{}{"v": "abcdefghij"}
	ins, err := coll.InsertDocument(ctx, &service.InsertDocumentRequest{Database: "db", Collection: "docs", Document: small})
	if err != nil {
		t.Fatalf("insert: %v", err)
	}
	if got, want := acct.Usage("t1"), service.DocumentBodyBytes(small); got != want {
		t.Fatalf("after insert usage = %d, want %d", got, want)
	}

	if _, err := coll.UpdateDocument(ctx, &service.UpdateDocumentRequest{Database: "db", Collection: "docs", ID: ins.ID, Document: large}); err != nil {
		t.Fatalf("update: %v", err)
	}
	if got, want := acct.Usage("t1"), service.DocumentBodyBytes(large); got != want {
		t.Fatalf("after update usage = %d, want %d (the replaced body is released)", got, want)
	}

	if _, err := coll.UpsertDocument(ctx, &service.UpsertDocumentRequest{Database: "db", Collection: "docs", ID: ins.ID, Document: small}); err != nil {
		t.Fatalf("upsert: %v", err)
	}
	if got, want := acct.Usage("t1"), service.DocumentBodyBytes(small); got != want {
		t.Fatalf("after upsert usage = %d, want %d", got, want)
	}

	if _, err := coll.DeleteDocument(ctx, &service.DeleteDocumentRequest{Database: "db", Collection: "docs", ID: ins.ID}); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if got := acct.Usage("t1"); got != 0 {
		t.Fatalf("after delete usage = %d, want 0", got)
	}

	// A refused insert is released: the collection does not exist.
	if _, err := coll.InsertDocument(ctx, &service.InsertDocumentRequest{Database: "db", Collection: "absent", Document: large}); err == nil {
		t.Fatal("insert into a missing collection must fail")
	}
	if got := acct.Usage("t1"); got != 0 {
		t.Fatalf("a refused insert must release its reservation, usage = %d", got)
	}

	// A drop frees what its documents held.
	for i := 0; i < 3; i++ {
		doc := map[string]interface{}{"_id": float64(100 + i), "v": "abcdefghij"}
		if _, err := coll.InsertDocument(ctx, &service.InsertDocumentRequest{Database: "db", Collection: "docs", Document: doc}); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}
	if err := coll.DropCollection(ctx, &service.DropCollectionRequest{Database: "db", Name: "docs"}); err != nil {
		t.Fatalf("drop: %v", err)
	}
	if got := acct.Usage("t1"); got != 0 {
		t.Fatalf("after drop usage = %d, want 0", got)
	}
}

// failingCollection is a CollectionServicer whose document writes fail with a
// chosen error, to drive the retain/release rule.
type failingCollection struct {
	service.CollectionServicer
	err error
}

func (f *failingCollection) InsertDocument(context.Context, *service.InsertDocumentRequest) (*service.InsertDocumentResponse, error) {
	return nil, f.err
}

func (f *failingCollection) UpsertDocument(context.Context, *service.UpsertDocumentRequest) (*service.UpsertDocumentResponse, error) {
	return nil, f.err
}

// TestQuotaCollection_UnknownOutcomeRetainsReservation pins the three-way
// rule: a write whose own storage call failed may have stored the document,
// so its bytes stay reserved; a failure decided before the write releases.
func TestQuotaCollection_UnknownOutcomeRetainsReservation(t *testing.T) {
	ctx := context.Background()
	doc := map[string]interface{}{"v": "x"}
	n := service.DocumentBodyBytes(doc)
	for op, retained := range map[string]bool{"insert-document": true, "upsert-document": true, "fence": true, "retract-write": true, "marshal-document": false, "reserve-id": false, "load-metadata": false} {
		acct, _ := newTestAccountant(t, nil)
		q := newQuotaCollectionService(&failingCollection{err: &service.CollectionMetadataError{Op: op, Err: errors.New("x")}}, acct, "t1", 1<<20)
		_, _ = q.InsertDocument(ctx, &service.InsertDocumentRequest{Database: "db", Collection: "c", Document: doc})
		_, _ = q.UpsertDocument(ctx, &service.UpsertDocumentRequest{Database: "db", Collection: "c", ID: 1, Document: doc})
		want := int64(0)
		if retained {
			want = 2 * n
		}
		if got := acct.Usage("t1"); got != want {
			t.Errorf("op %q: usage = %d, want %d", op, got, want)
		}
	}
}

// TestQuotaCollection_SweepForwards pins that the wrapper does not hide the
// sweeper, and that a surface that cannot sweep says so.
func TestQuotaCollection_SweepForwards(t *testing.T) {
	ctx := context.Background()
	acct, _ := newTestAccountant(t, nil)
	q := newQuotaCollectionService(service.NewCollectionService(newMockKVService()), acct, "t1", 1)
	if _, err := q.SweepStuckCollections(ctx, "db", time.Minute); err != nil {
		t.Fatalf("sweep: %v", err)
	}
	q = newQuotaCollectionService(&failingCollection{}, acct, "t1", 1)
	var unsupported *service.CapabilityUnsupportedError
	if _, err := q.SweepStuckCollections(ctx, "db", time.Minute); !errors.As(err, &unsupported) {
		t.Fatalf("expected CapabilityUnsupportedError, got %v", err)
	}
}

func TestApplyQuota_WrapsCollection(t *testing.T) {
	out, _ := quotaBundle(t, 100)
	if _, ok := out.Collection.(*quotaCollectionService); !ok {
		t.Fatalf("expected Collection wrapped with *quotaCollectionService, got %T", out.Collection)
	}
}

// lockedKV is the mock KV made safe for concurrent callers: every verb,
// guarded ones included, is atomic under one lock, as a Raft-applied write
// is.
type lockedKV struct {
	mu sync.Mutex
	m  *mockKVService
}

func (l *lockedKV) Put(ctx context.Context, k string, v []byte) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.m.Put(ctx, k, v)
}

func (l *lockedKV) PutIfAbsent(ctx context.Context, k string, v []byte) (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.m.PutIfAbsent(ctx, k, v)
}

func (l *lockedKV) CompareAndSwap(ctx context.Context, k string, e, n []byte) (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.m.CompareAndSwap(ctx, k, e, n)
}

func (l *lockedKV) CompareAndDelete(ctx context.Context, k string, e []byte) (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.m.CompareAndDelete(ctx, k, e)
}

func (l *lockedKV) Get(ctx context.Context, k string) ([]byte, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.m.Get(ctx, k)
}

func (l *lockedKV) Delete(ctx context.Context, k string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.m.Delete(ctx, k)
}

func (l *lockedKV) List(ctx context.Context, p string) ([]string, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.m.List(ctx, p)
}

func (l *lockedKV) Scan(ctx context.Context, p string) (map[string][]byte, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.m.Scan(ctx, p)
}

func (l *lockedKV) PutWithMode(ctx context.Context, k string, v []byte, _ writemode.Mode) error {
	return l.Put(ctx, k, v)
}

func (l *lockedKV) DeleteWithMode(ctx context.Context, k string, _ writemode.Mode) error {
	return l.Delete(ctx, k)
}

func (l *lockedKV) GetWithConsistency(ctx context.Context, k string, _ consistency.ReadOptions) ([]byte, error) {
	return l.Get(ctx, k)
}

func (l *lockedKV) ScanWithConsistency(ctx context.Context, p string, _ consistency.ReadOptions) (map[string][]byte, error) {
	return l.Scan(ctx, p)
}

// countingInner counts the collection writes the quota wrapper makes that
// are NOT guarded -- a plain update, or a delete with no revision -- because
// such a write removes or replaces a document the wrapper cannot then
// account for exactly.
type countingInner struct {
	*service.CollectionService
	mu                  sync.Mutex
	plainUpd, plainDels int
}

func (c *countingInner) UpdateDocument(ctx context.Context, req *service.UpdateDocumentRequest) (*service.UpdateDocumentResponse, error) {
	resp, err := c.CollectionService.UpdateDocument(ctx, req)
	if err == nil {
		c.mu.Lock()
		c.plainUpd++
		c.mu.Unlock()
	}
	return resp, err
}

func (c *countingInner) DeleteDocument(ctx context.Context, req *service.DeleteDocumentRequest) (*service.DeleteDocumentResponse, error) {
	resp, err := c.CollectionService.DeleteDocument(ctx, req)
	if err == nil && req.IfRevision == "" {
		c.mu.Lock()
		c.plainDels++
		c.mu.Unlock()
	}
	return resp, err
}

// storedBodyBytes sums the body bytes of every stored document.
func storedBodyBytes(t *testing.T, kv *lockedKV) int64 {
	t.Helper()
	all, err := kv.Scan(context.Background(), "__col:")
	if err != nil {
		t.Fatal(err)
	}
	var total int64
	for _, raw := range all {
		var e dao.DynamicEntity
		if err := json.Unmarshal(raw, &e); err != nil {
			t.Fatal(err)
		}
		total += service.DocumentBodyBytes(e.Fields)
	}
	return total
}

// runConcurrentCRUD drives workers goroutines of random inserts, updates,
// upserts and deletes over four document IDs through q.
func runConcurrentCRUD(q *quotaCollectionService, strategy string, workers int, seed int64) {
	ctx := context.Background()
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			// #nosec G404 -- deterministic test fixture: the seed is fixed so the case is reproducible, and no key, nonce, token or identifier derives from these values.
			r := rand.New(rand.NewSource(seed))
			for i := 0; i < 300; i++ {
				id := uint64(r.Intn(4) + 1)
				body := strings.Repeat("x", r.Intn(40)+1)
				doc := map[string]interface{}{"k": string(rune('a' + r.Intn(3))), "v": body}
				switch r.Intn(5) {
				case 0:
					if strategy == service.IDStrategyFieldHash {
						_, _ = q.InsertDocument(ctx, &service.InsertDocumentRequest{Database: "db", Collection: "c", Document: doc})
					} else {
						_, _ = q.InsertDocument(ctx, &service.InsertDocumentRequest{Database: "db", Collection: "c", Document: map[string]interface{}{"_id": float64(id), "v": body}})
					}
				case 1:
					_, _ = q.UpdateDocument(ctx, &service.UpdateDocumentRequest{Database: "db", Collection: "c", ID: id, Document: doc})
				case 2:
					_, _ = q.UpsertDocument(ctx, &service.UpsertDocumentRequest{Database: "db", Collection: "c", ID: id, Document: doc})
				case 3:
					_, _ = q.DeleteDocument(ctx, &service.DeleteDocumentRequest{Database: "db", Collection: "c", ID: id})
				case 4:
					l, err := q.ListDocuments(ctx, &service.ListDocumentsRequest{Database: "db", Collection: "c"})
					if err == nil && len(l.Documents) > 0 {
						_, _ = q.DeleteDocument(ctx, &service.DeleteDocumentRequest{Database: "db", Collection: "c", ID: l.Documents[r.Intn(len(l.Documents))].ID})
					}
				}
			}
		}(seed + int64(w))
	}
	wg.Wait()
}

// TestQuotaCollection_ConcurrentCRUDAccountsExactly: under concurrent
// ordinary CRUD, with no drop in play, the tenant's usage equals the body
// bytes actually stored -- to the byte -- and the wrapper never makes an
// unguarded write it could not account for. The wrapper used to fall back to
// the plain update or delete when its read found no document, and a document
// written in between was then replaced or removed with nothing released: a
// measured usage of 1086 against 38 stored.
func TestQuotaCollection_ConcurrentCRUDAccountsExactly(t *testing.T) {
	for round := 0; round < 20; round++ {
		strategy := service.IDStrategyUnixNano
		if round%2 == 1 {
			strategy = service.IDStrategyFieldHash
		}
		kv := &lockedKV{m: newMockKVService()}
		inner := &countingInner{CollectionService: service.NewCollectionService(kv)}
		acct, _ := newTestAccountant(t, nil)
		q := newQuotaCollectionService(inner, acct, "t1", 1<<30)
		if _, err := q.CreateCollection(context.Background(), &service.CreateCollectionRequest{Database: "db", Name: "c", IDStrategy: strategy, FieldHash: "k"}); err != nil {
			t.Fatal(err)
		}
		runConcurrentCRUD(q, strategy, 6, int64(round*100))

		if inner.plainUpd != 0 || inner.plainDels != 0 {
			t.Fatalf("round %d: the wrapper made %d unguarded updates and %d unguarded deletes", round, inner.plainUpd, inner.plainDels)
		}
		if usage, actual := acct.Usage("t1"), storedBodyBytes(t, kv); usage != actual {
			t.Fatalf("round %d (%s): usage = %d, stored = %d", round, strategy, usage, actual)
		}
	}
}

// TestQuotaCollection_ConcurrentCRUDWithDropsNeverUnderCounts: with drops and
// re-creates racing the CRUD, the only drift left is the documented
// fail-closed one -- the tenant may be charged for more than is stored, never
// for less.
func TestQuotaCollection_ConcurrentCRUDWithDropsNeverUnderCounts(t *testing.T) {
	ctx := context.Background()
	for round := 0; round < 10; round++ {
		kv := &lockedKV{m: newMockKVService()}
		acct, _ := newTestAccountant(t, nil)
		q := newQuotaCollectionService(service.NewCollectionService(kv), acct, "t1", 1<<30)
		create := func() {
			_, _ = q.CreateCollection(ctx, &service.CreateCollectionRequest{Database: "db", Name: "c"})
		}
		create()
		done := make(chan struct{})
		go func() {
			defer close(done)
			for i := 0; i < 20; i++ {
				_, _ = q.DropCollectionMetered(ctx, &service.DropCollectionRequest{Database: "db", Name: "c"})
				create()
			}
		}()
		runConcurrentCRUD(q, service.IDStrategyUnixNano, 4, int64(round*100))
		<-done
		if _, err := q.SweepStuckCollections(ctx, "db", -1); err != nil {
			t.Fatal(err)
		}
		if usage, actual := acct.Usage("t1"), storedBodyBytes(t, kv); usage < actual {
			t.Fatalf("round %d: under-count: usage = %d, stored = %d", round, usage, actual)
		}
	}
}

// TestQuotaCollection_SupersededWriteRetainsReservation: a refused write whose
// document somebody else removed and released keeps its reservation, so the
// bytes are not released a second time; the plain refusal releases.
func TestQuotaCollection_SupersededWriteRetainsReservation(t *testing.T) {
	ctx := context.Background()
	doc := map[string]interface{}{"v": "x"}
	n := service.DocumentBodyBytes(doc)
	refusal := &service.CollectionNotFoundError{Database: "db", Collection: "c"}
	for name, tc := range map[string]struct {
		err  error
		want int64
	}{
		"superseded": {&service.CollectionWriteSupersededError{Err: refusal}, n},
		"refused":    {refusal, 0},
	} {
		acct, _ := newTestAccountant(t, nil)
		q := newQuotaCollectionService(&failingCollection{err: tc.err}, acct, "t1", 1<<20)
		if _, err := q.InsertDocument(ctx, &service.InsertDocumentRequest{Database: "db", Collection: "c", Document: doc}); err == nil {
			t.Fatalf("%s: the write must fail", name)
		}
		if got := acct.Usage("t1"); got != tc.want {
			t.Errorf("%s: usage = %d, want %d", name, got, tc.want)
		}
	}
}

// TestQuotaCollection_DropRequiresAMeteredSurface: a wrapped service that
// cannot report what its drop removed is refused, not dropped unmetered.
func TestQuotaCollection_DropRequiresAMeteredSurface(t *testing.T) {
	acct, _ := newTestAccountant(t, nil)
	q := newQuotaCollectionService(&failingCollection{}, acct, "t1", 1<<20)
	var unsupported *service.CapabilityUnsupportedError
	if err := q.DropCollection(context.Background(), &service.DropCollectionRequest{Database: "db", Name: "c"}); !errors.As(err, &unsupported) {
		t.Fatalf("expected CapabilityUnsupportedError, got %v", err)
	}
}

// TestQuotaCollection_SweepReleasesWhatItFreed: the sweeper, driven through
// the wrapper, releases the body bytes its teardowns removed.
func TestQuotaCollection_SweepReleasesWhatItFreed(t *testing.T) {
	ctx := context.Background()
	kv := newMockKVService()
	acct, _ := newTestAccountant(t, nil)
	q := newQuotaCollectionService(service.NewCollectionService(kv), acct, "t1", 1<<20)
	if _, err := q.CreateCollection(ctx, &service.CreateCollectionRequest{Database: "db", Name: "c"}); err != nil {
		t.Fatal(err)
	}
	doc := map[string]interface{}{"v": "0123456789"}
	if _, err := q.InsertDocument(ctx, &service.InsertDocumentRequest{Database: "db", Collection: "c", Document: doc}); err != nil {
		t.Fatal(err)
	}
	// A drop that crashed after marking the collection an hour ago.
	raw, err := kv.Get(ctx, "__sys:collections/db/c")
	if err != nil {
		t.Fatal(err)
	}
	var info service.CollectionInfo
	if err := json.Unmarshal(raw, &info); err != nil {
		t.Fatal(err)
	}
	info.State, info.StateSince = service.CollectionStateDropping, time.Now().Add(-time.Hour)
	data, err := json.Marshal(&info)
	if err != nil {
		t.Fatal(err)
	}
	if err := kv.Put(ctx, "__sys:collections/db/c", data); err != nil {
		t.Fatal(err)
	}

	res, err := q.SweepStuckCollections(ctx, "db", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if res.Swept != 1 || res.FreedBytes != service.DocumentBodyBytes(doc) {
		t.Fatalf("sweep = %+v", res)
	}
	if got := acct.Usage("t1"); got != 0 {
		t.Fatalf("usage after sweep = %d, want 0", got)
	}
}

// TestRaftBackendFactory_LeadsShard covers every answer: a led started shard,
// one another replica leads, one whose leader is unknown or unreadable, one
// not started here, and a factory with no leadership source.
func TestRaftBackendFactory_LeadsShard(t *testing.T) {
	f := &RaftBackendFactory{
		shards: map[raftShardKey]*raftShard{
			{tenantID: "t", database: "led"}:      {shardID: 1, replicaID: 3},
			{tenantID: "t", database: "follower"}: {shardID: 2, replicaID: 3},
			{tenantID: "t", database: "unknown"}:  {shardID: 4, replicaID: 3},
			{tenantID: "t", database: "broken"}:   {shardID: 5, replicaID: 3},
		},
		leaderOf: func(shardID uint64) (uint64, bool, error) {
			switch shardID {
			case 1:
				return 3, true, nil
			case 2:
				return 9, true, nil
			case 4:
				return 0, false, nil
			default:
				return 3, true, errors.New("unreadable")
			}
		},
	}
	want := map[string]bool{"led": true, "follower": false, "unknown": false, "broken": false, "absent": false}
	for db, leads := range want {
		if got := f.LeadsShard("t", db); got != leads {
			t.Errorf("LeadsShard(%q) = %v, want %v", db, got, leads)
		}
	}
	f.leaderOf = nil
	if f.LeadsShard("t", "led") {
		t.Fatal("a factory with no leadership source leads nothing")
	}
}

// TestServer_CollectionSweepTargets_OnlyWhatThisNodeLeads: a node that does
// not lead the system shard sweeps none of the shared store's databases, and
// still sweeps what only it serves -- its volume tenants' own Hosts.
func TestServer_CollectionSweepTargets_OnlyWhatThisNodeLeads(t *testing.T) {
	tenants := &listFnServicer{fn: func(context.Context) ([]tenant.TenantInfo, error) {
		return []tenant.TenantInfo{
			{ID: tenantid.System},
			{ID: "prefix-t"},
			{ID: "vol-up", IsolationType: tenant.IsolationVolume},
		}, nil
	}}
	hosts := NewTenantHostRegistry(&seal.BarrierRegistry{}, staticDataRoot{}, volTestLogger())
	hosts.hosts["vol-up"] = &tenantHost{tenantID: "vol-up", services: journalStore(t, time.Now(), [2]string{"vol-up", "system"})}
	shared := journalStore(t, time.Now(), [2]string{tenantid.System, "system"}, [2]string{"prefix-t", "system"})

	for leads, want := range map[bool][]string{
		false: {"vol-up/system"},
		true:  {"prefix-t/system", tenantid.System + "/system", "vol-up/system"},
	} {
		dbReg := NewDatabaseServiceRegistry("system")
		dbReg.Register("system", shared)
		srv := New(testConfig(t, false, false), newMockKVService(), &mockAdminService{},
			WithDatabaseServiceRegistry(dbReg),
			WithTenantService(tenants), WithTenantHostRegistry(hosts),
			WithCollectionSweepLeader(func() bool { return leads }))
		targets, err := srv.collectionSweepTargets(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		got := make([]string, len(targets))
		for i, tgt := range targets {
			got[i] = tgt.Tenant + "/" + tgt.Database
		}
		sort.Strings(got)
		sort.Strings(want)
		if len(got) != len(want) {
			t.Fatalf("leads=%v: targets = %v, want %v", leads, got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("leads=%v: targets = %v, want %v", leads, got, want)
			}
		}
	}
}

// racingDocs runs a hook once, just after the first GetDocument returns -- the
// moment between the quota wrapper measuring a document and its write.
type racingDocs struct {
	service.CollectionServicer
	hook func()
}

func (r *racingDocs) GetDocument(ctx context.Context, req *service.GetDocumentRequest) (*service.GetDocumentResponse, error) {
	resp, err := r.CollectionServicer.GetDocument(ctx, req)
	if hook := r.hook; hook != nil {
		r.hook = nil
		hook()
	}
	return resp, err
}

// raceHarness builds a metered collection holding a small document and a
// larger one, so a double release shows as usage below the larger one's size
// rather than being hidden by the accountant's floor at zero.
func raceHarness(t *testing.T) (*quotaCollectionService, *racingDocs, *quota.Accountant, uint64, int64) {
	t.Helper()
	ctx := context.Background()
	kv := newMockKVService()
	racing := &racingDocs{CollectionServicer: service.NewCollectionService(kv)}
	acct, _ := newTestAccountant(t, nil)
	q := newQuotaCollectionService(racing, acct, "t1", 1<<20)
	if _, err := q.CreateCollection(ctx, &service.CreateCollectionRequest{Database: "db", Name: "docs"}); err != nil {
		t.Fatal(err)
	}
	small, err := q.InsertDocument(ctx, &service.InsertDocumentRequest{Database: "db", Collection: "docs", Document: map[string]interface{}{"_id": 1.0, "v": "a"}})
	if err != nil {
		t.Fatal(err)
	}
	large := map[string]interface{}{"_id": 2.0, "v": "0123456789012345678901234567890123456789"}
	if _, err := q.InsertDocument(ctx, &service.InsertDocumentRequest{Database: "db", Collection: "docs", Document: large}); err != nil {
		t.Fatal(err)
	}
	return q, racing, acct, small.ID, service.DocumentBodyBytes(large)
}

// getHookKV runs a hook once, just after the Nth read of a document key --
// chosen so it lands inside the service's own read-then-delete, the window a
// measurement taken beforehand cannot see.
type getHookKV struct {
	*mockKVService
	mu   sync.Mutex
	n    int
	at   int
	hook func()
}

func (g *getHookKV) Get(ctx context.Context, key string) ([]byte, error) {
	out, err := g.mockKVService.Get(ctx, key)
	if strings.HasPrefix(key, "__col:") {
		g.mu.Lock()
		g.n++
		var hook func()
		if g.n == g.at {
			hook, g.hook = g.hook, nil
		}
		g.mu.Unlock()
		if hook != nil {
			hook()
		}
	}
	return out, err
}

// TestQuotaCollection_ConcurrentDeletesReleaseOnce lands a second delete of
// the same document inside the first delete's own read-then-delete: after
// the service read the document and before it removed it. Both deletes then
// find the document; only the one that removed it may release it.
//
// Mutation-checked: with an unguarded delete both calls release the small
// document and the tenant's usage falls below what it holds.
func TestQuotaCollection_ConcurrentDeletesReleaseOnce(t *testing.T) {
	ctx := context.Background()
	kv := &getHookKV{mockKVService: newMockKVService()}
	acct, _ := newTestAccountant(t, nil)
	q := newQuotaCollectionService(service.NewCollectionService(kv), acct, "t1", 1<<20)
	if _, err := q.CreateCollection(ctx, &service.CreateCollectionRequest{Database: "db", Name: "docs"}); err != nil {
		t.Fatal(err)
	}
	small, err := q.InsertDocument(ctx, &service.InsertDocumentRequest{Database: "db", Collection: "docs", Document: map[string]interface{}{"_id": 1.0, "v": "a"}})
	if err != nil {
		t.Fatal(err)
	}
	large := map[string]interface{}{"_id": 2.0, "v": "0123456789012345678901234567890123456789"}
	if _, err := q.InsertDocument(ctx, &service.InsertDocumentRequest{Database: "db", Collection: "docs", Document: large}); err != nil {
		t.Fatal(err)
	}

	kv.mu.Lock()
	kv.n = 0
	kv.at = 2 // 1: the wrapper's measurement; 2: the service's own read
	kv.hook = func() {
		if _, err := q.DeleteDocument(ctx, &service.DeleteDocumentRequest{Database: "db", Collection: "docs", ID: small.ID}); err != nil {
			t.Errorf("the delete that won: %v", err)
		}
	}
	kv.mu.Unlock()

	_, err = q.DeleteDocument(ctx, &service.DeleteDocumentRequest{Database: "db", Collection: "docs", ID: small.ID})
	var notFound *service.CollectionDocumentNotFoundError
	if err != nil && !errors.As(err, &notFound) {
		t.Fatalf("the delete that lost: %v", err)
	}
	if got, want := acct.Usage("t1"), service.DocumentBodyBytes(large); got != want {
		t.Fatalf("usage = %d, want %d: the deleted document was released more than once", got, want)
	}
}

// TestQuotaCollection_ConcurrentUpdatesReleaseWhatTheyDisplaced lands a
// second update between the first update's measurement and its write. Each
// update must release the document IT displaced, so the usage ends at the
// surviving bodies exactly.
func TestQuotaCollection_ConcurrentUpdatesReleaseWhatTheyDisplaced(t *testing.T) {
	ctx := context.Background()
	q, racing, acct, id, largeBytes := raceHarness(t)
	first := map[string]interface{}{"v": "first-writer"}
	second := map[string]interface{}{"v": "second"}
	racing.hook = func() {
		if _, err := q.UpdateDocument(ctx, &service.UpdateDocumentRequest{Database: "db", Collection: "docs", ID: id, Document: second}); err != nil {
			t.Fatalf("the interleaved update: %v", err)
		}
	}
	if _, err := q.UpdateDocument(ctx, &service.UpdateDocumentRequest{Database: "db", Collection: "docs", ID: id, Document: first}); err != nil {
		t.Fatalf("update: %v", err)
	}
	if got, want := acct.Usage("t1"), largeBytes+service.DocumentBodyBytes(first); got != want {
		t.Fatalf("usage = %d, want %d", got, want)
	}
}

// TestQuotaCollection_UnreadableDocumentReleasesNothing covers the fallback
// the wrapper takes when it cannot measure: the service decides, and nothing
// is released.
func TestQuotaCollection_UnreadableDocumentReleasesNothing(t *testing.T) {
	ctx := context.Background()
	q, _, acct, _, _ := raceHarness(t)
	before := acct.Usage("t1")
	var notFound *service.CollectionDocumentNotFoundError
	if _, err := q.DeleteDocument(ctx, &service.DeleteDocumentRequest{Database: "db", Collection: "docs", ID: 99}); !errors.As(err, &notFound) {
		t.Fatalf("delete of a missing document: %v", err)
	}
	if _, err := q.UpdateDocument(ctx, &service.UpdateDocumentRequest{Database: "db", Collection: "docs", ID: 99, Document: map[string]interface{}{"v": 1}}); !errors.As(err, &notFound) {
		t.Fatalf("update of a missing document: %v", err)
	}
	if acct.Usage("t1") != before {
		t.Fatalf("usage moved from %d to %d", before, acct.Usage("t1"))
	}
	// A caller-supplied revision that no longer matches is refused by the
	// service, unchanged.
	var conflict *service.CollectionDocumentConflictError
	if _, err := q.DeleteDocument(ctx, &service.DeleteDocumentRequest{Database: "db", Collection: "docs", ID: 1, IfRevision: "stale"}); !errors.As(err, &conflict) {
		t.Fatalf("stale guarded delete: %v", err)
	}
}

// alwaysConflicting answers every guarded write with a lost race.
type alwaysConflicting struct {
	service.CollectionServicer
}

func (a *alwaysConflicting) UpsertDocument(_ context.Context, req *service.UpsertDocumentRequest) (*service.UpsertDocumentResponse, error) {
	return nil, &service.CollectionDocumentConflictError{ID: req.ID}
}

func (a *alwaysConflicting) DeleteDocument(_ context.Context, req *service.DeleteDocumentRequest) (*service.DeleteDocumentResponse, error) {
	return nil, &service.CollectionDocumentConflictError{ID: req.ID}
}

// TestQuotaCollection_SustainedContentionIsReported covers the bound on the
// re-read loop: a writer that keeps losing is told so, and its reservation
// is released.
func TestQuotaCollection_SustainedContentionIsReported(t *testing.T) {
	ctx := context.Background()
	kv := newMockKVService()
	inner := service.NewCollectionService(kv)
	acct, _ := newTestAccountant(t, nil)
	q := newQuotaCollectionService(&alwaysConflicting{CollectionServicer: inner}, acct, "t1", 1<<20)
	if _, err := q.CreateCollection(ctx, &service.CreateCollectionRequest{Database: "db", Name: "docs"}); err != nil {
		t.Fatal(err)
	}
	ins, err := inner.InsertDocument(ctx, &service.InsertDocumentRequest{Database: "db", Collection: "docs", Document: map[string]interface{}{"v": "a"}})
	if err != nil {
		t.Fatal(err)
	}
	var conflict *service.CollectionDocumentConflictError
	if _, err := q.UpdateDocument(ctx, &service.UpdateDocumentRequest{Database: "db", Collection: "docs", ID: ins.ID, Document: map[string]interface{}{"v": "b"}}); !errors.As(err, &conflict) {
		t.Fatalf("update: %v", err)
	}
	if _, err := q.DeleteDocument(ctx, &service.DeleteDocumentRequest{Database: "db", Collection: "docs", ID: ins.ID}); !errors.As(err, &conflict) {
		t.Fatalf("delete: %v", err)
	}
	if got := acct.Usage("t1"); got != 0 {
		t.Fatalf("usage = %d, want 0: the lost update's reservation must be released", got)
	}
}
