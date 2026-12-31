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

package service_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// engineHost proposes every command to a real MVCC engine as the next
// applied entry. Its cluster features are active unless inactive is set or
// off names them.
type engineHost struct {
	service.Host
	eng       *engine.MVCCEngine
	index     uint64
	inactive  bool
	off       map[feature.Feature]bool
	proposals int
}

func (h *engineHost) SyncPropose(ctx context.Context, _ uint64, cmd []byte) (sm.Result, error) {
	h.proposals++
	h.index++
	results := make([]sm.Result, 1)
	if err := h.eng.Update(ctx, []sm.Entry{{Index: h.index, Cmd: cmd}}, results); err != nil {
		return sm.Result{}, err
	}
	return results[0], nil
}

func (h *engineHost) ProposeWithMode(ctx context.Context, shardID uint64, cmd []byte, _ writemode.Mode) (sm.Result, error) {
	return h.SyncPropose(ctx, shardID, cmd)
}

func (h *engineHost) SyncRead(ctx context.Context, _ uint64, query interface{}) (interface{}, error) {
	return h.eng.Lookup(ctx, query)
}

func (h *engineHost) FeatureEnabled(_ uint64, f feature.Feature) bool {
	return !h.inactive && !h.off[f]
}

func newEngineTxn(t *testing.T) (service.TransactionServicer, *engineHost) {
	t.Helper()
	stg := memory.NewStorage()
	eng, err := engine.NewMVCCEngine(stg, engine.WithMVCCLessor(lease.NewLessor()))
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	t.Cleanup(func() {
		_ = eng.Close(context.Background())
		_ = stg.Close()
	})
	host := &engineHost{eng: eng}
	return service.NewTransactionService(host, 1), host
}

// TestIndexService_Page_WalkEachEntryOnce walks an index over a real MVCC
// engine in pages of 3, with a put and a delete between pages: every record
// that stands throughout the walk comes back exactly once, in value then key
// order (SPEC row index-paging). It is here, beside engineHost, because
// pkg/engine imports pkg/service, so the internal index tests cannot use it.
func TestIndexService_Page_WalkEachEntryOnce(t *testing.T) {
	_, host := newEngineTxn(t)
	svc := service.NewIndexService(host, 1)
	ctx := context.Background()
	propose := func(cmd []byte, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		if _, err := host.SyncPropose(ctx, 1, cmd); err != nil {
			t.Fatalf("propose: %v", err)
		}
	}
	putDoc := func(key, value string) {
		t.Helper()
		propose(protocol.EncodeMVCCPut([]byte(key), []byte(`{"n":"`+value+`"}`), 0))
	}

	if err := svc.CreateIndex(ctx, "by_n", "n", index.IndexConfig{CaseSensitive: true}); err != nil {
		t.Fatalf("CreateIndex: %v", err)
	}
	// Ten records over three values, put in reverse of the walk's order.
	standing := []string{"doc-0", "doc-3", "doc-6", "doc-9", "doc-1", "doc-4", "doc-7", "doc-2", "doc-5", "doc-8"}
	for i := 9; i >= 0; i-- {
		putDoc(fmt.Sprintf("doc-%d", i), fmt.Sprintf("v%d", i%3))
	}
	// Records the walk loses before it reaches them.
	doomed := []string{"gone-0", "gone-1", "gone-2"}
	for _, key := range doomed {
		putDoc(key, "v9")
	}

	var got []string
	var last index.PageEntry
	req := index.IndexPageRequest{IndexName: "by_n", Limit: 3}
	for pages := 0; ; pages++ {
		if pages > 10 {
			t.Fatal("the walk did not end")
		}
		page, err := svc.Page(ctx, req)
		if err != nil {
			t.Fatalf("page %d: %v", pages, err)
		}
		if len(page.Entries) > req.Limit {
			t.Fatalf("page %d holds %d entries, over its limit of %d", pages, len(page.Entries), req.Limit)
		}
		for _, e := range page.Entries {
			if e.Value < last.Value || (e.Value == last.Value && string(e.Key) <= string(last.Key)) {
				t.Fatalf("(%s, %s) follows (%s, %s)", e.Value, e.Key, last.Value, last.Key)
			}
			last = e
			got = append(got, string(e.Key))
		}
		if !page.More {
			break
		}
		req.After = page.Position
		// A put behind the position and a delete ahead of it.
		putDoc(fmt.Sprintf("new-%d", pages), "a")
		if pages < len(doomed) {
			propose(protocol.EncodeMVCCDelete([]byte(doomed[pages])))
		}
	}
	if !slices.Equal(got, standing) {
		t.Fatalf("the walk returned %v, want %v", got, standing)
	}
}

func put(key, value string) service.Op {
	return service.Op{Type: service.OpPut, Key: []byte(key), Value: []byte(value)}
}

func mustTxn(t *testing.T, svc service.TransactionServicer, compares []service.Compare, success, failure []service.Op) *service.TransactionResponse {
	t.Helper()
	resp, err := svc.Execute(context.Background(), compares, success, failure)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	return resp
}

func keysOf(kvs []*service.KeyValue) []string {
	out := make([]string, len(kvs))
	for i, kv := range kvs {
		out[i] = string(kv.Key)
	}
	return out
}

func TestTransaction_RangedGet(t *testing.T) {
	svc, _ := newEngineTxn(t)
	seed := mustTxn(t, svc, nil, []service.Op{put("a", "1"), put("b", "2"), put("c", "3")}, nil)

	resp := mustTxn(t, svc, nil, []service.Op{
		{Type: service.OpGet, Key: []byte("a"), RangeEnd: []byte("c")},
		put("b", "2b"),
		{Type: service.OpGet, Key: []byte("a"), RangeEnd: []byte("z")},
	}, nil)
	first, last := resp.Responses[0], resp.Responses[2]
	if got := keysOf(first.Kvs); first.Count != 2 || len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Fatalf("ranged get [a, c) = %v (count %d), want a and b", got, first.Count)
	}
	if string(first.Kvs[1].Value) != "2" || string(last.Kvs[1].Value) != "2b" || last.Count != 3 {
		t.Fatalf("reads = %+v / %+v, want the later read to see the branch's put", first, last)
	}
	if resp.Revision != seed.Revision+1 {
		t.Fatalf("revision = %d, want %d", resp.Revision, seed.Revision+1)
	}
}

func TestTransaction_DeleteRange(t *testing.T) {
	svc, _ := newEngineTxn(t)
	seed := mustTxn(t, svc, nil, []service.Op{put("k1", "1"), put("k2", "2"), put("k3", "3"), put("l", "4")}, nil)

	resp := mustTxn(t, svc, nil, []service.Op{
		{Type: service.OpDelete, Key: []byte("k"), RangeEnd: []byte("l"), PrevKV: true},
		{Type: service.OpDelete, Key: []byte("absent")},
		{Type: service.OpGet, Key: []byte("a"), RangeEnd: []byte("z")},
	}, nil)
	del := resp.Responses[0]
	if got := keysOf(del.PrevKvs); del.Deleted != 3 || len(got) != 3 || got[0] != "k1" || got[2] != "k3" {
		t.Fatalf("delete-range = deleted %d prev %v, want k1..k3", del.Deleted, got)
	}
	if resp.Responses[1].Deleted != 0 {
		t.Fatalf("absent delete deleted %d, want 0", resp.Responses[1].Deleted)
	}
	if got := keysOf(resp.Responses[2].Kvs); len(got) != 1 || got[0] != "l" {
		t.Fatalf("keys after the delete-range = %v, want only l", got)
	}
	if resp.Revision != seed.Revision+1 {
		t.Fatalf("revision = %d, want one revision %d", resp.Revision, seed.Revision+1)
	}
}

// claimKey is a certificate claim of tenant zeta in a shared store.
const claimKey = "zeta/__sys:service_principal_idx/cert/a1/billing"

// putNow stores key through svc.
func putNow(t *testing.T, svc service.TransactionServicer, key, value string) {
	t.Helper()
	mustTxn(t, svc, nil, []service.Op{put(key, value)}, nil)
}

// meanwhileTxn commits each of keys right before one transaction that is more
// than a read, so after the read a ranged delete is checked by.
type meanwhileTxn struct {
	service.TransactionServicer
	t    *testing.T
	keys []string
}

func (m *meanwhileTxn) commitNext(compares []service.Compare, success []service.Op) {
	m.t.Helper()
	if len(m.keys) == 0 || (len(compares) == 0 && len(success) > 0 && success[0].Type == service.OpRange) {
		return
	}
	putNow(m.t, m.TransactionServicer, m.keys[0], "held")
	m.keys = m.keys[1:]
}

func (m *meanwhileTxn) Execute(ctx context.Context, compares []service.Compare, success, failure []service.Op) (*service.TransactionResponse, error) {
	m.commitNext(compares, success)
	return m.TransactionServicer.Execute(ctx, compares, success, failure)
}

func (m *meanwhileTxn) ExecuteWithMode(ctx context.Context, compares []service.Compare, success, failure []service.Op, mode writemode.Mode) (*service.TransactionResponse, error) {
	m.commitNext(compares, success)
	return m.TransactionServicer.ExecuteWithMode(ctx, compares, success, failure, mode)
}

func requireConfinedRefusal(t *testing.T, err error) {
	t.Helper()
	var confined *service.HardConfinedKeyError
	if !errors.As(err, &confined) {
		t.Errorf("error = %v, want *service.HardConfinedKeyError", err)
	}
}

// A ranged delete keeps a certificate claim that was committed after the
// delete's range was read, in either branch and under any write mode.
func TestHardConfinedTransaction_RangedDeleteKeepsAClaimCommittedMeanwhile(t *testing.T) {
	ctx := context.Background()
	order := []byte("zeta/order")
	absent := []service.Compare{{Key: []byte("none"), Target: service.CompareVersion, Result: service.CompareEqual}}
	present := []service.Compare{{Key: []byte("none"), Target: service.CompareVersion, Result: service.CompareGreater}}
	for _, r := range []struct {
		name string
		del  service.Op
	}{
		{"one tenant", service.Op{Type: service.OpDelete, Key: []byte("zeta/"), RangeEnd: []byte("zeta0")}},
		{"many tenants", service.Op{Type: service.OpDelete, Key: []byte("z"), RangeEnd: []byte("{")}},
		{"open end", service.Op{Type: service.OpDelete, Key: []byte("z"), RangeEnd: []byte{0}, OpenEnd: true}},
	} {
		del := []service.Op{r.del}
		nested := []service.Op{{Type: service.OpTxn, Txn: &service.TxnOp{Success: del}}}
		for _, tt := range []struct {
			name             string
			compares         []service.Compare
			success, failure []service.Op
		}{
			{"unconditional", nil, del, nil},
			{"compared", absent, del, nil},
			{"nested", nil, nested, nil},
			{"failure branch", present, nil, del},
		} {
			for _, mode := range []string{"Execute", "ExecuteWithMode"} {
				t.Run(r.name+"/"+tt.name+"/"+mode, func(t *testing.T) {
					raw, _ := newEngineTxn(t)
					putNow(t, raw, string(order), "1")
					txn := service.NewHardConfinedTransaction(&meanwhileTxn{TransactionServicer: raw, t: t, keys: []string{claimKey}})
					var err error
					if mode == "Execute" {
						_, err = txn.Execute(ctx, tt.compares, tt.success, tt.failure)
					} else {
						_, err = txn.ExecuteWithMode(ctx, tt.compares, tt.success, tt.failure, writemode.Batched)
					}
					requireConfinedRefusal(t, err)
					held := mustTxn(t, raw, nil, []service.Op{{Type: service.OpRange, Key: []byte("z"), RangeEnd: []byte("{")}}, nil)
					got, want := keysOf(held.Responses[0].Kvs), []string{claimKey, string(order)}
					slices.Sort(got)
					if !slices.Equal(got, want) {
						t.Errorf("the store holds %q, want %q", got, want)
					}
				})
			}
		}
	}
}

// A ranged delete over a namespace no service principal lives in answers what
// the wrapped service answers, whichever branch runs, and removes an ordinary
// key committed after its range was read.
func TestHardConfinedTransaction_RangedDeleteOfOrdinaryKeys(t *testing.T) {
	ctx := context.Background()
	compare := func(key string, result service.CompareResult) []service.Compare {
		return []service.Compare{{Key: []byte(key), Target: service.CompareVersion, Result: result}}
	}
	read := []service.Op{{Type: service.OpGet, Key: []byte("orders/1")}}
	for _, r := range []struct{ name, start, end string }{
		{"a key prefix", "orders/", "orders0"},
		{"keys of one database", "orders/1", "orders/3"},
		{"every key of a letter", "o", "p"},
	} {
		del := []service.Op{
			{Type: service.OpPut, Key: []byte("note"), Value: []byte("n")},
			{Type: service.OpDelete, Key: []byte(r.start), RangeEnd: []byte(r.end), PrevKV: true},
		}
		for _, tt := range []struct {
			name             string
			compares         []service.Compare
			success, failure []service.Op
		}{
			{"unconditional", nil, del, read},
			{"compare holds", compare("orders/1", service.CompareGreater), del, read},
			{"compare fails", compare("orders/1", service.CompareEqual), del, read},
			{"compare fails with no failure ops", compare("orders/1", service.CompareEqual), del, nil},
			{"compare fails and deletes", compare("orders/1", service.CompareEqual), read, del[1:]},
		} {
			t.Run(r.name+"/"+tt.name, func(t *testing.T) {
				plain, _ := newEngineTxn(t)
				raw, _ := newEngineTxn(t)
				for _, key := range []string{"orders/1", "orders/2"} {
					putNow(t, plain, key, "1")
					putNow(t, raw, key, "1")
				}
				// The wrapped delete meets the key as the plain one does.
				putNow(t, plain, "orders/2a", "held")
				want := mustTxn(t, plain, tt.compares, tt.success, tt.failure)
				txn := service.NewHardConfinedTransaction(&meanwhileTxn{TransactionServicer: raw, t: t, keys: []string{"orders/2a"}})
				got, err := txn.Execute(ctx, tt.compares, tt.success, tt.failure)
				if err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(got, want) {
					t.Errorf("the transaction answers %+v, want %+v", got, want)
				}
				all := []service.Op{{Type: service.OpRange, Key: []byte("a"), RangeEnd: []byte("z")}}
				gotKeys := keysOf(mustTxn(t, raw, nil, all, nil).Responses[0].Kvs)
				wantKeys := keysOf(mustTxn(t, plain, nil, all, nil).Responses[0].Kvs)
				if !slices.Equal(gotKeys, wantKeys) {
					t.Errorf("the store holds %q, want %q", gotKeys, wantKeys)
				}
			})
		}
	}
}

// A batch delete removes the key it names alone, so it keeps a certificate
// claim committed after its range was read, and it is refused when it names
// the claim, whatever its range end.
func TestHardConfinedBatch_RangedDeleteKeepsAClaim(t *testing.T) {
	ctx := context.Background()
	for _, tt := range []struct {
		start, end string
		refused    bool
	}{
		{claimKey, claimKey + "0", true},
		{claimKey, "{", true},
		{claimKey, "\x00", true},
		{"zeta/", "zeta0", false},
		{"z", "{", false},
	} {
		for _, mode := range []string{"Execute", "ExecuteWithMode"} {
			t.Run(fmt.Sprintf("[%q, %q)/%s", tt.start, tt.end, mode), func(t *testing.T) {
				raw, host := newEngineTxn(t)
				claim := func() { putNow(t, raw, claimKey, "held") }
				batch := service.NewHardConfinedBatch(&meanwhileBatch{BatchServicer: service.NewBatchService(host, 1), commit: claim})
				ops := []service.Op{{Type: service.OpDelete, Key: []byte(tt.start), RangeEnd: []byte(tt.end)}}
				var err error
				if mode == "Execute" {
					_, err = batch.Execute(ctx, ops)
				} else {
					_, err = batch.ExecuteWithMode(ctx, ops, writemode.Batched)
				}
				if tt.refused {
					requireConfinedRefusal(t, err)
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				held := mustTxn(t, raw, nil, []service.Op{{Type: service.OpGet, Key: []byte(claimKey)}}, nil)
				if len(held.Responses[0].Kvs) != 1 {
					t.Error("the batch removed the claim")
				}
			})
		}
	}
}

// Failure ops that put do not run beside a ranged delete that can reach a
// tenant's records, and nothing of the transaction is applied.
func TestHardConfinedTransaction_RangedDeleteWithFailurePuts(t *testing.T) {
	raw, _ := newEngineTxn(t)
	putNow(t, raw, "zeta/order", "1")
	del := []service.Op{{Type: service.OpDelete, Key: []byte("zeta/"), RangeEnd: []byte("zeta0")}}
	compares := []service.Compare{{Key: []byte("zeta/order"), Target: service.CompareVersion, Result: service.CompareGreater}}
	txn := service.NewHardConfinedTransaction(raw)
	_, err := txn.Execute(context.Background(), compares, del, []service.Op{put("note", "n")})
	requireConfinedRefusal(t, err)
	if held := mustTxn(t, raw, nil, []service.Op{{Type: service.OpGet, Key: []byte("zeta/order")}}, nil); len(held.Responses[0].Kvs) != 1 {
		t.Error("the refused transaction removed the order")
	}
	// The keys of one database hold no such record.
	del[0].Key, del[0].RangeEnd = []byte("zeta/db/"), []byte("zeta/db0")
	if _, err := txn.Execute(context.Background(), compares, del, []service.Op{put("note", "n")}); err != nil {
		t.Error(err)
	}
}

// meanwhileBatch commits once, before the first batch that deletes.
type meanwhileBatch struct {
	service.BatchServicer
	commit func()
}

func (m *meanwhileBatch) Execute(ctx context.Context, ops []service.Op) (*service.BatchResponse, error) {
	if ops[0].Type == service.OpDelete {
		m.commit()
	}
	return m.BatchServicer.Execute(ctx, ops)
}

func (m *meanwhileBatch) ExecuteWithMode(ctx context.Context, ops []service.Op, mode writemode.Mode) (*service.BatchResponse, error) {
	if ops[0].Type == service.OpDelete {
		m.commit()
	}
	return m.BatchServicer.ExecuteWithMode(ctx, ops, mode)
}

func TestTransaction_PutWithLease(t *testing.T) {
	svc, host := newEngineTxn(t)
	grant, err := host.SyncPropose(context.Background(), 1, mustBytes(t)(protocol.EncodeLeaseGrant(60)))
	if err != nil {
		t.Fatalf("lease grant: %v", err)
	}
	leaseID := int64(grant.Value)

	resp := mustTxn(t, svc, nil, []service.Op{
		{Type: service.OpPut, Key: []byte("lk"), Value: []byte("v"), LeaseID: leaseID, PrevKV: true},
	}, nil)
	if len(resp.Responses[0].PrevKvs) != 0 {
		t.Fatalf("first put prev = %v, want none", resp.Responses[0].PrevKvs)
	}
	leased := []service.Compare{{Key: []byte("lk"), Target: service.CompareLease, Result: service.CompareEqual, Lease: leaseID}}
	resp = mustTxn(t, svc, leased, []service.Op{
		{Type: service.OpPut, Key: []byte("lk"), Value: []byte("v2"), PrevKV: true},
		{Type: service.OpGet, Key: []byte("lk")},
	}, nil)
	if !resp.Succeeded {
		t.Fatal("lease compare on the leased key failed")
	}
	if prev := resp.Responses[0].PrevKvs; len(prev) != 1 || prev[0].LeaseID != leaseID || string(prev[0].Value) != "v" {
		t.Fatalf("prev = %+v, want v under lease %d", prev, leaseID)
	}
	if got := resp.Responses[1].Kvs; len(got) != 1 || got[0].LeaseID != 0 {
		t.Fatalf("after a put without a lease = %+v, want lease 0", got)
	}
	resp = mustTxn(t, svc, leased, nil, nil)
	if resp.Succeeded {
		t.Fatal("lease compare held after the lease was dropped")
	}
}

func TestTransaction_CompareRangeEnd(t *testing.T) {
	svc, _ := newEngineTxn(t)
	mustTxn(t, svc, nil, []service.Op{put("p/1", "x"), put("p/2", "x"), put("q", "y")}, nil)

	allX := []service.Compare{{Key: []byte("p/"), RangeEnd: []byte("p0"), Target: service.CompareValue, Result: service.CompareEqual, Value: []byte("x")}}
	if resp := mustTxn(t, svc, allX, nil, nil); !resp.Succeeded {
		t.Fatal("every key in p/ holds x, compare failed")
	}
	mustTxn(t, svc, nil, []service.Op{put("p/3", "z")}, nil)
	if resp := mustTxn(t, svc, allX, nil, nil); resp.Succeeded {
		t.Fatal("p/3 holds z, compare over the range held")
	}
	// An empty range compares as one absent key: version 0.
	empty := []service.Compare{{Key: []byte("r/"), RangeEnd: []byte("r0"), Target: service.CompareVersion, Result: service.CompareEqual, Version: 0}}
	if resp := mustTxn(t, svc, empty, nil, nil); !resp.Succeeded {
		t.Fatal("an empty range did not compare as an absent key")
	}
}

func TestTransaction_Nested(t *testing.T) {
	svc, host := newEngineTxn(t)
	seed := mustTxn(t, svc, nil, []service.Op{put("a", "1")}, nil)

	nested := service.Op{Type: service.OpTxn, Txn: &service.TxnOp{
		// Decided before the outer branch's put of b: b is absent.
		Compares: []service.Compare{{Key: []byte("b"), Target: service.CompareVersion, Result: service.CompareEqual, Version: 0}},
		Success:  []service.Op{put("c", "3"), {Type: service.OpGet, Key: []byte("b")}},
		Failure:  []service.Op{put("never", "x")},
	}}
	resp := mustTxn(t, svc, nil, []service.Op{put("b", "2"), nested}, nil)
	inner := resp.Responses[1].Txn
	if inner == nil || !inner.Succeeded || len(inner.Responses) != 2 {
		t.Fatalf("nested = %+v, want its success branch", inner)
	}
	if got := inner.Responses[1].Kvs; len(got) != 1 || string(got[0].Value) != "2" || got[0].ModRevision != resp.Revision {
		t.Fatalf("nested read = %+v, want b=2 at revision %d", got, resp.Revision)
	}
	if resp.Revision != seed.Revision+1 || inner.Revision != resp.Revision {
		t.Fatalf("revisions = %d / %d, want both %d", resp.Revision, inner.Revision, seed.Revision+1)
	}

	// With the cluster gate inactive the nested op is refused unproposed.
	host.inactive = true
	before := host.proposals
	_, err := svc.Execute(context.Background(), nil, []service.Op{nested}, nil)
	var notActive *feature.NotActiveError
	if !errors.As(err, &notActive) || host.proposals != before {
		t.Fatalf("gate off: err = %v, %d proposals; want NotActiveError and none", err, host.proposals-before)
	}
}

func mustBytes(t *testing.T) func([]byte, error) []byte {
	return func(b []byte, err error) []byte {
		t.Helper()
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		return b
	}
}

// TestTransaction_UnheldLeaseOnlyInTheBranchThatRuns pins, through a real
// MVCC engine, that a put naming a lease the store does not hold (the
// negative sentinel the namespaced wrapper puts in place of an unowned
// lease) is refused as *service.LeaseNotFoundError only when the branch that
// runs carries it: a create-if-absent transaction on a key that exists runs
// its failure branch, so an unheld lease on the unselected put changes
// nothing, while the same lease in the selected branch refuses the whole
// transaction with nothing applied.
func TestTransaction_UnheldLeaseOnlyInTheBranchThatRuns(t *testing.T) {
	svc, _ := newEngineTxn(t)
	mustTxn(t, svc, nil, []service.Op{put("k", "v")}, nil)
	absent := []service.Compare{{Key: []byte("k"), Target: service.CompareVersion, Result: service.CompareEqual}}
	leased := service.Op{Type: service.OpPut, Key: []byte("k"), Value: []byte("new"), LeaseID: -1}
	get := service.Op{Type: service.OpGet, Key: []byte("k")}

	resp := mustTxn(t, svc, absent, []service.Op{leased}, []service.Op{get})
	if resp.Succeeded || len(resp.Responses) != 1 || len(resp.Responses[0].Kvs) != 1 || string(resp.Responses[0].Kvs[0].Value) != "v" {
		t.Fatalf("unheld lease in the unselected branch: succeeded %v responses %+v; want the failure branch's read of v", resp.Succeeded, resp.Responses)
	}

	_, err := svc.Execute(context.Background(), absent, []service.Op{get}, []service.Op{put("other", "x"), leased})
	var notFound *service.LeaseNotFoundError
	if !errors.As(err, &notFound) || notFound.LeaseID != -1 {
		t.Fatalf("unheld lease in the selected branch: err = %v; want LeaseNotFoundError{-1}", err)
	}
	if got := mustTxn(t, svc, nil, []service.Op{{Type: service.OpGet, Key: []byte("other")}, get}, nil); len(got.Responses[0].Kvs) != 0 || string(got.Responses[1].Kvs[0].Value) != "v" {
		t.Fatal("a refused transaction applied its branch's writes")
	}
}

// TestTransaction_ReadOptions pins a transaction read's limit, keys-only,
// count-only and open end, applied by the engine: the limit takes the first
// keys in byte order (not the store's length-first order) while the count
// counts every match, a staged put of the branch included; an open end reads
// and deletes the keys past any finite bound; and the options are refused,
// unproposed, until the cluster activates them.
func TestTransaction_ReadOptions(t *testing.T) {
	svc, host := newEngineTxn(t)
	high := "\xff\xff\xff\xff\xff\xff\xff\xff\x01"
	mustTxn(t, svc, nil, []service.Op{put("r/b", "22"), put("r/aa", "1"), put("r/c", "333"), put(high, "h")}, nil)
	read := func(t *testing.T, op service.Op, before ...service.Op) service.OpResponse {
		t.Helper()
		resp := mustTxn(t, svc, nil, append(before, op), nil)
		return resp.Responses[len(before)]
	}
	keysOf := func(kvs []*service.KeyValue) []string {
		out := make([]string, len(kvs))
		for i, kv := range kvs {
			out[i] = string(kv.Key)
		}
		return out
	}
	rng := service.Op{Type: service.OpRange, Key: []byte("r/"), RangeEnd: []byte("r0")}

	t.Run("limit", func(t *testing.T) {
		op := rng
		op.Limit = 2
		got := read(t, op)
		if k := keysOf(got.Kvs); len(k) != 2 || k[0] != "r/aa" || k[1] != "r/b" || got.Count != 3 {
			t.Fatalf("limit 2 = %q count %d, want [r/aa r/b] count 3", k, got.Count)
		}
		if string(got.Kvs[0].Value) != "1" || string(got.Kvs[1].Value) != "22" {
			t.Fatalf("limit 2 values = %q %q", got.Kvs[0].Value, got.Kvs[1].Value)
		}
	})
	t.Run("limit sees the branch's staged put", func(t *testing.T) {
		op := rng
		op.Limit = 1
		got := read(t, op, put("r/a", "0"))
		if k := keysOf(got.Kvs); len(k) != 1 || k[0] != "r/a" || got.Count != 4 {
			t.Fatalf("limit 1 after a put of r/a = %q count %d, want [r/a] count 4", k, got.Count)
		}
		mustTxn(t, svc, nil, []service.Op{{Type: service.OpDelete, Key: []byte("r/a")}}, nil)
	})
	t.Run("keys only", func(t *testing.T) {
		op := rng
		op.KeysOnly = true
		got := read(t, op)
		if len(got.Kvs) != 3 || got.Count != 3 {
			t.Fatalf("keys only = %d kvs count %d, want 3 and 3", len(got.Kvs), got.Count)
		}
		for _, kv := range got.Kvs {
			if len(kv.Value) != 0 || kv.ModRevision == 0 {
				t.Fatalf("keys only answered %q = %q at mod revision %d", kv.Key, kv.Value, kv.ModRevision)
			}
		}
	})
	t.Run("count only", func(t *testing.T) {
		op := rng
		op.CountOnly = true
		op.Limit = 1
		if got := read(t, op); len(got.Kvs) != 0 || got.Count != 3 {
			t.Fatalf("count only = %d kvs count %d, want none and 3", len(got.Kvs), got.Count)
		}
	})
	t.Run("open end", func(t *testing.T) {
		got := read(t, service.Op{Type: service.OpRange, Key: []byte("r/c"), RangeEnd: []byte{0}, OpenEnd: true})
		if k := keysOf(got.Kvs); len(k) != 2 || got.Count != 2 || (k[0] != high && k[1] != high) {
			t.Fatalf("open end from r/c = %q count %d, want r/c and the key past every finite bound", k, got.Count)
		}
		got = read(t, service.Op{Type: service.OpGet, Key: []byte("r/c"), RangeEnd: []byte{0}, OpenEnd: true, Limit: 1})
		if k := keysOf(got.Kvs); len(k) != 1 || k[0] != "r/c" || got.Count != 2 {
			t.Fatalf("open get limit 1 = %q count %d, want [r/c] count 2", k, got.Count)
		}
		del := mustTxn(t, svc, nil, []service.Op{{Type: service.OpDelete, Key: []byte("r/c"), RangeEnd: []byte{0}, OpenEnd: true}}, nil)
		if d := del.Responses[0].Deleted; d != 2 {
			t.Fatalf("open delete from r/c removed %d keys, want 2", d)
		}
		if got := read(t, service.Op{Type: service.OpGet, Key: []byte(high)}); len(got.Kvs) != 0 {
			t.Fatal("open delete kept the key past every finite bound")
		}
	})
	t.Run("gate off", func(t *testing.T) {
		host.off = map[feature.Feature]bool{featuregate.EtcdTxnReadOptions: true}
		defer func() { host.off = nil }()
		before := host.proposals
		op := rng
		op.Limit = 1
		_, err := svc.Execute(context.Background(), nil, []service.Op{op}, nil)
		var notActive *feature.NotActiveError
		if !errors.As(err, &notActive) || notActive.Feature != featuregate.EtcdTxnReadOptions || host.proposals != before {
			t.Fatalf("gate off: err = %v, %d proposals; want NotActiveError(%s) and none", err, host.proposals-before, featuregate.EtcdTxnReadOptions)
		}
		if got := read(t, rng); len(got.Kvs) != 2 {
			t.Fatalf("gate off: a read without options = %d kvs, want 2", len(got.Kvs))
		}
	})
}

// strictGateHost is an engineHost whose index-unique-strict feature is
// active only once strict is set; every other feature is active. Its reads
// go to the engine.
type strictGateHost struct {
	*engineHost
	strict bool
}

func (h *strictGateHost) FeatureEnabled(_ uint64, f feature.Feature) bool {
	return f != featuregate.IndexUniqueStrict || h.strict
}

func (h *strictGateHost) SyncRead(ctx context.Context, _ uint64, query interface{}) (interface{}, error) {
	return h.eng.Lookup(ctx, query)
}

// newStrictGateIndexes builds an index service over a real MVCC engine with
// index-unique-strict inactive, and seeds records through transactions.
func newStrictGateIndexes(t *testing.T, records map[string]string) (service.IndexServicer, *strictGateHost) {
	t.Helper()
	txn, eh := newEngineTxn(t)
	ops := make([]service.Op, 0, len(records))
	for k, v := range records {
		ops = append(ops, put(k, v))
	}
	mustTxn(t, txn, nil, ops, nil)
	host := &strictGateHost{engineHost: eh}
	return service.NewIndexService(host, 1), host
}

// A same-owner re-create with the API's default options (Unique false) of
// a unique index a lenient create built is checked as a strict create once
// index-unique-strict is enabled: the retained definition is unique, so a
// duplicate the lenient build never read is refused (Codex round 11, PR
// #2711).
func TestIndexService_DefaultRecreateOfLenientUniqueIndexRefusesDuplicate(t *testing.T) {
	svc, host := newStrictGateIndexes(t, map[string]string{
		"user/1":     `{"email":"a@example.com"}`,
		"\xffuser/9": `{"email":"a@example.com"}`,
	})
	ctx := context.Background()
	if err := svc.CreateIndex(ctx, "by_email", "email", service.IndexConfig{Unique: true}); err != nil {
		t.Fatalf("lenient unique create: %v", err)
	}

	host.strict = true
	err := svc.CreateIndex(ctx, "by_email", "email", service.IndexConfig{})
	if err == nil {
		t.Fatal("default re-create over a duplicate succeeded, want the unique conflict refusal")
	}
	// The refusal leaves the lenient index as it was.
	if got, want := queryKeys(t, svc, "a@example.com"), []string{"user/1"}; !slices.Equal(got, want) {
		t.Fatalf("after the refused re-create, a@example.com = %q, want %q", got, want)
	}
}

// The same default re-create without a duplicate rebuilds the index
// strictly, so a record the lenient build never read is indexed.
func TestIndexService_DefaultRecreateOfLenientUniqueIndexRepairsEntries(t *testing.T) {
	svc, host := newStrictGateIndexes(t, map[string]string{
		"user/1":     `{"email":"a@example.com"}`,
		"\xffuser/9": `{"email":"z@example.com"}`,
	})
	ctx := context.Background()
	if err := svc.CreateIndex(ctx, "by_email", "email", service.IndexConfig{Unique: true}); err != nil {
		t.Fatalf("lenient unique create: %v", err)
	}
	if got := queryKeys(t, svc, "z@example.com"); len(got) != 0 {
		t.Fatalf("lenient build indexed %v, want the 0xFF record left out", got)
	}

	host.strict = true
	if err := svc.CreateIndex(ctx, "by_email", "email", service.IndexConfig{}); err != nil {
		t.Fatalf("default re-create: %v", err)
	}
	if got, want := queryKeys(t, svc, "z@example.com"), []string{"\xffuser/9"}; !slices.Equal(got, want) {
		t.Fatalf("after the default re-create, z@example.com = %q, want %q", got, want)
	}
	if got, want := queryKeys(t, svc, "a@example.com"), []string{"user/1"}; !slices.Equal(got, want) {
		t.Fatalf("after the default re-create, a@example.com = %q, want %q", got, want)
	}
}

func queryKeys(t *testing.T, svc service.IndexServicer, value string) []string {
	t.Helper()
	got, err := svc.Query(context.Background(), "by_email", []byte(value))
	if err != nil {
		t.Fatalf("Query %q: %v", value, err)
	}
	keys := make([]string, 0, len(got))
	for _, k := range got {
		keys = append(keys, string(k))
	}
	slices.Sort(keys)
	return keys
}
