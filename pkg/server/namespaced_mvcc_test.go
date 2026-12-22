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

package server

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// compactRecordingMVCC is an inner MVCCKVServicer shaped like the raw shard
// service: Compact is its store-global form, which the real service refuses
// and which a namespaced view must never reach, and CompactPrefix is the
// per-prefix compaction the view is meant to use. It embeds the interface so
// any other method call panics, proving Compact touches nothing else.
type compactRecordingMVCC struct {
	service.MVCCKVServicer
	globalCalls   int
	prefixes      []string
	revisions     []int64
	compactReturn error
}

var _ service.PrefixCompactor = (*compactRecordingMVCC)(nil)

func (m *compactRecordingMVCC) Compact(context.Context, int64) error {
	m.globalCalls++
	return &service.CompactScopeRequiredError{}
}

func (m *compactRecordingMVCC) CompactPrefix(_ context.Context, prefix string, revision int64) error {
	m.prefixes = append(m.prefixes, prefix)
	m.revisions = append(m.revisions, revision)
	return m.compactReturn
}

// globalOnlyMVCC is an inner service with no per-prefix compaction at all.
type globalOnlyMVCC struct {
	service.MVCCKVServicer
	globalCalls int
}

func (m *globalOnlyMVCC) Compact(context.Context, int64) error {
	m.globalCalls++
	return nil
}

// TestNamespacedMVCC_Compact_CompactsOnlyItsOwnPrefix is the data-plane half
// of the per-tenant compaction rule: every tenant -- the system tenant
// included -- compacts exactly its own (tenant, database) namespace through
// the view, and the store-global compaction is never reached.
func TestNamespacedMVCC_Compact_CompactsOnlyItsOwnPrefix(t *testing.T) {
	for _, tenantID := range []string{"tenantA", "acme", tenantid.System} {
		t.Run(tenantID, func(t *testing.T) {
			inner := &compactRecordingMVCC{}
			prefix := tenant.ComposeNamespace(tenantID, "db")
			w := newNamespacedMVCCService(inner, prefix, nil)
			ctx := tenant.WithTenantID(context.Background(), tenantID)

			if err := w.Compact(ctx, 42); err != nil {
				t.Fatalf("Compact: %v", err)
			}
			if inner.globalCalls != 0 {
				t.Fatalf("CROSS-TENANT COMPACTION: the store-global Compact was reached %d time(s)", inner.globalCalls)
			}
			if len(inner.prefixes) != 1 || inner.prefixes[0] != prefix || inner.revisions[0] != 42 {
				t.Fatalf("CompactPrefix calls = %q at %v, want exactly [%q] at 42", inner.prefixes, inner.revisions, prefix)
			}
		})
	}
}

// byteBoundMVCC is an inner store that pages and charges WithMaxResultBytes
// as the MVCC store does: on the keys it holds, namespace prefix included,
// the key past a page's limit carried without a value.
type byteBoundMVCC struct {
	service.MVCCKVServicer
	kvs []*service.KeyValue
}

func (m *byteBoundMVCC) Range(_ context.Context, start, end []byte, opts ...service.RangeOption) ([]*service.KeyValue, int64, int64, error) {
	ro := service.ApplyRangeOptions(opts)
	var out []*service.KeyValue
	var read int64
	for _, kv := range m.kvs {
		if bytes.Compare(kv.Key, start) < 0 || bytes.Compare(kv.Key, end) >= 0 {
			continue
		}
		if ro.Page != nil && int64(len(out)) == ro.Page.Limit {
			out = append(out, &service.KeyValue{Key: kv.Key})
			break
		}
		if read += int64(len(kv.Key) + len(kv.Value)); ro.MaxResultBytes > 0 && read > ro.MaxResultBytes {
			return nil, 0, 0, &service.RangeResultTooLargeError{Limit: ro.MaxResultBytes, Read: read}
		}
		out = append(out, kv)
	}
	return out, int64(len(out)), 1, nil
}

// TestNamespacedMVCC_RangeChargesKeysWithoutTheNamespace: a page whose keys
// and values, as the view returns them, fit WithMaxResultBytes exactly is
// answered, though the store holds each key under the namespace prefix; one
// byte less is refused.
func TestNamespacedMVCC_RangeChargesKeysWithoutTheNamespace(t *testing.T) {
	prefix := tenant.ComposeNamespace("acme", "orders")
	inner := &byteBoundMVCC{}
	for _, k := range []string{"a", "b", "c"} {
		inner.kvs = append(inner.kvs, &service.KeyValue{Key: []byte(prefix + k), Value: []byte("1")})
	}
	w := newNamespacedMVCCService(inner, prefix, nil)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	page := service.WithPage(service.RangePage{Limit: 2, Uncounted: true})

	// a=1 and b=1 are four bytes as the view returns them.
	kvs, _, _, err := w.Range(ctx, []byte("a"), []byte{0xff}, page, service.WithMaxResultBytes(4))
	if err != nil {
		t.Fatalf("page within the bound: %v", err)
	}
	if len(kvs) != 3 || string(kvs[0].Key) != "a" || string(kvs[1].Key) != "b" || string(kvs[2].Key) != "c" {
		t.Fatalf("page = %d keys, want a, b and c past the page", len(kvs))
	}
	var tooLarge *service.RangeResultTooLargeError
	if _, _, _, err := w.Range(ctx, []byte("a"), []byte{0xff}, page, service.WithMaxResultBytes(3)); !errors.As(err, &tooLarge) || tooLarge.Limit != 3 {
		t.Fatalf("page past the bound: err = %v, want *RangeResultTooLargeError at limit 3", err)
	}
}

// TestNamespacedMVCC_Compact_DedicatedShardCompactsItsWholeKeyspace pins the
// raft-isolated case: the view's prefix is empty because the shard IS the
// database's keyspace, and it compacts that shard -- through the per-prefix
// path, still never the store-global one.
func TestNamespacedMVCC_Compact_DedicatedShardCompactsItsWholeKeyspace(t *testing.T) {
	inner := &compactRecordingMVCC{}
	w := newNamespacedMVCCService(inner, "", nil)

	if err := w.Compact(tenant.WithTenantID(context.Background(), "acme"), 9); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if inner.globalCalls != 0 || len(inner.prefixes) != 1 || inner.prefixes[0] != "" {
		t.Fatalf("global=%d prefixes=%q, want one CompactPrefix of the empty prefix", inner.globalCalls, inner.prefixes)
	}
}

// TestNamespacedMVCC_Compact_RefusesAnInnerWithoutPrefixCompaction proves the
// view never falls back to compacting its inner service whole: with no
// per-prefix compaction available it refuses.
func TestNamespacedMVCC_Compact_RefusesAnInnerWithoutPrefixCompaction(t *testing.T) {
	inner := &globalOnlyMVCC{}
	w := newNamespacedMVCCService(inner, "acme/db/", nil)

	err := w.Compact(context.Background(), 5)
	var scope *service.CompactScopeRequiredError
	if !errors.As(err, &scope) {
		t.Fatalf("Compact = %v (%T), want *service.CompactScopeRequiredError", err, err)
	}
	if inner.globalCalls != 0 {
		t.Fatalf("the view fell back to the store-global Compact (%d call(s))", inner.globalCalls)
	}
}

// TestNamespacedMVCC_Compact_ErrorPropagates proves the inner refusal reaches
// the caller unchanged, typed.
func TestNamespacedMVCC_Compact_ErrorPropagates(t *testing.T) {
	refusal := &service.RevisionCompactedError{Requested: 3, Compacted: 5}
	inner := &compactRecordingMVCC{compactReturn: refusal}
	w := newNamespacedMVCCService(inner, "acme/db/", nil)

	var got *service.RevisionCompactedError
	if err := w.Compact(context.Background(), 3); !errors.As(err, &got) || got != refusal {
		t.Fatalf("Compact = %v, want the inner *service.RevisionCompactedError", err)
	}
}

// movingMVCC records the prefix moves it is handed; err, when set, is what
// each one returns.
type movingMVCC struct {
	service.MVCCKVServicer
	moves []*service.MovePrefixRequest
	err   error
	// errRev is the revision returned with err: a move that committed
	// but failed after (the SQLite gate's usage record).
	errRev int64
}

func (m *movingMVCC) MovePrefix(_ context.Context, req *service.MovePrefixRequest) (int64, error) {
	m.moves = append(m.moves, req)
	if m.err != nil {
		return m.errRev, m.err
	}
	return 11, nil
}

func moveRequest() *service.MovePrefixRequest {
	return &service.MovePrefixRequest{
		Src: "s/1/", Dst: "p/", ExpectedKeys: 2,
		Ops: []service.Op{
			{Type: service.OpPut, Key: []byte("meta"), Value: []byte("m2")},
			{Type: service.OpDelete, Key: []byte("p/9")},
		},
		Compares: []service.Compare{
			{Key: []byte("p/1"), Target: service.CompareModRevision, Result: service.CompareLess, ModRevision: 5},
		},
	}
}

func TestNamespacedMVCC_MovePrefix_PrefixesEveryKey(t *testing.T) {
	inner := &movingMVCC{}
	w := newNamespacedMVCCService(inner, "acme/db/", nil)
	req := moveRequest()
	rev, err := w.MovePrefix(context.Background(), req)
	if err != nil || rev != 11 || len(inner.moves) != 1 {
		t.Fatalf("MovePrefix = (%d, %v) after %d forwards, want (11, nil) after one", rev, err, len(inner.moves))
	}
	got := inner.moves[0]
	if got.Src != "acme/db/s/1/" || got.Dst != "acme/db/p/" || got.ExpectedKeys != 2 ||
		string(got.Ops[0].Key) != "acme/db/meta" || string(got.Ops[0].Value) != "m2" ||
		string(got.Ops[1].Key) != "acme/db/p/9" || got.Ops[1].Type != service.OpDelete {
		t.Fatalf("forwarded %+v, want every key under acme/db/", got)
	}
	if len(got.Compares) != 1 || string(got.Compares[0].Key) != "acme/db/p/1" ||
		got.Compares[0].Result != service.CompareLess || got.Compares[0].ModRevision != 5 {
		t.Fatalf("forwarded compares %+v, want every compare key under acme/db/", got.Compares)
	}
	if req.Src != "s/1/" || string(req.Ops[0].Key) != "meta" || string(req.Compares[0].Key) != "p/1" {
		t.Fatalf("the caller's request was modified: %+v", req)
	}
}

func TestNamespacedMVCC_MovePrefix_RefusesARangedExtraOp(t *testing.T) {
	inner := &movingMVCC{}
	w := newNamespacedMVCCService(inner, "acme/db/", nil)
	req := moveRequest()
	req.Ops[1].RangeEnd = []byte("q")
	_, err := w.MovePrefix(context.Background(), req)
	var invalid *service.PrefixMoveInvalidError
	if !errors.As(err, &invalid) {
		t.Fatalf("MovePrefix with a ranged extra op = %v, want a PrefixMoveInvalidError", err)
	}
	if len(inner.moves) != 0 {
		t.Fatalf("a ranged extra op was forwarded: %+v", inner.moves)
	}
}

func TestNamespacedMVCC_MovePrefix_DedicatedViewForwardsUnchanged(t *testing.T) {
	inner := &movingMVCC{}
	req := moveRequest()
	if _, err := newNamespacedMVCCService(inner, "", nil).MovePrefix(context.Background(), req); err != nil {
		t.Fatalf("MovePrefix: %v", err)
	}
	if len(inner.moves) != 1 || inner.moves[0].Src != "s/1/" || string(inner.moves[0].Ops[0].Key) != "meta" {
		t.Fatalf("an empty-prefix view rewrote the move: %+v", inner.moves)
	}
}

// TestNamespacedMVCC_MovePrefix_RefusesAForeignLease proves a move's extra
// put cannot name another namespace's lease on a shared shard, on the
// prefixed and the empty-prefix path alike, while the owner's lease and no
// lease (0) forward unchanged.
func TestNamespacedMVCC_MovePrefix_RefusesAForeignLease(t *testing.T) {
	ctx := context.Background()
	lessor := newSharedLessor()
	acmeLeases := newNamespacedLeaseService(lessor, lessor, "acme/app/")
	globexLeases := newNamespacedLeaseService(lessor, lessor, "globex/app/")
	granted, err := acmeLeases.Grant(ctx, 30)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	leased := func(id int64) *service.MovePrefixRequest {
		req := moveRequest()
		req.Ops[0].LeaseID = id
		return req
	}

	for _, prefix := range []string{"globex/app/", ""} {
		inner := &movingMVCC{}
		globex := newNamespacedMVCCService(inner, prefix, globexLeases)
		var notFound *service.LeaseNotFoundError
		for _, id := range []int64{granted.ID, granted.ID + 1000} {
			if _, err := globex.MovePrefix(ctx, leased(id)); !errors.As(err, &notFound) || notFound.LeaseID != id {
				t.Fatalf("prefix %q: MovePrefix naming lease %d = %v, want *service.LeaseNotFoundError for it", prefix, id, err)
			}
		}
		if len(inner.moves) != 0 {
			t.Fatalf("prefix %q: a refused move was forwarded: %+v", prefix, inner.moves)
		}
		if _, err := globex.MovePrefix(ctx, moveRequest()); err != nil || len(inner.moves) != 1 {
			t.Fatalf("prefix %q: a move with no lease = %v after %d forwards, want it forwarded", prefix, err, len(inner.moves))
		}
	}

	inner := &movingMVCC{}
	acme := newNamespacedMVCCService(inner, "acme/app/", acmeLeases)
	if _, err := acme.MovePrefix(ctx, leased(granted.ID)); err != nil {
		t.Fatalf("owner MovePrefix: %v", err)
	}
	if len(inner.moves) != 1 || inner.moves[0].Ops[0].LeaseID != granted.ID {
		t.Fatalf("owner move forwarded %+v, want its lease kept", inner.moves)
	}
}

func TestNamespacedMVCC_MovePrefix_RefusesAnInnerWithoutIt(t *testing.T) {
	_, err := newNamespacedMVCCService(&globalOnlyMVCC{}, "acme/db/", nil).MovePrefix(context.Background(), moveRequest())
	var unsupported *service.PrefixMoveUnsupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("MovePrefix = %v (%T), want *service.PrefixMoveUnsupportedError", err, err)
	}
}
