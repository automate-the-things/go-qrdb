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

//go:build qrdb_etcd && !integration

package etcd

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// reservingMVCC is a service that reports its store keeps the 0x00
// namespace, as the raw MVCC service does.
type reservingMVCC struct {
	service.MVCCKVServicer
}

func (reservingMVCC) ReservesZeroNamespace() bool { return true }

// TestEmptyRange_ReadsThroughTheStore: a Range wholly below the key floor, or
// over [b, b) or [c, b), is read as the empty range [floor, floor) through the
// store like any other: its revision reaches the store, so a compacted
// revision is refused; a serializable one is answered by the local replica;
// a revision past the store's is etcd's future-revision error; and it answers
// no key at the store's revision.
func TestEmptyRange_ReadsThroughTheStore(t *testing.T) {
	ctx := context.Background()
	compacted := errors.New("revision compacted")
	var gotStart, gotEnd []byte
	var gotRev int64
	var linearizable, serializable int
	read := func(start, end []byte, opts []service.RangeOption) ([]*service.KeyValue, int64, int64, error) {
		gotStart, gotEnd = start, end
		ro := service.ApplyRangeOptions(opts)
		gotRev = ro.Revision
		if ro.Revision == 2 {
			return nil, 0, 0, compacted
		}
		return nil, 0, 7, nil
	}
	srv := newTestKVServer(&mockMVCCKVServicer{
		rangeFn: func(_ context.Context, start, end []byte, opts ...service.RangeOption) ([]*service.KeyValue, int64, int64, error) {
			linearizable++
			return read(start, end, opts)
		},
		rangeConsistentFn: func(_ context.Context, start, end []byte, _ consistency.ReadOptions, opts ...service.RangeOption) ([]*service.KeyValue, int64, int64, error) {
			serializable++
			return read(start, end, opts)
		},
		currentRevisionFn: func(context.Context) (int64, error) {
			t.Fatal("an empty range read the revision outside the range")
			return 0, nil
		},
	}, nil)
	srv.mvccSvc = reservingMVCC{srv.mvccSvc}

	for _, empty := range []*pb.RangeRequest{
		{Key: []byte{0}, RangeEnd: []byte{1}},
		{Key: []byte("b"), RangeEnd: []byte("b")},
		{Key: []byte("c"), RangeEnd: []byte("b")},
	} {
		linearizable, serializable = 0, 0
		resp, err := srv.Range(ctx, empty)
		if err != nil {
			t.Fatalf("Range [%q, %q): %v", empty.Key, empty.RangeEnd, err)
		}
		if resp.Header.Revision != 7 || resp.Count != 0 || len(resp.Kvs) != 0 {
			t.Fatalf("Range [%q, %q) = revision %d, %d keys (count %d); want 7, 0, 0",
				empty.Key, empty.RangeEnd, resp.Header.Revision, len(resp.Kvs), resp.Count)
		}
		if linearizable != 1 || serializable != 0 || !bytes.Equal(gotStart, clientKeysStart) || !bytes.Equal(gotEnd, clientKeysStart) {
			t.Fatalf("Range [%q, %q) read [%x, %x) (%d linearizable, %d serializable); want [01, 01) once, linearizable",
				empty.Key, empty.RangeEnd, gotStart, gotEnd, linearizable, serializable)
		}
	}

	below := &pb.RangeRequest{Key: []byte{0}, RangeEnd: []byte{1}, Revision: 2}
	if _, err := srv.Range(ctx, below); err == nil || gotRev != 2 {
		t.Fatalf("Range below the floor at a compacted revision = %v (read at %d); want the store's refusal", err, gotRev)
	}

	linearizable, serializable = 0, 0
	below = &pb.RangeRequest{Key: []byte{0}, RangeEnd: []byte{1}, Serializable: true}
	if _, err := srv.Range(ctx, below); err != nil || serializable != 1 || linearizable != 0 {
		t.Fatalf("serializable Range below the floor = %v (%d serializable, %d linearizable reads); want one serializable read",
			err, serializable, linearizable)
	}

	below = &pb.RangeRequest{Key: []byte{0}, RangeEnd: []byte{1}, Revision: 8}
	if _, err := srv.Range(ctx, below); !errors.Is(err, rpctypes.ErrGRPCFutureRev) {
		t.Fatalf("Range below the floor at revision 8 of 7 = %v, want ErrGRPCFutureRev", err)
	}
}

// TestResolveKeyFloor: the listener resolves its key floor when it is wired.
// A service that reports its store keeps the 0x00 namespace starts ranges at
// 0x01; one that reports it does not, or a decorator that does not forward
// the report, starts them at 0x00, so no key a client wrote there is skipped.
func TestResolveKeyFloor(t *testing.T) {
	type silentDecorator struct{ service.MVCCKVServicer }
	cases := []struct {
		name string
		svc  service.MVCCKVServicer
		want []byte
	}{
		{"reporting store", reservingMVCC{&mockMVCCKVServicer{}}, clientKeysStart},
		{"accepting view", acceptingMVCC{&mockMVCCKVServicer{}}, allKeysStart},
		{"decorator that does not forward", silentDecorator{reservingMVCC{&mockMVCCKVServicer{}}}, allKeysStart},
	}
	for _, tc := range cases {
		if got := resolveKeyFloor(tc.svc); !bytes.Equal(got, tc.want) {
			t.Fatalf("%s: floor %x, want %x", tc.name, got, tc.want)
		}
	}
	// The floor resolved at wiring is the one every request uses.
	wired := &kvServer{mvccSvc: reservingMVCC{&mockMVCCKVServicer{}}, floor: allKeysStart}
	if got := wired.keyFloor(); !bytes.Equal(got, allKeysStart) {
		t.Fatalf("wired listener's floor %x, want the wired %x", got, allKeysStart)
	}
}

// TestAbsentCompareHolds: a compare over a range that holds no key reads its
// version, create and mod revision as 0 and fails a value compare, for every
// result; an unknown target or result is refused.
func TestAbsentCompareHolds(t *testing.T) {
	cases := []struct {
		name string
		c    *pb.Compare
		want bool
	}{
		{"version = 0", &pb.Compare{Target: pb.Compare_VERSION, Result: pb.Compare_EQUAL, TargetUnion: &pb.Compare_Version{Version: 0}}, true},
		{"version = 1", &pb.Compare{Target: pb.Compare_VERSION, Result: pb.Compare_EQUAL, TargetUnion: &pb.Compare_Version{Version: 1}}, false},
		{"create = 0", &pb.Compare{Target: pb.Compare_CREATE, Result: pb.Compare_EQUAL, TargetUnion: &pb.Compare_CreateRevision{CreateRevision: 0}}, true},
		{"create != 3", &pb.Compare{Target: pb.Compare_CREATE, Result: pb.Compare_NOT_EQUAL, TargetUnion: &pb.Compare_CreateRevision{CreateRevision: 3}}, true},
		{"create != 0", &pb.Compare{Target: pb.Compare_CREATE, Result: pb.Compare_NOT_EQUAL, TargetUnion: &pb.Compare_CreateRevision{CreateRevision: 0}}, false},
		{"mod < 5", &pb.Compare{Target: pb.Compare_MOD, Result: pb.Compare_LESS, TargetUnion: &pb.Compare_ModRevision{ModRevision: 5}}, true},
		{"mod < 0", &pb.Compare{Target: pb.Compare_MOD, Result: pb.Compare_LESS, TargetUnion: &pb.Compare_ModRevision{ModRevision: 0}}, false},
		{"mod > -1", &pb.Compare{Target: pb.Compare_MOD, Result: pb.Compare_GREATER, TargetUnion: &pb.Compare_ModRevision{ModRevision: -1}}, true},
		{"version > 0", &pb.Compare{Target: pb.Compare_VERSION, Result: pb.Compare_GREATER, TargetUnion: &pb.Compare_Version{Version: 0}}, false},
		{"value = nil", &pb.Compare{Target: pb.Compare_VALUE, Result: pb.Compare_EQUAL}, false},
		{"value != x", &pb.Compare{Target: pb.Compare_VALUE, Result: pb.Compare_NOT_EQUAL, TargetUnion: &pb.Compare_Value{Value: []byte("x")}}, false},
	}
	for _, tc := range cases {
		got, err := absentCompareHolds(tc.c)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if got != tc.want {
			t.Fatalf("%s over an absent key = %v, want %v", tc.name, got, tc.want)
		}
	}

	if _, err := absentCompareHolds(&pb.Compare{Target: pb.Compare_CompareTarget(99), Result: pb.Compare_EQUAL}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("unknown target: err = %v, want Unimplemented", err)
	}
	if _, err := absentCompareHolds(&pb.Compare{Target: pb.Compare_VERSION, Result: pb.Compare_CompareResult(99)}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("unknown result: err = %v, want InvalidArgument", err)
	}
}

// TestTxnCompares_BelowFloorRefusesUnknownTarget: a compare over the empty
// intersection is settled without the store, and one whose target the
// service cannot carry is refused there as it is over any other range.
func TestTxnCompares_BelowFloorRefusesUnknownTarget(t *testing.T) {
	in := []*pb.Compare{{Key: []byte{0}, RangeEnd: []byte{1}, Target: pb.Compare_CompareTarget(99), Result: pb.Compare_EQUAL}}
	out, holds, err := txnCompares(in, clientKeysStart)
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("err = %v, want Unimplemented", err)
	}
	if out != nil || holds {
		t.Fatalf("refused compares = %v, holds %v; want nil, false", out, holds)
	}
}

// TestSortKVs_EveryTarget: a Txn range sorts by each target in either order,
// keys of an equal target kept in key order.
func TestSortKVs_EveryTarget(t *testing.T) {
	kvs := func() []*service.KeyValue {
		return []*service.KeyValue{
			{Key: []byte("a"), Value: []byte("2"), Version: 2, CreateRevision: 3, ModRevision: 5},
			{Key: []byte("b"), Value: []byte("1"), Version: 1, CreateRevision: 3, ModRevision: 4},
			{Key: []byte("c"), Value: []byte("2"), Version: 2, CreateRevision: 1, ModRevision: 6},
		}
	}
	keys := func(in []*service.KeyValue) string {
		out := make([]string, 0, len(in))
		for _, kv := range in {
			out = append(out, string(kv.Key))
		}
		return strings.Join(out, ",")
	}
	cases := []struct {
		target service.SortTarget
		order  service.SortOrder
		want   string
	}{
		{service.SortByVersion, service.SortAscend, "b,a,c"},
		{service.SortByVersion, service.SortDescend, "a,c,b"},
		{service.SortByCreateRevision, service.SortAscend, "c,a,b"},
		{service.SortByCreateRevision, service.SortDescend, "a,b,c"},
		{service.SortByModRevision, service.SortAscend, "b,a,c"},
		{service.SortByValue, service.SortAscend, "b,a,c"},
		{service.SortByValue, service.SortDescend, "a,c,b"},
		{service.SortByKey, service.SortDescend, "c,b,a"},
	}
	for _, tc := range cases {
		in := kvs()
		sortKVs(in, tc.order, tc.target)
		if got := keys(in); got != tc.want {
			t.Fatalf("sort by %v order %v = %s, want %s", tc.target, tc.order, got, tc.want)
		}
	}
}

// TestCmpInt64: cmpInt64 orders as bytes.Compare does, 0 for equal values.
func TestCmpInt64(t *testing.T) {
	for _, tc := range []struct {
		a, b int64
		want int
	}{{1, 2, -1}, {2, 1, 1}, {3, 3, 0}} {
		if got := cmpInt64(tc.a, tc.b); got != tc.want {
			t.Fatalf("cmpInt64(%d, %d) = %d, want %d", tc.a, tc.b, got, tc.want)
		}
	}
}
