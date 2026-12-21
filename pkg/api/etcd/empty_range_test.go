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
	"context"
	"errors"
	"strings"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestEmptyRange_RevisionErrors: a Range wholly below the key floor reads no
// key, but still answers at the store's current revision: a failure to read
// that revision is the Range's error, and a revision past it is etcd's
// future-revision error.
func TestEmptyRange_RevisionErrors(t *testing.T) {
	ctx := context.Background()
	below := &pb.RangeRequest{Key: []byte{0}, RangeEnd: []byte{1}}

	readErr := errors.New("revision unavailable")
	failing := newTestKVServer(&mockMVCCKVServicer{
		currentRevisionFn: func(context.Context) (int64, error) { return 0, readErr },
		rangeFn: func(context.Context, []byte, []byte, ...service.RangeOption) ([]*service.KeyValue, int64, int64, error) {
			t.Fatal("a range below the floor reached the store")
			return nil, 0, 0, nil
		},
	}, nil)
	if resp, err := failing.Range(ctx, below); err == nil || resp != nil {
		t.Fatalf("Range with a failing revision read = %v, %v; want an error", resp, err)
	}

	atSeven := newTestKVServer(&mockMVCCKVServicer{
		currentRevisionFn: func(context.Context) (int64, error) { return 7, nil },
	}, nil)
	future := &pb.RangeRequest{Key: []byte{0}, RangeEnd: []byte{1}, Revision: 8}
	if _, err := atSeven.Range(ctx, future); !errors.Is(err, rpctypes.ErrGRPCFutureRev) {
		t.Fatalf("Range at revision 8 of 7 = %v, want ErrGRPCFutureRev", err)
	}
	resp, err := atSeven.Range(ctx, &pb.RangeRequest{Key: []byte{0}, RangeEnd: []byte{1}, Revision: 7})
	if err != nil {
		t.Fatalf("Range at the current revision: %v", err)
	}
	if resp.Header.Revision != 7 || resp.Count != 0 || len(resp.Kvs) != 0 {
		t.Fatalf("Range below the floor = revision %d, %d keys (count %d); want 7, 0, 0",
			resp.Header.Revision, len(resp.Kvs), resp.Count)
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
