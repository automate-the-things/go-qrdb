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

package service_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestTransaction_ReadSort pins a transaction read's sort and revision
// bounds, applied by the engine before the limit: Matched counts the keys
// within the bounds and Count every key of the range. A sort the service does
// not define is refused, and the options are refused, unproposed and at any
// depth, until the cluster activates them.
func TestTransaction_ReadSort(t *testing.T) {
	svc, host := newEngineTxn(t)
	mustTxn(t, svc, nil, []service.Op{put("r/a", "3")}, nil)
	rev := mustTxn(t, svc, nil, []service.Op{put("r/b", "1")}, nil).Revision
	mustTxn(t, svc, nil, []service.Op{put("r/c", "2")}, nil)
	rng := service.Op{Type: service.OpRange, Key: []byte("r/"), RangeEnd: []byte("r0"), Limit: 1}
	nested := func(op service.Op) service.Op {
		return service.Op{Type: service.OpTxn, Txn: &service.TxnOp{Success: []service.Op{op}}}
	}

	for name, tc := range map[string]struct {
		shape   func(*service.Op)
		key     string
		matched int64
	}{
		"by value":          {func(o *service.Op) { o.SortTarget = service.SortByValue }, "r/b", 3},
		"by key descending": {func(o *service.Op) { o.SortOrder = service.SortDescend }, "r/c", 3},
		"by mod descending": {func(o *service.Op) {
			o.SortOrder, o.SortTarget = service.SortDescend, service.SortByModRevision
		}, "r/c", 3},
		"by create":  {func(o *service.Op) { o.SortTarget = service.SortByCreateRevision }, "r/a", 3},
		"by version": {func(o *service.Op) { o.SortTarget = service.SortByVersion }, "r/a", 3},
		"min mod":    {func(o *service.Op) { o.MinModRevision = rev }, "r/b", 2},
		"max mod":    {func(o *service.Op) { o.MaxModRevision, o.SortOrder = rev, service.SortDescend }, "r/b", 2},
		"min create": {func(o *service.Op) { o.MinCreateRevision = rev + 1 }, "r/c", 1},
		"max create": {func(o *service.Op) { o.MaxCreateRevision = rev - 1 }, "r/a", 1},
	} {
		op := rng
		tc.shape(&op)
		got := mustTxn(t, svc, nil, []service.Op{op}, nil).Responses[0]
		if k := keysOf(got.Kvs); len(k) != 1 || k[0] != tc.key || got.Count != 3 || got.Matched != tc.matched || got.Deleted != 0 {
			t.Fatalf("%s = %q count %d matched %d deleted %d, want [%s] count 3 matched %d deleted 0",
				name, k, got.Count, got.Matched, got.Deleted, tc.key, tc.matched)
		}
	}

	before := host.proposals
	op := rng
	op.SortTarget = service.SortByValue + 1
	var invalid *protocol.InvalidCommandError
	if _, err := svc.Execute(context.Background(), nil, []service.Op{op}, nil); !errors.As(err, &invalid) || host.proposals != before {
		t.Fatalf("unknown sort: err = %v, %d proposals; want InvalidCommandError and none", err, host.proposals-before)
	}

	host.off = map[feature.Feature]bool{featuregate.EtcdTxnReadSort: true}
	op.SortTarget = service.SortByValue
	for name, sorted := range map[string]service.Op{"top level": op, "nested": nested(op)} {
		_, err := svc.Execute(context.Background(), nil, []service.Op{sorted}, nil)
		var notActive *feature.NotActiveError
		if !errors.As(err, &notActive) || notActive.Feature != featuregate.EtcdTxnReadSort || host.proposals != before {
			t.Fatalf("gate off, %s: err = %v, %d proposals; want NotActiveError(%s) and none", name, err, host.proposals-before, featuregate.EtcdTxnReadSort)
		}
	}
	if got := mustTxn(t, svc, nil, []service.Op{rng}, nil).Responses[0]; len(got.Kvs) != 1 || got.Count != 3 {
		t.Fatalf("gate off: a limit without a sort = %d kvs count %d, want 1 and 3", len(got.Kvs), got.Count)
	}
}
