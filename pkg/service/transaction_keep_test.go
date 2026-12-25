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

// TestTransaction_PutKeepsValueAndLease pins, through a real MVCC engine, a
// put that keeps its key's value or lease: it keeps what the key holds when
// the put runs, an earlier op of the entry included, and only in the branch
// that runs; an absent key refuses the whole transaction with nothing
// written; and it is refused, unproposed, until the cluster activates it.
func TestTransaction_PutKeepsValueAndLease(t *testing.T) {
	svc, host := newEngineTxn(t)
	grant, err := host.SyncPropose(context.Background(), 1, mustBytes(t)(protocol.EncodeLeaseGrant(60)))
	if err != nil {
		t.Fatalf("lease grant: %v", err)
	}
	leaseID := int64(grant.Value)
	keepValue := func(key string, lease int64) service.Op {
		return service.Op{Type: service.OpPut, Key: []byte(key), KeepValue: true, LeaseID: lease}
	}
	keepLease := func(key, value string) service.Op {
		return service.Op{Type: service.OpPut, Key: []byte(key), Value: []byte(value), KeepLease: true}
	}
	want := func(t *testing.T, key, value string, lease int64) {
		t.Helper()
		got := mustTxn(t, svc, nil, []service.Op{{Type: service.OpGet, Key: []byte(key)}}, nil).Responses[0].Kvs
		if len(got) != 1 || string(got[0].Value) != value || got[0].LeaseID != lease {
			t.Fatalf("%s = %+v, want %q under lease %d", key, got, value, lease)
		}
	}
	mustTxn(t, svc, nil, []service.Op{put("k", "value")}, nil)

	resp := mustTxn(t, svc, nil, []service.Op{keepValue("k", leaseID)}, nil)
	if r := resp.Responses[0]; r.KeptBytes != 5 || r.Count != 0 {
		t.Fatalf("a put keeping 5 bytes answered KeptBytes %d Count %d", r.KeptBytes, r.Count)
	}
	want(t, "k", "value", leaseID)
	mustTxn(t, svc, nil, []service.Op{keepLease("k", "v2")}, nil)
	want(t, "k", "v2", leaseID)

	nested := func(op service.Op) service.Op {
		return service.Op{Type: service.OpTxn, Txn: &service.TxnOp{Success: []service.Op{op}}}
	}
	mustTxn(t, svc, nil, []service.Op{put("new", "staged"), nested(keepValue("new", leaseID))}, nil)
	want(t, "new", "staged", leaseID)

	// The branch that does not run is not resolved.
	mustTxn(t, svc, nil, []service.Op{put("other", "o")}, []service.Op{keepValue("absent", 0)})

	for name, ops := range map[string][]service.Op{
		"absent value":             {put("written", "w"), keepValue("absent", 0)},
		"absent lease":             {put("written", "w"), keepLease("absent", "v")},
		"absent in a nested one":   {put("written", "w"), nested(keepValue("absent", 0))},
		"deleted by an earlier op": {put("written", "w"), {Type: service.OpDelete, Key: []byte("k")}, keepValue("k", 0)},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := svc.Execute(context.Background(), nil, ops, nil)
			var notFound *service.TxnKeepKeyNotFoundError
			if !errors.As(err, &notFound) || !errors.Is(err, service.ErrNotStored) {
				t.Fatalf("err = %v, want TxnKeepKeyNotFoundError matching ErrNotStored", err)
			}
			want(t, "k", "v2", leaseID)
			got := mustTxn(t, svc, nil, []service.Op{{Type: service.OpGet, Key: []byte("written")}}, nil)
			if len(got.Responses[0].Kvs) != 0 {
				t.Fatal("a refused transaction wrote its put")
			}
		})
	}

	host.off = map[feature.Feature]bool{featuregate.EtcdTxnKeep: true}
	before := host.proposals
	_, err = svc.Execute(context.Background(), nil, []service.Op{nested(keepLease("k", "v3"))}, nil)
	var notActive *feature.NotActiveError
	if !errors.As(err, &notActive) || notActive.Feature != featuregate.EtcdTxnKeep || host.proposals != before {
		t.Fatalf("gate off: err = %v, %d proposals; want NotActiveError(%s) and none", err, host.proposals-before, featuregate.EtcdTxnKeep)
	}
}
