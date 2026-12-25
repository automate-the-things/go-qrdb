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

//go:build qrdb_etcd

package server

import (
	"context"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"

	"github.com/jeremyhahn/go-qrdb/pkg/api/etcd"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// allowEtcdRequests admits every etcd RPC: the quota is under test here.
type allowEtcdRequests struct{}

func (allowEtcdRequests) AuthorizeRequest(ctx context.Context, _ permission.Permission) (context.Context, error) {
	return ctx, nil
}

// TestEtcdListener_TxnPutsChargedToQuota sends Txns to a listener over the
// services the registry resolves for a tenant with a storage quota. A put
// that keeps the stored lease and a put in a nested txn are charged and refused
// as a plain put is; one that keeps the stored value is charged the bytes it
// kept.
func TestEtcdListener_TxnPutsChargedToQuota(t *testing.T) {
	const limit = 1000
	for name, scene := range lockScenesWith {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			store := newFakeTenantStore()
			store.add(&tenant.TenantInfo{
				ID: lockTenantA, IsolationType: scene.isolation, Quotas: &quota.Quotas{MaxStorageBytes: limit},
			})
			acct, _ := newTestAccountant(t, nil)
			reg := scene.build(t, store, withQuotaAccountant(acct)).registry
			opts, err := etcdScopedServices(reg, lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("etcdScopedServices: %v", err)
			}
			serverTLS, clientTLS := selfSignedMTLS(t)
			srv := etcd.NewServer(lockTestDB, "127.0.0.1:0",
				append(opts, etcd.WithTLS(serverTLS), etcd.WithRequestAuthorizer(allowEtcdRequests{}))...)
			if err := srv.Start(); err != nil {
				t.Fatalf("Start: %v", err)
			}
			t.Cleanup(srv.Stop)
			kv := (&etcdScopeFixture{}).kv(t, srv.Addr(), clientTLS)

			put := func(key string, size int, keepLease bool) *pb.RequestOp {
				return &pb.RequestOp{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{
					Key: []byte(key), Value: make([]byte, size), IgnoreLease: keepLease,
				}}}
			}
			keepValue := func(key string) *pb.RequestOp {
				return &pb.RequestOp{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte(key), IgnoreValue: true}}}
			}
			nested := func(op *pb.RequestOp) *pb.RequestOp {
				return &pb.RequestOp{Request: &pb.RequestOp_RequestTxn{RequestTxn: &pb.TxnRequest{Success: []*pb.RequestOp{op}}}}
			}
			var used int64
			for _, step := range []struct {
				name string
				op   *pb.RequestOp
				grow int64
			}{
				{"plain", put("kept", 100, false), 100},
				{"nested", nested(put("nested", 200, false)), 200},
				{"kept lease", put("kept", 300, true), 300},
			} {
				if _, err := kv.Txn(ctx, &pb.TxnRequest{Success: []*pb.RequestOp{step.op}}); err != nil {
					t.Fatalf("%s put under the quota: %v", step.name, err)
				}
				used += step.grow
				if got := acct.Usage(lockTenantA); got != used {
					t.Fatalf("usage after the %s put = %d, want %d", step.name, got, used)
				}
			}
			for name, op := range map[string]*pb.RequestOp{
				"nested":     nested(put("over", limit+1, false)),
				"kept lease": put("kept", limit+1, true),
			} {
				if _, err := kv.Txn(ctx, &pb.TxnRequest{Success: []*pb.RequestOp{op}}); err == nil {
					t.Errorf("%s put past the quota was not refused", name)
				}
			}
			for key, size := range map[string]int{"over": -1, "kept": 300} {
				resp, err := kv.Range(ctx, &pb.RangeRequest{Key: []byte(key)})
				if err != nil {
					t.Fatalf("Range %s: %v", key, err)
				}
				got := -1
				if len(resp.Kvs) == 1 {
					got = len(resp.Kvs[0].Value)
				}
				if got != size {
					t.Errorf("%s holds %d value bytes after the refusals, want %d (-1: absent)", key, got, size)
				}
			}
			if got := acct.Usage(lockTenantA); got != used {
				t.Errorf("usage after the refusals = %d, want %d", got, used)
			}

			// A delete gives its bytes back beside a put that keeps the
			// lease, inside a nested txn, and as a ranged delete there; the
			// branch that does not run gives none back.
			del := func(key, end string) *pb.RequestOp {
				return &pb.RequestOp{Request: &pb.RequestOp_RequestDeleteRange{RequestDeleteRange: &pb.DeleteRangeRequest{
					Key: []byte(key), RangeEnd: []byte(end),
				}}}
			}
			for _, step := range []struct {
				name    string
				success []*pb.RequestOp
				failure []*pb.RequestOp
				grow    int64
			}{
				{"single delete beside a kept lease", []*pb.RequestOp{del("nested", ""), put("kept", 50, true)}, []*pb.RequestOp{del("kept", "")}, 50 - 200},
				{"refill", []*pb.RequestOp{put("d1", 60, false), put("d2", 70, false), put("d3", 80, false)}, nil, 210},
				{"nested single delete", []*pb.RequestOp{nested(del("d1", "")), put("kept", 10, true)}, nil, 10 - 60},
				{"nested ranged delete", []*pb.RequestOp{nested(nested(del("d2", "d4"))), put("kept", 10, true)}, nil, 10 - 150},
				// A put keeping the value stores it again; the reservation of a
				// larger put in the branch not run is given back.
				{"kept value", []*pb.RequestOp{keepValue("kept")}, []*pb.RequestOp{put("other", 5, false)}, 10},
				{"kept value under a larger reservation", []*pb.RequestOp{keepValue("kept")}, []*pb.RequestOp{put("other", 90, false)}, 10},
				{"nested kept value beside a put", []*pb.RequestOp{put("p", 3, false), nested(nested(keepValue("kept")))}, nil, 13},
			} {
				resp, err := kv.Txn(ctx, &pb.TxnRequest{Success: step.success, Failure: step.failure})
				if err != nil {
					t.Fatalf("%s: %v", step.name, err)
				}
				if len(resp.Responses) != len(step.success) {
					t.Fatalf("%s: %d answers for %d ops", step.name, len(resp.Responses), len(step.success))
				}
				used += step.grow
				if got := acct.Usage(lockTenantA); got != used {
					t.Fatalf("usage after the %s = %d, want %d", step.name, got, used)
				}
			}
		})
	}
}
