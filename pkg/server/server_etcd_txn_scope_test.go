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
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// sharedTxn is a transaction service over a sharedMVCC's raw keys, the way
// the system shard's is: it applies whatever keys it is handed, so what an
// etcd Txn can reach is decided by the namespace the listener wraps it in.
// It records every key and range bound it receives.
type sharedTxn struct {
	service.TransactionServicer
	m    *sharedMVCC
	mu   sync.Mutex
	seen []string
}

func (s *sharedTxn) note(keys ...[]byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, k := range keys {
		if len(k) > 0 {
			s.seen = append(s.seen, string(k))
		}
	}
}

func (s *sharedTxn) Execute(_ context.Context, compares []service.Compare, success, _ []service.Op) (*service.TransactionResponse, error) {
	for _, c := range compares {
		s.note(c.Key, c.RangeEnd)
	}
	// The store holds no lease: like the engine, it refuses a put of the
	// branch that runs naming one (the namespaced wrapper's sentinel for a
	// lease the database does not own) before applying anything.
	for _, op := range success {
		if op.Type == service.OpPut && op.LeaseID != 0 {
			s.note(op.Key)
			return nil, &service.LeaseNotFoundError{LeaseID: op.LeaseID}
		}
	}
	s.m.mu.Lock()
	defer s.m.mu.Unlock()
	// An etcd Txn's entry is in the extended format, whose deletes answer
	// the keys they removed in Deleted (DeletedCounted), as the engine's do.
	out := &service.TransactionResponse{Succeeded: true, DeletedCounted: true}
	for _, op := range success {
		s.note(op.Key, op.RangeEnd)
		var r service.OpResponse
		switch op.Type {
		case service.OpPut:
			s.m.put(string(op.Key), op.Value)
		case service.OpGet:
			if v, ok := s.m.data[string(op.Key)]; ok {
				r.Kvs = []*service.KeyValue{{Key: append([]byte(nil), op.Key...), Value: v}}
				r.Count = 1
			}
		case service.OpRange, service.OpDelete:
			keys := make([]string, 0, len(s.m.data))
			for k := range s.m.data {
				if inRange([]byte(k), op.Key, op.RangeEnd) {
					keys = append(keys, k)
				}
			}
			sort.Strings(keys)
			for _, k := range keys {
				if op.Type == service.OpDelete {
					delete(s.m.data, k)
					r.Deleted++
					continue
				}
				r.Kvs = append(r.Kvs, &service.KeyValue{Key: []byte(k), Value: s.m.data[k]})
			}
			r.Count = int64(len(r.Kvs))
		}
		out.Responses = append(out.Responses, r)
	}
	out.Revision = s.m.rev
	return out, nil
}

// TestEtcdListener_TxnScopedToItsDatabase: the etcd Txn runs through the
// listener's transaction service, which must be confined to its database's
// keyspace exactly as its MVCC service is. A Txn on acme/app's listener that
// compares, writes, reads every key and deletes every key reaches acme/app's
// keys only: other databases', other tenants' and the system's keys are
// neither read nor deleted, and every key the shared store is handed lies
// inside "acme/app/".
func TestEtcdListener_TxnScopedToItsDatabase(t *testing.T) {
	shared := newSharedMVCC()
	tx := &sharedTxn{m: shared}
	reg := NewDatabaseServiceRegistry("default")
	reg.Register("default", &DatabaseServices{Name: "default", KV: shared, MVCC: shared, Transaction: tx})
	f := newEtcdScopeFixture(t, true, WithDatabaseServiceRegistry(reg))
	for _, k := range []string{"acme/app/visible", "acme/other/hidden", "globex/app/hidden", "system/system/hidden", "__sys:roles/hidden"} {
		shared.put(k, []byte("v"))
	}

	etcdSrv, err := startEtcd(f.srv, "acme", "app", &database.EtcdConfig{Enabled: true, ListenAddr: "127.0.0.1:0"})
	if err != nil {
		t.Fatalf("startEtcd: %v", err)
	}
	t.Cleanup(func() { stopEtcd(etcdSrv) })
	kv := f.kv(t, etcdSrv.Addr(), f.clientTLS)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	all := []byte{0}
	resp, err := kv.Txn(ctx, &pb.TxnRequest{
		Compare: []*pb.Compare{{Key: []byte("visible"), Target: pb.Compare_VERSION, Result: pb.Compare_GREATER,
			TargetUnion: &pb.Compare_Version{Version: 0}}},
		Success: []*pb.RequestOp{
			{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte("written"), Value: []byte("x")}}},
			{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: all, RangeEnd: all}}},
		},
	})
	if err != nil {
		t.Fatalf("Txn: %v", err)
	}
	// A branch may not put a key its own delete covers (etcd's duplicate
	// key rule), so the all-keys delete is a second Txn.
	del, err := kv.Txn(ctx, &pb.TxnRequest{Success: []*pb.RequestOp{
		{Request: &pb.RequestOp_RequestDeleteRange{RequestDeleteRange: &pb.DeleteRangeRequest{Key: all, RangeEnd: all, PrevKv: true}}},
	}})
	if err != nil {
		t.Fatalf("delete Txn: %v", err)
	}
	resp.Responses = append(resp.Responses, del.Responses...)

	var read []string
	for _, kv := range resp.Responses[1].GetResponseRange().Kvs {
		read = append(read, string(kv.Key))
	}
	if strings.Join(read, ",") != "visible,written" {
		t.Errorf("Txn all-keys range read %q, want exactly [visible written]", read)
	}
	if got := resp.Responses[2].GetResponseDeleteRange().Deleted; got != 2 {
		t.Errorf("Txn all-keys delete removed %d keys, want 2 (acme/app's only)", got)
	}

	shared.mu.Lock()
	left := make([]string, 0, len(shared.data))
	for k := range shared.data {
		left = append(left, k)
	}
	shared.mu.Unlock()
	sort.Strings(left)
	if want := "__sys:roles/hidden,acme/other/hidden,globex/app/hidden,system/system/hidden"; strings.Join(left, ",") != want {
		t.Errorf("after the Txn the shared store holds %q, want %q", left, want)
	}

	// A put may attach only a lease acme/app owns: this database has no
	// lease service, so it owns none, and a lease another database holds on
	// the shared shard never reaches the store: the put runs, so the store's
	// refusal of the sentinel in its place answers as that lease's.
	_, err = kv.Txn(ctx, &pb.TxnRequest{Success: []*pb.RequestOp{
		{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte("leased"), Value: []byte("x"), Lease: 7}}},
	}})
	if err == nil || !strings.Contains(err.Error(), "lease not found") || strings.Contains(err.Error(), "-1") {
		t.Errorf("Txn put with a foreign lease: err = %v, want lease not found", err)
	}
	shared.mu.Lock()
	_, leased := shared.data["acme/app/leased"]
	shared.mu.Unlock()
	if leased {
		t.Error("a Txn put with a foreign lease was stored")
	}

	tx.mu.Lock()
	defer tx.mu.Unlock()
	if len(tx.seen) == 0 {
		t.Fatal("the Txn never reached the transaction service")
	}
	for _, k := range tx.seen {
		if !strings.HasPrefix(k, "acme/app/") && !strings.HasPrefix(k, "acme/app0") {
			t.Errorf("the transaction service was handed %q, outside acme/app's keyspace", k)
		}
	}
}
