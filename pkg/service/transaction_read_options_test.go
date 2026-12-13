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
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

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
