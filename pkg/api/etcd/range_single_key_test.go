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
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"

	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// openEndMVCC reads a nil Range end as "every key from start on", which is
// what the server's namespaced MVCC service does (it clamps an absent end
// to the namespace's end). The listener runs over that service on a node.
type openEndMVCC struct {
	service.MVCCKVServicer
}

func openEnd(end []byte) []byte {
	if end == nil {
		return rangeUpperBound()
	}
	return end
}

func (o openEndMVCC) Range(ctx context.Context, start, end []byte, opts ...service.RangeOption) ([]*service.KeyValue, int64, int64, error) {
	return o.MVCCKVServicer.Range(ctx, start, openEnd(end), opts...)
}

func (o openEndMVCC) RangeWithConsistency(ctx context.Context, start, end []byte, c consistency.ReadOptions, opts ...service.RangeOption) ([]*service.KeyValue, int64, int64, error) {
	return o.MVCCKVServicer.RangeWithConsistency(ctx, start, openEnd(end), c, opts...)
}

func TestRange_SingleKeyIsOneKeyOverAnOpenEndedService(t *testing.T) {
	s := newTxnStack(t)
	s.put(t, "/l", "v")
	s.put(t, "/p", "w")
	s.kv.mvccSvc = openEndMVCC{s.kv.mvccSvc}

	for _, serializable := range []bool{false, true} {
		resp, err := s.kv.Range(context.Background(), &pb.RangeRequest{Key: []byte("/l"), Serializable: serializable})
		if err != nil {
			t.Fatalf("Range /l serializable=%v: %v", serializable, err)
		}
		if resp.Count != 1 || len(resp.Kvs) != 1 || string(resp.Kvs[0].Key) != "/l" {
			t.Fatalf("Range /l serializable=%v = %+v, want only /l", serializable, resp)
		}
	}
}
