// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package server

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// snapshotKV is a KV view that answers a point-in-time snapshot of its
// pairs and records the prefix it was asked for.
type snapshotKV struct {
	service.KVServicer
	pairs  []*service.KeyValue
	asked  string
	limit  service.SnapshotLimit
	called bool
}

func (s *snapshotKV) SnapshotPairs(_ context.Context, prefix string, limit service.SnapshotLimit) ([]*service.KeyValue, error) {
	s.asked, s.limit, s.called = prefix, limit, true
	return s.pairs, nil
}

// listOnlyKV is a KV view with no point-in-time snapshot.
type listOnlyKV struct{ service.KVServicer }

// TestNamespacedKV_SnapshotPairsStripsTheNamespace: the namespaced view
// asks its inner view for the snapshot under its namespace, returns the
// keys relative to it with their values and leases, and drops any key the
// inner view answered outside it. The quota view forwards the read as is.
func TestNamespacedKV_SnapshotPairsStripsTheNamespace(t *testing.T) {
	inner := &snapshotKV{pairs: []*service.KeyValue{
		{Key: []byte("acme/orders/a"), Value: []byte("1")},
		{Key: []byte("acme/orders/b"), Value: []byte("2"), LeaseID: 7},
		{Key: []byte("acme/other/c"), Value: []byte("3")},
	}}
	view := newQuotaKVService(newNamespacedKVService(inner, "acme/orders"), nil, "acme", 0)
	kvs, err := view.SnapshotPairs(context.Background(), "", service.SnapshotLimit{MaxBytes: 100})
	if err != nil {
		t.Fatalf("SnapshotPairs: %v", err)
	}
	if !inner.called || inner.asked != "acme/orders/" {
		t.Fatalf("inner snapshot asked for %q (called %v), want the namespace acme/orders/", inner.asked, inner.called)
	}
	// The byte bound is the caller's, charged on keys without the namespace
	// prefix the inner store holds on each of them.
	if inner.limit.MaxBytes != 100 || inner.limit.Uncharged != len("acme/orders/") {
		t.Fatalf("inner limit = %+v, want MaxBytes 100 with the namespace prefix uncharged", inner.limit)
	}
	if len(kvs) != 2 || string(kvs[0].Key) != "a" || string(kvs[0].Value) != "1" ||
		string(kvs[1].Key) != "b" || kvs[1].LeaseID != 7 {
		t.Fatalf("snapshot = %+v, want a=1 and b on lease 7, namespace stripped", kvs)
	}
	if string(inner.pairs[0].Key) != "acme/orders/a" {
		t.Fatalf("the inner view's pair was rewritten: %q", inner.pairs[0].Key)
	}
}

// TestNamespacedKV_SnapshotPairsRefusesWithoutInnerSnapshot: over an inner
// view that cannot read a point-in-time snapshot, the namespaced and quota
// views refuse with TenantDatabaseSnapshotUnsupportedError rather than
// listing and reading key by key.
func TestNamespacedKV_SnapshotPairsRefusesWithoutInnerSnapshot(t *testing.T) {
	view := newQuotaKVService(newNamespacedKVService(listOnlyKV{}, "acme/orders"), nil, "acme", 0)
	_, err := view.SnapshotPairs(context.Background(), "", service.SnapshotLimit{})
	var unsupported *service.TenantDatabaseSnapshotUnsupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("err = %v, want *TenantDatabaseSnapshotUnsupportedError", err)
	}
}
