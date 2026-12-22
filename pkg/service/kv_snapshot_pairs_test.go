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

package service

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
)

// TestKVService_SnapshotPairsIsOneRead: the KV-only snapshot is one
// PrefixQuery read of the state machine, internal keys included, so every
// pair comes from the same scan; a failed read is returned, not an empty
// snapshot.
func TestKVService_SnapshotPairsIsOneRead(t *testing.T) {
	reads := 0
	var asked *statemachine.SnapshotPairsQuery
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, q interface{}) (interface{}, error) {
			reads++
			sq, ok := q.(*statemachine.SnapshotPairsQuery)
			if !ok {
				t.Fatalf("query = %T, want *statemachine.SnapshotPairsQuery", q)
			}
			asked = sq
			return []statemachine.SnapshotPair{{Key: []byte("a"), Value: []byte("1"), Lease: 7}, {Key: []byte(tsKey), Value: []byte("2")}}, nil
		},
	}
	limit := SnapshotLimit{MaxBytes: 64, Uncharged: 3}
	kvs, err := SnapshotKVPairsOf(context.Background(), NewKVService(host, 1), "p/", limit)
	if err != nil {
		t.Fatalf("SnapshotPairs: %v", err)
	}
	if reads != 1 || string(asked.Prefix) != "p/" || asked.MaxBytes != 64 || asked.Uncharged != 3 || len(kvs) != 2 {
		t.Fatalf("reads = %d, query = %+v, pairs = %d; want one bounded read of p/ with both pairs", reads, asked, len(kvs))
	}
	// The lease each key is bound to in the store's view is carried.
	if kvs[0].LeaseID != 7 || kvs[1].LeaseID != 0 {
		t.Fatalf("leases = %d, %d; want 7, 0", kvs[0].LeaseID, kvs[1].LeaseID)
	}
	boom := errors.New("read failed")
	host.syncReadFn = func(context.Context, uint64, interface{}) (interface{}, error) { return nil, boom }
	if _, err := SnapshotKVPairsOf(context.Background(), NewKVService(host, 1), "", SnapshotLimit{}); err == nil {
		t.Fatal("SnapshotPairs over a failed read succeeded")
	}
	host.syncReadFn = func(context.Context, uint64, interface{}) (interface{}, error) {
		return nil, &statemachine.SnapshotPairsTooLargeError{Limit: 64, Read: 65}
	}
	var tooLarge *RangeResultTooLargeError
	if _, err := SnapshotKVPairsOf(context.Background(), NewKVService(host, 1), "", limit); !errors.As(err, &tooLarge) || tooLarge.Read != 65 {
		t.Fatalf("store past the limit: err = %v, want *RangeResultTooLargeError", err)
	}
	host.syncReadFn = func(context.Context, uint64, interface{}) (interface{}, error) {
		return nil, &statemachine.SnapshotPairsUnsupportedError{}
	}
	var unsupported *TenantDatabaseSnapshotUnsupportedError
	if _, err := SnapshotKVPairsOf(context.Background(), NewKVService(host, 1), "", limit); !errors.As(err, &unsupported) {
		t.Fatalf("store without a point-in-time view: err = %v, want *TenantDatabaseSnapshotUnsupportedError", err)
	}
}

// pairsKV is a KV view answering a fixed point-in-time snapshot.
type pairsKV struct {
	KVServicer
	pairs []*KeyValue
}

func (p *pairsKV) SnapshotPairs(context.Context, string, SnapshotLimit) ([]*KeyValue, error) {
	return p.pairs, nil
}

// TestHardConfinedKV_SnapshotPairsDropsConfinedRecords: the hard-confined
// view forwards the snapshot without the records ListAll leaves out, and
// refuses one rooted inside a confined prefix or over a view with no
// snapshot.
func TestHardConfinedKV_SnapshotPairsDropsConfinedRecords(t *testing.T) {
	ctx := context.Background()
	confined := database.CatalogKeyPrefix + "orders"
	view := &hardConfinedKV{KVServicer: &pairsKV{pairs: []*KeyValue{
		{Key: []byte("a"), Value: []byte("1")},
		{Key: []byte(confined), Value: []byte("secret")},
	}}}
	kvs, err := view.SnapshotPairs(ctx, "", SnapshotLimit{})
	if err != nil {
		t.Fatalf("SnapshotPairs: %v", err)
	}
	if len(kvs) != 1 || string(kvs[0].Key) != "a" {
		t.Fatalf("snapshot = %+v, want only a", kvs)
	}
	var confinedErr *HardConfinedKeyError
	if _, err := view.SnapshotPairs(ctx, database.CatalogKeyPrefix, SnapshotLimit{}); !errors.As(err, &confinedErr) {
		t.Fatalf("snapshot inside a confined prefix: err = %v, want *HardConfinedKeyError", err)
	}
	var unsupported *TenantDatabaseSnapshotUnsupportedError
	if _, err := (&hardConfinedKV{KVServicer: newFakeKV()}).SnapshotPairs(ctx, "", SnapshotLimit{}); !errors.As(err, &unsupported) {
		t.Fatalf("snapshot over a view with none: err = %v, want *TenantDatabaseSnapshotUnsupportedError", err)
	}
}

// SnapshotMVCCPagesForTest runs the export's MVCC page read for the
// external tests, which drive it against the production engine (pkg/engine
// imports this package, so only an external test can build one).
func SnapshotMVCCPagesForTest(ctx context.Context, view MVCCKVServicer, rev, budget int64, bounded bool) ([]*KeyValue, error) {
	return snapshotMVCCPages(ctx, view, rev, budget, bounded)
}
