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
	var asked []byte
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, q interface{}) (interface{}, error) {
			reads++
			pq, ok := q.(*statemachine.PrefixQuery)
			if !ok {
				t.Fatalf("query = %T, want *statemachine.PrefixQuery", q)
			}
			asked = pq.Prefix
			return map[string][]byte{"a": []byte("1"), tsKey: []byte("2")}, nil
		},
	}
	kvs, err := SnapshotKVPairsOf(context.Background(), NewKVService(host, 1), "p/")
	if err != nil {
		t.Fatalf("SnapshotPairs: %v", err)
	}
	if reads != 1 || string(asked) != "p/" || len(kvs) != 2 {
		t.Fatalf("reads = %d, prefix = %q, pairs = %d; want one read of p/ with both pairs", reads, asked, len(kvs))
	}
	boom := errors.New("read failed")
	host.syncReadFn = func(context.Context, uint64, interface{}) (interface{}, error) { return nil, boom }
	if _, err := SnapshotKVPairsOf(context.Background(), NewKVService(host, 1), ""); err == nil {
		t.Fatal("SnapshotPairs over a failed read succeeded")
	}
}

// pairsKV is a KV view answering a fixed point-in-time snapshot.
type pairsKV struct {
	KVServicer
	pairs []*KeyValue
}

func (p *pairsKV) SnapshotPairs(context.Context, string) ([]*KeyValue, error) { return p.pairs, nil }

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
	kvs, err := view.SnapshotPairs(ctx, "")
	if err != nil {
		t.Fatalf("SnapshotPairs: %v", err)
	}
	if len(kvs) != 1 || string(kvs[0].Key) != "a" {
		t.Fatalf("snapshot = %+v, want only a", kvs)
	}
	var confinedErr *HardConfinedKeyError
	if _, err := view.SnapshotPairs(ctx, database.CatalogKeyPrefix); !errors.As(err, &confinedErr) {
		t.Fatalf("snapshot inside a confined prefix: err = %v, want *HardConfinedKeyError", err)
	}
	var unsupported *TenantDatabaseSnapshotUnsupportedError
	if _, err := (&hardConfinedKV{KVServicer: newFakeKV()}).SnapshotPairs(ctx, ""); !errors.As(err, &unsupported) {
		t.Fatalf("snapshot over a view with none: err = %v, want *TenantDatabaseSnapshotUnsupportedError", err)
	}
}

// SnapshotMVCCPagesForTest runs the export's MVCC page read for the
// external tests, which drive it against the production engine (pkg/engine
// imports this package, so only an external test can build one).
func SnapshotMVCCPagesForTest(ctx context.Context, view MVCCKVServicer, rev, budget int64, bounded bool) ([]*KeyValue, error) {
	return snapshotMVCCPages(ctx, view, rev, budget, bounded)
}
