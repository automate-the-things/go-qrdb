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
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// readingEngineHost is engineHost with reads served by the same engine, so
// an MVCCKVService over it is the production read path end to end.
type readingEngineHost struct {
	*engineHost
	reads int
}

func (h *readingEngineHost) SyncRead(ctx context.Context, _ uint64, query interface{}) (interface{}, error) {
	h.reads++
	return h.eng.Lookup(ctx, query)
}

func newReadingEngineMVCC(t *testing.T) (service.MVCCKVServicer, *readingEngineHost) {
	t.Helper()
	_, eh := newEngineTxn(t)
	host := &readingEngineHost{engineHost: eh}
	return service.NewMVCCKVService(host, 1), host
}

// TestSnapshotMVCCPages_MixedKeyLengthsAcrossPages puts more short keys
// than one page holds and long keys that sort below the first page's
// continuation. The store visits an unsorted range by key length first, so
// a cursor taken from an unsorted page skipped the long keys and the export
// signed an incomplete database.
func TestSnapshotMVCCPages_MixedKeyLengthsAcrossPages(t *testing.T) {
	ctx := context.Background()
	svc, _ := newReadingEngineMVCC(t)
	want := map[string]string{}
	for i := 0; i < 300; i++ {
		k := fmt.Sprintf("z%03d", i)
		want[k] = "v" + k
	}
	for i := 0; i < 5; i++ {
		k := fmt.Sprintf("a-much-longer-key-%d", i)
		want[k] = "v" + k
	}
	for k, v := range want {
		if err := svc.Put(ctx, k, []byte(v)); err != nil {
			t.Fatalf("Put %q: %v", k, err)
		}
	}
	kvs, err := service.SnapshotMVCCPagesForTest(ctx, svc, 0, 0, false)
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	got := map[string]string{}
	for i, kv := range kvs {
		got[string(kv.Key)] = string(kv.Value)
		if i > 0 && bytes.Compare(kvs[i-1].Key, kv.Key) >= 0 {
			t.Fatalf("keys out of order at %d: %q then %q", i, kvs[i-1].Key, kv.Key)
		}
	}
	if len(got) != len(want) {
		var missing []string
		for k := range want {
			if _, ok := got[k]; !ok {
				missing = append(missing, k)
			}
		}
		t.Fatalf("snapshot holds %d keys, want %d; missing %s", len(got), len(want), strings.Join(missing, ","))
	}
	for k, v := range want {
		if got[k] != v {
			t.Fatalf("key %q = %q, want %q", k, got[k], v)
		}
	}
}

// TestSnapshotMVCCPages_ShardBoundsPageBytes gives the read a budget a
// single value crosses. The production service dropped the byte bound
// from its shard query, so the shard loaded the whole page's values before
// the caller could refuse it; the shard now refuses it itself.
func TestSnapshotMVCCPages_ShardBoundsPageBytes(t *testing.T) {
	ctx := context.Background()
	svc, _ := newReadingEngineMVCC(t)
	big := bytes.Repeat([]byte("x"), 4096)
	for i := 0; i < 8; i++ {
		if err := svc.Put(ctx, fmt.Sprintf("k%d", i), big); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}
	_, _, _, err := svc.Range(ctx, []byte("k"), []byte("l"), service.WithPage(service.RangePage{Limit: 256}), service.WithMaxResultBytes(100))
	var tooLarge *service.RangeResultTooLargeError
	if !errors.As(err, &tooLarge) {
		t.Fatalf("Range with a 100-byte bound = %v, want *RangeResultTooLargeError from the shard", err)
	}
}

// TestSnapshotMVCCPages_ExhaustedBudgetRefusesNextPage exports exactly one
// page's bytes as the whole budget, with a key past the page. The next
// page asked for WithMaxResultBytes(0), which is no bound, and the shard
// loaded it whole.
func TestSnapshotMVCCPages_ExhaustedBudgetRefusesNextPage(t *testing.T) {
	ctx := context.Background()
	svc, host := newReadingEngineMVCC(t)
	var budget int64
	for i := 0; i < 257; i++ {
		k := fmt.Sprintf("k%03d", i)
		if err := svc.Put(ctx, k, []byte("v")); err != nil {
			t.Fatalf("Put: %v", err)
		}
		if i < 256 {
			budget += int64(len(k) + 1)
		}
	}
	host.reads = 0
	_, err := service.SnapshotMVCCPagesForTest(ctx, svc, 0, budget, true)
	var tooLarge *service.RangeResultTooLargeError
	if !errors.As(err, &tooLarge) {
		t.Fatalf("snapshot = %v, want *RangeResultTooLargeError", err)
	}
	if host.reads != 1 {
		t.Fatalf("shard reads = %d, want 1: a page past an exhausted budget is never asked for", host.reads)
	}
}

// pageCountingMVCC records the count each range read of the view answers:
// for a page, the keys the store read to answer it.
type pageCountingMVCC struct {
	service.MVCCKVServicer
	counts []int64
}

func (v *pageCountingMVCC) Range(ctx context.Context, start, end []byte, opts ...service.RangeOption) ([]*service.KeyValue, int64, int64, error) {
	kvs, count, rev, err := v.MVCCKVServicer.Range(ctx, start, end, opts...)
	v.counts = append(v.counts, count)
	return kvs, count, rev, err
}

// TestSnapshotMVCCPages_PageReadsNoRemainder exports a database of two key
// lengths, several pages long. Every page read counted the whole rest of
// the database, which the export discards, so an export of many small
// records took scan work quadratic in its keys. A page now reads each key
// length's run only as far as the page and the key past it.
func TestSnapshotMVCCPages_PageReadsNoRemainder(t *testing.T) {
	ctx := context.Background()
	svc, _ := newReadingEngineMVCC(t)
	const perLength = 600
	for i := 0; i < perLength; i++ {
		for _, k := range []string{fmt.Sprintf("k%04d", i), fmt.Sprintf("a-longer-key-%04d", i)} {
			if err := svc.Put(ctx, k, []byte("v")); err != nil {
				t.Fatalf("Put %q: %v", k, err)
			}
		}
	}
	view := &pageCountingMVCC{MVCCKVServicer: svc}
	kvs, err := service.SnapshotMVCCPagesForTest(ctx, view, 0, 0, false)
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	if len(kvs) != 2*perLength {
		t.Fatalf("snapshot holds %d keys, want %d", len(kvs), 2*perLength)
	}
	for i := 1; i < len(kvs); i++ {
		if bytes.Compare(kvs[i-1].Key, kvs[i].Key) >= 0 {
			t.Fatalf("keys out of order at %d: %q then %q", i, kvs[i-1].Key, kvs[i].Key)
		}
	}
	if len(view.counts) < 2 {
		t.Fatalf("snapshot read %d pages, want several", len(view.counts))
	}
	// Two key lengths, each read up to a page and the key past it.
	const pageKeys = 256
	for i, count := range view.counts {
		if count > 2*(pageKeys+1) {
			t.Fatalf("page %d read %d keys, want at most %d: a page reads no remainder", i, count, 2*(pageKeys+1))
		}
	}
}
