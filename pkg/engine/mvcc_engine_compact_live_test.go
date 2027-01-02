// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package engine

import (
	"context"
	"encoding/binary"
	"errors"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// keepMetadata wraps compact, a compaction command, in the form whose kept
// entries keep their metadata.
func keepMetadata(compact []byte) []byte {
	return append([]byte{protocol.OpMVCCCompactKeep}, compact...)
}

// keysUnder returns the stored keys that begin with the one-byte prefix p.
func keysUnder(t *testing.T, stg storage.Storage, p byte) [][]byte {
	t.Helper()
	it := stg.NewIterator(&storage.IteratorOptions{LowerBound: []byte{p}, UpperBound: []byte{p + 1}})
	defer func() { _ = it.Close() }()
	var keys [][]byte
	for ok := it.SeekToFirst(); ok; ok = it.Next() {
		keys = append(keys, slices.Clone(it.Key()))
	}
	if err := it.Error(); err != nil {
		t.Fatalf("scan 0x%02x: %v", p, err)
	}
	return keys
}

// TestMVCCEngine_CompactionFormDecidesTheKeptRecords: what a compaction
// writes is the command's to say. The bare commands delete the change record
// of every change at or below the floor, the entry live at it included, as
// every release that knows them does; the wrapped ones leave that entry its
// record. Both keep the same data entries.
//
//	rev 1 k=v1   rev 2 k=v2   rev 3 x=x3   rev 4 k=v4   compacted to 3
func TestMVCCEngine_CompactionFormDecidesTheKeptRecords(t *testing.T) {
	prefix, node := mustEncode(protocol.EncodeMVCCCompactPrefix([]byte("acme/app/"), 3)), mustEncode(protocol.EncodeMVCCCompactNode(3))
	for name, tc := range map[string]struct {
		prefix  string
		compact []byte
		records []uint64
	}{
		"prefix":                {"acme/app/", prefix, []uint64{4}},
		"node":                  {"node-", node, []uint64{4}},
		"prefix, keep metadata": {"acme/app/", keepMetadata(prefix), []uint64{2, 3, 4}},
		"node, keep metadata":   {"node-", keepMetadata(node), []uint64{2, 3, 4}},
	} {
		t.Run(name, func(t *testing.T) {
			eng, stg := newMVCCEngine(t)
			defer func() { _ = stg.Close() }()
			defer func() { _ = eng.Close(context.Background()) }()

			k, x := []byte(tc.prefix+"k"), []byte(tc.prefix+"x")
			entries := []sm.Entry{
				mvccPutEntry(1, k, []byte("v1"), 0),
				mvccPutEntry(2, k, []byte("v2"), 0),
				mvccPutEntry(3, x, []byte("x3"), 0),
				mvccPutEntry(4, k, []byte("v4"), 0),
				{Index: 5, Cmd: tc.compact},
			}
			results := make([]sm.Result, len(entries))
			if err := eng.Update(context.Background(), entries, results); err != nil {
				t.Fatalf("Update: %v", err)
			}
			if r := results[4]; r.Value != 1 || len(r.Data) != 0 {
				t.Fatalf("compaction result = %+v", r)
			}

			var records []uint64
			for _, key := range keysUnder(t, stg, 0x05) {
				records = append(records, binary.BigEndian.Uint64(key[1:9]))
			}
			if !slices.Equal(records, tc.records) {
				t.Errorf("change records at revisions %v, want %v", records, tc.records)
			}
			if data := keysUnder(t, stg, 0x01); len(data) != 3 {
				t.Errorf("data entries = %q, want k at 2 and 4 and x at 3", data)
			}
		})
	}
}

// TestMVCCEngine_CompactKeep_RefusesAnotherCommand: only a compaction is
// wrapped; anything else is a malformed command.
func TestMVCCEngine_CompactKeep_RefusesAnotherCommand(t *testing.T) {
	for name, inner := range map[string][]byte{
		"nothing":   nil,
		"a put":     mustEncode(protocol.EncodeMVCCPut([]byte("k"), []byte("v"), 0)),
		"itself":    keepMetadata(mustEncode(protocol.EncodeMVCCCompactNode(1))),
		"truncated": {protocol.OpMVCCCompactNode, 1},
	} {
		t.Run(name, func(t *testing.T) {
			eng, stg := newMVCCEngine(t)
			defer func() { _ = stg.Close() }()
			defer func() { _ = eng.Close(context.Background()) }()

			err := eng.Update(context.Background(), []sm.Entry{{Index: 1, Cmd: keepMetadata(inner)}}, make([]sm.Result, 1))
			var invalid *protocol.InvalidCommandError
			if !errors.As(err, &invalid) {
				t.Fatalf("Update = %v (%T), want *protocol.InvalidCommandError", err, err)
			}
		})
	}
}

// TestMVCCEngine_CompactionKeepsTheValueLiveAtTheFloor: through the apply
// path -- the writes and the compaction in ONE apply batch, so the scan reads
// through the batch -- a compaction keeps each key's entry live at the floor.
//
//	rev 1 k=v1   rev 2 k=v2   rev 3 gone=g3   rev 4 gone deleted
//	rev 5 x=x5   rev 6 gone=g6   rev 7 k=v7
//
// Compacted to 5, a read at 6 -- above the floor, below k's newest write --
// answers k=v2, gone=g6, x=x5, exactly as before. gone's tombstone, live at 5
// with g6 newer, goes with g3. Both compactions, in both forms.
func TestMVCCEngine_CompactionKeepsTheValueLiveAtTheFloor(t *testing.T) {
	for name, tc := range map[string]struct {
		prefix  string
		compact []byte
	}{
		"prefix":                {"acme/app/", mustEncode(protocol.EncodeMVCCCompactPrefix([]byte("acme/app/"), 5))},
		"node":                  {"node-", mustEncode(protocol.EncodeMVCCCompactNode(5))},
		"prefix, keep metadata": {"acme/app/", keepMetadata(mustEncode(protocol.EncodeMVCCCompactPrefix([]byte("acme/app/"), 5)))},
		"node, keep metadata":   {"node-", keepMetadata(mustEncode(protocol.EncodeMVCCCompactNode(5)))},
	} {
		t.Run(name, func(t *testing.T) {
			eng, stg := newMVCCEngine(t)
			defer func() { _ = stg.Close() }()
			defer func() { _ = eng.Close(context.Background()) }()

			k, gone, x := []byte(tc.prefix+"k"), []byte(tc.prefix+"gone"), []byte(tc.prefix+"x")
			entries := []sm.Entry{
				mvccPutEntry(1, k, []byte("v1"), 0),
				mvccPutEntry(2, k, []byte("v2"), 0),
				mvccPutEntry(3, gone, []byte("g3"), 0),
				mvccDeleteEntry(4, gone),
				mvccPutEntry(5, x, []byte("x5"), 0),
				mvccPutEntry(6, gone, []byte("g6"), 0),
				mvccPutEntry(7, k, []byte("v7"), 0),
				{Index: 8, Cmd: tc.compact},
			}
			results := make([]sm.Result, len(entries))
			if err := eng.Update(context.Background(), entries, results); err != nil {
				t.Fatalf("Update: %v", err)
			}
			if r := results[7]; r.Value != 1 || len(r.Data) != 0 {
				t.Fatalf("compaction result = %+v", r)
			}

			want := map[string]string{string(k): "v2", string(gone): "g6", string(x): "x5"}
			for key, v := range want {
				kv, err := eng.Store().GetAtRevision([]byte(key), 6)
				if err != nil || string(kv.Value) != v {
					t.Fatalf("GetAtRevision(%s, 6) after compacting to 5 = %v, %v; want %s", key, kv, err, v)
				}
			}
			kvs, _, _, err := eng.Store().Range([]byte(tc.prefix), []byte(tc.prefix+"\xff"), service.WithRevision(6))
			if err != nil {
				t.Fatalf("Range at 6: %v", err)
			}
			got := map[string]string{}
			for _, kv := range kvs {
				got[string(kv.Key)] = string(kv.Value)
			}
			if len(got) != len(want) {
				t.Fatalf("Range at 6 after compacting to 5 = %v, want %v", got, want)
			}
			for key, v := range want {
				if got[key] != v {
					t.Fatalf("Range at 6 after compacting to 5 = %v, want %v", got, want)
				}
			}
			if kv, err := eng.Store().GetAtRevision(k, 7); err != nil || string(kv.Value) != "v7" {
				t.Fatalf("k's current value = %v, %v", kv, err)
			}
		})
	}
}
