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

package engine

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

const (
	eraseKey   = "acme/__sys:dek/keys/pay"
	eraseOther = "acme/__sys:dek/keys/pay2"
)

func swapErasingEntry(idx uint64, key, expected, next string) sm.Entry {
	return sm.Entry{Index: idx, Cmd: mustEncode(protocol.EncodeSwapErasingHistory([]byte(key), []byte(expected), []byte(next)))}
}

// TestMVCCEngine_SwapErasingHistory: the write of the new value and the
// removal of the earlier ones are one apply; another key's history stays; and
// the watch event does not carry the value that was removed.
func TestMVCCEngine_SwapErasingHistory(t *testing.T) {
	eng, stg := newMVCCEngine(t)
	defer func() { _ = stg.Close() }()

	applyMVCCEntries(t, eng, []sm.Entry{
		mvccPutEntry(1, []byte(eraseKey), []byte("wrapped-1"), 0),
		mvccPutEntry(2, []byte(eraseOther), []byte("other-1"), 0),
		mvccPutEntry(3, []byte(eraseKey), []byte("wrapped-2"), 0),
		mvccPutEntry(4, []byte(eraseOther), []byte("other-2"), 0),
	})
	entries := []sm.Entry{swapErasingEntry(5, eraseKey, "wrapped-2", "cleared")}
	if !eng.RequiresExclusiveApply(entries) {
		t.Fatal("a removal publishes a floor before its commit, so it must be exclusive")
	}
	batch := stg.Batch()
	res := make([]sm.Result, 1)
	events, _, err := eng.UpdateEntries(batch, entries, res)
	if err != nil {
		t.Fatalf("UpdateEntries: %v", err)
	}
	if res[0].Value != protocol.ResultSwapped {
		t.Fatalf("result = %+v, want swapped", res[0])
	}
	if len(events) != 1 || events[0].EventType != service.EventPut || string(events[0].KV.Value) != "cleared" || events[0].PrevKV != nil {
		t.Fatalf("events = %+v, want one put of the new value with no previous one", events)
	}
	if !storedValueContains(t, stg, "wrapped-1") {
		t.Fatal("the removal reached storage before the batch of the write")
	}
	if err := batch.Commit(); err != nil {
		t.Fatal(err)
	}
	var compacted *mvcc.RevisionCompactedError
	for _, rev := range []int64{1, 3, 4} {
		if _, err := eng.Store().GetAtRevision([]byte(eraseKey), rev); !errors.As(err, &compacted) {
			t.Fatalf("read at %d = %v, want compacted", rev, err)
		}
	}
	if kv, err := eng.Store().Get([]byte(eraseKey)); err != nil || string(kv.Value) != "cleared" || kv.Version != 3 {
		t.Fatalf("current = %+v, %v", kv, err)
	}
	if kv, err := eng.Store().GetAtRevision([]byte(eraseOther), 2); err != nil || string(kv.Value) != "other-1" {
		t.Fatalf("another key's history = %v, %v", kv, err)
	}
	if storedValueContains(t, stg, "wrapped-") {
		t.Fatal("an earlier value of the key is still stored")
	}
}

// TestMVCCEngine_SwapErasingHistory_NotSwappedErasesNothing: a swap whose
// expected value is not the stored one changes neither value nor history.
func TestMVCCEngine_SwapErasingHistory_NotSwappedErasesNothing(t *testing.T) {
	eng, stg := newMVCCEngine(t)
	defer func() { _ = stg.Close() }()
	applyMVCCEntries(t, eng, []sm.Entry{
		mvccPutEntry(1, []byte(eraseKey), []byte("v1"), 0),
		mvccPutEntry(2, []byte(eraseKey), []byte("v2"), 0),
	})
	res := applyMVCCEntries(t, eng, []sm.Entry{swapErasingEntry(3, eraseKey, "v1", "cleared")})
	if res[0].Value != protocol.ResultNotSwapped {
		t.Fatalf("result = %+v, want not swapped", res[0])
	}
	if kv, err := eng.Store().GetAtRevision([]byte(eraseKey), 1); err != nil || string(kv.Value) != "v1" {
		t.Fatalf("history after a refused swap = %v, %v", kv, err)
	}
}

// TestEngines_SwapErasingHistory_RefuseAnotherKey: a key that is not one named
// key's record is refused in the result, never as an apply error, and nothing
// changes.
func TestEngines_SwapErasingHistory_RefuseAnotherKey(t *testing.T) {
	const key = "acme/orders/1"
	eng, stg := newMVCCEngine(t)
	defer func() { _ = stg.Close() }()
	applyMVCCEntries(t, eng, []sm.Entry{
		mvccPutEntry(1, []byte(key), []byte("v1"), 0),
		mvccPutEntry(2, []byte(key), []byte("v2"), 0),
	})
	res := applyMVCCEntries(t, eng, []sm.Entry{swapErasingEntry(3, key, "v2", "gone")})
	if _, refused := protocol.DecodeAppError(res[0].Data); !refused {
		t.Fatalf("result = %+v, want a refusal", res[0])
	}
	if kv, err := eng.Store().GetAtRevision([]byte(key), 1); err != nil || string(kv.Value) != "v1" {
		t.Fatalf("history after the refusal = %v, %v", kv, err)
	}
	if kv, err := eng.Store().Get([]byte(key)); err != nil || string(kv.Value) != "v2" {
		t.Fatalf("value after the refusal = %v, %v", kv, err)
	}

	mem := memory.NewStorage()
	defer func() { _ = mem.Close() }()
	base := NewKVEngine(mem)
	applyKVEntries(t, base, []sm.Entry{kvPutIfAbsentEntry(1, key, "v1")})
	res = applyKVEntries(t, base, []sm.Entry{swapErasingEntry(2, key, "v1", "gone")})
	if _, refused := protocol.DecodeAppError(res[0].Data); !refused {
		t.Fatalf("base engine result = %+v, want a refusal", res[0])
	}
	if got, err := base.Lookup(context.Background(), key); err != nil || string(got.([]byte)) != "v1" {
		t.Fatalf("base engine value after the refusal = %v, %v", got, err)
	}
}

func TestEngines_SwapErasingHistory_MalformedPayloadIsAnError(t *testing.T) {
	bad := []byte{9}
	eng, stg := newMVCCEngine(t)
	defer func() { _ = stg.Close() }()
	if _, _, err := eng.handleSwapErasingHistory(eng.Store(), nil, stg.Batch(), bad); err == nil {
		t.Error("the MVCC engine accepted a malformed payload")
	}
	mem := memory.NewStorage()
	defer func() { _ = mem.Close() }()
	if _, err := NewKVEngine(mem).handleSwapErasingHistory(bad); err == nil {
		t.Error("the base engine accepted a malformed payload")
	}
}

// TestKVEngine_SwapErasingHistory_IsThePlainSwap: the base engine keeps no
// revisions, so the value it replaces is gone with the swap.
func TestKVEngine_SwapErasingHistory_IsThePlainSwap(t *testing.T) {
	mem := memory.NewStorage()
	defer func() { _ = mem.Close() }()
	eng := NewKVEngine(mem)
	applyKVEntries(t, eng, []sm.Entry{kvPutIfAbsentEntry(1, eraseKey, "wrapped-1")})
	res := applyKVEntries(t, eng, []sm.Entry{swapErasingEntry(2, eraseKey, "wrapped-1", "cleared")})
	if res[0].Value != protocol.ResultSwapped {
		t.Fatalf("result = %+v, want swapped", res[0])
	}
	if storedValueContains(t, mem, "wrapped-1") {
		t.Fatal("the replaced value is still stored")
	}
}

var errEraseFault = errors.New("injected erase fault")

// eraseFaultStorage fails its batches' deletes or commits while armed.
type eraseFaultStorage struct {
	storage.Storage
	failDelete, failCommit bool
}

func (s *eraseFaultStorage) Batch() storage.Batch {
	return &eraseFaultBatch{Batch: s.Storage.Batch(), s: s}
}

type eraseFaultBatch struct {
	storage.Batch
	s *eraseFaultStorage
}

func (b *eraseFaultBatch) Delete(key []byte) error {
	if b.s.failDelete {
		return errEraseFault
	}
	return b.Batch.Delete(key)
}

func (b *eraseFaultBatch) Commit() error {
	if b.s.failCommit {
		return errEraseFault
	}
	return b.Batch.Commit()
}

// TestMVCCEngine_SwapErasingHistory_AFailureLeavesBothOrNeither: a removal or
// a commit that fails is returned, stores neither the new value nor the
// removal, and the same command applies once the fault is gone.
func TestMVCCEngine_SwapErasingHistory_AFailureLeavesBothOrNeither(t *testing.T) {
	for name, arm := range map[string]func(*eraseFaultStorage){
		"delete": func(s *eraseFaultStorage) { s.failDelete = true },
		"commit": func(s *eraseFaultStorage) { s.failCommit = true },
	} {
		t.Run(name, func(t *testing.T) {
			mem := memory.NewStorage()
			defer func() { _ = mem.Close() }()
			stg := &eraseFaultStorage{Storage: mem}
			eng, err := NewMVCCEngine(stg)
			if err != nil {
				t.Fatal(err)
			}
			applyMVCCEntries(t, eng, []sm.Entry{
				mvccPutEntry(1, []byte(eraseKey), []byte("wrapped-1"), 0),
				mvccPutEntry(2, []byte(eraseKey), []byte("wrapped-2"), 0),
			})
			arm(stg)
			cmd := []sm.Entry{swapErasingEntry(3, eraseKey, "wrapped-2", "cleared")}
			if err := eng.Update(context.Background(), cmd, make([]sm.Result, 1)); !errors.Is(err, errEraseFault) {
				t.Fatalf("Update = %v, want the injected fault", err)
			}
			if storedValueContains(t, mem, "cleared") || !storedValueContains(t, mem, "wrapped-1") {
				t.Fatal("a failed apply stored part of the command")
			}
			stg.failDelete, stg.failCommit = false, false
			if kv, err := eng.Store().Get([]byte(eraseKey)); err != nil || string(kv.Value) != "wrapped-2" {
				t.Fatalf("value after the failure = %v, %v", kv, err)
			}
			if res := applyMVCCEntries(t, eng, cmd); res[0].Value != protocol.ResultSwapped {
				t.Fatalf("repeat = %+v, want swapped", res[0])
			}
			if storedValueContains(t, mem, "wrapped-") {
				t.Fatal("the repeat left an earlier value stored")
			}
		})
	}
}

func storedValueContains(t *testing.T, stg storage.Storage, needle string) bool {
	t.Helper()
	iter := stg.NewIterator(&storage.IteratorOptions{})
	defer func() { _ = iter.Close() }()
	for iter.SeekToFirst(); iter.Valid(); iter.Next() {
		if bytes.Contains(iter.Value(), []byte(needle)) {
			return true
		}
	}
	return false
}
