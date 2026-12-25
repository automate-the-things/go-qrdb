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
	"context"
	"maps"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// journalingStorage models a journaled storage (the file and object-store
// engines): while journalNext is set, a batch commit fails with its batch
// durable but not applied, and the batch lands when the pending commit is
// settled, by SettlePending or ahead of the next write. While settleFails is
// set, settling fails and the commit stays pending.
type journalingStorage struct {
	storage.Storage
	journalNext, settleFails bool
	pending                  storage.Batch
}

var _ storage.PendingSettler = (*journalingStorage)(nil)

func (j *journalingStorage) SettlePending() error {
	if j.pending == nil {
		return nil
	}
	if j.settleFails {
		return &injectedError{msg: "injected settle error"}
	}
	b := j.pending
	j.pending = nil
	defer func() { _ = b.Close() }()
	return b.Commit()
}

func (j *journalingStorage) Set(key, value []byte) error {
	if err := j.SettlePending(); err != nil {
		return err
	}
	return j.Storage.Set(key, value)
}

func (j *journalingStorage) Delete(key []byte) error {
	if err := j.SettlePending(); err != nil {
		return err
	}
	return j.Storage.Delete(key)
}

func (j *journalingStorage) Batch() storage.Batch {
	return &journalingBatch{Batch: j.Storage.Batch(), s: j}
}

type journalingBatch struct {
	storage.Batch
	s       *journalingStorage
	journal bool
}

func (b *journalingBatch) Commit() error {
	if err := b.s.SettlePending(); err != nil {
		return err
	}
	if b.s.journalNext {
		b.s.journalNext = false
		b.journal = true
		b.s.pending = b.Batch
		return &injectedError{msg: "injected journaled commit error"}
	}
	return b.Batch.Commit()
}

func (b *journalingBatch) Close() error {
	if b.journal {
		return nil
	}
	return b.Batch.Close()
}

// A revised create whose commit fails after its batch was journaled publishes
// the definition storage holds once the pending commit settles, so the writes
// after it maintain the index storage records (go-qrdb#2702).
func TestKVEngine_IndexCreate_KeyOrderRecordJournaledCommitSettles(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	js := &journalingStorage{Storage: stg}
	eng := newKVKeyOrderRecordEngineOver(t, js)
	applyKVEntries(t, eng, []sm.Entry{kvRevisedCreate(3, protocol.IndexCreateOptions{CaseInsensitive: true})})

	js.journalNext = true
	err := eng.Update(context.Background(), []sm.Entry{kvRevisedCreate(4, protocol.IndexCreateOptions{KeyOrder: true, Catalog: true, KeyOrderRecord: true})}, make([]sm.Result, 1))
	if !isInjected(err, nil) {
		t.Fatalf("Update = %v, want the injected commit failure", err)
	}
	if js.pending != nil {
		t.Fatal("the engine left the journaled commit pending")
	}
	if kvCatalogRecord(t, eng, "by_name") == nil {
		t.Fatal("the settled commit recorded no catalog entry")
	}
	wantPublishedMatchesCatalog(t, eng, "by_name", nil)

	applyKVEntries(t, eng, []sm.Entry{kvPutEntry(5, "user:3", `{"name":"Carol"}`)})
	wantPublishedMatchesCatalog(t, eng, "by_name", nil)
	if got := lookupIndex(t, eng, "by_name", "CAROL"); got != 1 {
		t.Fatalf("lookup CAROL after the settled commit matched %d keys, want 1", got)
	}
	reopened := NewKVEngine(js)
	t.Cleanup(func() { _ = reopened.Close(context.Background()) })
	if reopened.restoreErr != nil {
		t.Fatalf("reopen: %v", reopened.restoreErr)
	}
	for _, probe := range []string{"ALICE", "bob", "carol"} {
		if got := lookupIndex(t, reopened, "by_name", probe); got != 1 {
			t.Fatalf("reopened, lookup %q matched %d keys, want 1", probe, got)
		}
	}
}

// A revised create whose journaled commit cannot be settled leaves its outcome
// unknown: the engine refuses every later write, so none is applied over
// entries the pending commit can still rewrite (go-qrdb#2702).
func TestKVEngine_IndexCreate_KeyOrderRecordJournaledCommitUnsettledRefuses(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	js := &journalingStorage{Storage: stg}
	eng := newKVKeyOrderRecordEngineOver(t, js)
	applyKVEntries(t, eng, []sm.Entry{kvRevisedCreate(3, protocol.IndexCreateOptions{CaseInsensitive: true})})

	js.journalNext, js.settleFails = true, true
	err := eng.Update(context.Background(), []sm.Entry{kvRevisedCreate(4, protocol.IndexCreateOptions{KeyOrder: true, Catalog: true, KeyOrderRecord: true})}, make([]sm.Result, 1))
	if !isInjected(err, nil) {
		t.Fatalf("Update = %v, want the injected commit failure", err)
	}
	if js.pending == nil {
		t.Fatal("the journaled commit settled although settling fails")
	}

	before := kvStorageState(t, eng)
	results := make([]sm.Result, 1)
	if err := eng.Update(context.Background(), []sm.Entry{kvPutEntry(5, "user:3", `{"name":"Carol"}`)}, results); err == nil || results[0].Value != 1 {
		t.Fatalf("a put after an unsettled revised commit = (%v, %+v), want refused", err, results[0])
	}
	if err := eng.PutWithIndexes([]byte("user:3"), []byte(`{"name":"Carol"}`)); err == nil {
		t.Fatal("PutWithIndexes after an unsettled revised commit returned nil")
	}
	if after := kvStorageState(t, eng); !maps.Equal(before, after) {
		t.Fatal("a write after an unsettled revised commit changed storage")
	}

	js.settleFails = false
	if err := js.SettlePending(); err != nil {
		t.Fatalf("settle: %v", err)
	}
	reopened := NewKVEngine(js)
	t.Cleanup(func() { _ = reopened.Close(context.Background()) })
	if reopened.restoreErr != nil {
		t.Fatalf("reopen: %v", reopened.restoreErr)
	}
	wantPublishedMatchesCatalog(t, reopened, "by_name", nil)
	if got := lookupIndex(t, reopened, "by_name", "ALICE"); got != 1 {
		t.Fatalf("reopened, lookup ALICE matched %d keys, want 1", got)
	}
}

// A numeric re-create of a recorded index whose journaled commit fails drops
// the engine's record mark once the settled batch removed the catalog record
// (go-qrdb#2702).
func TestKVEngine_IndexCreate_NumericRecreateJournaledCommitSettles(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	js := &journalingStorage{Storage: stg}
	eng := newKVKeyOrderRecordEngineOver(t, js)
	applyKVEntries(t, eng, []sm.Entry{kvRevisedCreate(3, protocol.IndexCreateOptions{KeyOrder: true, Catalog: true, KeyOrderRecord: true, CaseInsensitive: true})})
	if kvCatalogRecord(t, eng, "by_name") == nil {
		t.Fatal("the revised create recorded no catalog entry")
	}

	js.journalNext = true
	numeric := mustEncode(protocol.EncodeIndexCreateOpts("by_name", "name", protocol.IndexCreateOptions{Numeric: true}))
	if err := eng.Update(context.Background(), []sm.Entry{{Index: 4, Cmd: numeric}}, make([]sm.Result, 1)); !isInjected(err, nil) {
		t.Fatalf("Update = %v, want the injected commit failure", err)
	}
	if kvCatalogRecord(t, eng, "by_name") != nil {
		t.Fatal("the settled numeric re-create left the catalog record")
	}
	if eng.indexKeyOrderRecord["by_name"] {
		t.Fatal("the engine marks by_name recorded, but storage holds no catalog record")
	}
}
