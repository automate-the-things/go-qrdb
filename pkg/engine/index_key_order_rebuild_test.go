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
	"encoding/json"
	"fmt"
	"slices"
	"testing"

	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// servedDefinition returns the definition, field and text encoding eng
// serves the index name with.
func servedDefinition(t *testing.T, eng valueTypeEngine, name string) (index.IndexConfig, string, int) {
	t.Helper()
	var (
		idx   index.Index
		field string
		ok    bool
	)
	switch e := eng.(type) {
	case *KVEngine:
		idx, ok = e.indexes[name]
		field = e.indexFields[name]
	case *MVCCEngine:
		e.indexMu.RLock()
		idx, ok = e.indexes[name]
		field = e.indexFields[name]
		e.indexMu.RUnlock()
	default:
		t.Fatalf("unknown engine %T", eng)
	}
	if !ok {
		t.Fatalf("index %q is not served", name)
	}
	def, isDef := idx.(interface{ Config() index.IndexConfig })
	if !isDef {
		t.Fatalf("index %q reports no definition", name)
	}
	return def.Config(), field, index.TextEncodingOf(idx)
}

// lookupKeys answers the keys the index name holds for value.
func lookupKeys(t *testing.T, eng valueTypeEngine, name, value string) []string {
	t.Helper()
	got, err := eng.Lookup(context.Background(), service.IndexQueryRequest{IndexName: name, Value: []byte(value)})
	if err != nil {
		t.Fatalf("lookup %q: %v", value, err)
	}
	keys := make([]string, 0)
	for _, k := range got.([][]byte) {
		keys = append(keys, string(k))
	}
	slices.Sort(keys)
	return keys
}

// applyCreateOn applies a create of by_n over field with opts.
func applyCreateOn(t *testing.T, eng valueTypeEngine, entry uint64, field string, opts protocol.IndexCreateOptions) {
	t.Helper()
	cmd := mustEncode(protocol.EncodeIndexCreateOpts("by_n", field, opts))
	if err := eng.Update(context.Background(), []sm.Entry{{Index: entry, Cmd: cmd}}, make([]sm.Result, 1)); err != nil {
		t.Fatalf("index create: %v", err)
	}
}

// TestHandleIndexCreate_KeyOrderRebuildKeepsDefinition: a key-order re-create
// of the revised form (KeyOrderRecord) of an index stored at text encoding 0
// rebuilds it at
// index.TextEncodingVersion with the definition it had -- unique, case
// folded, over its field -- not the re-create's API defaults or other field
// (go-qrdb#2601).
func TestHandleIndexCreate_KeyOrderRebuildKeepsDefinition(t *testing.T) {
	for name, c := range valueTypeEngines(t) {
		t.Run(name, func(t *testing.T) {
			if _, kv := c.eng.(*KVEngine); kv {
				t.Skip("the KV engine refuses a create of the revised form (TestKVEngine_IndexCreate_KeyOrderRecordRefused)")
			}
			applyCreateOn(t, c.eng, 1, "n", protocol.IndexCreateOptions{Unique: true, CaseInsensitive: true, Catalog: true})
			if err := c.eng.Update(context.Background(), []sm.Entry{c.put(2, "doc-0", `{"n":"Alpha","m":"other"}`)}, make([]sm.Result, 1)); err != nil {
				t.Fatalf("put: %v", err)
			}

			applyCreateOn(t, c.eng, 3, "m", protocol.IndexCreateOptions{KeyOrder: true, Catalog: true, KeyOrderRecord: true})

			cfg, field, enc := servedDefinition(t, c.eng, "by_n")
			if enc != index.TextEncodingVersion {
				t.Errorf("text encoding = %d, want %d", enc, index.TextEncodingVersion)
			}
			if !cfg.Unique {
				t.Error("the rebuild dropped the unique constraint")
			}
			if cfg.CaseSensitive {
				t.Error("the rebuild dropped the case folding")
			}
			if field != "n" {
				t.Errorf("field = %q, want the original n", field)
			}
			if got := lookupKeys(t, c.eng, "by_n", "alpha"); !slices.Equal(got, []string{"doc-0"}) {
				t.Errorf("lookup alpha = %q, want [doc-0]", got)
			}
		})
	}
}

// TestHandleIndexCreate_UnflaggedCreateKeepsKeyOrder: a create without the
// key-order flag committing after a flagged one of the revised form
// (KeyOrderRecord) -- proposed before activation, or on a member yet to
// observe it -- leaves the index the revised form built at
// index.TextEncodingVersion, answering what a scan of the records answers
// (go-qrdb#2601).
func TestHandleIndexCreate_UnflaggedCreateKeepsKeyOrder(t *testing.T) {
	for name, c := range valueTypeEngines(t) {
		t.Run(name, func(t *testing.T) {
			if _, kv := c.eng.(*KVEngine); kv {
				t.Skip("the KV engine refuses a create of the revised form (TestKVEngine_IndexCreate_KeyOrderRecordRefused)")
			}
			applyIndexCreate(t, c.eng, 1, protocol.IndexCreateOptions{Catalog: true})
			var puts []sm.Entry
			next := uint64(2)
			for key, body := range keyOrderRecords(t) {
				puts = append(puts, c.put(next, key, body))
				next++
			}
			if err := c.eng.Update(context.Background(), puts, make([]sm.Result, len(puts))); err != nil {
				t.Fatalf("put: %v", err)
			}
			applyIndexCreate(t, c.eng, next, protocol.IndexCreateOptions{KeyOrder: true, Catalog: true, KeyOrderRecord: true})

			for i, delayed := range []protocol.IndexCreateOptions{{Catalog: true}, {}} {
				applyIndexCreate(t, c.eng, next+1+uint64(i), delayed)
				if _, _, enc := servedDefinition(t, c.eng, "by_n"); enc != index.TextEncodingVersion {
					t.Fatalf("delayed create %+v: text encoding = %d, want %d", delayed, enc, index.TextEncodingVersion)
				}
				wantAnswersEqualFullScan(t, c.eng, fmt.Sprintf("after the delayed create %+v", delayed))
			}
		})
	}
}

// TestMVCCEngine_KeyOrderNeedsCatalog: a key-order create of the revised form
// (KeyOrderRecord) without the catalog flag builds at the raw encoding, so no ordered entries are written without
// the definition a fresh engine reads them through (go-qrdb#2601).
func TestMVCCEngine_KeyOrderNeedsCatalog(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	eng := openCatalogEngine(t, stg)
	if err := eng.Update(context.Background(), []sm.Entry{
		uncataloguedCreate(t, 1, protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true}),
	}, make([]sm.Result, 1)); err != nil {
		t.Fatalf("create: %v", err)
	}
	wantTextEncoding(t, eng, 0)
}

// TestMVCCEngine_KeyOrderRebuildRecordsKeptDefinition: the catalog record an
// encoding-only rebuild of the revised form (KeyOrderRecord) writes is the kept definition at
// index.TextEncodingVersion, so a reopened engine restores the unique index
// in the ordered encoding (go-qrdb#2601).
func TestMVCCEngine_KeyOrderRebuildRecordsKeptDefinition(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	eng := openCatalogEngine(t, stg)
	if err := eng.Update(context.Background(), []sm.Entry{
		catalogCreate(t, 1, protocol.IndexCreateOptions{Unique: true}),
		mvccPutEntry(2, []byte("user/1"), []byte(`{"email":"a@example.com"}`), 0),
		catalogCreate(t, 3, protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true}),
	}, make([]sm.Result, 3)); err != nil {
		t.Fatalf("apply: %v", err)
	}
	reopened := reopenCatalogEngine(t, eng, stg)
	wantTextEncoding(t, reopened, index.TextEncodingVersion)
	cfg, _, _ := servedDefinition(t, reopened, catalogIdx)
	if !cfg.Unique {
		t.Error("the restored index lost its unique constraint")
	}
	wantEmailKeys(t, reopened, "a@example.com", "user/1")
}

// TestMVCCEngine_DelayedRescopeKeepsRevisedForm proves a rescope delayed
// past a create of the revised form (KeyOrderRecord) -- Rescope set, neither
// the catalog nor the key-order flag -- keeps the index in the revised form
// (go-qrdb#2639): it stays ordered, unique and marked, its rebuilt definition
// is recorded with the flag rather than its record removed, and a reopened
// engine serves the rescoped index, uniqueness included.
func TestMVCCEngine_DelayedRescopeKeepsRevisedForm(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	eng := openCatalogEngine(t, stg)
	if err := eng.Update(context.Background(), []sm.Entry{
		catalogCreate(t, 1, protocol.IndexCreateOptions{Unique: true, KeyOrder: true, KeyOrderRecord: true}),
		mvccPutEntry(2, []byte("user/1"), []byte(`{"email":"a@example.com"}`), 0),
		mvccPutEntry(3, []byte("team/1"), []byte(`{"email":"b@example.com"}`), 0),
		uncataloguedCreate(t, 4, protocol.IndexCreateOptions{Unique: true, Rescope: true, KeyPrefix: "user/"}),
	}, make([]sm.Result, 4)); err != nil {
		t.Fatalf("apply: %v", err)
	}
	wantRevised := func(t *testing.T, eng *MVCCEngine, when string) {
		t.Helper()
		cfg, _, enc := servedDefinition(t, eng, catalogIdx)
		if enc != index.TextEncodingVersion || !cfg.Unique || cfg.KeyPrefix != "user/" {
			t.Errorf("%s: served definition %+v at text encoding %d, want unique, scoped to user/, at %d", when, cfg, enc, index.TextEncodingVersion)
		}
		eng.indexMu.RLock()
		marked := eng.indexKeyOrderRecord[catalogIdx]
		eng.indexMu.RUnlock()
		if !marked {
			t.Errorf("%s: the index lost the revised form's mark", when)
		}
		wantEmailKeys(t, eng, "a@example.com", "user/1")
		wantEmailKeys(t, eng, "b@example.com")
	}
	wantRevised(t, eng, "after the delayed rescope")

	record, err := stg.Get(index.CatalogKey(catalogIdx))
	if err != nil || record == nil {
		t.Fatalf("the delayed rescope left no catalog record (err %v)", err)
	}
	_, _, opts, err := protocol.DecodeIndexCreateOpts(record)
	if err != nil {
		t.Fatalf("DecodeIndexCreateOpts: %v", err)
	}
	if !opts.KeyOrderRecord || !opts.KeyOrder || !opts.Catalog || !opts.Unique || opts.KeyPrefix != "user/" {
		t.Errorf("catalog record %+v, want the rescoped unique definition in the revised form", opts)
	}

	reopened := reopenCatalogEngine(t, eng, stg)
	wantRevised(t, reopened, "reopened")
	_ = reopened.Update(context.Background(), []sm.Entry{
		mvccPutEntry(5, []byte("user/2"), []byte(`{"email":"a@example.com"}`), 0),
	}, make([]sm.Result, 1))
	wantEmailKeys(t, reopened, "a@example.com", "user/1")
}

// TestKVEngine_RegisterEntityTypeOrdersText: an entity index registered on
// the embedded path stores its text entries at index.TextEncodingVersion, so
// a lookup of "a" matches neither "a:b" nor "a/x", and a range ends at its
// bound in value order (go-qrdb#2601).
func TestKVEngine_RegisterEntityTypeOrdersText(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	eng := NewKVEngine(stg)
	put := func(entry uint64, i int, v string) {
		t.Helper()
		body, err := json.Marshal(map[string]string{"n": v})
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		if err := eng.Update(context.Background(), []sm.Entry{kvPutEntry(entry, fmt.Sprintf("doc/%d", i), string(body))}, make([]sm.Result, 1)); err != nil {
			t.Fatalf("put: %v", err)
		}
	}
	// Half the records are backfilled by the registration, half written
	// through index maintenance after it.
	half := len(keyOrderValues) / 2
	for i, v := range keyOrderValues[:half] {
		put(uint64(i+1), i, v)
	}
	if err := eng.RegisterEntityType("doc", []EntityIndex{{FieldName: "N", JSONFieldName: "n", CaseSensitive: true}}); err != nil {
		t.Fatalf("RegisterEntityType: %v", err)
	}
	for i, v := range keyOrderValues[half:] {
		put(uint64(half+i+1), half+i, v)
	}

	if _, _, enc := servedDefinition(t, eng, "doc.N"); enc != index.TextEncodingVersion {
		t.Fatalf("text encoding = %d, want %d", enc, index.TextEncodingVersion)
	}
	for i, v := range keyOrderValues {
		if got := lookupKeys(t, eng, "doc.N", v); !slices.Equal(got, []string{fmt.Sprintf("doc/%d", i)}) {
			t.Errorf("lookup %q = %q, want [doc/%d]", v, got, i)
		}
	}
	got, err := eng.Lookup(context.Background(), index.IndexScanRequest{IndexName: "doc.N", Start: []byte("a"), End: []byte("a\x00")})
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	terms := make([]string, 0)
	for term := range got.(map[string][][]byte) {
		terms = append(terms, term)
	}
	if !slices.Equal(terms, []string{"a"}) {
		t.Errorf("scan [a, a\\x00) = %q, want [a]", terms)
	}
}
