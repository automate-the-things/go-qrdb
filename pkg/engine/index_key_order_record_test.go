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
	"testing"

	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// keyOrderRecordMarked reports whether eng marks the index as built by a
// create of the revised form.
func keyOrderRecordMarked(eng *MVCCEngine) bool {
	eng.indexMu.RLock()
	defer eng.indexMu.RUnlock()
	return eng.indexKeyOrderRecord[catalogIdx]
}

// TestMVCCEngine_EarlierFormKeyOrderKeepsMainRules (go-qrdb#2633): a
// key-order create of the earlier form, applied by the new code, gives what
// the apply before KeyOrderRecord gives: without the catalog flag the key
// order is suppressed and the index is built in the raw encoding, with it
// the index is upgraded to the ordered encoding, and a re-create without the
// key order then changes nothing. None of them marks the index.
func TestMVCCEngine_EarlierFormKeyOrderKeepsMainRules(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	eng := openCatalogEngine(t, stg)
	apply := func(e sm.Entry) {
		t.Helper()
		if err := eng.Update(context.Background(), []sm.Entry{e}, make([]sm.Result, 1)); err != nil {
			t.Fatalf("create: %v", err)
		}
	}

	apply(uncataloguedCreate(t, 1, protocol.IndexCreateOptions{KeyOrder: true}))
	wantTextEncoding(t, eng, 0)
	apply(catalogCreate(t, 2, protocol.IndexCreateOptions{KeyOrder: true}))
	wantTextEncoding(t, eng, index.TextEncodingVersion)
	apply(catalogCreate(t, 3, protocol.IndexCreateOptions{}))
	wantTextEncoding(t, eng, index.TextEncodingVersion)
	if keyOrderRecordMarked(eng) {
		t.Fatal("an earlier-form create marked the index as built by the revised form")
	}
}

// TestMVCCEngine_RevisedCreateAdoptsEarlierFormIndex (go-qrdb#2633): the
// first create of the revised form over an ordered index an earlier-form
// create built rebuilds it and records the revised form, so a reopened
// engine still knows it; a later earlier-form create without the key order
// then keeps the index ordered, as the revised rules do.
func TestMVCCEngine_RevisedCreateAdoptsEarlierFormIndex(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	eng := openCatalogEngine(t, stg)
	apply := func(e sm.Entry) {
		t.Helper()
		if err := eng.Update(context.Background(), []sm.Entry{e}, make([]sm.Result, 1)); err != nil {
			t.Fatalf("create: %v", err)
		}
	}

	apply(catalogCreate(t, 1, protocol.IndexCreateOptions{KeyOrder: true}))
	wantTextEncoding(t, eng, index.TextEncodingVersion)
	if keyOrderRecordMarked(eng) {
		t.Fatal("an earlier-form create marked the index as built by the revised form")
	}

	apply(catalogCreate(t, 2, protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true}))
	wantTextEncoding(t, eng, index.TextEncodingVersion)
	if !keyOrderRecordMarked(eng) {
		t.Fatal("the first revised-form create left the earlier-form index unmarked")
	}

	eng = reopenCatalogEngine(t, eng, stg)
	wantTextEncoding(t, eng, index.TextEncodingVersion)
	if !keyOrderRecordMarked(eng) {
		t.Fatal("a reopened engine lost the revised form of the index")
	}
	apply(catalogCreate(t, 3, protocol.IndexCreateOptions{}))
	wantTextEncoding(t, eng, index.TextEncodingVersion)
}
