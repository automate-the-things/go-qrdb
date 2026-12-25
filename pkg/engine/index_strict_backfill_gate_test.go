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
	"fmt"
	"testing"

	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/internal/indexdef"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// TestMVCCEngine_UniqueCreateOverDuplicatesNeverFailsUpdate: a unique create
// over records holding a value twice -- exactly, or under case folding --
// never fails the Update, whatever flags it carries, so no create is an
// entry every replica fails on and replays. Every create the strict
// backfill builds (Catalog, KeyOrder and KeyOrderRecord; a raw create with
// KeyOrder but no Catalog builds at the raw encoding) and carries
// KeyOrderUnique or UniqueStrict is refused with the conflict before it
// stages anything; one with neither flag skips the duplicate as the release
// that introduced KeyOrderRecord does (go-qrdb#2752), and every other create
// applies as before the revised form.
func TestMVCCEngine_UniqueCreateOverDuplicatesNeverFailsUpdate(t *testing.T) {
	data := map[string][2]string{
		"exact": {"a@example.com", "a@example.com"},
		"case":  {"a@example.com", "A@example.com"},
	}
	for dataName, emails := range data {
		for bits := 0; bits < 128; bits++ {
			opts := protocol.IndexCreateOptions{
				Unique:          true,
				Rescope:         bits&1 != 0,
				Catalog:         bits&2 != 0,
				KeyOrder:        bits&4 != 0,
				KeyOrderRecord:  bits&8 != 0,
				UniqueStrict:    bits&16 != 0,
				CaseInsensitive: bits&32 != 0,
				KeyOrderUnique:  bits&64 != 0,
			}
			t.Run(fmt.Sprintf("%s/%+v", dataName, opts), func(t *testing.T) {
				stg := memory.NewStorage()
				t.Cleanup(func() { _ = stg.Close() })
				eng := openCatalogEngine(t, stg)
				results := make([]sm.Result, 3)
				err := eng.Update(context.Background(), []sm.Entry{
					mvccPutEntry(1, []byte("user/1"), []byte(`{"email":"`+emails[0]+`"}`), 0),
					mvccPutEntry(2, []byte("user/2"), []byte(`{"email":"`+emails[1]+`"}`), 0),
					uncataloguedCreate(t, 3, opts),
				}, results)
				if err != nil {
					t.Fatalf("Update = %v; a unique create over duplicates must not fail the apply", err)
				}
				dup := dataName == "exact" || opts.CaseInsensitive
				strict := opts.Catalog && opts.KeyOrder && opts.KeyOrderRecord && (opts.KeyOrderUnique || opts.UniqueStrict)
				refused := bytes.Equal(results[2].Data, indexdef.UniqueConflict(catalogIdx))
				if refused != (strict && dup) {
					t.Fatalf("create result = %+v: refused %v, want %v (strict backfill %v, duplicate %v)",
						results[2], refused, strict && dup, strict, dup)
				}
			})
		}
	}
}

// TestRevisedStrictBackfill_RequiresAnInBatchBuild: the strict backfill --
// and so the duplicate check gated on the same predicate -- covers only a
// revised value-ordered text create that clears and backfills in the apply
// batch.
func TestRevisedStrictBackfill_RequiresAnInBatchBuild(t *testing.T) {
	base := protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, Unique: true, UniqueStrict: true}
	if revisedStrictBackfill(base, IndexCreateValueType(base)) {
		t.Fatal("a create with neither Rescope nor Catalog reached the strict backfill")
	}
	for _, opts := range []protocol.IndexCreateOptions{
		{KeyOrder: true, KeyOrderRecord: true, Catalog: true},
		{KeyOrder: true, KeyOrderRecord: true, Rescope: true},
	} {
		if !revisedStrictBackfill(opts, IndexCreateValueType(opts)) {
			t.Errorf("%+v: want the strict backfill", opts)
		}
	}
	numeric := protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, Catalog: true, Numeric: true}
	if revisedStrictBackfill(numeric, IndexCreateValueType(numeric)) {
		t.Error("a numeric create reached the strict backfill")
	}
}
