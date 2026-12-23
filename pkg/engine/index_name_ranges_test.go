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
	"strings"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// nameRangeCreate is a create of the index name over the field "name".
func nameRangeCreate(t *testing.T, entry uint64, name string, nameRanges bool) sm.Entry {
	t.Helper()
	return sm.Entry{Index: entry, Cmd: mustEncode(protocol.EncodeIndexCreateOpts(name, "name", protocol.IndexCreateOptions{NameRanges: nameRanges}))}
}

// nameRangeStep is one create a name-range test applies and what it expects.
type nameRangeStep struct {
	name       string
	nameRanges bool
	refused    bool
}

// nameRangeSteps is the sequence both engines apply (go-qrdb#2753): a create
// carrying NameRanges of a new index whose key range it shares with a held
// index is refused, in both directions, naming the held index; a create
// without the flag applies as the release before applies it; a name that
// only shares a prefix without the ':' is no collision; and a re-create of
// a held index is not refused.
var nameRangeSteps = []nameRangeStep{
	{name: "a", nameRanges: true},
	{name: "a:b", nameRanges: true, refused: true},
	{name: "ab", nameRanges: true},
	{name: "x:y", nameRanges: true},
	{name: "x", nameRanges: true, refused: true},
	{name: "a:c", nameRanges: false},
	{name: "a", nameRanges: true},
}

func runNameRangeSteps(t *testing.T, apply func(sm.Entry) sm.Result, holds func(string) bool) {
	t.Helper()
	conflict := protocol.EncodeAppError(protocol.AppErrorConflict, "")
	for i, step := range nameRangeSteps {
		had := holds(step.name)
		res := apply(nameRangeCreate(t, uint64(10+i), step.name, step.nameRanges))
		refused := bytes.HasPrefix(res.Data, conflict)
		if refused != step.refused {
			t.Fatalf("create %q (NameRanges %v): result %q, refused %v, want %v", step.name, step.nameRanges, res.Data, refused, step.refused)
		}
		if step.refused {
			if !had && holds(step.name) {
				t.Fatalf("refused create %q published the index", step.name)
			}
			if !strings.Contains(string(res.Data), step.name) {
				t.Fatalf("refusal %q does not name the index %q", res.Data, step.name)
			}
			continue
		}
		if !holds(step.name) {
			t.Fatalf("create %q was applied but holds no index", step.name)
		}
	}
	// The refusal of "x" names the index whose range it contains.
	res := apply(nameRangeCreate(t, 99, "x", true))
	if !strings.Contains(string(res.Data), `"x:y"`) {
		t.Fatalf("refusal %q does not name the held index \"x:y\"", res.Data)
	}
}

// nameRangeReplacements are the creates that rebuild the held text index name
// over "name" (nameRangeHeld): an encoding upgrade, a value-type change, a
// key-scope change and the first strict create of a unique index.
func nameRangeReplacements(name string) map[string]protocol.IndexCreateOptions {
	return map[string]protocol.IndexCreateOptions{
		name + " key order":        {KeyOrder: true, Catalog: true},
		name + " key order record": {KeyOrder: true, KeyOrderRecord: true, Catalog: true},
		name + " numeric":          {Numeric: true, Catalog: true},
		name + " rescope":          {KeyPrefix: "u/", Rescope: true, Catalog: true},
		name + " unique strict":    {KeyOrder: true, KeyOrderRecord: true, UniqueStrict: true, Catalog: true},
	}
}

// nameRangeHeld is the definition the indexes a replacement of opts meets
// were created with: a raw-encoded text index, or, for a strict create, an
// ordered unique index no strict create built.
func nameRangeHeld(opts protocol.IndexCreateOptions) protocol.IndexCreateOptions {
	if opts.UniqueStrict {
		return protocol.IndexCreateOptions{Unique: true, KeyOrder: true, KeyOrderRecord: true, Catalog: true}
	}
	return protocol.IndexCreateOptions{}
}

// runNameRangeReplacements holds "a" and "a:b", created without NameRanges,
// over two records and proves a create carrying the flag that would rebuild
// either is refused, naming the other, with both indexes still answering
// whole; and that the same create applies once the other is dropped.
func runNameRangeReplacements(t *testing.T, put func(idx uint64, key, value string) sm.Entry, open func(*testing.T) (apply func(sm.Entry) sm.Result, count func(name, value string) int)) {
	t.Helper()
	for _, pair := range [][2]string{{"a", "a:b"}, {"a:b", "a"}} {
		name, other := pair[0], pair[1]
		for label, opts := range nameRangeReplacements(name) {
			t.Run(label, func(t *testing.T) {
				apply, count := open(t)
				apply(put(1, "u/1", `{"name":"x"}`))
				apply(put(2, "u/2", `{"name":"b:y"}`))
				held := nameRangeHeld(opts)
				apply(sm.Entry{Index: 3, Cmd: mustEncode(protocol.EncodeIndexCreateOpts("a", "name", held))})
				apply(sm.Entry{Index: 4, Cmd: mustEncode(protocol.EncodeIndexCreateOpts("a:b", "name", held))})
				// The create of "a:b" cleared the entry of "a" for "b:y"
				// (the fault the flag refuses); write the record again.
				apply(put(5, "u/2", `{"name":"b:y"}`))
				whole := func(when string) {
					t.Helper()
					for _, n := range []string{"a", "a:b"} {
						for _, v := range []string{"x", "b:y"} {
							if count(n, v) == 0 {
								t.Fatalf("%s: index %q lost its entry for %q", when, n, v)
							}
						}
					}
				}
				whole("before the rebuild")

				opts.NameRanges = true
				create := mustEncode(protocol.EncodeIndexCreateOpts(name, "name", opts))
				res := apply(sm.Entry{Index: 6, Cmd: create})
				if want := protocol.EncodeAppError(protocol.AppErrorConflict, index.NameRangeReplaceMessage(name, other)); !bytes.Equal(res.Data, want) {
					t.Fatalf("rebuild of %q beside %q: result %q, want %q", name, other, res.Data, want)
				}
				whole("after the refused rebuild")

				apply(sm.Entry{Index: 7, Cmd: mustEncode(protocol.EncodeIndexDropOpts(other, protocol.IndexDropOptions{Catalog: true}))})
				if res := apply(sm.Entry{Index: 8, Cmd: create}); len(res.Data) != 0 {
					t.Fatalf("rebuild of %q after the drop of %q: result %q, want it applied", name, other, res.Data)
				}
				if !opts.Numeric && count(name, "b:y") != 1 {
					t.Fatalf("rebuilt index %q does not hold the record of %q", name, "b:y")
				}
			})
		}
	}
}

func TestKVEngine_IndexCreate_NameRangesRefusesAReplacement(t *testing.T) {
	runNameRangeReplacements(t, kvPutEntry, func(t *testing.T) (func(sm.Entry) sm.Result, func(string, string) int) {
		eng := newKVKeyOrderRecordEngine(t)
		return func(e sm.Entry) sm.Result { return applyKVEntries(t, eng, []sm.Entry{e})[0] },
			func(name, value string) int { return nameRangeCount(t, eng.indexes[name], value) }
	})
}

func TestMVCCEngine_IndexCreate_NameRangesRefusesAReplacement(t *testing.T) {
	put := func(idx uint64, key, value string) sm.Entry { return mvccPutEntry(idx, []byte(key), []byte(value), 0) }
	runNameRangeReplacements(t, put, func(t *testing.T) (func(sm.Entry) sm.Result, func(string, string) int) {
		stg := memory.NewStorage()
		t.Cleanup(func() { _ = stg.Close() })
		eng := openCatalogEngine(t, stg)
		return func(e sm.Entry) sm.Result { return applyMVCCEntries(t, eng, []sm.Entry{e})[0] },
			func(name, value string) int {
				eng.indexMu.RLock()
				defer eng.indexMu.RUnlock()
				return nameRangeCount(t, eng.indexes[name], value)
			}
	})
}

// nameRangeCount is how many records idx answers for value.
func nameRangeCount(t *testing.T, idx index.Index, value string) int {
	t.Helper()
	keys, err := idx.Get([]byte(value))
	if err != nil {
		t.Fatalf("Get %q: %v", value, err)
	}
	return len(keys)
}

func TestKVEngine_IndexCreate_NameRangesRefusesSharedRanges(t *testing.T) {
	eng := newKVKeyOrderRecordEngine(t)
	runNameRangeSteps(t,
		func(e sm.Entry) sm.Result { return applyKVEntries(t, eng, []sm.Entry{e})[0] },
		func(name string) bool { _, ok := eng.indexes[name]; return ok })
}

func TestMVCCEngine_IndexCreate_NameRangesRefusesSharedRanges(t *testing.T) {
	stg := memory.NewStorage()
	defer func() { _ = stg.Close() }()
	eng := openCatalogEngine(t, stg)
	runNameRangeSteps(t,
		func(e sm.Entry) sm.Result { return applyMVCCEntries(t, eng, []sm.Entry{e})[0] },
		func(name string) bool {
			eng.indexMu.RLock()
			defer eng.indexMu.RUnlock()
			_, ok := eng.indexes[name]
			return ok
		})
}
