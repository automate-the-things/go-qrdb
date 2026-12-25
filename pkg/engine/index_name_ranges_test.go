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
