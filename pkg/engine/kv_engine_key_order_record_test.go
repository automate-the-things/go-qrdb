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
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// TestKVEngine_IndexCreate_KeyOrderRecordRefused proves the KV engine
// refuses a text create of the revised form (go-qrdb#2677): it records no
// index definition and stages no apply batch, so it cannot give the create
// the catalog record and the atomic rebuild the form promises. The refusal
// is a capability result, every replica answers it alike, and it leaves the
// engine's index set as it was: no index is built, and an index the create
// names keeps its entries.
func TestKVEngine_IndexCreate_KeyOrderRecordRefused(t *testing.T) {
	stg := memory.NewStorage()
	defer func() { _ = stg.Close() }()
	eng := NewKVEngine(stg)

	applyKVEntries(t, eng, []sm.Entry{kvPutEntry(1, "user:1", `{"name":"alice"}`)})
	revised := protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true}

	// A fresh name: refused, nothing built.
	res := applyKVEntries(t, eng, []sm.Entry{{Index: 2, Cmd: mustEncode(protocol.EncodeIndexCreateOpts("by_name", "name", revised))}})
	if !bytes.HasPrefix(res[0].Data, protocol.EncodeCapabilityError("")) {
		t.Fatalf("revised create result = %q, want a capability refusal", res[0].Data)
	}
	if _, built := eng.indexes["by_name"]; built {
		t.Fatal("a refused revised create built the index")
	}

	// An existing index: refused, its entries kept.
	applyKVEntries(t, eng, []sm.Entry{{Index: 3, Cmd: mustEncode(protocol.EncodeIndexCreateOpts("by_name", "name", protocol.IndexCreateOptions{}))}})
	res = applyKVEntries(t, eng, []sm.Entry{{Index: 4, Cmd: mustEncode(protocol.EncodeIndexCreateOpts("by_name", "name", revised))}})
	if !bytes.HasPrefix(res[0].Data, protocol.EncodeCapabilityError("")) {
		t.Fatalf("revised create over an index: result = %q, want a capability refusal", res[0].Data)
	}
	if got := lookupIndex(t, eng, "by_name", "alice"); got != 1 {
		t.Fatalf("index after a refused revised create matched %d keys, want 1", got)
	}

	// A numeric create carrying the flag applies the rules a create without
	// it applies (the flag covers text indexes only).
	res = applyKVEntries(t, eng, []sm.Entry{{Index: 5, Cmd: mustEncode(protocol.EncodeIndexCreateOpts("by_age", "age", protocol.IndexCreateOptions{Numeric: true, KeyOrderRecord: true}))}})
	if len(res[0].Data) != 0 {
		t.Fatalf("numeric create with the flag: result = %q, want applied", res[0].Data)
	}
	if _, built := eng.indexes["by_age"]; !built {
		t.Fatal("numeric create with the flag built no index")
	}
}
