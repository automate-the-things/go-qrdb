// Copyright 2025 Jeremy Hahn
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

package store

import (
	"bytes"
	"context"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// openKeyOrderUniqueStore opens a store holding doc/0 and doc/1 with the
// value "a" and doc/2 with "b".
func openKeyOrderUniqueStore(t *testing.T) *PebbleStateMachine {
	t.Helper()
	s := NewPebbleStateMachine(nil)
	if _, err := s.Open(context.Background(), t.TempDir(), nil); err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	applyExtEntries(t, s, []sm.Entry{keyOrderPut(t, 1, 0, "a"), keyOrderPut(t, 2, 1, "a"), keyOrderPut(t, 3, 2, "b")})
	return s
}

func isConflict(data []byte) bool {
	return bytes.HasPrefix(data, protocol.EncodeAppError(protocol.AppErrorConflict, ""))
}

// TestPebbleStateMachine_KeyOrderUniqueDuplicatesRefused (go-qrdb#2752)
// proves a unique value-ordered create of the revised form that carries
// IndexCreateOptions.KeyOrderUnique is refused as a conflict over records
// that hold a value twice, as both engines refuse it, and leaves neither an
// index nor a catalog record.
func TestPebbleStateMachine_KeyOrderUniqueDuplicatesRefused(t *testing.T) {
	s := openKeyOrderUniqueStore(t)
	res := applyExtEntries(t, s, []sm.Entry{keyOrderCreate(10, "n", protocol.IndexCreateOptions{Unique: true, KeyOrder: true, Catalog: true, KeyOrderRecord: true, KeyOrderUnique: true})})
	if !isConflict(res[0].Data) {
		t.Fatalf("unique create over duplicates: result = %+v, want a conflict refusal", res[0])
	}
	if _, ok := s.indexes["by_n"]; ok {
		t.Fatal("refused create published the index")
	}
	if s.indexKeyOrderRecord["by_n"] {
		t.Fatal("refused create marked the index")
	}
	if catalogRecorded(t, s) {
		t.Fatal("refused create recorded the index in the catalog")
	}
}

// TestPebbleStateMachine_KeyOrderUniqueRefusalKeepsExistingIndex proves the
// refusal of a create that would rebuild an existing index at another value
// type leaves that index open, at its value type, serving what it served.
func TestPebbleStateMachine_KeyOrderUniqueRefusalKeepsExistingIndex(t *testing.T) {
	s := openKeyOrderUniqueStore(t)
	applyExtEntries(t, s, []sm.Entry{keyOrderCreate(10, "n", protocol.IndexCreateOptions{Numeric: true, KeyOrder: true, Catalog: true})})
	wantType, prev := s.indexValueTypes["by_n"], s.indexes["by_n"]
	if prev == nil || !catalogRecorded(t, s) {
		t.Fatal("numeric create did not publish and record the index")
	}
	res := applyExtEntries(t, s, []sm.Entry{keyOrderCreate(11, "n", protocol.IndexCreateOptions{Unique: true, KeyOrder: true, Catalog: true, KeyOrderRecord: true, KeyOrderUnique: true})})
	if !isConflict(res[0].Data) {
		t.Fatalf("unique re-create over duplicates: result = %+v, want a conflict refusal", res[0])
	}
	if s.indexes["by_n"] != prev || s.indexValueTypes["by_n"] != wantType || !catalogRecorded(t, s) {
		t.Fatalf("refusal replaced the index: type %v, want %v", s.indexValueTypes["by_n"], wantType)
	}
}

// TestPebbleStateMachine_KeyOrderUniqueDuplicatesSkippedWithoutFlag proves a
// revised unique create without KeyOrderUnique -- the form the release that
// introduced KeyOrderRecord proposes and applies -- builds the index and
// skips the second record of the duplicated value, as that release does.
func TestPebbleStateMachine_KeyOrderUniqueDuplicatesSkippedWithoutFlag(t *testing.T) {
	s := openKeyOrderUniqueStore(t)
	res := applyExtEntries(t, s, []sm.Entry{keyOrderCreate(10, "n", protocol.IndexCreateOptions{Unique: true, KeyOrder: true, Catalog: true, KeyOrderRecord: true})})
	if isConflict(res[0].Data) || res[0].Value != 1 {
		t.Fatalf("unique create without KeyOrderUnique: result = %+v, want applied", res[0])
	}
	if _, ok := s.indexes["by_n"]; !ok || !catalogRecorded(t, s) {
		t.Fatal("create without KeyOrderUnique did not publish and record the index")
	}
}
