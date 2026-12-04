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

package store

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

func selectsPrefix(prefix string) func([]byte) bool {
	return func(stored []byte) bool {
		key, ok := mvcc.StoredSelectionKey(stored)
		return ok && bytes.HasPrefix(key, []byte(prefix))
	}
}

func TestMVCCStateMachine_StoredRecordsImportIntoAnotherEngine(t *testing.T) {
	ctx := context.Background()
	src := newTestMVCCStateMachine(t)
	applyMVCCEntries(t, src, []sm.Entry{
		mvccPutEntry(1, []byte("db1/a"), []byte("v1"), 0),
		mvccPutEntry(2, []byte("db2/b"), []byte("v2"), 0),
		mvccPutEntry(3, []byte("db1/a"), []byte("v3"), 0),
	})
	recs, err := src.StoredRecords(ctx, selectsPrefix("db1/"))
	if err != nil {
		t.Fatalf("StoredRecords: %v", err)
	}
	if len(recs) == 0 {
		t.Fatal("StoredRecords selected nothing")
	}
	for _, r := range recs {
		if isNodeLocalKey(r.Key) {
			t.Fatalf("StoredRecords returned node-local key %q", r.Key)
		}
		if key, ok := mvcc.StoredSelectionKey(r.Key); !ok || !bytes.HasPrefix(key, []byte("db1/")) {
			t.Fatalf("StoredRecords returned unselected key %q", r.Key)
		}
	}

	dst := newTestMVCCStateMachine(t)
	if err := dst.ImportStoredRecords(ctx, recs); err != nil {
		t.Fatalf("ImportStoredRecords: %v", err)
	}
	val, err := dst.Lookup(ctx, service.MVCCGetQuery{Key: []byte("db1/a")})
	if err != nil {
		t.Fatalf("Lookup db1/a: %v", err)
	}
	if kv, ok := val.(*service.KeyValue); !ok || string(kv.Value) != "v3" {
		t.Fatalf("db1/a after import = %#v, want v3", val)
	}
	rev, err := dst.Lookup(ctx, service.MVCCRevisionQuery{})
	if err != nil {
		t.Fatalf("Lookup revision: %v", err)
	}
	if r := rev.(int64); r < 3 {
		t.Fatalf("revision after import = %d, want at least the imported 3", r)
	}
	again, err := dst.StoredRecords(ctx, selectsPrefix("db2/"))
	if err != nil || len(again) != 0 {
		t.Fatalf("db2/ records after a db1/ import = %d, %v", len(again), err)
	}
}

func TestMVCCStateMachine_ImportStoredRecordsRefusesNodeLocalKeys(t *testing.T) {
	s := newTestMVCCStateMachine(t)
	err := s.ImportStoredRecords(context.Background(), []StoredRecord{{Key: []byte("\x00node/local"), Value: []byte("x")}})
	var nl *NodeLocalRecordError
	if !errors.As(err, &nl) || nl.Error() == "" {
		t.Fatalf("ImportStoredRecords(node-local) = %v; want NodeLocalRecordError", err)
	}
}

func TestMVCCStateMachine_StoredRecordsHonourContextAndOpen(t *testing.T) {
	s := newTestMVCCStateMachine(t)
	applyMVCCEntries(t, s, []sm.Entry{mvccPutEntry(1, []byte("db1/a"), []byte("v1"), 0)})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s.StoredRecords(ctx, selectsPrefix("")); err == nil {
		t.Fatal("StoredRecords ran under a cancelled context")
	}
	if err := s.ImportStoredRecords(ctx, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("ImportStoredRecords under a cancelled context = %v", err)
	}

	closed := NewMVCCStateMachine(nil)
	if _, err := closed.StoredRecords(context.Background(), selectsPrefix("")); err == nil {
		t.Fatal("StoredRecords on an unopened engine succeeded")
	}
	var notOpen *NotOpenError
	if err := closed.ImportStoredRecords(context.Background(), nil); !errors.As(err, &notOpen) {
		t.Fatalf("ImportStoredRecords on an unopened engine = %v; want NotOpenError", err)
	}
}
