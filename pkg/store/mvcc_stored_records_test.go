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

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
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


// requireNotImported fails t unless key reads as absent from s.
func requireNotImported(t *testing.T, s *MVCCStateMachine, key []byte) {
	t.Helper()
	var knf *mvcc.KeyNotFoundError
	if _, err := s.Lookup(context.Background(), service.MVCCGetQuery{Key: key}); !errors.As(err, &knf) {
		t.Fatalf("Lookup %q after a refused import = %v; want KeyNotFoundError", key, err)
	}
}

// TestMVCCStateMachine_ImportStoredRecordsRefusesMalformedRecords: a record
// whose stored value does not decode is refused with a WriteError, and the
// import's batch is not committed, so the records before it are absent too.
func TestMVCCStateMachine_ImportStoredRecordsRefusesMalformedRecords(t *testing.T) {
	ctx := context.Background()
	src := newTestMVCCStateMachine(t)
	applyMVCCEntries(t, src, []sm.Entry{mvccPutEntry(1, []byte("db1/good"), []byte("v1"), 0)})
	good, err := src.StoredRecords(ctx, selectsPrefix("db1/"))
	if err != nil || len(good) == 0 {
		t.Fatalf("StoredRecords = %d, %v; want the source's records", len(good), err)
	}
	cases := []struct {
		name string
		bad  StoredRecord
	}{
		{"meta value", StoredRecord{Key: mvcc.EncodeMetaKey([]byte("db1/bad")), Value: []byte{0xff}}},
		{"revision index value", StoredRecord{Key: mvcc.EncodeRevIndexKey(7, []byte("db1/bad")), Value: []byte{0xff}}},
		{"compaction floor value", StoredRecord{Key: mvcc.CompactionFloorKey([]byte("db1/")), Value: []byte{0x01}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dst := newTestMVCCStateMachine(t)
			recs := append(append([]StoredRecord(nil), good...), tc.bad)
			var we *WriteError
			if err := dst.ImportStoredRecords(ctx, recs); !errors.As(err, &we) {
				t.Fatalf("ImportStoredRecords with a malformed %s = %v; want WriteError", tc.name, err)
			}
			requireNotImported(t, dst, []byte("db1/good"))
		})
	}
}

// TestMVCCStateMachine_ImportStoredRecordsRefusesARawOwnerRecordOfACarriedLease:
// an ownership record of a lease the import carries, stored raw rather
// than in a data, meta or revision-index form, has no name to rename to,
// so the import is refused and writes nothing.
func TestMVCCStateMachine_ImportStoredRecordsRefusesARawOwnerRecordOfACarriedLease(t *testing.T) {
	ctx := context.Background()
	src, _ := newTestMVCCWithLessor(t)
	res := applyMVCCEntries(t, src, []sm.Entry{{Index: 1, Cmd: mustEncode(protocol.EncodeLeaseGrant(300))}})
	id := int64(res[0].Value)
	applyMVCCEntries(t, src, []sm.Entry{mvccPutEntry(2, []byte("db1/a"), []byte("v1"), 0)})
	recs, err := src.StoredRecords(ctx, func(stored []byte) bool {
		return lease.IsTableKey(stored) || selectsPrefix("db1/")(stored)
	})
	if err != nil {
		t.Fatalf("StoredRecords: %v", err)
	}
	recs = append(recs, StoredRecord{Key: service.LeaseOwnerKey(testOwnerNS, id), Value: []byte("owner")})

	dst, _ := newTestMVCCWithLessor(t)
	var we *WriteError
	if err := dst.ImportStoredRecords(ctx, recs); !errors.As(err, &we) {
		t.Fatalf("ImportStoredRecords with a raw ownership record = %v; want WriteError", err)
	}
	requireNotImported(t, dst, []byte("db1/a"))
}

// TestMVCCStateMachine_ImportStoredRecordsRefusedWhileSealed: with the
// barrier's gate closed the import is refused before it writes anything.
func TestMVCCStateMachine_ImportStoredRecordsRefusedWhileSealed(t *testing.T) {
	ctx := context.Background()
	src := newTestMVCCStateMachine(t)
	applyMVCCEntries(t, src, []sm.Entry{mvccPutEntry(1, []byte("db1/a"), []byte("v1"), 0)})
	recs, err := src.StoredRecords(ctx, selectsPrefix("db1/"))
	if err != nil {
		t.Fatalf("StoredRecords: %v", err)
	}

	var gate quiesce.Gate
	dst := NewMVCCStateMachine(&pebble.Options{FS: &heldWALFS{FS: vfs.NewMem(), gate: &gate}})
	if _, err := dst.Open(ctx, "sm", nil); err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = dst.Close(context.Background()) }()
	gate.Close()
	err = dst.ImportStoredRecords(ctx, recs)
	gate.Reopen()
	var sealed *pebbleStorage.SealedError
	if !errors.As(err, &sealed) {
		t.Fatalf("ImportStoredRecords with the gate closed = %v; want a *SealedError", err)
	}
	requireNotImported(t, dst, []byte("db1/a"))
}

// TestStoredRecordsPin_RecordsHonoursContext: a pin taken under a live
// context still refuses to read under a cancelled one, and Close may be
// called again.
func TestStoredRecordsPin_RecordsHonoursContext(t *testing.T) {
	s := newTestMVCCStateMachine(t)
	applyMVCCEntries(t, s, []sm.Entry{mvccPutEntry(1, []byte("db1/a"), []byte("v1"), 0)})
	pin, err := s.PinStoredRecords(context.Background())
	if err != nil {
		t.Fatalf("PinStoredRecords: %v", err)
	}
	defer pin.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if recs, err := pin.Records(ctx, selectsPrefix("")); !errors.Is(err, context.Canceled) || recs != nil {
		t.Fatalf("Records under a cancelled context = %d records, %v; want none and context.Canceled", len(recs), err)
	}
	pin.Close()
}
