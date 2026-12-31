// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

//go:build !integration

package store

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// ---------------------------------------------------------------------------
// mvcc.go: handleBaseKVPut - base KV put via MVCC state machine
// ---------------------------------------------------------------------------

func TestMVCCHandleBaseKVPut_Success(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	// Use kv.EncodePut to produce a base KV command that routes through
	// handleBaseKVPut when processed by the MVCC state machine.
	cmd, err := kv.EncodePut([]byte("base-key"), []byte("base-value"))
	if err != nil {
		t.Fatalf("EncodePut: %v", err)
	}

	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	if err := s.Update(context.Background(), entries, results); err != nil {
		t.Fatalf("Update: %v", err)
	}

	// Result.Value should be the new revision (>0).
	if results[0].Value == 0 {
		t.Fatal("expected non-zero revision from base KV put")
	}

	// Verify the key can be read back via MVCC Get.
	val, err := s.Lookup(context.Background(), service.MVCCGetQuery{Key: []byte("base-key")})
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	kv := val.(*service.KeyValue)
	if !bytes.Equal(kv.Value, []byte("base-value")) {
		t.Fatalf("expected base-value, got %q", kv.Value)
	}
}

func TestMVCCHandleBaseKVPut_PayloadTooShort(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	// Build a minimal command: op byte 1 (kv.OpPut) + empty payload.
	cmd := []byte{kv.OpPut}

	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	err := s.Update(context.Background(), entries, results)
	if err == nil {
		t.Fatal("expected error for base KV put with empty payload")
	}
	var ice *protocol.InvalidCommandError
	if !errors.As(err, &ice) {
		t.Fatalf("expected *InvalidCommandError, got %T: %v", err, err)
	}
}

func TestMVCCHandleBaseKVPut_KeyLenExceedsPayload(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	// Op byte + 2-byte key length that claims 255 bytes, but no key data.
	cmd := []byte{kv.OpPut, 0xFF, 0x00}

	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	err := s.Update(context.Background(), entries, results)
	if err == nil {
		t.Fatal("expected error for base KV put with key length exceeding payload")
	}
	var ice *protocol.InvalidCommandError
	if !errors.As(err, &ice) {
		t.Fatalf("expected *InvalidCommandError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: handleBaseKVDelete - base KV delete via MVCC state machine
// ---------------------------------------------------------------------------

func TestMVCCHandleBaseKVDelete_Success(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	// Put a key first.
	putCmd, err := kv.EncodePut([]byte("del-key"), []byte("val"))
	if err != nil {
		t.Fatalf("EncodePut: %v", err)
	}
	entries := []sm.Entry{{Index: 1, Cmd: putCmd}}
	results := make([]sm.Result, 1)
	if err := s.Update(context.Background(), entries, results); err != nil {
		t.Fatalf("Update put: %v", err)
	}

	// Delete via base KV delete.
	delCmd, err := kv.EncodeDelete([]byte("del-key"))
	if err != nil {
		t.Fatalf("EncodeDelete: %v", err)
	}
	entries = []sm.Entry{{Index: 2, Cmd: delCmd}}
	results = make([]sm.Result, 1)
	if err := s.Update(context.Background(), entries, results); err != nil {
		t.Fatalf("Update delete: %v", err)
	}
	if results[0].Value == 0 {
		t.Fatal("expected non-zero revision from base KV delete")
	}

	// Verify key is deleted.
	_, err = s.Lookup(context.Background(), service.MVCCGetQuery{Key: []byte("del-key")})
	if err == nil {
		t.Fatal("expected error for deleted key")
	}
}

func TestMVCCHandleBaseKVDelete_PayloadTooShort(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	cmd := []byte{kv.OpDelete}

	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	err := s.Update(context.Background(), entries, results)
	if err == nil {
		t.Fatal("expected error for base KV delete with empty payload")
	}
	var ice *protocol.InvalidCommandError
	if !errors.As(err, &ice) {
		t.Fatalf("expected *InvalidCommandError, got %T: %v", err, err)
	}
}

func TestMVCCHandleBaseKVDelete_KeyLenExceedsPayload(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	cmd := []byte{kv.OpDelete, 0xFF, 0x00}

	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	err := s.Update(context.Background(), entries, results)
	if err == nil {
		t.Fatal("expected error for base KV delete with key length exceeding payload")
	}
	var ice *protocol.InvalidCommandError
	if !errors.As(err, &ice) {
		t.Fatalf("expected *InvalidCommandError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: handleBaseKVDelete with lessor detach
// ---------------------------------------------------------------------------

func TestMVCCHandleBaseKVDelete_WithLessorDetach(t *testing.T) {
	dir := t.TempDir()
	s := NewMVCCStateMachine(nil)
	lr := lease.NewLessor()
	s.SetLessor(lr)
	_, err := s.Open(context.Background(), dir, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		lr.Close()
		_ = s.Close(context.Background())
	})

	// Grant a lease.
	grantCmd := mustEncode(protocol.EncodeLeaseGrant(60))
	results := make([]sm.Result, 1)
	if err := s.Update(context.Background(), []sm.Entry{{Index: 1, Cmd: grantCmd}}, results); err != nil {
		t.Fatalf("Grant: %v", err)
	}
	leaseID := int64(results[0].Value)

	// Put key with lease via MVCC put.
	putE := mvccPutEntry(2, []byte("base-leased"), []byte("val"), leaseID)
	applyMVCCEntries(t, s, []sm.Entry{putE})

	if got := lr.LeaseOf([]byte("base-leased")); got != leaseID {
		t.Fatalf("lease of the key before the delete = %d, want %d", got, leaseID)
	}

	// Delete via base KV delete -- should detach from lease.
	delCmd, err := kv.EncodeDelete([]byte("base-leased"))
	if err != nil {
		t.Fatalf("EncodeDelete: %v", err)
	}
	delResults := make([]sm.Result, 1)
	if err := s.Update(context.Background(), []sm.Entry{{Index: 3, Cmd: delCmd}}, delResults); err != nil {
		t.Fatalf("Update delete: %v", err)
	}

	// Key should be deleted.
	_, err = s.Lookup(context.Background(), service.MVCCGetQuery{Key: []byte("base-leased")})
	if err == nil {
		t.Fatal("expected error for deleted key")
	}

	// The lease no longer holds the key.
	if got := lr.LeaseOf([]byte("base-leased")); got != lease.NoLease {
		t.Fatalf("lease of the deleted key = %d, want none", got)
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: handleBaseKVPut/Delete with watch hub notifications
// ---------------------------------------------------------------------------

func TestMVCCHandleBaseKVPut_WithWatchHub(t *testing.T) {
	dir := t.TempDir()
	s := NewMVCCStateMachine(nil)
	hub := watch.NewHub()
	s.SetWatchHub(hub)
	_, err := s.Open(context.Background(), dir, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		hub.Close()
		_ = s.Close(context.Background())
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, wErr := hub.Watch(ctx, "base-watch-put")
	if wErr != nil {
		t.Fatalf("Watch: %v", wErr)
	}
	defer func() { _ = w.Close() }()

	cmd, err := kv.EncodePut([]byte("base-watch-put"), []byte("val"))
	if err != nil {
		t.Fatalf("EncodePut: %v", err)
	}
	results := make([]sm.Result, 1)
	if err := s.Update(context.Background(), []sm.Entry{{Index: 1, Cmd: cmd}}, results); err != nil {
		t.Fatalf("Update: %v", err)
	}

	select {
	case resp := <-w.Events():
		if len(resp.Events) != 1 {
			t.Fatalf("expected 1 event, got %d", len(resp.Events))
		}
		if resp.Events[0].Type != watch.EventPut {
			t.Fatalf("expected EventPut, got %d", resp.Events[0].Type)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for the put event")
	}
}

func TestMVCCHandleBaseKVDelete_WithWatchHub(t *testing.T) {
	dir := t.TempDir()
	s := NewMVCCStateMachine(nil)
	hub := watch.NewHub()
	s.SetWatchHub(hub)
	_, err := s.Open(context.Background(), dir, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		hub.Close()
		_ = s.Close(context.Background())
	})

	// Put the key first.
	putCmd, err := kv.EncodePut([]byte("base-watch-del"), []byte("val"))
	if err != nil {
		t.Fatalf("EncodePut: %v", err)
	}
	results := make([]sm.Result, 1)
	if err := s.Update(context.Background(), []sm.Entry{{Index: 1, Cmd: putCmd}}, results); err != nil {
		t.Fatalf("Update put: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, err := hub.Watch(ctx, "base-watch-del")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}

	// Now delete it.
	delCmd, err := kv.EncodeDelete([]byte("base-watch-del"))
	if err != nil {
		t.Fatalf("EncodeDelete: %v", err)
	}
	delResults := make([]sm.Result, 1)
	if err := s.Update(context.Background(), []sm.Entry{{Index: 2, Cmd: delCmd}}, delResults); err != nil {
		t.Fatalf("Update delete: %v", err)
	}

	if delResults[0].Value == 0 {
		t.Fatal("expected non-zero revision from delete")
	}

	select {
	case resp := <-w.Events():
		if len(resp.Events) != 1 {
			t.Fatalf("expected 1 event, got %d", len(resp.Events))
		}
		if resp.Events[0].Type != watch.EventDelete {
			t.Fatalf("expected EventDelete, got %d", resp.Events[0].Type)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for the delete event")
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: updateIndexesForPut - secondary index updates on put
// ---------------------------------------------------------------------------

func TestMVCCUpdateIndexesForPut_WithIndex(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	// Create a secondary index on "name" field.
	createCmd := mustEncode(protocol.EncodeIndexCreateOpts("name_idx", "name", protocol.IndexCreateOptions{Unique: false, Sparse: false, Numeric: false}))
	applyMVCCEntries(t, s, []sm.Entry{indexCreateEntry(1, "name_idx", "name", false, false)})
	_ = createCmd

	// Put a key with a JSON value containing the indexed field.
	jsonVal := []byte(`{"name":"alice","age":30}`)
	putE := mvccPutEntry(2, []byte("user:1"), jsonVal, 0)
	applyMVCCEntries(t, s, []sm.Entry{putE})

	// Query the index -- "alice" should map to user:1's entity ID.
	result, err := s.Lookup(context.Background(), service.IndexQueryRequest{IndexName: "name_idx", Value: []byte("alice")})
	if err != nil {
		t.Fatalf("index Lookup: %v", err)
	}
	keys := result.([][]byte)
	if len(keys) == 0 {
		t.Fatal("expected at least one entity key for 'alice'")
	}
}

func TestMVCCUpdateIndexesForPut_OverwriteUpdatesIndex(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	createCmd := mustEncode(protocol.EncodeIndexCreateOpts("name_idx2", "name", protocol.IndexCreateOptions{Unique: false, Sparse: false, Numeric: false}))
	applyMVCCEntries(t, s, []sm.Entry{{Index: 1, Cmd: createCmd}})

	// Initial put.
	jsonVal1 := []byte(`{"name":"bob"}`)
	putE1 := mvccPutEntry(2, []byte("user:2"), jsonVal1, 0)
	applyMVCCEntries(t, s, []sm.Entry{putE1})

	// Overwrite with different name -- old entry should be removed.
	jsonVal2 := []byte(`{"name":"carol"}`)
	putE2 := mvccPutEntry(3, []byte("user:2"), jsonVal2, 0)
	applyMVCCEntries(t, s, []sm.Entry{putE2})

	// Old entry should be gone.
	result, err := s.Lookup(context.Background(), service.IndexQueryRequest{IndexName: "name_idx2", Value: []byte("bob")})
	if err != nil {
		t.Fatalf("index Lookup bob: %v", err)
	}
	keys := result.([][]byte)
	if len(keys) != 0 {
		t.Fatalf("expected 0 entities for 'bob' after overwrite, got %d", len(keys))
	}

	// New entry should exist.
	result, err = s.Lookup(context.Background(), service.IndexQueryRequest{IndexName: "name_idx2", Value: []byte("carol")})
	if err != nil {
		t.Fatalf("index Lookup carol: %v", err)
	}
	keys = result.([][]byte)
	if len(keys) == 0 {
		t.Fatal("expected at least one entity key for 'carol'")
	}
}

func TestMVCCUpdateIndexesForPut_NonJSONValueSkipped(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	createCmd := mustEncode(protocol.EncodeIndexCreateOpts("name_idx3", "name", protocol.IndexCreateOptions{Unique: false, Sparse: false, Numeric: false}))
	applyMVCCEntries(t, s, []sm.Entry{{Index: 1, Cmd: createCmd}})

	// Put a non-JSON value -- should silently skip index update.
	putE := mvccPutEntry(2, []byte("user:3"), []byte("not-json"), 0)
	applyMVCCEntries(t, s, []sm.Entry{putE})

	// No crash and no index entries.
	result, err := s.Lookup(context.Background(), service.IndexQueryRequest{IndexName: "name_idx3", Value: []byte("not-json")})
	if err != nil {
		t.Fatalf("index Lookup: %v", err)
	}
	keys := result.([][]byte)
	if len(keys) != 0 {
		t.Fatalf("expected 0 entities for non-JSON value, got %d", len(keys))
	}
}

func TestMVCCUpdateIndexesForPut_NoIndexes(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	// Put a key with JSON value but no indexes registered.
	// This exercises the early return path in updateIndexesForPut.
	jsonVal := []byte(`{"name":"dave"}`)
	putE := mvccPutEntry(1, []byte("user:4"), jsonVal, 0)
	applyMVCCEntries(t, s, []sm.Entry{putE})

	// Should succeed without error.
	val, err := s.Lookup(context.Background(), service.MVCCGetQuery{Key: []byte("user:4")})
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	kv := val.(*service.KeyValue)
	if !bytes.Equal(kv.Value, jsonVal) {
		t.Fatalf("expected %q, got %q", jsonVal, kv.Value)
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: removeIndexesForDelete - secondary index cleanup on delete
// ---------------------------------------------------------------------------

func TestMVCCRemoveIndexesForDelete_WithIndex(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	createCmd := mustEncode(protocol.EncodeIndexCreateOpts("name_idx_del", "name", protocol.IndexCreateOptions{Unique: false, Sparse: false, Numeric: false}))
	applyMVCCEntries(t, s, []sm.Entry{{Index: 1, Cmd: createCmd}})

	// Put a key with indexed JSON value.
	jsonVal := []byte(`{"name":"eve"}`)
	putE := mvccPutEntry(2, []byte("user:5"), jsonVal, 0)
	applyMVCCEntries(t, s, []sm.Entry{putE})

	// Verify index entry exists.
	result, err := s.Lookup(context.Background(), service.IndexQueryRequest{IndexName: "name_idx_del", Value: []byte("eve")})
	if err != nil {
		t.Fatalf("index Lookup: %v", err)
	}
	keys := result.([][]byte)
	if len(keys) == 0 {
		t.Fatal("expected index entry for 'eve' before delete")
	}

	// Delete the key -- should remove index entries.
	delE := mvccDeleteEntry(3, []byte("user:5"))
	applyMVCCEntries(t, s, []sm.Entry{delE})

	result, err = s.Lookup(context.Background(), service.IndexQueryRequest{IndexName: "name_idx_del", Value: []byte("eve")})
	if err != nil {
		t.Fatalf("index Lookup after delete: %v", err)
	}
	keys = result.([][]byte)
	if len(keys) != 0 {
		t.Fatalf("expected 0 entities for 'eve' after delete, got %d", len(keys))
	}
}

func TestMVCCRemoveIndexesForDelete_NonJSONPrevValue(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	createCmd := mustEncode(protocol.EncodeIndexCreateOpts("name_idx_nonjson", "name", protocol.IndexCreateOptions{Unique: false, Sparse: false, Numeric: false}))
	applyMVCCEntries(t, s, []sm.Entry{{Index: 1, Cmd: createCmd}})

	// Put a non-JSON value.
	putE := mvccPutEntry(2, []byte("user:nonjson"), []byte("not-json"), 0)
	applyMVCCEntries(t, s, []sm.Entry{putE})

	// Delete it -- removeIndexesForDelete should gracefully handle
	// non-JSON previous value.
	delE := mvccDeleteEntry(3, []byte("user:nonjson"))
	applyMVCCEntries(t, s, []sm.Entry{delE})

	// Should complete without error.
	_, err := s.Lookup(context.Background(), service.MVCCGetQuery{Key: []byte("user:nonjson")})
	if err == nil {
		t.Fatal("expected error for deleted key")
	}
}

func TestMVCCRemoveIndexesForDelete_NilPrevKv(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	createCmd := mustEncode(protocol.EncodeIndexCreateOpts("name_idx_nil", "name", protocol.IndexCreateOptions{Unique: false, Sparse: false, Numeric: false}))
	applyMVCCEntries(t, s, []sm.Entry{{Index: 1, Cmd: createCmd}})

	applyMVCCEntries(t, s, []sm.Entry{mvccPutEntry(2, []byte("user:6"), []byte(`{"name":"frank"}`), 0)})

	// Delete a key that never existed: there is no previous value to take out
	// of the index, and the entries of other keys stay.
	delE := mvccDeleteEntry(3, []byte("nonexistent"))
	applyMVCCEntries(t, s, []sm.Entry{delE})

	result, err := s.Lookup(context.Background(), service.IndexQueryRequest{IndexName: "name_idx_nil", Value: []byte("frank")})
	if err != nil {
		t.Fatalf("index Lookup: %v", err)
	}
	if keys := result.([][]byte); len(keys) != 1 {
		t.Fatalf("expected 1 entity for 'frank', got %d", len(keys))
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: handleBaseKVPut with index updates (via base KV protocol)
// ---------------------------------------------------------------------------

func TestMVCCHandleBaseKVPut_WithIndexUpdates(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	createCmd := mustEncode(protocol.EncodeIndexCreateOpts("base_idx", "status", protocol.IndexCreateOptions{Unique: false, Sparse: false, Numeric: false}))
	applyMVCCEntries(t, s, []sm.Entry{{Index: 1, Cmd: createCmd}})

	// Put via base KV with JSON value.
	jsonVal := []byte(`{"status":"active"}`)
	putCmd, err := kv.EncodePut([]byte("item:1"), jsonVal)
	if err != nil {
		t.Fatalf("EncodePut: %v", err)
	}
	results := make([]sm.Result, 1)
	if err := s.Update(context.Background(), []sm.Entry{{Index: 2, Cmd: putCmd}}, results); err != nil {
		t.Fatalf("Update: %v", err)
	}

	result, err := s.Lookup(context.Background(), service.IndexQueryRequest{IndexName: "base_idx", Value: []byte("active")})
	if err != nil {
		t.Fatalf("index Lookup: %v", err)
	}
	keys := result.([][]byte)
	if len(keys) == 0 {
		t.Fatal("expected index entry for 'active' via base KV put")
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: handleBaseKVDelete with index removal (via base KV protocol)
// ---------------------------------------------------------------------------

func TestMVCCHandleBaseKVDelete_WithIndexRemoval(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	createCmd := mustEncode(protocol.EncodeIndexCreateOpts("del_idx", "color", protocol.IndexCreateOptions{Unique: false, Sparse: false, Numeric: false}))
	applyMVCCEntries(t, s, []sm.Entry{{Index: 1, Cmd: createCmd}})

	// Put via MVCC put.
	jsonVal := []byte(`{"color":"red"}`)
	putE := mvccPutEntry(2, []byte("item:2"), jsonVal, 0)
	applyMVCCEntries(t, s, []sm.Entry{putE})

	// Delete via base KV.
	delCmd, err := kv.EncodeDelete([]byte("item:2"))
	if err != nil {
		t.Fatalf("EncodeDelete: %v", err)
	}
	results := make([]sm.Result, 1)
	if err := s.Update(context.Background(), []sm.Entry{{Index: 3, Cmd: delCmd}}, results); err != nil {
		t.Fatalf("Update: %v", err)
	}

	result, err := s.Lookup(context.Background(), service.IndexQueryRequest{IndexName: "del_idx", Value: []byte("red")})
	if err != nil {
		t.Fatalf("index Lookup: %v", err)
	}
	keys := result.([][]byte)
	if len(keys) != 0 {
		t.Fatalf("expected 0 entities for 'red' after delete, got %d", len(keys))
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: lookupPrefix with __sys: prefix (skip filter path)
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_LookupPrefixSysKeys(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	applyMVCCEntries(t, s, []sm.Entry{
		mvccPutEntry(1, []byte("__sys:role:admin"), []byte("admin-data"), 0),
		mvccPutEntry(2, []byte("__sys:role:viewer"), []byte("viewer-data"), 0),
		mvccPutEntry(3, []byte("user:key1"), []byte("val1"), 0),
	})

	// Query with __sys: prefix should skip the internal key filter
	// and return system keys.
	result, err := s.Lookup(context.Background(), &statemachine.PrefixQuery{
		Prefix: []byte("__sys:role:"),
	})
	if err != nil {
		t.Fatalf("Lookup prefix: %v", err)
	}
	m := result.(map[string][]byte)

	if _, ok := m["__sys:role:admin"]; !ok {
		t.Fatal("expected __sys:role:admin to be present")
	}
	if _, ok := m["__sys:role:viewer"]; !ok {
		t.Fatal("expected __sys:role:viewer to be present")
	}
	if _, ok := m["user:key1"]; ok {
		t.Fatal("user:key1 should not match __sys:role: prefix")
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: lookupPrefix with limit
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_LookupPrefixWithLimit(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	applyMVCCEntries(t, s, []sm.Entry{
		mvccPutEntry(1, []byte("app:a"), []byte("1"), 0),
		mvccPutEntry(2, []byte("app:b"), []byte("2"), 0),
		mvccPutEntry(3, []byte("app:c"), []byte("3"), 0),
	})

	result, err := s.Lookup(context.Background(), &statemachine.PrefixQuery{
		Prefix: []byte("app:"),
		Limit:  2,
	})
	if err != nil {
		t.Fatalf("Lookup prefix with limit: %v", err)
	}
	m := result.(map[string][]byte)
	if len(m) != 2 || !bytes.Equal(m["app:a"], []byte("1")) || !bytes.Equal(m["app:b"], []byte("2")) {
		t.Fatalf("got %q, want the first two keys of the prefix", m)
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: lookupPrefix with empty prefix (all user keys)
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_LookupPrefixEmptyReturnsUserKeys(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	applyMVCCEntries(t, s, []sm.Entry{
		mvccPutEntry(1, []byte("key1"), []byte("val1"), 0),
		mvccPutEntry(2, []byte("key2"), []byte("val2"), 0),
	})

	result, err := s.Lookup(context.Background(), &statemachine.PrefixQuery{
		Prefix: []byte(""),
	})
	if err != nil {
		t.Fatalf("Lookup prefix empty: %v", err)
	}
	m := result.(map[string][]byte)
	if len(m) < 2 {
		t.Fatalf("expected at least 2 results, got %d", len(m))
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: Lookup with unsupported query type
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_LookupUnsupportedQueryType_IntType(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	_, err := s.Lookup(context.Background(), 12345)
	if err == nil {
		t.Fatal("expected error for unsupported query type")
	}
	var iqe *engine.InvalidQueryError
	if !errors.As(err, &iqe) {
		t.Fatalf("expected *engine.InvalidQueryError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: Lookup with MVCCRevisionQuery
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_LookupRevisionQuery_AfterPut(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	applyMVCCEntries(t, s, []sm.Entry{
		mvccPutEntry(1, []byte("rev-key"), []byte("val"), 0),
	})

	result, err := s.Lookup(context.Background(), service.MVCCRevisionQuery{})
	if err != nil {
		t.Fatalf("Lookup revision: %v", err)
	}
	rev := result.(int64)
	if rev <= 0 {
		t.Fatalf("expected positive revision, got %d", rev)
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: Lookup with string query
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_LookupStringQuery(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	applyMVCCEntries(t, s, []sm.Entry{
		mvccPutEntry(1, []byte("str-key"), []byte("str-val"), 0),
	})

	result, err := s.Lookup(context.Background(), "str-key")
	if err != nil {
		t.Fatalf("Lookup string: %v", err)
	}
	if !bytes.Equal(result.([]byte), []byte("str-val")) {
		t.Fatalf("expected str-val, got %q", result)
	}
}

func TestMVCCStateMachine_LookupStringQueryNotFound(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	result, err := s.Lookup(context.Background(), "missing")
	if err != nil {
		t.Fatalf("Lookup string not found should return nil, nil: %v", err)
	}
	if result != nil {
		t.Fatalf("expected nil for missing key, got %v", result)
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: Lookup with []byte query for nonexistent key
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_LookupBytesQueryNotFound(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	result, err := s.Lookup(context.Background(), []byte("missing-bytes"))
	if err != nil {
		t.Fatalf("Lookup bytes not found should return nil, nil: %v", err)
	}
	if result != nil {
		t.Fatalf("expected nil for missing key, got %v", result)
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: handleMVCCCompact with invalid payload
// ---------------------------------------------------------------------------

func TestMVCCHandleMVCCCompact_InvalidPayload(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	cmd := []byte{protocol.OpMVCCCompactPrefix} // empty payload
	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	err := s.Update(context.Background(), entries, results)
	if err == nil {
		t.Fatal("expected error for invalid compact payload")
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: handleTransaction with failure ops
// ---------------------------------------------------------------------------

func TestMVCCHandleTransaction_FailureOpsExecuted(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	// Put a key with value "hello".
	putE := mvccPutEntry(1, []byte("txn-fail-key"), []byte("hello"), 0)
	applyMVCCEntries(t, s, []sm.Entry{putE})

	// Compare value == "wrong" (will fail) -> failure ops should execute.
	compare := mustEncode(protocol.EncodeCompare(
		[]byte("txn-fail-key"),
		3, // CompareValue
		0, // Equal
		[]byte("wrong"),
		0, 0, 0,
	))
	failOp := mustEncode(protocol.EncodeOp(protocol.OpMVCCPut, []byte("fail-result"), []byte("failed"), nil, 0))
	cmd := mustEncode(protocol.EncodeTransaction([][]byte{compare}, nil, [][]byte{failOp}))
	results := make([]sm.Result, 1)
	if err := s.Update(context.Background(), []sm.Entry{{Index: 2, Cmd: cmd}}, results); err != nil {
		t.Fatalf("Update: %v", err)
	}

	// succeeded flag should be 0.
	if len(results[0].Data) == 0 || results[0].Data[0] != 0 {
		t.Fatal("expected transaction to fail (succeeded=0)")
	}

	// Verify failure op was applied.
	val, err := s.Lookup(context.Background(), service.MVCCGetQuery{Key: []byte("fail-result")})
	if err != nil {
		t.Fatalf("Lookup fail-result: %v", err)
	}
	kv := val.(*service.KeyValue)
	if !bytes.Equal(kv.Value, []byte("failed")) {
		t.Fatalf("expected 'failed', got %q", kv.Value)
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: handleBatch with invalid payload
// ---------------------------------------------------------------------------

func TestMVCCHandleBatch_InvalidPayload(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	cmd := []byte{protocol.OpBatch} // empty payload
	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	err := s.Update(context.Background(), entries, results)
	if err == nil {
		t.Fatal("expected error for invalid batch payload")
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: handleBatch with unknown op type
// ---------------------------------------------------------------------------

func TestMVCCHandleBatch_UnknownOpType(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	unknownOp := mustEncode(protocol.EncodeOp(0x99, []byte("k"), []byte("v"), nil, 0))
	batchCmd := mustEncode(protocol.EncodeBatch([][]byte{unknownOp}))
	entries := []sm.Entry{{Index: 1, Cmd: batchCmd}}
	results := make([]sm.Result, 1)

	// Refused in the result payload, not returned to Raft: an opcode with no
	// handler says nothing about the health of the storage underneath, and
	// returning it would halt the shard.
	assertRefusedNotHalted(t, s.Update(context.Background(), entries, results),
		results[0], "unknown op code")
}

// ---------------------------------------------------------------------------
// mvcc.go: handleTransaction with unknown op in success ops
// ---------------------------------------------------------------------------

func TestMVCCHandleTransaction_UnknownOpInSuccessOps(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	putE := mvccPutEntry(1, []byte("txn-unk-key"), []byte("val"), 0)
	applyMVCCEntries(t, s, []sm.Entry{putE})

	// Compare value == "val" (succeeds), but success op has unknown type.
	compare := mustEncode(protocol.EncodeCompare(
		[]byte("txn-unk-key"),
		3, // CompareValue
		0, // Equal
		[]byte("val"),
		0, 0, 0,
	))
	unknownOp := mustEncode(protocol.EncodeOp(0x99, []byte("k"), nil, nil, 0))
	cmd := mustEncode(protocol.EncodeTransaction([][]byte{compare}, [][]byte{unknownOp}, nil))
	entries := []sm.Entry{{Index: 2, Cmd: cmd}}
	results := make([]sm.Result, 1)

	assertRefusedNotHalted(t, s.Update(context.Background(), entries, results),
		results[0], "unknown op code")
}

// ---------------------------------------------------------------------------
// mvcc.go: Update with unknown op code
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_UpdateUnknownOpCode(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	// Use an op code not in the handler map.
	cmd := []byte{0xFE, 0x00}
	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)

	assertRefusedNotHalted(t, s.Update(context.Background(), entries, results),
		results[0], "unknown op code")
}

// ---------------------------------------------------------------------------
// MVCCStateMachine: pebbleHandleTSWrite/WriteBatch/WritePoint/etc. error paths
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_TSWrite_EmptyPayload(t *testing.T) {
	s := NewMVCCStateMachine(nil)
	s.enableTimeSeries = true
	dir := t.TempDir()
	if _, err := s.Open(context.Background(), dir, nil); err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	cmd := []byte{protocol.OpTSWrite} // empty payload
	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	err := s.Update(context.Background(), entries, results)
	if err == nil {
		t.Fatal("expected error for invalid MVCC TSWrite empty payload")
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: handleMVCCDelete with lessor detach key path
// ---------------------------------------------------------------------------

func TestMVCCHandleMVCCDelete_WithLessorDetach(t *testing.T) {
	dir := t.TempDir()
	s := NewMVCCStateMachine(nil)
	lr := lease.NewLessor()
	s.SetLessor(lr)
	_, err := s.Open(context.Background(), dir, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		lr.Close()
		_ = s.Close(context.Background())
	})

	// Grant a lease.
	grantCmd := mustEncode(protocol.EncodeLeaseGrant(60))
	results := make([]sm.Result, 1)
	entries := []sm.Entry{{Index: 1, Cmd: grantCmd}}
	if err := s.Update(context.Background(), entries, results); err != nil {
		t.Fatalf("Grant: %v", err)
	}
	leaseID := int64(results[0].Value)

	// Put key with lease attached.
	putEntry := mvccPutEntry(2, []byte("leased-del"), []byte("val"), leaseID)
	applyMVCCEntries(t, s, []sm.Entry{putEntry})

	if got := lr.LeaseOf([]byte("leased-del")); got != leaseID {
		t.Fatalf("lease of the key before the delete = %d, want %d", got, leaseID)
	}

	// Delete the key - should detach from lease.
	delEntry := mvccDeleteEntry(3, []byte("leased-del"))
	applyMVCCEntries(t, s, []sm.Entry{delEntry})

	// Key should be deleted.
	_, err = s.Lookup(context.Background(), service.MVCCGetQuery{Key: []byte("leased-del")})
	if err == nil {
		t.Fatal("expected error for deleted key")
	}

	// The lease no longer holds the key.
	if got := lr.LeaseOf([]byte("leased-del")); got != lease.NoLease {
		t.Fatalf("lease of the deleted key = %d, want none", got)
	}
}

func TestMVCCHandleMVCCDelete_WithLessorNoLeaseOnKey(t *testing.T) {
	dir := t.TempDir()
	s := NewMVCCStateMachine(nil)
	lr := lease.NewLessor()
	s.SetLessor(lr)
	_, err := s.Open(context.Background(), dir, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		lr.Close()
		_ = s.Close(context.Background())
	})

	// Put key without lease.
	putE := mvccPutEntry(1, []byte("no-lease-del"), []byte("val"), 0)
	applyMVCCEntries(t, s, []sm.Entry{putE})

	// Delete - no lease to detach, should still work.
	delE := mvccDeleteEntry(2, []byte("no-lease-del"))
	applyMVCCEntries(t, s, []sm.Entry{delE})

	_, err = s.Lookup(context.Background(), service.MVCCGetQuery{Key: []byte("no-lease-del")})
	if err == nil {
		t.Fatal("expected error for deleted key")
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: handleMVCCPut with lessor attachment
// ---------------------------------------------------------------------------

func TestMVCCHandleMVCCPut_WithLessorAttach(t *testing.T) {
	dir := t.TempDir()
	s := NewMVCCStateMachine(nil)
	lr := lease.NewLessor()
	s.SetLessor(lr)
	_, err := s.Open(context.Background(), dir, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		lr.Close()
		_ = s.Close(context.Background())
	})

	// Grant a lease.
	grantCmd := mustEncode(protocol.EncodeLeaseGrant(60))
	results := make([]sm.Result, 1)
	if err := s.Update(context.Background(), []sm.Entry{{Index: 1, Cmd: grantCmd}}, results); err != nil {
		t.Fatalf("Grant: %v", err)
	}
	leaseID := int64(results[0].Value)

	// Put with lease.
	putE := mvccPutEntry(2, []byte("mvcc-leased"), []byte("val"), leaseID)
	applyMVCCEntries(t, s, []sm.Entry{putE})

	// Verify the key is attached to the lease by revoking.
	revokeCmd := mustEncode(protocol.EncodeLeaseRevoke(leaseID))
	rResults := make([]sm.Result, 1)
	if err := s.Update(context.Background(), []sm.Entry{{Index: 3, Cmd: revokeCmd}}, rResults); err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	if rResults[0].Value != 1 {
		t.Fatalf("expected 1 revoked key, got %d", rResults[0].Value)
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: Lookup - Lease queries with lessor
// ---------------------------------------------------------------------------

func TestMVCCLookup_LeaseTimeToLiveFound(t *testing.T) {
	dir := t.TempDir()
	s := NewMVCCStateMachine(nil)
	lr := lease.NewLessor()
	s.SetLessor(lr)
	_, err := s.Open(context.Background(), dir, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		lr.Close()
		_ = s.Close(context.Background())
	})

	grantCmd := mustEncode(protocol.EncodeLeaseGrant(30))
	results := make([]sm.Result, 1)
	if err := s.Update(context.Background(), []sm.Entry{{Index: 1, Cmd: grantCmd}}, results); err != nil {
		t.Fatalf("Grant: %v", err)
	}
	leaseID := int64(results[0].Value)

	result, err := s.Lookup(context.Background(), service.LeaseTimeToLiveQuery{ID: leaseID})
	if err != nil {
		t.Fatalf("Lookup LeaseTimeToLiveQuery: %v", err)
	}
	l := result.(*service.Lease)
	if l.ID != leaseID {
		t.Fatalf("expected lease ID %d, got %d", leaseID, l.ID)
	}
}

func TestMVCCLookup_LeaseKeepAlive(t *testing.T) {
	s := NewMVCCStateMachine(nil)
	lr := lease.NewLessor()
	s.SetLessor(lr)
	if _, err := s.Open(context.Background(), t.TempDir(), nil); err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		lr.Close()
		_ = s.Close(context.Background())
	})

	results := make([]sm.Result, 1)
	grant := []sm.Entry{{Index: 1, Cmd: mustEncode(protocol.EncodeLeaseGrant(30))}}
	if err := s.Update(context.Background(), grant, results); err != nil {
		t.Fatalf("Grant: %v", err)
	}
	leaseID := int64(results[0].Value)

	var np *lease.NotPrimaryError
	if _, err := s.Lookup(context.Background(), service.LeaseKeepAliveQuery{ID: leaseID}); !errors.As(err, &np) {
		t.Fatalf("Lookup before RunExpiry error = %v, want *lease.NotPrimaryError", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		lr.RunExpiry(ctx, time.Hour, func() bool { return true },
			func(context.Context, int64) error { return nil }, nil)
	}()
	defer func() { cancel(); <-done }()

	var got any
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var err error
		got, err = s.Lookup(context.Background(), service.LeaseKeepAliveQuery{ID: leaseID})
		assert.NoError(c, err)
	}, 5*time.Second, time.Millisecond, "Lookup never renewed")
	if l := got.(*service.Lease); l.ID != leaseID {
		t.Fatalf("lease ID = %d, want %d", l.ID, leaseID)
	}

	var lnf *service.LeaseNotFoundError
	if _, err := s.Lookup(context.Background(), service.LeaseKeepAliveQuery{ID: leaseID + 99}); !errors.As(err, &lnf) {
		t.Fatalf("unknown lease error = %v, want *service.LeaseNotFoundError", err)
	}
}

func TestMVCCLookup_LeaseKeepAliveWithoutLessor(t *testing.T) {
	s := NewMVCCStateMachine(nil)
	if _, err := s.Open(context.Background(), t.TempDir(), nil); err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	var iq *engine.InvalidQueryError
	if _, err := s.Lookup(context.Background(), service.LeaseKeepAliveQuery{ID: 1}); !errors.As(err, &iq) {
		t.Fatalf("error = %v, want *engine.InvalidQueryError", err)
	}
}

func TestMVCCLookup_LeaseTimeToLiveNotFound(t *testing.T) {
	dir := t.TempDir()
	s := NewMVCCStateMachine(nil)
	lr := lease.NewLessor()
	s.SetLessor(lr)
	_, err := s.Open(context.Background(), dir, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		lr.Close()
		_ = s.Close(context.Background())
	})

	_, err = s.Lookup(context.Background(), service.LeaseTimeToLiveQuery{ID: 99999})
	if err == nil {
		t.Fatal("expected error for nonexistent lease")
	}
	var lnf *service.LeaseNotFoundError
	if !errors.As(err, &lnf) {
		t.Fatalf("expected *service.LeaseNotFoundError, got %T: %v", err, err)
	}
}

func TestMVCCLookup_LeasesWithLessor(t *testing.T) {
	dir := t.TempDir()
	s := NewMVCCStateMachine(nil)
	lr := lease.NewLessor()
	s.SetLessor(lr)
	_, err := s.Open(context.Background(), dir, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		lr.Close()
		_ = s.Close(context.Background())
	})

	grantCmd := mustEncode(protocol.EncodeLeaseGrant(10))
	results := make([]sm.Result, 1)
	if err := s.Update(context.Background(), []sm.Entry{{Index: 1, Cmd: grantCmd}}, results); err != nil {
		t.Fatalf("Grant: %v", err)
	}

	result, err := s.Lookup(context.Background(), service.LeasesQuery{})
	if err != nil {
		t.Fatalf("Lookup LeasesQuery: %v", err)
	}
	leases := result.([]*service.Lease)
	if len(leases) != 1 {
		t.Fatalf("expected 1 lease, got %d", len(leases))
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: Lookup - Index queries
// ---------------------------------------------------------------------------

func TestMVCCLookup_IndexQueryNotFound(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	_, err := s.Lookup(context.Background(), service.IndexQueryRequest{
		IndexName: "missing",
		Value:     []byte("test"),
	})
	if err == nil {
		t.Fatal("expected error for nonexistent index")
	}
}

func TestMVCCLookup_IndexScanNotFound(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	_, err := s.Lookup(context.Background(), service.IndexScanRequest{
		IndexName: "missing",
		Start:     []byte("a"),
		End:       []byte("z"),
	})
	if err == nil {
		t.Fatal("expected error for nonexistent index scan")
	}
}

func TestMVCCLookup_IndexListEmpty(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	result, err := s.Lookup(context.Background(), service.IndexListRequest{})
	if err != nil {
		t.Fatalf("Lookup IndexListRequest: %v", err)
	}
	names := result.([]string)
	if len(names) != 0 {
		t.Fatalf("expected empty index list, got %v", names)
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: Lookup - TS queries no storage
// ---------------------------------------------------------------------------

func TestMVCCLookup_TSQueryNoStorage(t *testing.T) {
	s := newTestMVCCStateMachine(t)
	_, err := s.Lookup(context.Background(), service.TSQueryRequest{
		Metric: "m",
		Start:  time.Now(),
		End:    time.Now(),
	})
	if err == nil {
		t.Fatal("expected error when TS not configured")
	}
}

func TestMVCCLookup_TSAggregateNoStorage(t *testing.T) {
	s := newTestMVCCStateMachine(t)
	_, err := s.Lookup(context.Background(), service.TSAggregateRequest{
		Metric:   "m",
		Start:    time.Now(),
		End:      time.Now(),
		Func:     1,
		Interval: time.Second,
	})
	if err == nil {
		t.Fatal("expected error when TS not configured")
	}
}

func TestMVCCLookup_TSRichQueryNoStorage(t *testing.T) {
	s := newTestMVCCStateMachine(t)
	_, err := s.Lookup(context.Background(), service.TSRichQueryRequest{})
	if err == nil {
		t.Fatal("expected error when TS not configured")
	}
}

func TestMVCCLookup_TSGetRetentionNoStorage(t *testing.T) {
	s := newTestMVCCStateMachine(t)
	_, err := s.Lookup(context.Background(), service.TSGetRetentionRequest{Metric: "m"})
	if err == nil {
		t.Fatal("expected error when TS not configured")
	}
}

func TestMVCCLookup_TSListMetricsNoStorage(t *testing.T) {
	s := newTestMVCCStateMachine(t)
	_, err := s.Lookup(context.Background(), service.TSListMetricsRequest{Prefix: "", Limit: 10})
	if err == nil {
		t.Fatal("expected error when TS not configured")
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: Accessor methods
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_LessorNil(t *testing.T) {
	s := NewMVCCStateMachine(nil)
	if s.Lessor() != nil {
		t.Fatal("expected nil lessor")
	}
}

func TestMVCCStateMachine_TimeSeriesNil(t *testing.T) {
	s := NewMVCCStateMachine(nil)
	if s.TimeSeries() != nil {
		t.Fatal("expected nil time series")
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: executeDecodedOpWithNotify - Put path with lessor
// ---------------------------------------------------------------------------

func TestMVCCExecuteDecodedOpWithNotify_PutWithLessor(t *testing.T) {
	dir := t.TempDir()
	s := NewMVCCStateMachine(nil)
	lr := lease.NewLessor()
	hub := watch.NewHub()
	s.SetLessor(lr)
	s.SetWatchHub(hub)
	_, err := s.Open(context.Background(), dir, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		hub.Close()
		lr.Close()
		_ = s.Close(context.Background())
	})

	// Grant a lease.
	grantCmd := mustEncode(protocol.EncodeLeaseGrant(60))
	results := make([]sm.Result, 1)
	if err := s.Update(context.Background(), []sm.Entry{{Index: 1, Cmd: grantCmd}}, results); err != nil {
		t.Fatalf("Grant: %v", err)
	}
	leaseID := int64(results[0].Value)

	// Batch put with lease -> exercises executeDecodedOpWithNotify Put path with lessor.
	putOp := mustEncode(protocol.EncodeOp(protocol.OpMVCCPut, []byte("batch-lease"), []byte("val"), nil, leaseID))
	batchCmd := mustEncode(protocol.EncodeBatch([][]byte{putOp}))
	batchResults := make([]sm.Result, 1)
	if err := s.Update(context.Background(), []sm.Entry{{Index: 2, Cmd: batchCmd}}, batchResults); err != nil {
		t.Fatalf("Update batch: %v", err)
	}

	// Verify key.
	val, err := s.Lookup(context.Background(), service.MVCCGetQuery{Key: []byte("batch-lease")})
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	kv := val.(*service.KeyValue)
	if kv.LeaseID != leaseID {
		t.Fatalf("expected leaseID %d, got %d", leaseID, kv.LeaseID)
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: executeDecodedOpWithNotify - Delete path with lessor
// ---------------------------------------------------------------------------

func TestMVCCExecuteDecodedOpWithNotify_DeleteWithLessor(t *testing.T) {
	dir := t.TempDir()
	s := NewMVCCStateMachine(nil)
	lr := lease.NewLessor()
	s.SetLessor(lr)
	_, err := s.Open(context.Background(), dir, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		lr.Close()
		_ = s.Close(context.Background())
	})

	// Grant and put with lease.
	grantCmd := mustEncode(protocol.EncodeLeaseGrant(60))
	results := make([]sm.Result, 1)
	if err := s.Update(context.Background(), []sm.Entry{{Index: 1, Cmd: grantCmd}}, results); err != nil {
		t.Fatalf("Grant: %v", err)
	}
	leaseID := int64(results[0].Value)

	putE := mvccPutEntry(2, []byte("batch-del-lease"), []byte("val"), leaseID)
	applyMVCCEntries(t, s, []sm.Entry{putE})

	if got := lr.LeaseOf([]byte("batch-del-lease")); got != leaseID {
		t.Fatalf("lease of the key before the delete = %d, want %d", got, leaseID)
	}

	// Batch delete -> exercises executeDecodedOpWithNotify Delete path with lessor.
	delOp := mustEncode(protocol.EncodeOp(protocol.OpMVCCDelete, []byte("batch-del-lease"), nil, nil, 0))
	batchCmd := mustEncode(protocol.EncodeBatch([][]byte{delOp}))
	batchResults := make([]sm.Result, 1)
	if err := s.Update(context.Background(), []sm.Entry{{Index: 3, Cmd: batchCmd}}, batchResults); err != nil {
		t.Fatalf("Update batch delete: %v", err)
	}

	// Key should be gone.
	_, err = s.Lookup(context.Background(), service.MVCCGetQuery{Key: []byte("batch-del-lease")})
	if err == nil {
		t.Fatal("expected error for deleted key")
	}

	// The lease no longer holds the key.
	if got := lr.LeaseOf([]byte("batch-del-lease")); got != lease.NoLease {
		t.Fatalf("lease of the deleted key = %d, want none", got)
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: handleMVCCCompact error path (revision 0)
// ---------------------------------------------------------------------------

func TestMVCCHandleMVCCCompact_RevisionZero(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	first := applyMVCCEntries(t, s, []sm.Entry{mvccPutEntry(1, []byte("k"), []byte("v1"), 0)})
	applyMVCCEntries(t, s, []sm.Entry{mvccPutEntry(2, []byte("k"), []byte("v2"), 0)})

	// Compacting at revision 0 succeeds and removes no version.
	compactCmd := mustEncode(protocol.EncodeMVCCCompactPrefix(nil, 0))
	entries := []sm.Entry{{Index: 3, Cmd: compactCmd}}
	results := make([]sm.Result, 1)
	err := s.Update(context.Background(), entries, results)
	if err != nil {
		t.Fatalf("Compact at revision 0: %v", err)
	}
	val, err := s.Lookup(context.Background(), service.MVCCRangeQuery{
		Start: []byte("k"), End: []byte("l"), Revision: int64(first[0].Value),
	})
	if err != nil {
		t.Fatalf("Lookup at the first revision: %v", err)
	}
	if kvs := val.(*service.MVCCRangeResult).KeyValues; len(kvs) != 1 || !bytes.Equal(kvs[0].Value, []byte("v1")) {
		t.Fatalf("first version after the compaction = %+v, want v1", kvs)
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: handleLeaseGrant/Revoke/KeepAlive - invalid payloads
// ---------------------------------------------------------------------------

func TestMVCCHandleLeaseGrant_InvalidPayload(t *testing.T) {
	dir := t.TempDir()
	s := NewMVCCStateMachine(nil)
	lr := lease.NewLessor()
	s.SetLessor(lr)
	_, err := s.Open(context.Background(), dir, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		lr.Close()
		_ = s.Close(context.Background())
	})

	cmd := []byte{protocol.OpLeaseGrant} // empty payload
	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	err = s.Update(context.Background(), entries, results)
	if err == nil {
		t.Fatal("expected error for invalid lease grant payload")
	}
}

func TestMVCCHandleLeaseRevoke_InvalidPayload(t *testing.T) {
	dir := t.TempDir()
	s := NewMVCCStateMachine(nil)
	lr := lease.NewLessor()
	s.SetLessor(lr)
	_, err := s.Open(context.Background(), dir, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		lr.Close()
		_ = s.Close(context.Background())
	})

	cmd := []byte{protocol.OpLeaseRevoke} // empty payload
	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	err = s.Update(context.Background(), entries, results)
	if err == nil {
		t.Fatal("expected error for invalid lease revoke payload")
	}
}

func TestMVCCHandleLeaseKeepAlive_InvalidPayload(t *testing.T) {
	dir := t.TempDir()
	s := NewMVCCStateMachine(nil)
	lr := lease.NewLessor()
	s.SetLessor(lr)
	_, err := s.Open(context.Background(), dir, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		lr.Close()
		_ = s.Close(context.Background())
	})

	cmd := []byte{protocol.OpLeaseKeepAlive} // empty payload
	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	err = s.Update(context.Background(), entries, results)
	if err == nil {
		t.Fatal("expected error for invalid lease keep-alive payload")
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: MVCCRangeQuery with CountOnly and KeysOnly options
// ---------------------------------------------------------------------------

func TestMVCCLookup_RangeQueryWithCountOnly(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	applyMVCCEntries(t, s, []sm.Entry{
		mvccPutEntry(1, []byte("a"), []byte("1"), 0),
		mvccPutEntry(2, []byte("b"), []byte("2"), 0),
		mvccPutEntry(3, []byte("c"), []byte("3"), 0),
	})

	val, err := s.Lookup(context.Background(), service.MVCCRangeQuery{
		Start:     []byte("a"),
		End:       []byte("d"),
		CountOnly: true,
	})
	if err != nil {
		t.Fatalf("Lookup range: %v", err)
	}
	rr := val.(*service.MVCCRangeResult)
	if rr.Count != 3 || len(rr.KeyValues) != 0 {
		t.Fatalf("count = %d with %d key-values, want 3 and none", rr.Count, len(rr.KeyValues))
	}
}

func TestMVCCLookup_RangeQueryWithKeysOnly(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	applyMVCCEntries(t, s, []sm.Entry{
		mvccPutEntry(1, []byte("a"), []byte("1"), 0),
		mvccPutEntry(2, []byte("b"), []byte("2"), 0),
	})

	val, err := s.Lookup(context.Background(), service.MVCCRangeQuery{
		Start:    []byte("a"),
		End:      []byte("c"),
		KeysOnly: true,
	})
	if err != nil {
		t.Fatalf("Lookup range: %v", err)
	}
	rr := val.(*service.MVCCRangeResult)
	if len(rr.KeyValues) != 2 {
		t.Fatalf("expected 2 key-values, got %d", len(rr.KeyValues))
	}
	for _, kv := range rr.KeyValues {
		if len(kv.Value) > 0 {
			t.Fatalf("expected empty values with KeysOnly, got %q", kv.Value)
		}
	}
}

func TestMVCCLookup_RangeQueryWithRevision(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	first := applyMVCCEntries(t, s, []sm.Entry{
		mvccPutEntry(1, []byte("a"), []byte("v1"), 0),
	})
	applyMVCCEntries(t, s, []sm.Entry{
		mvccPutEntry(2, []byte("a"), []byte("v2"), 0),
	})

	val, err := s.Lookup(context.Background(), service.MVCCRangeQuery{
		Start:    []byte("a"),
		End:      []byte("b"),
		Revision: int64(first[0].Value),
	})
	if err != nil {
		t.Fatalf("Lookup range at revision: %v", err)
	}
	rr := val.(*service.MVCCRangeResult)
	if len(rr.KeyValues) != 1 {
		t.Fatalf("expected 1 key-value, got %d", len(rr.KeyValues))
	}
	if got := rr.KeyValues[0].Value; !bytes.Equal(got, []byte("v1")) {
		t.Fatalf("value at the first revision = %q, want v1", got)
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: Update with watch hub delivering notifications
// ---------------------------------------------------------------------------

func TestMVCCUpdate_WatchPutNotification(t *testing.T) {
	dir := t.TempDir()
	s := NewMVCCStateMachine(nil)
	hub := watch.NewHub()
	s.SetWatchHub(hub)
	_, err := s.Open(context.Background(), dir, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		hub.Close()
		_ = s.Close(context.Background())
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, err := hub.Watch(ctx, "mvcc-watch")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = w.Close() }()

	putE := mvccPutEntry(1, []byte("mvcc-watch"), []byte("val"), 0)
	applyMVCCEntries(t, s, []sm.Entry{putE})

	select {
	case resp := <-w.Events():
		if len(resp.Events) != 1 {
			t.Fatalf("expected 1 event, got %d", len(resp.Events))
		}
		if resp.Events[0].Type != watch.EventPut {
			t.Fatalf("expected EventPut, got %d", resp.Events[0].Type)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for watch event")
	}
}

func TestMVCCUpdate_WatchDeleteNotification(t *testing.T) {
	dir := t.TempDir()
	s := NewMVCCStateMachine(nil)
	hub := watch.NewHub()
	s.SetWatchHub(hub)
	_, err := s.Open(context.Background(), dir, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		hub.Close()
		_ = s.Close(context.Background())
	})

	putE := mvccPutEntry(1, []byte("mvcc-del-watch"), []byte("val"), 0)
	applyMVCCEntries(t, s, []sm.Entry{putE})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, err := hub.Watch(ctx, "mvcc-del-watch")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = w.Close() }()

	delE := mvccDeleteEntry(2, []byte("mvcc-del-watch"))
	applyMVCCEntries(t, s, []sm.Entry{delE})

	select {
	case resp := <-w.Events():
		if len(resp.Events) != 1 {
			t.Fatalf("expected 1 event, got %d", len(resp.Events))
		}
		if resp.Events[0].Type != watch.EventDelete {
			t.Fatalf("expected EventDelete, got %d", resp.Events[0].Type)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for delete event")
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: MVCCStateMachine.listKeys excludes __sys: keys
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_ListKeysExcludesSysKeys(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	applyMVCCEntries(t, s, []sm.Entry{
		mvccPutEntry(1, []byte("__sys:test:entry"), []byte("data"), 0),
		mvccPutEntry(2, []byte("user:key"), []byte("val"), 0),
	})

	result, err := s.Lookup(context.Background(), kv.ListQuery{})
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	keys := result.([]string)
	if len(keys) != 1 || keys[0] != "user:key" {
		t.Fatalf("listed keys = %q, want only user:key", keys)
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: MVCCStateMachine.listKeys excludes TimeSeries internal keys
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_ListKeysExcludesTimeSeriesKeys(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	applyMVCCEntries(t, s, []sm.Entry{
		mvccPutEntry(1, []byte("ts:metric:cpu"), []byte("data"), 0),
		mvccPutEntry(2, []byte("idx:metric:cpu"), []byte("data"), 0),
		mvccPutEntry(3, []byte("idx:tag:host:server1"), []byte("data"), 0),
		mvccPutEntry(4, []byte("retention:cpu"), []byte("data"), 0),
		mvccPutEntry(5, []byte("user:visible"), []byte("val"), 0),
	})

	result, err := s.Lookup(context.Background(), kv.ListQuery{})
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	keys := result.([]string)

	tsPrefixes := []string{"ts:", "idx:metric:", "idx:tag:", "retention:"}
	for _, k := range keys {
		for _, prefix := range tsPrefixes {
			if strings.HasPrefix(k, prefix) {
				t.Fatalf("internal TS key should be excluded: %q", k)
			}
		}
	}

	found := false
	for _, k := range keys {
		if k == "user:visible" {
			found = true
			break
		}
	}
	if !found {
		t.Fatal("expected user:visible to be present")
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: MVCCStateMachine.lookupPrefix excludes internal keys
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_LookupPrefixExcludesInternalKeys(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	applyMVCCEntries(t, s, []sm.Entry{
		mvccPutEntry(1, []byte("__sys:role:admin"), []byte("data"), 0),
		mvccPutEntry(2, []byte("ts:metric:cpu"), []byte("data"), 0),
		mvccPutEntry(3, []byte("app:key1"), []byte("val1"), 0),
	})

	result, err := s.Lookup(context.Background(), &statemachine.PrefixQuery{Prefix: []byte("")})
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	m := result.(map[string][]byte)

	if _, ok := m["app:key1"]; !ok {
		t.Fatal("expected app:key1 to be present in prefix scan results")
	}
	if _, ok := m["__sys:role:admin"]; ok {
		t.Fatal("__sys:role:admin should be excluded from prefix scan results")
	}
	if _, ok := m["ts:metric:cpu"]; ok {
		t.Fatal("ts:metric:cpu should be excluded from prefix scan results")
	}
}
