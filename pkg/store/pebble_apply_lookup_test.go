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
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// ---------------------------------------------------------------------------
// pebble.go: getKeyInBatch returns a defensive copy
// ---------------------------------------------------------------------------

// TestPebbleStateMachine_GetKeyInBatch_DefensiveCopy confirms that
// getKeyInBatch returns a copy, not a slice pointing into pebble's internal
// buffer.
func TestPebbleStateMachine_GetKeyInBatch_DefensiveCopy(t *testing.T) {
	s := openExtendedStore(t)

	applyExtEntries(t, s, []sm.Entry{
		{Index: 1, Cmd: mustEncode(protocol.EncodeMVCCPut([]byte("copy-key"), []byte("copy-val"), 0))},
	})

	s.mu.Lock()
	val, err := s.getKeyInBatch(readBatch(t, s), []byte("copy-key"))
	s.mu.Unlock()

	if err != nil {
		t.Fatalf("getKeyInBatch: %v", err)
	}
	if !bytes.Equal(val, []byte("copy-val")) {
		t.Fatalf("expected copy-val, got %q", val)
	}

	// Mutate the returned slice; re-reading should still show original.
	val[0] = 'X'

	s.mu.Lock()
	val2, err := s.getKeyInBatch(readBatch(t, s), []byte("copy-key"))
	s.mu.Unlock()

	if err != nil {
		t.Fatalf("getKeyInBatch 2: %v", err)
	}
	if !bytes.Equal(val2, []byte("copy-val")) {
		t.Fatalf("defensive copy violated: got %q", val2)
	}
}

// ---------------------------------------------------------------------------
// PebbleStateMachine: scanPrefix via *statemachine.PrefixQuery
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_ScanPrefixBasic(t *testing.T) {
	s := openExtendedStore(t)

	// Insert some keys.
	applyExtEntries(t, s, []sm.Entry{
		{Index: 1, Cmd: mustEncode(protocol.EncodeMVCCPut([]byte("pfx:a"), []byte("1"), 0))},
		{Index: 2, Cmd: mustEncode(protocol.EncodeMVCCPut([]byte("pfx:b"), []byte("2"), 0))},
		{Index: 3, Cmd: mustEncode(protocol.EncodeMVCCPut([]byte("other:c"), []byte("3"), 0))},
	})

	result, err := s.Lookup(context.Background(), &statemachine.PrefixQuery{
		Prefix: []byte("pfx:"),
	})
	if err != nil {
		t.Fatalf("Lookup PrefixQuery: %v", err)
	}
	m := result.(map[string][]byte)
	if len(m) != 2 {
		t.Fatalf("expected 2 results, got %d: %v", len(m), m)
	}
	if !bytes.Equal(m["pfx:a"], []byte("1")) {
		t.Fatalf("expected pfx:a=1, got %q", m["pfx:a"])
	}
	if !bytes.Equal(m["pfx:b"], []byte("2")) {
		t.Fatalf("expected pfx:b=2, got %q", m["pfx:b"])
	}
}

func TestPebbleStateMachine_ScanPrefixWithLimit(t *testing.T) {
	s := openExtendedStore(t)

	applyExtEntries(t, s, []sm.Entry{
		{Index: 1, Cmd: mustEncode(protocol.EncodeMVCCPut([]byte("lim:a"), []byte("1"), 0))},
		{Index: 2, Cmd: mustEncode(protocol.EncodeMVCCPut([]byte("lim:b"), []byte("2"), 0))},
		{Index: 3, Cmd: mustEncode(protocol.EncodeMVCCPut([]byte("lim:c"), []byte("3"), 0))},
	})

	result, err := s.Lookup(context.Background(), &statemachine.PrefixQuery{
		Prefix: []byte("lim:"),
		Limit:  2,
	})
	if err != nil {
		t.Fatalf("Lookup PrefixQuery with limit: %v", err)
	}
	m := result.(map[string][]byte)
	if len(m) != 2 || !bytes.Equal(m["lim:a"], []byte("1")) || !bytes.Equal(m["lim:b"], []byte("2")) {
		t.Fatalf("got %q, want the first two keys of the prefix", m)
	}
}

func TestPebbleStateMachine_ScanPrefixEmptyPrefix(t *testing.T) {
	s := openExtendedStore(t)

	applyExtEntries(t, s, []sm.Entry{
		{Index: 1, Cmd: mustEncode(protocol.EncodeMVCCPut([]byte("k1"), []byte("v1"), 0))},
		{Index: 2, Cmd: mustEncode(protocol.EncodeMVCCPut([]byte("k2"), []byte("v2"), 0))},
	})

	result, err := s.Lookup(context.Background(), &statemachine.PrefixQuery{
		Prefix: []byte(""),
	})
	if err != nil {
		t.Fatalf("Lookup empty PrefixQuery: %v", err)
	}
	m := result.(map[string][]byte)
	if len(m) < 2 {
		t.Fatalf("expected at least 2 results, got %d", len(m))
	}
}

func TestPebbleStateMachine_ScanPrefixSysKeys(t *testing.T) {
	s := openExtendedStore(t)

	applyExtEntries(t, s, []sm.Entry{
		{Index: 1, Cmd: mustEncode(protocol.EncodeMVCCPut([]byte("__sys:role:admin"), []byte("admin-data"), 0))},
		{Index: 2, Cmd: mustEncode(protocol.EncodeMVCCPut([]byte("__sys:role:viewer"), []byte("viewer-data"), 0))},
		{Index: 3, Cmd: mustEncode(protocol.EncodeMVCCPut([]byte("user:key1"), []byte("val1"), 0))},
	})

	// Querying with __sys: prefix bypasses the internal-key filter.
	result, err := s.Lookup(context.Background(), &statemachine.PrefixQuery{
		Prefix: []byte("__sys:role:"),
	})
	if err != nil {
		t.Fatalf("Lookup __sys: PrefixQuery: %v", err)
	}
	m := result.(map[string][]byte)
	if _, ok := m["__sys:role:admin"]; !ok {
		t.Fatal("expected __sys:role:admin in results")
	}
	if _, ok := m["__sys:role:viewer"]; !ok {
		t.Fatal("expected __sys:role:viewer in results")
	}
}

func TestPebbleStateMachine_ScanPrefixNoMatch(t *testing.T) {
	s := openExtendedStore(t)

	applyExtEntries(t, s, []sm.Entry{
		{Index: 1, Cmd: mustEncode(protocol.EncodeMVCCPut([]byte("a:key"), []byte("val"), 0))},
	})

	result, err := s.Lookup(context.Background(), &statemachine.PrefixQuery{
		Prefix: []byte("nonexistent:"),
	})
	if err != nil {
		t.Fatalf("Lookup no-match PrefixQuery: %v", err)
	}
	m := result.(map[string][]byte)
	if len(m) != 0 {
		t.Fatalf("expected 0 results, got %d", len(m))
	}
}

// ---------------------------------------------------------------------------
// PebbleStateMachine: pebbleHandlePut with watch hub (prev value path)
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_PutWithHub_PrevValueCaptured(t *testing.T) {
	s, hub := openStoreWithHub(t)

	// Put initial value.
	putCmd1, err := kv.EncodePut([]byte("watch-prev"), []byte("v1"))
	if err != nil {
		t.Fatalf("EncodePut: %v", err)
	}
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: putCmd1}})

	// Watch the key before the second put.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, wErr := hub.Watch(ctx, "watch-prev", watch.WithPrevKV())
	if wErr != nil {
		t.Fatalf("Watch: %v", wErr)
	}
	defer func() { _ = w.Close() }()

	// Overwrite -- prevKv should now have v1.
	putCmd2, err := kv.EncodePut([]byte("watch-prev"), []byte("v2"))
	if err != nil {
		t.Fatalf("EncodePut 2: %v", err)
	}
	applyExtEntries(t, s, []sm.Entry{{Index: 2, Cmd: putCmd2}})

	select {
	case resp := <-w.Events():
		if len(resp.Events) != 1 {
			t.Fatalf("expected 1 event, got %d", len(resp.Events))
		}
		if resp.Events[0].Type != watch.EventPut {
			t.Fatalf("expected EventPut, got %d", resp.Events[0].Type)
		}
		if prev := resp.Events[0].PrevKv; prev == nil || !bytes.Equal(prev.Value, []byte("v1")) {
			t.Fatalf("previous key-value = %+v, want the value v1", prev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for watch event")
	}
}

// ---------------------------------------------------------------------------
// PebbleStateMachine: pebbleHandleDelete with watch hub (prev value path)
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_DeleteWithHub_PrevValueCaptured(t *testing.T) {
	s, hub := openStoreWithHub(t)

	// Put a value to delete.
	putCmd, err := kv.EncodePut([]byte("hub-del"), []byte("to-delete"))
	if err != nil {
		t.Fatalf("EncodePut: %v", err)
	}
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: putCmd}})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, wErr := hub.Watch(ctx, "hub-del", watch.WithPrevKV())
	if wErr != nil {
		t.Fatalf("Watch: %v", wErr)
	}
	defer func() { _ = w.Close() }()

	// Delete -- prevKv should be captured.
	delCmd, err := kv.EncodeDelete([]byte("hub-del"))
	if err != nil {
		t.Fatalf("EncodeDelete: %v", err)
	}
	applyExtEntries(t, s, []sm.Entry{{Index: 2, Cmd: delCmd}})

	select {
	case resp := <-w.Events():
		if len(resp.Events) != 1 {
			t.Fatalf("expected 1 event, got %d", len(resp.Events))
		}
		if resp.Events[0].Type != watch.EventDelete {
			t.Fatalf("expected EventDelete, got %d", resp.Events[0].Type)
		}
		if prev := resp.Events[0].PrevKv; prev == nil || !bytes.Equal(prev.Value, []byte("to-delete")) {
			t.Fatalf("previous key-value = %+v, want the value to-delete", prev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for watch event")
	}
}

// ---------------------------------------------------------------------------
// PebbleStateMachine: pebbleHandleMVCCPut with lease attachment
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_MVCCPutWithLease_AttachesKey(t *testing.T) {
	s, lr := openStoreWithLessor(t)

	// Grant a lease.
	grantCmd := mustEncode(protocol.EncodeLeaseGrant(60))
	grantResults := applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: grantCmd}})
	leaseID := int64(grantResults[0].Value)

	// Put a key with the lease attached.
	putCmd := mustEncode(protocol.EncodeMVCCPut([]byte("leased-key"), []byte("leased-val"), leaseID))
	applyExtEntries(t, s, []sm.Entry{{Index: 2, Cmd: putCmd}})

	// Revoke -- should delete the leased key.
	revokeCmd := mustEncode(protocol.EncodeLeaseRevoke(leaseID))
	revokeResults := applyExtEntries(t, s, []sm.Entry{{Index: 3, Cmd: revokeCmd}})
	if revokeResults[0].Value != 1 {
		t.Fatalf("expected 1 revoked key, got %d", revokeResults[0].Value)
	}

	// Verify key is gone.
	_, err := s.Lookup(context.Background(), []byte("leased-key"))
	if err == nil {
		t.Fatal("expected error for key deleted by lease revoke")
	}

	_ = lr
}

// ---------------------------------------------------------------------------
// PebbleStateMachine: pebbleHandleMVCCDelete with hub (prevKv path)
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_MVCCDeleteWithHub_PrevValue(t *testing.T) {
	s, hub := openStoreWithHub(t)

	// Put a value.
	putCmd := mustEncode(protocol.EncodeMVCCPut([]byte("mvcc-del-watch"), []byte("original"), 0))
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: putCmd}})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, wErr := hub.Watch(ctx, "mvcc-del-watch", watch.WithPrevKV())
	if wErr != nil {
		t.Fatalf("Watch: %v", wErr)
	}
	defer func() { _ = w.Close() }()

	// Delete via MVCC delete.
	delCmd := mustEncode(protocol.EncodeMVCCDelete([]byte("mvcc-del-watch")))
	applyExtEntries(t, s, []sm.Entry{{Index: 2, Cmd: delCmd}})

	select {
	case resp := <-w.Events():
		if len(resp.Events) != 1 {
			t.Fatalf("expected 1 event, got %d", len(resp.Events))
		}
		if resp.Events[0].Type != watch.EventDelete {
			t.Fatalf("expected EventDelete, got %d", resp.Events[0].Type)
		}
		if prev := resp.Events[0].PrevKv; prev == nil || !bytes.Equal(prev.Value, []byte("original")) {
			t.Fatalf("previous key-value = %+v, want the value original", prev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for watch event")
	}
}

// ---------------------------------------------------------------------------
// PebbleStateMachine: pebbleExecuteOp with lessor and hub
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_BatchWithLessorAndHub(t *testing.T) {
	s := NewPebbleStateMachine(nil)
	lr := lease.NewLessor()
	s.SetLessor(lr)
	hub := watch.NewHub()
	s.SetWatchHub(hub)
	dir := filepath.Join(t.TempDir(), "db")
	if _, err := s.Open(context.Background(), dir, nil); err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		hub.Close()
		lr.Close()
		_ = s.Close(context.Background())
	})

	// Grant a lease.
	grantResults := applyExtEntries(t, s, []sm.Entry{
		{Index: 1, Cmd: mustEncode(protocol.EncodeLeaseGrant(60))},
	})
	leaseID := int64(grantResults[0].Value)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, err := hub.Watch(ctx, "batch-lease-key")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	wantEvent := func(want watch.EventType) {
		t.Helper()
		select {
		case resp := <-w.Events():
			if len(resp.Events) != 1 || resp.Events[0].Type != want {
				t.Fatalf("events = %+v, want one of type %d", resp.Events, want)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for a watch event")
		}
	}

	// A batched put with a lease binds the key and notifies its watcher.
	ops := [][]byte{
		mustEncode(protocol.EncodeOp(protocol.OpMVCCPut, []byte("batch-lease-key"), []byte("val"), nil, leaseID)),
	}
	batchCmd := mustEncode(protocol.EncodeBatch(ops))
	applyExtEntries(t, s, []sm.Entry{{Index: 2, Cmd: batchCmd}})

	wantEvent(watch.EventPut)
	if got := lr.LeaseOf([]byte("batch-lease-key")); got != leaseID {
		t.Fatalf("lease of the key = %d, want %d", got, leaseID)
	}

	// Verify key was stored.
	val, err := s.Lookup(context.Background(), []byte("batch-lease-key"))
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if !bytes.Equal(val.([]byte), []byte("val")) {
		t.Fatalf("expected val, got %s", val)
	}

	// A batched delete releases the binding and notifies the watcher.
	ops2 := [][]byte{
		mustEncode(protocol.EncodeOp(protocol.OpMVCCDelete, []byte("batch-lease-key"), nil, nil, 0)),
	}
	batchCmd2 := mustEncode(protocol.EncodeBatch(ops2))
	applyExtEntries(t, s, []sm.Entry{{Index: 3, Cmd: batchCmd2}})

	_, err = s.Lookup(context.Background(), []byte("batch-lease-key"))
	if err == nil {
		t.Fatal("expected error for deleted key")
	}
	wantEvent(watch.EventDelete)
	if got := lr.LeaseOf([]byte("batch-lease-key")); got != lease.NoLease {
		t.Fatalf("lease of the deleted key = %d, want none", got)
	}
}

// ---------------------------------------------------------------------------
// PebbleStateMachine: pebbleHandleIndexCreate invalid payload
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_IndexCreate_InvalidPayload(t *testing.T) {
	s := openExtendedStore(t)

	cmd := []byte{protocol.OpIndexCreate} // empty payload
	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	err := s.Update(context.Background(), entries, results)
	if err == nil {
		t.Fatal("expected error for invalid IndexCreate payload")
	}
}

// ---------------------------------------------------------------------------
// PebbleStateMachine: pebbleHandleIndexDrop invalid payload
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_IndexDrop_InvalidPayload(t *testing.T) {
	s := openExtendedStore(t)

	cmd := []byte{protocol.OpIndexDrop} // empty payload
	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	err := s.Update(context.Background(), entries, results)
	if err == nil {
		t.Fatal("expected error for invalid IndexDrop payload")
	}
}

// ---------------------------------------------------------------------------
// PebbleStateMachine: LeaseRevoke with watch hub (notification path)
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_LeaseRevokeWithHub_Notifications(t *testing.T) {
	s := NewPebbleStateMachine(nil)
	lr := lease.NewLessor()
	s.SetLessor(lr)
	hub := watch.NewHub()
	s.SetWatchHub(hub)
	dir := filepath.Join(t.TempDir(), "db")
	if _, err := s.Open(context.Background(), dir, nil); err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		hub.Close()
		lr.Close()
		_ = s.Close(context.Background())
	})

	// Grant a lease.
	grantResults := applyExtEntries(t, s, []sm.Entry{
		{Index: 1, Cmd: mustEncode(protocol.EncodeLeaseGrant(60))},
	})
	leaseID := int64(grantResults[0].Value)

	// Put a key with the lease.
	putCmd := mustEncode(protocol.EncodeMVCCPut([]byte("watch-lease-key"), []byte("val"), leaseID))
	applyExtEntries(t, s, []sm.Entry{{Index: 2, Cmd: putCmd}})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, wErr := hub.Watch(ctx, "watch-lease-key")
	if wErr != nil {
		t.Fatalf("Watch: %v", wErr)
	}
	defer func() { _ = w.Close() }()

	// Revoke the lease -- should delete the key and emit watch event.
	revokeCmd := mustEncode(protocol.EncodeLeaseRevoke(leaseID))
	applyExtEntries(t, s, []sm.Entry{{Index: 3, Cmd: revokeCmd}})

	select {
	case resp := <-w.Events():
		if len(resp.Events) == 0 {
			t.Fatal("expected watch event on lease revoke")
		}
		if resp.Events[0].Type != watch.EventDelete {
			t.Fatalf("expected EventDelete, got %d", resp.Events[0].Type)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for watch event after lease revoke")
	}
}

// ---------------------------------------------------------------------------
// PebbleStateMachine: TS handlers with invalid payloads
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_TSWrite_InvalidPayload(t *testing.T) {
	s := openStoreWithTS(t)

	cmd := []byte{protocol.OpTSWrite} // empty payload
	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	err := s.Update(context.Background(), entries, results)
	if err == nil {
		t.Fatal("expected error for invalid TSWrite payload")
	}
}

func TestPebbleStateMachine_TSWriteBatch_InvalidPayload(t *testing.T) {
	s := openStoreWithTS(t)

	cmd := []byte{protocol.OpTSWriteBatch} // empty payload
	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	err := s.Update(context.Background(), entries, results)
	if err == nil {
		t.Fatal("expected error for invalid TSWriteBatch payload")
	}
}

func TestPebbleStateMachine_TSWritePoint_InvalidPayload(t *testing.T) {
	s := openStoreWithTS(t)

	cmd := []byte{protocol.OpTSWritePoint} // empty payload
	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	err := s.Update(context.Background(), entries, results)
	if err == nil {
		t.Fatal("expected error for invalid TSWritePoint payload")
	}
}

func TestPebbleStateMachine_TSDeleteSeries_InvalidPayload(t *testing.T) {
	s := openStoreWithTS(t)

	cmd := []byte{protocol.OpTSDeleteSeries} // empty payload
	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	err := s.Update(context.Background(), entries, results)
	if err == nil {
		t.Fatal("expected error for invalid TSDeleteSeries payload")
	}
}

func TestPebbleStateMachine_TSSetRetention_InvalidPayload(t *testing.T) {
	s := openStoreWithTS(t)

	cmd := []byte{protocol.OpTSSetRetention} // empty payload
	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	err := s.Update(context.Background(), entries, results)
	if err == nil {
		t.Fatal("expected error for invalid TSSetRetention payload")
	}
}

// ---------------------------------------------------------------------------
// PebbleStateMachine: pebbleHandlePut/Delete with invalid payloads
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_Put_InvalidPayload(t *testing.T) {
	s := openExtendedStore(t)

	// Base KV put with invalid short payload (just the op byte).
	cmd := []byte{kv.OpPut}
	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	err := s.Update(context.Background(), entries, results)
	if err == nil {
		t.Fatal("expected error for invalid Put payload")
	}
}

func TestPebbleStateMachine_Delete_InvalidPayload(t *testing.T) {
	s := openExtendedStore(t)

	// Base KV delete with invalid short payload.
	cmd := []byte{kv.OpDelete}
	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	err := s.Update(context.Background(), entries, results)
	if err == nil {
		t.Fatal("expected error for invalid Delete payload")
	}
}

// ---------------------------------------------------------------------------
// PebbleStateMachine: LeaseRevoke invalid payload
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_LeaseRevoke_InvalidPayload(t *testing.T) {
	s, _ := openStoreWithLessor(t)

	cmd := []byte{protocol.OpLeaseRevoke} // empty payload
	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	err := s.Update(context.Background(), entries, results)
	if err == nil {
		t.Fatal("expected error for invalid LeaseRevoke payload")
	}
}

func TestPebbleStateMachine_LeaseGrant_InvalidPayload(t *testing.T) {
	s, _ := openStoreWithLessor(t)

	cmd := []byte{protocol.OpLeaseGrant} // empty payload
	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	err := s.Update(context.Background(), entries, results)
	if err == nil {
		t.Fatal("expected error for invalid LeaseGrant payload")
	}
}

func TestPebbleStateMachine_LeaseKeepAlive_InvalidPayload(t *testing.T) {
	s, _ := openStoreWithLessor(t)

	cmd := []byte{protocol.OpLeaseKeepAlive} // empty payload
	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	err := s.Update(context.Background(), entries, results)
	if err == nil {
		t.Fatal("expected error for invalid LeaseKeepAlive payload")
	}
}

// ---------------------------------------------------------------------------
// PebbleStateMachine: listKeys — __sys: prefix skips filter
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_ListKeys_SysPrefixSkipsFilter(t *testing.T) {
	s := openExtendedStore(t)

	applyExtEntries(t, s, []sm.Entry{
		{Index: 1, Cmd: mustEncode(protocol.EncodeMVCCPut([]byte("__sys:role:admin"), []byte("data"), 0))},
		{Index: 2, Cmd: mustEncode(protocol.EncodeMVCCPut([]byte("user:key"), []byte("val"), 0))},
	})

	keys, err := s.listKeys("__sys:role:")
	if err != nil {
		t.Fatalf("listKeys: %v", err)
	}
	found := false
	for _, k := range keys {
		if k == "__sys:role:admin" {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("expected __sys:role:admin in listKeys results, got: %v", keys)
	}
}

// ---------------------------------------------------------------------------
// PebbleStateMachine: pebbleHandleMVCCPut — with hub prev value captured
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_MVCCPutWithHub_UpdateExistingKey(t *testing.T) {
	s, hub := openStoreWithHub(t)
	_ = hub

	applyExtEntries(t, s, []sm.Entry{
		{Index: 1, Cmd: mustEncode(protocol.EncodeMVCCPut([]byte("hub-key"), []byte("v1"), 0))},
		{Index: 2, Cmd: mustEncode(protocol.EncodeMVCCPut([]byte("hub-key"), []byte("v2"), 0))},
	})

	val, err := s.Lookup(context.Background(), []byte("hub-key"))
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if !bytes.Equal(val.([]byte), []byte("v2")) {
		t.Errorf("expected v2, got %s", val)
	}
}

// ---------------------------------------------------------------------------
// PebbleStateMachine: pebbleHandleMVCCDelete — with lessor DetachKey
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_MVCCDeleteWithLessor_DetachKey(t *testing.T) {
	s, _ := openStoreWithLessor(t)
	id := grantLease(t, s, 1, 60)

	applyExtEntries(t, s, []sm.Entry{
		{Index: 2, Cmd: mustEncode(protocol.EncodeMVCCPut([]byte("lease-key"), []byte("val"), id))},
		{Index: 3, Cmd: mustEncode(protocol.EncodeMVCCDelete([]byte("lease-key")))},
	})

	_, err := s.Lookup(context.Background(), []byte("lease-key"))
	if err == nil {
		t.Fatal("expected error for deleted key")
	}
}

// ---------------------------------------------------------------------------
// PebbleStateMachine: pebbleHandlePut — with hub captures prev value
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_PutWithHub_CapturesPrevValue(t *testing.T) {
	s, hub := openStoreWithHub(t)
	_ = hub

	cmd1, err := kv.EncodePut([]byte("hub-put-key"), []byte("initial"))
	if err != nil {
		t.Fatalf("EncodePut: %v", err)
	}
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: cmd1}})

	cmd2, err := kv.EncodePut([]byte("hub-put-key"), []byte("updated"))
	if err != nil {
		t.Fatalf("EncodePut: %v", err)
	}
	applyExtEntries(t, s, []sm.Entry{{Index: 2, Cmd: cmd2}})

	val, err := s.Lookup(context.Background(), []byte("hub-put-key"))
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if !bytes.Equal(val.([]byte), []byte("updated")) {
		t.Errorf("expected updated, got %s", val)
	}
}

// ---------------------------------------------------------------------------
// PebbleStateMachine: pebbleHandleDelete — with hub captures prev value
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_DeleteWithHub_CapturesPrevValue(t *testing.T) {
	s, hub := openStoreWithHub(t)
	_ = hub

	cmd1, err := kv.EncodePut([]byte("hub-del-key"), []byte("val"))
	if err != nil {
		t.Fatalf("EncodePut: %v", err)
	}
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: cmd1}})

	delCmd, err := kv.EncodeDelete([]byte("hub-del-key"))
	if err != nil {
		t.Fatalf("EncodeDelete: %v", err)
	}
	applyExtEntries(t, s, []sm.Entry{{Index: 2, Cmd: delCmd}})

	_, err = s.Lookup(context.Background(), []byte("hub-del-key"))
	if err == nil {
		t.Fatal("expected error for deleted key")
	}
}

// ---------------------------------------------------------------------------
// PebbleStateMachine: pebbleHandleTransaction — failure ops executed
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_Transaction_ExecutesFailureOps(t *testing.T) {
	s := openExtendedStore(t)

	applyExtEntries(t, s, []sm.Entry{
		{Index: 1, Cmd: mustEncode(protocol.EncodeMVCCPut([]byte("txn-key"), []byte("actual"), 0))},
	})

	// Compare txn-key value == "expected" will fail (actual != expected).
	cmp := mustEncode(protocol.EncodeCompare(
		[]byte("txn-key"),
		byte(service.CompareValue),
		byte(service.CompareEqual),
		[]byte("expected"),
		0, 0, 0,
	))
	successOp := mustEncode(protocol.EncodeOp(protocol.OpMVCCPut, []byte("txn-key"), []byte("success"), nil, 0))
	failureOp := mustEncode(protocol.EncodeOp(protocol.OpMVCCPut, []byte("txn-key"), []byte("fallback"), nil, 0))
	txnCmd := mustEncode(protocol.EncodeTransaction([][]byte{cmp}, [][]byte{successOp}, [][]byte{failureOp}))
	entries := []sm.Entry{{Index: 2, Cmd: txnCmd}}
	results := make([]sm.Result, 1)
	if err := s.Update(context.Background(), entries, results); err != nil {
		t.Fatalf("Update: %v", err)
	}

	val, err := s.Lookup(context.Background(), []byte("txn-key"))
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if !bytes.Equal(val.([]byte), []byte("fallback")) {
		t.Errorf("expected fallback, got %s", val)
	}
}

// ---------------------------------------------------------------------------
// PebbleStateMachine: pebbleHandleTransaction — success ops with delete
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_Transaction_SuccessDeletesKey(t *testing.T) {
	s := openExtendedStore(t)

	applyExtEntries(t, s, []sm.Entry{
		{Index: 1, Cmd: mustEncode(protocol.EncodeMVCCPut([]byte("del-txn-key"), []byte("val"), 0))},
	})

	cmp := mustEncode(protocol.EncodeCompare(
		[]byte("del-txn-key"),
		byte(service.CompareValue),
		byte(service.CompareEqual),
		[]byte("val"),
		0, 0, 0,
	))
	successOp := mustEncode(protocol.EncodeOp(protocol.OpMVCCDelete, []byte("del-txn-key"), nil, nil, 0))
	txnCmd := mustEncode(protocol.EncodeTransaction([][]byte{cmp}, [][]byte{successOp}, nil))
	entries := []sm.Entry{{Index: 2, Cmd: txnCmd}}
	results := make([]sm.Result, 1)
	if err := s.Update(context.Background(), entries, results); err != nil {
		t.Fatalf("Update: %v", err)
	}

	_, err := s.Lookup(context.Background(), []byte("del-txn-key"))
	if err == nil {
		t.Fatal("expected error for key deleted in transaction")
	}
}

// ---------------------------------------------------------------------------
// PebbleStateMachine: getKeyInBatch — not found
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_GetKeyInBatch_NotFound(t *testing.T) {
	s := openExtendedStore(t)

	s.mu.Lock()
	_, err := s.getKeyInBatch(readBatch(t, s), []byte("nonexistent"))
	s.mu.Unlock()

	if err == nil {
		t.Fatal("expected error for nonexistent key")
	}
}

// ---------------------------------------------------------------------------
// PebbleStateMachine: pebbleHandleMVCCPut — with lessor AttachKey
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_MVCCPut_WithLessorAttachKey(t *testing.T) {
	s, _ := openStoreWithLessor(t)
	id := grantLease(t, s, 1, 60)

	applyExtEntries(t, s, []sm.Entry{
		{Index: 2, Cmd: mustEncode(protocol.EncodeMVCCPut([]byte("lease-attach-key"), []byte("val"), id))},
	})

	val, err := s.Lookup(context.Background(), []byte("lease-attach-key"))
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if !bytes.Equal(val.([]byte), []byte("val")) {
		t.Errorf("expected val, got %s", val)
	}
}

// ---------------------------------------------------------------------------
// PebbleStateMachine: pebbleExecuteOp — default (unknown op type in batch)
// ---------------------------------------------------------------------------

// TestPebbleStateMachine_Batch_UnknownOpType exercises the default branch
// in pebbleExecuteOp when a batch contains an unrecognized operation type.
func TestPebbleStateMachine_Batch_UnknownOpType(t *testing.T) {
	s := openExtendedStore(t)

	// Craft a batch with an unknown op type byte (0xFF).
	unknownOp := mustEncode(protocol.EncodeOp(0xFF, []byte("key"), []byte("val"), nil, 0))
	batchCmd := mustEncode(protocol.EncodeBatch([][]byte{unknownOp}))
	entries := []sm.Entry{{Index: 1, Cmd: batchCmd}}
	results := make([]sm.Result, 1)

	assertRefusedNotHalted(t, s.Update(context.Background(), entries, results),
		results[0], "unknown op code")
}

// ---------------------------------------------------------------------------
// PebbleStateMachine: pebbleExecuteOp — OpMVCCPut with hub, existing key
// (captures prevKv in the transaction/batch path)
// ---------------------------------------------------------------------------

// TestPebbleStateMachine_Transaction_MVCCPutWithHub_PrevValue exercises
// the pebbleExecuteOp OpMVCCPut branch where s.hub != nil and getKeyNoLock
// succeeds, setting prevKv (existing key update via transaction).
func TestPebbleStateMachine_Transaction_MVCCPutWithHub_PrevValue(t *testing.T) {
	s, hub := openStoreWithHub(t)
	_ = hub

	// Write initial value via MVCCPut direct command.
	applyExtEntries(t, s, []sm.Entry{
		{Index: 1, Cmd: mustEncode(protocol.EncodeMVCCPut([]byte("txn-hub-key"), []byte("v1"), 0))},
	})

	// Now update via a transaction success op — this goes through pebbleExecuteOp.
	successOp := mustEncode(protocol.EncodeOp(protocol.OpMVCCPut, []byte("txn-hub-key"), []byte("v2"), nil, 0))
	txnCmd := mustEncode(protocol.EncodeTransaction(nil, [][]byte{successOp}, nil))
	entries := []sm.Entry{{Index: 2, Cmd: txnCmd}}
	results := make([]sm.Result, 1)
	if err := s.Update(context.Background(), entries, results); err != nil {
		t.Fatalf("Update: %v", err)
	}
}

// ---------------------------------------------------------------------------
// pebble.go: pebbleEvaluateCompare per compare target
// ---------------------------------------------------------------------------

// TestPebbleEvaluateCompare_RevisionTargetsFailClosed pins the fail-closed half
// of the non-MVCC compare contract. This state machine keeps no revisions, so a
// create/mod-revision compare cannot be evaluated. It used to compare every key
// against revision 0, which made the equal-to-0 case SUCCEED — the silent
// lost-update path (a client reads revision 0 here, compares equal, and commits
// on top of a concurrent writer). Both targets now fail closed at this layer;
// pebbleHandleTransaction rejects them earlier with an actionable app error.
func TestPebbleEvaluateCompare_RevisionTargetsFailClosed(t *testing.T) {
	s := openExtendedStore(t)

	putCmd := mustEncode(protocol.EncodeMVCCPut([]byte("cr-key"), []byte("val"), 0))
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: putCmd}})

	for _, tc := range []struct {
		name    string
		compare protocol.DecodedCompare
	}{
		{"create revision equal 0", protocol.DecodedCompare{
			Key: []byte("cr-key"), Target: protocol.CompareTargetCreateRevision, Result: 0, CreateRevision: 0,
		}},
		{"create revision equal 5", protocol.DecodedCompare{
			Key: []byte("cr-key"), Target: protocol.CompareTargetCreateRevision, Result: 0, CreateRevision: 5,
		}},
		{"mod revision equal 0", protocol.DecodedCompare{
			Key: []byte("cr-key"), Target: protocol.CompareTargetModRevision, Result: 0, ModRevision: 0,
		}},
		{"mod revision equal 3", protocol.DecodedCompare{
			Key: []byte("cr-key"), Target: protocol.CompareTargetModRevision, Result: 0, ModRevision: 3,
		}},
	} {
		if evalPebbleCompare(t, s, readBatch(t, s), tc.compare) {
			t.Errorf("%s: revision compare admitted on a non-MVCC state machine; it must fail closed", tc.name)
		}
	}
}

// TestPebbleEvaluateCompare_ValueAndVersionStillWork proves the fail-closed
// change above is targeted: value and version compares degrade honestly on a
// non-MVCC state machine and must keep working.
func TestPebbleEvaluateCompare_ValueAndVersionStillWork(t *testing.T) {
	s := openExtendedStore(t)

	putCmd := mustEncode(protocol.EncodeMVCCPut([]byte("vv-key"), []byte("val"), 0))
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: putCmd}})

	// Version: 1 when the key exists, 0 when it does not.
	present := protocol.DecodedCompare{
		Key: []byte("vv-key"), Target: protocol.CompareTargetVersion, Result: 0, Version: 1,
	}
	if !evalPebbleCompare(t, s, readBatch(t, s), present) {
		t.Error("version compare on an existing key should succeed (version 1)")
	}
	absent := protocol.DecodedCompare{
		Key: []byte("vv-missing"), Target: protocol.CompareTargetVersion, Result: 0, Version: 0,
	}
	if !evalPebbleCompare(t, s, readBatch(t, s), absent) {
		t.Error("version compare on a missing key should succeed (version 0)")
	}

	// Value compares against the stored bytes.
	match := protocol.DecodedCompare{
		Key: []byte("vv-key"), Target: protocol.CompareTargetValue, Result: 0, Value: []byte("val"),
	}
	if !evalPebbleCompare(t, s, readBatch(t, s), match) {
		t.Error("value compare should succeed for the stored value")
	}
	mismatch := protocol.DecodedCompare{
		Key: []byte("vv-key"), Target: protocol.CompareTargetValue, Result: 0, Value: []byte("other"),
	}
	if evalPebbleCompare(t, s, readBatch(t, s), mismatch) {
		t.Error("value compare should fail for a different value")
	}
}

func TestPebbleEvaluateCompare_DefaultTarget(t *testing.T) {
	s := openExtendedStore(t)

	putCmd := mustEncode(protocol.EncodeMVCCPut([]byte("dt-key"), []byte("val"), 0))
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: putCmd}})

	// Unknown target byte.
	dc := protocol.DecodedCompare{
		Key:    []byte("dt-key"),
		Target: 99, // unknown
		Result: 0,
	}
	if evalPebbleCompare(t, s, readBatch(t, s), dc) {
		t.Fatal("expected false for unknown target")
	}
}

func TestPebbleEvaluateCompare_ValueGreater(t *testing.T) {
	s := openExtendedStore(t)

	putCmd := mustEncode(protocol.EncodeMVCCPut([]byte("vg-key"), []byte("bbb"), 0))
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: putCmd}})

	// Value compare: actual "bbb" > expected "aaa" => true.
	dc := protocol.DecodedCompare{
		Key:    []byte("vg-key"),
		Target: 3, // CompareValue
		Result: 1, // Greater
		Value:  []byte("aaa"),
	}
	if !evalPebbleCompare(t, s, readBatch(t, s), dc) {
		t.Fatal("expected value greater compare to succeed")
	}
}

func TestPebbleEvaluateCompare_ValueLess(t *testing.T) {
	s := openExtendedStore(t)

	putCmd := mustEncode(protocol.EncodeMVCCPut([]byte("vl-key"), []byte("aaa"), 0))
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: putCmd}})

	// Value compare: actual "aaa" < expected "bbb" => true.
	dc := protocol.DecodedCompare{
		Key:    []byte("vl-key"),
		Target: 3, // CompareValue
		Result: 2, // Less
		Value:  []byte("bbb"),
	}
	if !evalPebbleCompare(t, s, readBatch(t, s), dc) {
		t.Fatal("expected value less compare to succeed")
	}
}

func TestPebbleEvaluateCompare_ValueNotEqual(t *testing.T) {
	s := openExtendedStore(t)

	putCmd := mustEncode(protocol.EncodeMVCCPut([]byte("vne-key"), []byte("hello"), 0))
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: putCmd}})

	dc := protocol.DecodedCompare{
		Key:    []byte("vne-key"),
		Target: 3, // CompareValue
		Result: 3, // NotEqual
		Value:  []byte("world"),
	}
	if !evalPebbleCompare(t, s, readBatch(t, s), dc) {
		t.Fatal("expected value not-equal compare to succeed")
	}
}

func TestPebbleEvaluateCompare_NonexistentKeyValueNotEmpty(t *testing.T) {
	s := openExtendedStore(t)

	// Value compare on nonexistent key: only "equal to empty" succeeds.
	dc := protocol.DecodedCompare{
		Key:    []byte("nokey"),
		Target: 3, // CompareValue
		Result: 0, // Equal
		Value:  []byte("notempty"),
	}
	if evalPebbleCompare(t, s, readBatch(t, s), dc) {
		t.Fatal("expected false for nonexistent key with non-empty value compare")
	}
}

func TestPebbleEvaluateCompare_VersionGreater(t *testing.T) {
	s := openExtendedStore(t)

	putCmd := mustEncode(protocol.EncodeMVCCPut([]byte("vgk"), []byte("val"), 0))
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: putCmd}})

	// Key exists => version=1, compare 1 > 0.
	dc := protocol.DecodedCompare{
		Key:     []byte("vgk"),
		Target:  0, // CompareVersion
		Result:  1, // Greater
		Version: 0,
	}
	if !evalPebbleCompare(t, s, readBatch(t, s), dc) {
		t.Fatal("expected version greater compare to succeed (1 > 0)")
	}
}

func TestPebbleEvaluateCompare_VersionNonexistent(t *testing.T) {
	s := openExtendedStore(t)

	// Nonexistent key => version=0, compare 0 == 0.
	dc := protocol.DecodedCompare{
		Key:     []byte("nokey-ver"),
		Target:  0, // CompareVersion
		Result:  0, // Equal
		Version: 0,
	}
	if !evalPebbleCompare(t, s, readBatch(t, s), dc) {
		t.Fatal("expected version equal compare to succeed for nonexistent key (0 == 0)")
	}
}

// ---------------------------------------------------------------------------
// pebble.go: pebbleExecuteOp - Delete path with hub
// ---------------------------------------------------------------------------

func TestPebbleExecuteOp_DeleteWithHub(t *testing.T) {
	s, hub := openStoreWithHub(t)

	// Put a key first.
	putCmd := mustEncode(protocol.EncodeMVCCPut([]byte("exec-del"), []byte("val"), 0))
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: putCmd}})

	// Set up a watcher.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, err := hub.Watch(ctx, "exec-del")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = w.Close() }()

	// Execute batch delete via the extended protocol path.
	delOp := mustEncode(protocol.EncodeOp(protocol.OpMVCCDelete, []byte("exec-del"), nil, nil, 0))
	batchCmd := mustEncode(protocol.EncodeBatch([][]byte{delOp}))
	applyExtEntries(t, s, []sm.Entry{{Index: 2, Cmd: batchCmd}})

	// Verify delete event.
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

func TestPebbleExecuteOp_PutWithHubAndLessor(t *testing.T) {
	s := NewPebbleStateMachine(nil)
	lr := lease.NewLessor()
	hub := watch.NewHub()
	s.SetLessor(lr)
	s.SetWatchHub(hub)
	dir := filepath.Join(t.TempDir(), "db")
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
	grantResults := applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: grantCmd}})
	leaseID := int64(grantResults[0].Value)

	// Set up watcher.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, err := hub.Watch(ctx, "batch-leased")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = w.Close() }()

	// Batch put with leaseID via the batch/executeOp path.
	putOp := mustEncode(protocol.EncodeOp(protocol.OpMVCCPut, []byte("batch-leased"), []byte("val"), nil, leaseID))
	batchCmd := mustEncode(protocol.EncodeBatch([][]byte{putOp}))
	applyExtEntries(t, s, []sm.Entry{{Index: 2, Cmd: batchCmd}})

	// Verify watch event.
	select {
	case resp := <-w.Events():
		if len(resp.Events) != 1 {
			t.Fatalf("expected 1 event, got %d", len(resp.Events))
		}
		if resp.Events[0].Type != watch.EventPut {
			t.Fatalf("expected EventPut, got %d", resp.Events[0].Type)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for put event")
	}

	// Verify lease attachment.
	if got := lr.LeaseOf([]byte("batch-leased")); got != leaseID {
		t.Fatalf("lease of the key = %d, want %d", got, leaseID)
	}
}

func TestPebbleExecuteOp_UnknownOpType(t *testing.T) {
	s := openExtendedStore(t)

	unknownOp := mustEncode(protocol.EncodeOp(0x99, []byte("k"), []byte("v"), nil, 0))
	batchCmd := mustEncode(protocol.EncodeBatch([][]byte{unknownOp}))
	entries := []sm.Entry{{Index: 1, Cmd: batchCmd}}
	results := make([]sm.Result, 1)

	assertRefusedNotHalted(t, s.Update(context.Background(), entries, results),
		results[0], "unknown op code")
}

// ---------------------------------------------------------------------------
// pebble.go: pebbleHandleMVCCDelete with watch hub
// ---------------------------------------------------------------------------

func TestPebbleHandleMVCCDelete_WithHub(t *testing.T) {
	s, hub := openStoreWithHub(t)

	// Put then delete via MVCC protocol.
	putCmd := mustEncode(protocol.EncodeMVCCPut([]byte("mvcc-del-hub"), []byte("val"), 0))
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: putCmd}})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, err := hub.Watch(ctx, "mvcc-del-hub")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = w.Close() }()

	delCmd := mustEncode(protocol.EncodeMVCCDelete([]byte("mvcc-del-hub")))
	applyExtEntries(t, s, []sm.Entry{{Index: 2, Cmd: delCmd}})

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

func TestPebbleHandleMVCCDelete_NonexistentKey(t *testing.T) {
	s := openExtendedStore(t)

	// Delete a key that never existed - should not error.
	delCmd := mustEncode(protocol.EncodeMVCCDelete([]byte("never-existed")))
	results := applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: delCmd}})
	if results[0].Value != 1 {
		t.Fatalf("expected 1, got %d", results[0].Value)
	}
}

// ---------------------------------------------------------------------------
// pebble.go: pebbleHandleLeaseRevoke with watch hub
// ---------------------------------------------------------------------------

func TestPebbleHandleLeaseRevoke_WithHub(t *testing.T) {
	s := NewPebbleStateMachine(nil)
	lr := lease.NewLessor()
	hub := watch.NewHub()
	s.SetLessor(lr)
	s.SetWatchHub(hub)
	dir := filepath.Join(t.TempDir(), "db")
	_, err := s.Open(context.Background(), dir, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		hub.Close()
		lr.Close()
		_ = s.Close(context.Background())
	})

	// Grant a lease and attach a key.
	grantCmd := mustEncode(protocol.EncodeLeaseGrant(60))
	grantResults := applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: grantCmd}})
	leaseID := int64(grantResults[0].Value)

	putCmd := mustEncode(protocol.EncodeMVCCPut([]byte("lr-key"), []byte("lr-val"), leaseID))
	applyExtEntries(t, s, []sm.Entry{{Index: 2, Cmd: putCmd}})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, err := hub.Watch(ctx, "lr-key")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = w.Close() }()

	// Revoke the lease - should emit delete notification for attached key.
	revokeCmd := mustEncode(protocol.EncodeLeaseRevoke(leaseID))
	revokeResults := applyExtEntries(t, s, []sm.Entry{{Index: 3, Cmd: revokeCmd}})
	if revokeResults[0].Value != 1 {
		t.Fatalf("expected 1 revoked key, got %d", revokeResults[0].Value)
	}

	// Verify delete event.
	select {
	case resp := <-w.Events():
		if len(resp.Events) != 1 {
			t.Fatalf("expected 1 event, got %d", len(resp.Events))
		}
		if resp.Events[0].Type != watch.EventDelete {
			t.Fatalf("expected EventDelete, got %d", resp.Events[0].Type)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for delete event from lease revoke")
	}
}

// ---------------------------------------------------------------------------
// pebble.go: pebbleHandleLeaseGrant invalid payload
// ---------------------------------------------------------------------------

func TestPebbleHandleLeaseGrant_ValidPayload(t *testing.T) {
	s, lr := openStoreWithLessor(t)

	cmd := mustEncode(protocol.EncodeLeaseGrant(30))
	results := applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: cmd}})
	leaseID := int64(results[0].Value)
	if leaseID <= 0 {
		t.Fatalf("expected positive lease ID, got %d", leaseID)
	}
	l := lr.Lookup(leaseID)
	if l == nil {
		t.Fatal("expected lease to exist")
	}
}

// ---------------------------------------------------------------------------
// pebble.go: pebbleHandleLeaseKeepAlive invalid payload
// ---------------------------------------------------------------------------

func TestPebbleHandleLeaseKeepAlive_NonexistentLease(t *testing.T) {
	s, _ := openStoreWithLessor(t)

	cmd := mustEncode(protocol.EncodeLeaseKeepAlive(99999))
	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	// Keep-alive on a nonexistent lease is an idempotent no-op success: a
	// non-nil error from Update() would stall the Raft group, and the apply
	// must not classify it as an application error either -- it carries the
	// not-found outcome back in its own Data tag instead, so
	// the service layer can answer the caller without a second linearized
	// read, while the apply itself stays an unrefused success.
	if err := s.Update(context.Background(), entries, results); err != nil {
		t.Fatalf("Update must not return a fatal error for nonexistent lease: %v", err)
	}
	if _, ok := protocol.DecodeAppError(results[0].Data); ok {
		t.Fatal("expected no app-error for idempotent keep-alive of nonexistent lease")
	}
	if id, ok := protocol.DecodeLeaseKeepAliveNotFound(results[0].Data); !ok || id != 99999 {
		t.Fatalf("expected lease-keep-alive-not-found payload for lease 99999, got ok=%v id=%d", ok, id)
	}
	if results[0].Value != 0 {
		t.Fatalf("expected idempotent result Value 0, got %d", results[0].Value)
	}
}

// ---------------------------------------------------------------------------
// pebble.go: pebbleHandleLeaseRevoke invalid payload
// ---------------------------------------------------------------------------

func TestPebbleHandleLeaseRevoke_NonexistentLease(t *testing.T) {
	s, _ := openStoreWithLessor(t)

	cmd := mustEncode(protocol.EncodeLeaseRevoke(99999))
	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	// Revoke of a nonexistent lease is an idempotent no-op success: a non-nil
	// error from Update() would stall the Raft group.
	if err := s.Update(context.Background(), entries, results); err != nil {
		t.Fatalf("Update must not return a fatal error for nonexistent lease revoke: %v", err)
	}
	if _, ok := protocol.DecodeAppError(results[0].Data); ok {
		t.Fatal("expected no app-error for idempotent revoke of nonexistent lease")
	}
	if results[0].Value != 0 {
		t.Fatalf("expected idempotent result Value 0, got %d", results[0].Value)
	}
}

// ---------------------------------------------------------------------------
// pebble.go: pebbleHandleMVCCPut with hub (watch notification path)
// ---------------------------------------------------------------------------

func TestPebbleHandleMVCCPut_WithHubPrevValue(t *testing.T) {
	s, hub := openStoreWithHub(t)

	// Put initial value.
	putCmd := mustEncode(protocol.EncodeMVCCPut([]byte("mvcc-put-hub"), []byte("v1"), 0))
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: putCmd}})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, err := hub.Watch(ctx, "mvcc-put-hub", watch.WithPrevKV())
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = w.Close() }()

	// Overwrite - prevKv should be captured.
	putCmd2 := mustEncode(protocol.EncodeMVCCPut([]byte("mvcc-put-hub"), []byte("v2"), 0))
	applyExtEntries(t, s, []sm.Entry{{Index: 2, Cmd: putCmd2}})

	select {
	case resp := <-w.Events():
		if len(resp.Events) != 1 {
			t.Fatalf("expected 1 event, got %d", len(resp.Events))
		}
		if resp.Events[0].Type != watch.EventPut {
			t.Fatalf("expected EventPut, got %d", resp.Events[0].Type)
		}
		if resp.Events[0].PrevKv == nil {
			t.Fatal("expected PrevKv to be set")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for overwrite put event")
	}
}

// ---------------------------------------------------------------------------
// pebble.go: pebbleHandlePut/Delete with hub (base KV watch notification)
// ---------------------------------------------------------------------------

func TestPebbleHandlePut_WithHub(t *testing.T) {
	s, hub := openStoreWithHub(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, err := hub.Watch(ctx, "base-put-key")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = w.Close() }()

	putCmd, err := kv.EncodePut([]byte("base-put-key"), []byte("val"))
	if err != nil {
		t.Fatalf("EncodePut: %v", err)
	}
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: putCmd}})

	select {
	case resp := <-w.Events():
		if len(resp.Events) != 1 {
			t.Fatalf("expected 1 event, got %d", len(resp.Events))
		}
		if resp.Events[0].Type != watch.EventPut {
			t.Fatalf("expected EventPut, got %d", resp.Events[0].Type)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for base put event")
	}
}

func TestPebbleHandleDelete_WithHub(t *testing.T) {
	s, hub := openStoreWithHub(t)

	putCmd, err := kv.EncodePut([]byte("base-del-key"), []byte("val"))
	if err != nil {
		t.Fatalf("EncodePut: %v", err)
	}
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: putCmd}})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, err := hub.Watch(ctx, "base-del-key", watch.WithPrevKV())
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = w.Close() }()

	delCmd, err := kv.EncodeDelete([]byte("base-del-key"))
	if err != nil {
		t.Fatalf("EncodeDelete: %v", err)
	}
	applyExtEntries(t, s, []sm.Entry{{Index: 2, Cmd: delCmd}})

	select {
	case resp := <-w.Events():
		if len(resp.Events) != 1 {
			t.Fatalf("expected 1 event, got %d", len(resp.Events))
		}
		if resp.Events[0].Type != watch.EventDelete {
			t.Fatalf("expected EventDelete, got %d", resp.Events[0].Type)
		}
		if resp.Events[0].PrevKv == nil {
			t.Fatal("expected PrevKv to be set for delete")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for base delete event")
	}
}

// ---------------------------------------------------------------------------
// pebble.go: TSDeleteSeries with no time bounds (zero start/end)
// ---------------------------------------------------------------------------

func TestPebbleHandleTSDeleteSeries_NoTimeBounds(t *testing.T) {
	s := openStoreWithTS(t)

	now := time.Now().UnixNano()
	writeCmd := mustEncode(protocol.EncodeTSWrite("ts-del-no-bounds", now, 1.0, nil))
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: writeCmd}})

	// Delete with zero start/end (no time bounds).
	delCmd := mustEncode(protocol.EncodeTSDeleteSeries("ts-del-no-bounds", 0, 0, nil))
	results := applyExtEntries(t, s, []sm.Entry{{Index: 2, Cmd: delCmd}})
	if results[0].Value != 1 {
		t.Fatalf("expected 1, got %d", results[0].Value)
	}
}

// ---------------------------------------------------------------------------
// pebble.go: Lookup - TSGetRetention and TSListMetrics with valid storage
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_Lookup_TSGetRetention(t *testing.T) {
	s := openStoreWithTS(t)

	// Set retention policy first.
	setCmd := mustEncode(protocol.EncodeTSSetRetention("ret-metric", int64(24*time.Hour), int64(time.Minute), 1))
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: setCmd}})

	// Now query it.
	result, err := s.Lookup(context.Background(), timeseries.TSGetRetentionRequest{Metric: "ret-metric"})
	if err != nil {
		t.Fatalf("Lookup TSGetRetentionRequest: %v", err)
	}
	policy := result.(*timeseries.RetentionPolicy)
	if policy.Duration != 24*time.Hour {
		t.Fatalf("expected 24h duration, got %v", policy.Duration)
	}
}

func TestPebbleStateMachine_Lookup_TSAggregate(t *testing.T) {
	s := openStoreWithTS(t)

	now := time.Now()
	writeCmd := mustEncode(protocol.EncodeTSWrite("agg-metric", now.UnixNano(), 42.0, nil))
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: writeCmd}})

	result, err := s.Lookup(context.Background(), timeseries.TSAggregateRequest{
		Metric:   "agg-metric",
		Start:    now.Add(-time.Minute),
		End:      now.Add(time.Minute),
		Func:     timeseries.AggAvg,
		Interval: time.Minute,
	})
	if err != nil {
		t.Fatalf("Lookup TSAggregateRequest: %v", err)
	}
	aggs := result.([]timeseries.AggResult)
	if len(aggs) != 1 || aggs[0].Value != 42 {
		t.Fatalf("aggregates = %+v, want one average of 42", aggs)
	}
}

// ---------------------------------------------------------------------------
// pebble.go: Lookup - IndexScan with valid index
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_Lookup_IndexScan(t *testing.T) {
	s := openExtendedStore(t)

	createCmd := mustEncode(protocol.EncodeIndexCreateOpts("scan_idx", "field", protocol.IndexCreateOptions{Unique: false, Sparse: false, Numeric: false}))
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: createCmd}})

	idx := s.indexes["scan_idx"]
	if err := idx.Put([]byte("10"), []byte("aaa")); err != nil {
		t.Fatalf("index Put: %v", err)
	}
	if err := idx.Put([]byte("20"), []byte("bbb")); err != nil {
		t.Fatalf("index Put: %v", err)
	}

	result, err := s.Lookup(context.Background(), index.IndexScanRequest{
		IndexName: "scan_idx",
		Start:     []byte("aaa"),
		End:       []byte("ccc"),
	})
	if err != nil {
		t.Fatalf("Lookup IndexScanRequest: %v", err)
	}
	scanResult := result.(map[string][][]byte)
	if len(scanResult) == 0 {
		t.Fatal("expected non-empty scan result")
	}
}

// ---------------------------------------------------------------------------
// pebble.go: Lookup - IndexListRequest with no indexes
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_Lookup_IndexListEmpty(t *testing.T) {
	s := openExtendedStore(t)

	result, err := s.Lookup(context.Background(), index.IndexListRequest{})
	if err != nil {
		t.Fatalf("Lookup IndexListRequest: %v", err)
	}
	names := result.([]string)
	if len(names) != 0 {
		t.Fatalf("expected empty index list, got %v", names)
	}
}

// ---------------------------------------------------------------------------
// pebble.go: Transaction compare result Greater/Less/NotEqual
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_Transaction_CompareGreater(t *testing.T) {
	s := openExtendedStore(t)

	putCmd := mustEncode(protocol.EncodeMVCCPut([]byte("gt-key"), []byte("bbb"), 0))
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: putCmd}})

	compare := mustEncode(protocol.EncodeCompare(
		[]byte("gt-key"),
		3, // CompareValue
		1, // Greater
		[]byte("aaa"),
		0, 0, 0,
	))
	successOp := mustEncode(protocol.EncodeOp(protocol.OpMVCCPut, []byte("gt-result"), []byte("yes"), nil, 0))
	cmd := mustEncode(protocol.EncodeTransaction([][]byte{compare}, [][]byte{successOp}, nil))
	results := applyExtEntries(t, s, []sm.Entry{{Index: 2, Cmd: cmd}})

	if len(results[0].Data) == 0 || results[0].Data[0] != 1 {
		t.Fatal("expected transaction to succeed with Greater compare")
	}
}

func TestPebbleStateMachine_Transaction_CompareLess(t *testing.T) {
	s := openExtendedStore(t)

	putCmd := mustEncode(protocol.EncodeMVCCPut([]byte("lt-key"), []byte("aaa"), 0))
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: putCmd}})

	compare := mustEncode(protocol.EncodeCompare(
		[]byte("lt-key"),
		3, // CompareValue
		2, // Less
		[]byte("bbb"),
		0, 0, 0,
	))
	successOp := mustEncode(protocol.EncodeOp(protocol.OpMVCCPut, []byte("lt-result"), []byte("yes"), nil, 0))
	cmd := mustEncode(protocol.EncodeTransaction([][]byte{compare}, [][]byte{successOp}, nil))
	results := applyExtEntries(t, s, []sm.Entry{{Index: 2, Cmd: cmd}})

	if len(results[0].Data) == 0 || results[0].Data[0] != 1 {
		t.Fatal("expected transaction to succeed with Less compare")
	}
}

func TestPebbleStateMachine_Transaction_CompareNotEqual(t *testing.T) {
	s := openExtendedStore(t)

	putCmd := mustEncode(protocol.EncodeMVCCPut([]byte("ne-key"), []byte("hello"), 0))
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: putCmd}})

	compare := mustEncode(protocol.EncodeCompare(
		[]byte("ne-key"),
		3, // CompareValue
		3, // NotEqual
		[]byte("world"),
		0, 0, 0,
	))
	successOp := mustEncode(protocol.EncodeOp(protocol.OpMVCCPut, []byte("ne-result"), []byte("yes"), nil, 0))
	cmd := mustEncode(protocol.EncodeTransaction([][]byte{compare}, [][]byte{successOp}, nil))
	results := applyExtEntries(t, s, []sm.Entry{{Index: 2, Cmd: cmd}})

	if len(results[0].Data) == 0 || results[0].Data[0] != 1 {
		t.Fatal("expected transaction to succeed with NotEqual compare")
	}
}

// ---------------------------------------------------------------------------
// pebble.go: Transaction compare on CreateRevision / ModRevision targets
// ---------------------------------------------------------------------------

// TestPebbleStateMachine_Transaction_RevisionCompareRejected is the regression
// guard for the silent lost-update hazard. A client written against the MVCC
// engine does read-then-CAS; against this non-MVCC state machine its read
// yields revision 0, so an equal-to-0 compare used to pass and the write
// committed — two concurrent writers both "succeeded" and one update was lost
// with no signal. The transaction must now be refused with an actionable
// application error, and crucially the success operations must NOT run.
//
// The refusal is encoded into Result.Data as an app error rather than returned
// as a Go error from Update(): a client-input outcome must never stall the Raft
// apply loop.
func TestPebbleStateMachine_Transaction_RevisionCompareRejected(t *testing.T) {
	for _, tc := range []struct {
		name      string
		target    byte
		key       string
		resultKey string
	}{
		{"create revision", protocol.CompareTargetCreateRevision, "cr-txn-key", "cr-result"},
		{"mod revision", protocol.CompareTargetModRevision, "mr-txn-key", "mr-result"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := openExtendedStore(t)

			putCmd := mustEncode(protocol.EncodeMVCCPut([]byte(tc.key), []byte("val"), 0))
			applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: putCmd}})

			// Compare against revision 0 — the exact shape that used to pass.
			compare := mustEncode(protocol.EncodeCompare([]byte(tc.key), tc.target, 0 /* Equal */, nil, 0, 0, 0))
			successOp := mustEncode(protocol.EncodeOp(protocol.OpMVCCPut, []byte(tc.resultKey), []byte("ok"), nil, 0))
			cmd := mustEncode(protocol.EncodeTransaction([][]byte{compare}, [][]byte{successOp}, nil))
			results := applyExtEntries(t, s, []sm.Entry{{Index: 2, Cmd: cmd}})

			msg, ok := protocol.DecodeAppError(results[0].Data)
			if !ok {
				t.Fatalf("expected an application error for a revision compare on a non-MVCC state machine, got Data=%v", results[0].Data)
			}
			if !strings.Contains(msg, "sm_type") {
				t.Errorf("app error should name the required configuration, got %q", msg)
			}

			// The success operation must not have run — this is the lost update.
			if _, err := s.getKeyInBatch(readBatch(t, s), []byte(tc.resultKey)); err == nil {
				t.Fatalf("success op executed despite the rejected compare: %q was written", tc.resultKey)
			}
		})
	}
}

// TestPebbleStateMachine_Transaction_ValueCompareStillCommits proves the
// rejection above is scoped to revision targets: a value compare still drives a
// transaction to completion on this state machine.
func TestPebbleStateMachine_Transaction_ValueCompareStillCommits(t *testing.T) {
	s := openExtendedStore(t)

	putCmd := mustEncode(protocol.EncodeMVCCPut([]byte("val-txn-key"), []byte("val"), 0))
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: putCmd}})

	compare := mustEncode(protocol.EncodeCompare([]byte("val-txn-key"), protocol.CompareTargetValue, 0 /* Equal */, []byte("val"), 0, 0, 0))
	successOp := mustEncode(protocol.EncodeOp(protocol.OpMVCCPut, []byte("val-result"), []byte("ok"), nil, 0))
	cmd := mustEncode(protocol.EncodeTransaction([][]byte{compare}, [][]byte{successOp}, nil))
	results := applyExtEntries(t, s, []sm.Entry{{Index: 2, Cmd: cmd}})

	if _, isAppErr := protocol.DecodeAppError(results[0].Data); isAppErr {
		t.Fatal("value compare must not be rejected on a non-MVCC state machine")
	}
	if len(results[0].Data) == 0 || results[0].Data[0] != 1 {
		t.Fatal("expected the value-compare transaction to take the success branch")
	}
	if _, err := s.getKeyInBatch(readBatch(t, s), []byte("val-result")); err != nil {
		t.Fatalf("success op did not execute: %v", err)
	}
}

// ---------------------------------------------------------------------------
// pebble.go: Transaction with delete in ops
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_Transaction_WithDeleteOps(t *testing.T) {
	s := openExtendedStore(t)

	putCmd := mustEncode(protocol.EncodeMVCCPut([]byte("txn-del-key"), []byte("val"), 0))
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: putCmd}})

	// Compare value == "val" -> success deletes the key.
	compare := mustEncode(protocol.EncodeCompare(
		[]byte("txn-del-key"),
		3, // CompareValue
		0, // Equal
		[]byte("val"),
		0, 0, 0,
	))
	successOp := mustEncode(protocol.EncodeOp(protocol.OpMVCCDelete, []byte("txn-del-key"), nil, nil, 0))
	cmd := mustEncode(protocol.EncodeTransaction([][]byte{compare}, [][]byte{successOp}, nil))
	results := applyExtEntries(t, s, []sm.Entry{{Index: 2, Cmd: cmd}})

	if len(results[0].Data) == 0 || results[0].Data[0] != 1 {
		t.Fatal("expected transaction to succeed")
	}

	// Key should be gone.
	_, err := s.Lookup(context.Background(), []byte("txn-del-key"))
	if err == nil {
		t.Fatal("expected error for deleted key")
	}
}

// ---------------------------------------------------------------------------
// pebble.go: pebbleHandleMVCCPut with lessor attachment
// ---------------------------------------------------------------------------

func TestPebbleHandleMVCCPut_WithLessorAttachment(t *testing.T) {
	s, lr := openStoreWithLessor(t)

	// Grant a lease.
	grantCmd := mustEncode(protocol.EncodeLeaseGrant(60))
	grantResults := applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: grantCmd}})
	leaseID := int64(grantResults[0].Value)

	// Put with leaseID.
	putCmd := mustEncode(protocol.EncodeMVCCPut([]byte("leased-key"), []byte("val"), leaseID))
	applyExtEntries(t, s, []sm.Entry{{Index: 2, Cmd: putCmd}})

	// Verify key is stored.
	val, err := s.Lookup(context.Background(), []byte("leased-key"))
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if !bytes.Equal(val.([]byte), []byte("val")) {
		t.Fatalf("expected val, got %s", val)
	}

	// Revoke should delete the key.
	revokeCmd := mustEncode(protocol.EncodeLeaseRevoke(leaseID))
	revokeResults := applyExtEntries(t, s, []sm.Entry{{Index: 3, Cmd: revokeCmd}})
	if revokeResults[0].Value != 1 {
		t.Fatalf("expected 1 revoked key, got %d", revokeResults[0].Value)
	}

	// Key should be gone.
	_, err = s.Lookup(context.Background(), []byte("leased-key"))
	if err == nil {
		t.Fatal("expected error for deleted key after lease revoke")
	}

	_ = lr // used for cleanup
}

// ---------------------------------------------------------------------------
// pebble.go: Empty command error path
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_UpdateEmptyCommand(t *testing.T) {
	s := openExtendedStore(t)

	entries := []sm.Entry{{Index: 1, Cmd: []byte{}}}
	results := make([]sm.Result, 1)
	err := s.Update(context.Background(), entries, results)
	if err == nil {
		t.Fatal("expected error for empty command")
	}
}

// ---------------------------------------------------------------------------
// pebble.go: Accessor methods
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_LessorReturnsNil(t *testing.T) {
	s := NewPebbleStateMachine(nil)
	if s.Lessor() != nil {
		t.Fatal("expected nil lessor")
	}
}

func TestPebbleStateMachine_TimeSeriesReturnsNil(t *testing.T) {
	s := NewPebbleStateMachine(nil)
	if s.TimeSeries() != nil {
		t.Fatal("expected nil time series")
	}
}

// ---------------------------------------------------------------------------
// pebble.go: Lookup with string query (PebbleStateMachine)
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_LookupStringKeyNotFound(t *testing.T) {
	s := openStore(t)
	_, err := s.Lookup(context.Background(), "nonexistent")
	if err == nil {
		t.Fatal("expected error for missing key via string")
	}
	var knf *kv.KeyNotFoundError
	if !errors.As(err, &knf) {
		t.Fatalf("expected *KeyNotFoundError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// pebble.go: PebbleStateMachine.listKeys excludes __sys: keys
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_ListKeysExcludesSysKeys(t *testing.T) {
	s := openStore(t)

	// Write system and user keys.
	applyEntries(t, s, []sm.Entry{
		putEntry(1, "__sys:role:admin", "data"),
		putEntry(2, "user:key", "val"),
	})

	val, err := s.Lookup(context.Background(), kv.ListQuery{})
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	keys := val.([]string)
	for _, k := range keys {
		if len(k) >= 6 && k[:6] == "__sys:" {
			t.Fatalf("system key should be excluded: %q", k)
		}
	}
	found := false
	for _, k := range keys {
		if k == "user:key" {
			found = true
			break
		}
	}
	if !found {
		t.Fatal("expected user:key to be present")
	}
}

// ---------------------------------------------------------------------------
// pebble.go: PebbleStateMachine.listKeys excludes TimeSeries internal keys
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_ListKeysExcludesTimeSeriesKeys(t *testing.T) {
	s := openStore(t)

	applyEntries(t, s, []sm.Entry{
		putEntry(1, "ts:metric:cpu:...", "data"),
		putEntry(2, "idx:metric:cpu", "data"),
		putEntry(3, "idx:tag:host:server1", "data"),
		putEntry(4, "retention:cpu", "data"),
		putEntry(5, "user:visible", "val"),
	})

	val, err := s.Lookup(context.Background(), kv.ListQuery{})
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	keys := val.([]string)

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
// pebble.go: isInternalKey helper
// ---------------------------------------------------------------------------

func TestIsInternalKey(t *testing.T) {
	tests := []struct {
		name string
		key  string
		want bool
	}{
		{name: "sys_prefix", key: "__sys:role:admin", want: true},
		{name: "ts_prefix", key: "ts:metric:cpu", want: true},
		{name: "idx_metric_prefix", key: "idx:metric:cpu", want: true},
		{name: "idx_tag_prefix", key: "idx:tag:host:server1", want: true},
		{name: "retention_prefix", key: "retention:cpu", want: true},
		{name: "table_row_prefix", key: "__tbl:shop:1/row", want: true},
		{name: "table_index_prefix", key: "__idx:shop:1:uq_e/a@b", want: true},
		{name: "table_sequence_prefix", key: "__seq:shop:__autoinc:1", want: true},
		{name: "user_key", key: "user:key", want: false},
		{name: "empty_key", key: "", want: false},
		{name: "regular_key", key: "regular-key", want: false},
		{name: "ts_without_colon", key: "tsdata", want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := isInternalKey(tt.key)
			if got != tt.want {
				t.Fatalf("isInternalKey(%q) = %v, want %v", tt.key, got, tt.want)
			}
		})
	}
}

// TestSkipInternalKeyFilter_MatchesTheEnumeratingNamespaces pins the skip
// rule this package's listKeys and scanPrefix consult. The relational row and
// index namespaces must earn the escape -- a table scan reaches this state
// machine as a prefix scan of "__tbl:{db}:{id}/" and would otherwise come back
// empty -- while the namespaces nothing enumerates must not.
func TestSkipInternalKeyFilter_MatchesTheEnumeratingNamespaces(t *testing.T) {
	tests := []struct {
		name   string
		prefix string
		want   bool
	}{
		{name: "system_store", prefix: "__sys:roles/", want: true},
		{name: "table_rows", prefix: "__tbl:shop:1/", want: true},
		{name: "table_index", prefix: "__idx:shop:1:uq_e/", want: true},
		{name: "sequences", prefix: "__seq:", want: false},
		{name: "time_series", prefix: "ts:", want: false},
		{name: "whole_keyspace", prefix: "", want: false},
		{name: "spanning_underscore", prefix: "_", want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := skipInternalKeyFilter(tt.prefix); got != tt.want {
				t.Fatalf("skipInternalKeyFilter(%q) = %v, want %v", tt.prefix, got, tt.want)
			}
		})
	}
}

// TestPebbleStateMachine_ListAndScanGuardTheRelationalKeyspace exercises both
// halves of the guard through the state machine itself: a whole-keyspace
// enumeration must not disclose relational keys, and an enumeration rooted at
// the table's own prefix must return them.
func TestPebbleStateMachine_ListAndScanGuardTheRelationalKeyspace(t *testing.T) {
	s := openStore(t)

	seed := []struct{ key, value string }{
		{"app/a", "user data"},
		{"__tbl:shop:1/row", "classified"},
		{"__idx:shop:1:uq_e/a@b", "pk"},
		{"__seq:shop:__tableid", "counter"},
	}
	entries := make([]sm.Entry, len(seed))
	for i, kvp := range seed {
		entries[i] = putEntry(uint64(i+1), kvp.key, kvp.value)
	}
	applyEntries(t, s, entries)

	keys, err := s.listKeys("")
	if err != nil {
		t.Fatalf("listKeys: %v", err)
	}
	if len(keys) != 1 || keys[0] != "app/a" {
		t.Fatalf("listKeys(\"\") = %q, want only the user key", keys)
	}

	pairs, err := s.scanPrefix(&statemachine.PrefixQuery{})
	if err != nil {
		t.Fatalf("scanPrefix: %v", err)
	}
	if len(pairs) != 1 {
		t.Fatalf("scanPrefix(\"\") = %v, want only the user key", pairs)
	}

	rows, err := s.scanPrefix(&statemachine.PrefixQuery{Prefix: []byte("__tbl:shop:1/")})
	if err != nil {
		t.Fatalf("scanPrefix rows: %v", err)
	}
	if string(rows["__tbl:shop:1/row"]) != "classified" {
		t.Fatalf("the table's own scan returned %v -- the guard is hiding the relational layer from its own rows", rows)
	}
}

// TestPebbleStateMachine_LookupRichQuery dispatches a rich time-series query
// through Lookup against a store that has time-series storage configured,
// which is the branch the "time-series storage not configured" refusal beside
// it guards.
func TestPebbleStateMachine_LookupRichQuery(t *testing.T) {
	s := openStoreWithTS(t)

	got, err := s.Lookup(context.Background(), timeseries.TSRichQueryRequest{
		Request: &timeseries.QueryRequest{
			Metric:    "cpu",
			StartTime: time.Unix(0, 0),
			EndTime:   time.Unix(0, 0).Add(time.Hour),
		},
	})
	if err != nil {
		t.Fatalf("Lookup rich query: %v", err)
	}
	if _, ok := got.(*timeseries.QueryResult); !ok {
		t.Fatalf("Lookup rich query returned %T, want *timeseries.QueryResult", got)
	}
}

// TestPebbleStateMachine_PutIfAbsentNotifiesWatchers checks the notification
// half of a successful conditional put: a watcher must see the created key.
// The declined case carries no notification because nothing changed, so this
// is the only path that emits one.
func TestPebbleStateMachine_PutIfAbsentNotifiesWatchers(t *testing.T) {
	s, hub := openStoreWithHub(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	w, err := hub.Watch(ctx, "fresh")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = w.Close() }()

	results := applyEntries(t, s, []sm.Entry{
		mvccPutIfAbsentEntry(1, []byte("fresh"), []byte("v")),
	})
	if results[0].Value != kv.ResultStored {
		t.Fatalf("PutIfAbsent on an absent key returned %d, want stored", results[0].Value)
	}

	select {
	case resp := <-w.Events():
		if len(resp.Events) != 1 || resp.Events[0].Type != watch.EventPut {
			t.Fatalf("expected one put event, got %+v", resp.Events)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for the conditional put's watch event")
	}
}

// ---------------------------------------------------------------------------
// pebble.go: PebbleStateMachine listKeys all-0xFF prefix upper bound
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_ListKeysAllFFPrefix(t *testing.T) {
	s := openStore(t)

	// Use a prefix that's all 0xFF - prefixUpperBound returns nil.
	val, err := s.Lookup(context.Background(), kv.ListQuery{Prefix: string([]byte{0xFF, 0xFF})})
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	keys := val.([]string)
	if len(keys) != 0 {
		t.Fatalf("expected empty keys, got %v", keys)
	}
}
