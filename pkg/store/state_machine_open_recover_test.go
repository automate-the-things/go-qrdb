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
	"encoding/binary"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// ---------------------------------------------------------------------------
// mvcc.go: Open with enableTimeSeries
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_OpenWithTimeSeries(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	s := NewMVCCStateMachine(nil)
	s.enableTimeSeries = true

	idx, err := s.Open(context.Background(), dir, nil)
	if err != nil {
		t.Fatalf("Open with TS enabled: %v", err)
	}
	if idx != 0 {
		t.Fatalf("expected 0 for fresh DB, got %d", idx)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	if s.TimeSeries() == nil {
		t.Fatal("expected time-series storage to be initialized")
	}
}

func TestPebbleStateMachine_OpenWithTimeSeries(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	s := NewPebbleStateMachine(nil)
	s.enableTimeSeries = true

	idx, err := s.Open(context.Background(), dir, nil)
	if err != nil {
		t.Fatalf("Open with TS enabled: %v", err)
	}
	if idx != 0 {
		t.Fatalf("expected 0 for fresh DB, got %d", idx)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	if s.ts == nil {
		t.Fatal("expected time-series storage to be initialized")
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: GetHash on not-opened state machine
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_GetHashNotOpened(t *testing.T) {
	s := NewMVCCStateMachine(nil)

	_, err := s.GetHash()
	if err == nil {
		t.Fatal("expected error for GetHash on unopened state machine")
	}
	var noe *NotOpenError
	if !errors.As(err, &noe) {
		t.Fatalf("expected *NotOpenError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: Update on not-opened state machine
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_UpdateNotOpened(t *testing.T) {
	s := NewMVCCStateMachine(nil)

	entries := []sm.Entry{{Index: 1, Cmd: mustEncode(protocol.EncodeMVCCPut([]byte("k"), []byte("v"), 0))}}
	results := make([]sm.Result, 1)
	err := s.Update(context.Background(), entries, results)
	if err == nil {
		t.Fatal("expected error for Update on unopened state machine")
	}
	var noe *NotOpenError
	if !errors.As(err, &noe) {
		t.Fatalf("expected *NotOpenError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: Lookup on not-opened state machine
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_LookupNotOpened(t *testing.T) {
	s := NewMVCCStateMachine(nil)

	_, err := s.Lookup(context.Background(), []byte("k"))
	if err == nil {
		t.Fatal("expected error for Lookup on unopened state machine")
	}
	var noe *NotOpenError
	if !errors.As(err, &noe) {
		t.Fatalf("expected *NotOpenError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: SaveSnapshot with failing writer
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_SaveSnapshotWriteFailure(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	applyMVCCEntries(t, s, []sm.Entry{
		mvccPutEntry(1, []byte("snap-key"), []byte("snap-val"), 0),
	})
	if err := s.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}

	snapCtx, err := s.PrepareSnapshot()
	if err != nil {
		t.Fatalf("PrepareSnapshot: %v", err)
	}

	err = s.SaveSnapshot(context.Background(), snapCtx, errWriter{}, nil)
	if err == nil {
		t.Fatal("expected error from SaveSnapshot with failing writer")
	}
	var se *SnapshotError
	if !errors.As(err, &se) {
		t.Fatalf("expected *SnapshotError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: Close on already-closed state machine (idempotent)
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_CloseIdempotent(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	// Second close should be a no-op.
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: RecoverFromSnapshot on not-opened state machine
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_RecoverFromSnapshotNotOpened(t *testing.T) {
	s := NewMVCCStateMachine(nil)

	var buf bytes.Buffer
	err := s.RecoverFromSnapshot(context.Background(), &buf, nil)
	if err == nil {
		t.Fatal("expected error for RecoverFromSnapshot on unopened state machine")
	}
	var noe *NotOpenError
	if !errors.As(err, &noe) {
		t.Fatalf("expected *NotOpenError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: SaveSnapshot with invalid snapshot context type
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_SaveSnapshotInvalidContextType(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	err := s.SaveSnapshot(context.Background(), "not-a-snapshot", nil, nil)
	if err == nil {
		t.Fatal("expected error for invalid snapshot context type")
	}
	var se *SnapshotError
	if !errors.As(err, &se) {
		t.Fatalf("expected *SnapshotError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// mvcc.go: Store accessor
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_StoreNilWhenNotOpened(t *testing.T) {
	s := NewMVCCStateMachine(nil)
	if s.Store() != nil {
		t.Fatal("expected nil store before Open")
	}
}

func TestMVCCStateMachine_StoreNonNilAfterOpen(t *testing.T) {
	s := newTestMVCCStateMachine(t)
	if s.Store() == nil {
		t.Fatal("expected non-nil store after Open")
	}
}

// ---------------------------------------------------------------------------
// PebbleStateMachine: Open error paths
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_OpenWithTimeSeriesEnabled(t *testing.T) {
	s := NewPebbleStateMachine(nil)
	s.enableTimeSeries = true
	dir := filepath.Join(t.TempDir(), "db")

	idx, err := s.Open(context.Background(), dir, nil)
	if err != nil {
		t.Fatalf("Open with TS: %v", err)
	}
	if idx != 0 {
		t.Fatalf("expected 0 for fresh DB, got %d", idx)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	if s.ts == nil {
		t.Fatal("expected time-series storage to be initialized")
	}
}

// ---------------------------------------------------------------------------
// PebbleStateMachine: clearAll with empty database
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_ClearAll_EmptyDB(t *testing.T) {
	s := openExtendedStore(t)

	// clearAll on an empty database exercises the !iter.First() early-return path.
	// This is exercised indirectly via RecoverFromSnapshot on an empty source.
	var buf bytes.Buffer
	snapCtx, err := s.PrepareSnapshot()
	if err != nil {
		t.Fatalf("PrepareSnapshot: %v", err)
	}
	if err := s.SaveSnapshot(context.Background(), snapCtx, &buf, nil); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}

	// Apply some data.
	applyExtEntries(t, s, []sm.Entry{
		{Index: 1, Cmd: mustEncode(protocol.EncodeMVCCPut([]byte("pre-snap"), []byte("val"), 0))},
	})

	// Recover from the empty snapshot -- clearAll on a non-empty DB.
	snapCtx2, err := s.PrepareSnapshot()
	if err != nil {
		t.Fatalf("PrepareSnapshot 2: %v", err)
	}
	var buf2 bytes.Buffer
	if err := s.SaveSnapshot(context.Background(), snapCtx2, &buf2, nil); err != nil {
		t.Fatalf("SaveSnapshot 2: %v", err)
	}

	// Restore from the original empty snapshot.
	if err := s.RecoverFromSnapshot(context.Background(), &buf, nil); err != nil {
		t.Fatalf("RecoverFromSnapshot empty: %v", err)
	}

	// The pre-snap key should no longer exist.
	_, err = s.Lookup(context.Background(), []byte("pre-snap"))
	if err == nil {
		t.Fatal("expected error for key cleared by snapshot recovery")
	}
}

func TestPebbleStateMachine_ClearAll_ViaSnapshotRecovery(t *testing.T) {
	src := openExtendedStore(t)
	dst := openExtendedStore(t)

	// Put one key in src.
	applyExtEntries(t, src, []sm.Entry{
		{Index: 1, Cmd: mustEncode(protocol.EncodeMVCCPut([]byte("snap-key"), []byte("snap-val"), 0))},
	})
	if err := src.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}

	// Put a different key in dst (to exercise clearAll on non-empty).
	applyExtEntries(t, dst, []sm.Entry{
		{Index: 1, Cmd: mustEncode(protocol.EncodeMVCCPut([]byte("old-key"), []byte("old-val"), 0))},
	})

	// Take snapshot of src and apply to dst.
	snapCtx, err := src.PrepareSnapshot()
	if err != nil {
		t.Fatalf("PrepareSnapshot: %v", err)
	}
	var buf bytes.Buffer
	if err := src.SaveSnapshot(context.Background(), snapCtx, &buf, nil); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}

	if err := dst.RecoverFromSnapshot(context.Background(), &buf, nil); err != nil {
		t.Fatalf("RecoverFromSnapshot: %v", err)
	}

	// dst should now have snap-key, not old-key.
	val, err := dst.Lookup(context.Background(), []byte("snap-key"))
	if err != nil {
		t.Fatalf("Lookup snap-key: %v", err)
	}
	if !bytes.Equal(val.([]byte), []byte("snap-val")) {
		t.Fatalf("expected snap-val, got %s", val)
	}

	_, err = dst.Lookup(context.Background(), []byte("old-key"))
	if err == nil {
		t.Fatal("expected old-key to be cleared after snapshot recovery")
	}
}

// ---------------------------------------------------------------------------
// MVCCStateMachine: Lessor before Open
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_LessorBeforeOpen(t *testing.T) {
	s := NewMVCCStateMachine(nil)
	lr := lease.NewLessor()
	defer lr.Close()

	// Before Open, Lessor() returns the pre-configured lessor directly.
	s.SetLessor(lr)
	if s.Lessor() != lr {
		t.Fatal("expected the pre-Open lessor to be returned")
	}
}

func TestMVCCStateMachine_LessorAfterOpen(t *testing.T) {
	s := NewMVCCStateMachine(nil)
	lr := lease.NewLessor()
	s.SetLessor(lr)
	dir := t.TempDir()
	if _, err := s.Open(context.Background(), dir, nil); err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		lr.Close()
		_ = s.Close(context.Background())
	})

	// After Open, Lessor() delegates through the engine.
	got := s.Lessor()
	if got != lr {
		t.Fatal("expected the configured lessor after open")
	}
}

func TestMVCCStateMachine_LessorNilWhenNotSet(t *testing.T) {
	s := NewMVCCStateMachine(nil)

	// No lessor configured, no engine open -- should return nil without panic.
	if s.Lessor() != nil {
		t.Fatal("expected nil lessor when not configured")
	}
}

// ---------------------------------------------------------------------------
// MVCCStateMachine: Open error paths
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_OpenWithLessor(t *testing.T) {
	s := NewMVCCStateMachine(nil)
	lr := lease.NewLessor()
	s.SetLessor(lr)
	dir := t.TempDir()
	idx, err := s.Open(context.Background(), dir, nil)
	if err != nil {
		t.Fatalf("Open with lessor: %v", err)
	}
	if idx != 0 {
		t.Fatalf("expected 0 for fresh DB, got %d", idx)
	}
	t.Cleanup(func() {
		lr.Close()
		_ = s.Close(context.Background())
	})

	if s.Lessor() != lr {
		t.Fatal("expected the configured lessor after open")
	}
}

func TestMVCCStateMachine_OpenWithHub(t *testing.T) {
	s := NewMVCCStateMachine(nil)
	hub := watch.NewHub()
	s.SetWatchHub(hub)
	dir := t.TempDir()
	idx, err := s.Open(context.Background(), dir, nil)
	if err != nil {
		t.Fatalf("Open with hub: %v", err)
	}
	if idx != 0 {
		t.Fatalf("expected 0 for fresh DB, got %d", idx)
	}
	t.Cleanup(func() {
		hub.Close()
		_ = s.Close(context.Background())
	})

	// The opened state machine publishes to the hub.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, err := hub.Watch(ctx, "open-hub")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	applyMVCCEntries(t, s, []sm.Entry{mvccPutEntry(1, []byte("open-hub"), []byte("v"), 0)})
	select {
	case resp := <-w.Events():
		if len(resp.Events) != 1 || resp.Events[0].Type != watch.EventPut {
			t.Fatalf("events = %+v, want one put", resp.Events)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for the put event")
	}
}

// ---------------------------------------------------------------------------
// MVCCStateMachine: clearAll via snapshot recovery
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_ClearAll_ViaSnapshotRecovery(t *testing.T) {
	src := newTestMVCCStateMachine(t)
	dst := newTestMVCCStateMachine(t)

	// Put keys in src.
	applyMVCCEntries(t, src, []sm.Entry{
		mvccPutEntry(1, []byte("mvcc-snap-key"), []byte("mvcc-snap-val"), 0),
	})
	if err := src.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}

	// Put a different key in dst.
	applyMVCCEntries(t, dst, []sm.Entry{
		mvccPutEntry(1, []byte("mvcc-old-key"), []byte("mvcc-old-val"), 0),
	})

	// Save snapshot from src.
	snapCtx, err := src.PrepareSnapshot()
	if err != nil {
		t.Fatalf("PrepareSnapshot: %v", err)
	}
	var buf bytes.Buffer
	if err := src.SaveSnapshot(context.Background(), snapCtx, &buf, nil); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}

	// Recover dst from src's snapshot.
	if err := dst.RecoverFromSnapshot(context.Background(), &buf, nil); err != nil {
		t.Fatalf("RecoverFromSnapshot: %v", err)
	}

	// dst should have mvcc-snap-key.
	val, err := dst.Lookup(context.Background(), service.MVCCGetQuery{Key: []byte("mvcc-snap-key")})
	if err != nil {
		t.Fatalf("Lookup mvcc-snap-key: %v", err)
	}
	kv := val.(*service.KeyValue)
	if !bytes.Equal(kv.Value, []byte("mvcc-snap-val")) {
		t.Fatalf("expected mvcc-snap-val, got %q", kv.Value)
	}

	// dst should not have mvcc-old-key.
	_, err = dst.Lookup(context.Background(), service.MVCCGetQuery{Key: []byte("mvcc-old-key")})
	if err == nil {
		t.Fatal("expected mvcc-old-key to be cleared after snapshot recovery")
	}
}

// ---------------------------------------------------------------------------
// MVCCStateMachine: GetHash with data
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_GetHash_EmptyDB(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	h, err := s.GetHash()
	if err != nil {
		t.Fatalf("GetHash empty: %v", err)
	}
	// The xxhash64 of no input: an empty database contributes no key.
	if want := uint64(0xef46db3751d8e999); h != want {
		t.Fatalf("GetHash of an empty database = %#x, want %#x", h, want)
	}
}

// ---------------------------------------------------------------------------
// MVCCStateMachine: Update - revision persisted in batch
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_Update_PersistsRevision(t *testing.T) {
	dir := t.TempDir()
	s := NewMVCCStateMachine(nil)
	if _, err := s.Open(context.Background(), dir, nil); err != nil {
		t.Fatalf("Open: %v", err)
	}

	applyMVCCEntries(t, s, []sm.Entry{
		mvccPutEntry(1, []byte("rev-key"), []byte("v1"), 0),
		mvccPutEntry(2, []byte("rev-key2"), []byte("v2"), 0),
	})

	rev, err := s.Lookup(context.Background(), service.MVCCRevisionQuery{})
	if err != nil {
		t.Fatalf("Lookup revision: %v", err)
	}
	revVal := rev.(int64)
	if revVal <= 0 {
		t.Fatalf("expected positive revision, got %d", revVal)
	}

	// Close and reopen -- last applied index should be restored.
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	s2 := NewMVCCStateMachine(nil)
	idx, err := s2.Open(context.Background(), dir, nil)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	t.Cleanup(func() { _ = s2.Close(context.Background()) })

	if idx != 2 {
		t.Fatalf("expected last applied index 2, got %d", idx)
	}
	rev, err = s2.Lookup(context.Background(), service.MVCCRevisionQuery{})
	if err != nil {
		t.Fatalf("Lookup revision after reopen: %v", err)
	}
	if rev.(int64) != revVal {
		t.Fatalf("revision after reopen = %d, want %d", rev, revVal)
	}
}

// ---------------------------------------------------------------------------
// MVCCStateMachine: readLastApplied with a malformed value
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_ReadLastApplied_MalformedValue(t *testing.T) {
	// Open a pebble DB directly and write a malformed lastApplied value.
	dir := filepath.Join(t.TempDir(), "db")
	db, err := pebble.Open(dir, nil)
	if err != nil {
		t.Fatalf("pebble.Open: %v", err)
	}

	// Write a malformed value (not 8 bytes) for the last applied key.
	if err := db.Set([]byte(metaKeyLastApplied), []byte{0x01, 0x02, 0x03}, pebble.Sync); err != nil {
		t.Fatalf("Set malformed: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}

	// Open the MVCCStateMachine -- it should return 0 for malformed data.
	s := NewMVCCStateMachine(nil)
	idx, err := s.Open(context.Background(), dir, nil)
	if err != nil {
		t.Fatalf("Open with malformed last applied: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	// 3-byte value != 8 bytes, so readLastApplied returns 0.
	if idx != 0 {
		t.Fatalf("expected 0 for malformed last applied, got %d", idx)
	}
}

// ---------------------------------------------------------------------------
// MVCCStateMachine: SaveSnapshot round-trip
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_SaveSnapshot_RoundTrip(t *testing.T) {
	s := newTestMVCCStateMachine(t)

	applyMVCCEntries(t, s, []sm.Entry{
		mvccPutEntry(1, []byte("snap-k1"), []byte("snap-v1"), 0),
		mvccPutEntry(2, []byte("snap-k2"), []byte("snap-v2"), 0),
	})
	if err := s.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}

	snapCtx, err := s.PrepareSnapshot()
	if err != nil {
		t.Fatalf("PrepareSnapshot: %v", err)
	}

	var buf bytes.Buffer
	if err := s.SaveSnapshot(context.Background(), snapCtx, &buf, nil); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}

	// Recover into a fresh state machine.
	s2 := newTestMVCCStateMachine(t)
	if err := s2.RecoverFromSnapshot(context.Background(), &buf, nil); err != nil {
		t.Fatalf("RecoverFromSnapshot: %v", err)
	}

	for _, tc := range []struct {
		key, val string
	}{
		{"snap-k1", "snap-v1"},
		{"snap-k2", "snap-v2"},
	} {
		result, err := s2.Lookup(context.Background(), service.MVCCGetQuery{Key: []byte(tc.key)})
		if err != nil {
			t.Fatalf("Lookup %s: %v", tc.key, err)
		}
		kv := result.(*service.KeyValue)
		if !bytes.Equal(kv.Value, []byte(tc.val)) {
			t.Fatalf("expected %s, got %q", tc.val, kv.Value)
		}
	}
}

// ---------------------------------------------------------------------------
// MVCCStateMachine: RecoverFromSnapshot
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_RecoverFromSnapshot_WithTimeSeries(t *testing.T) {
	// Verify that RecoverFromSnapshot preserves time-series when enabled.
	src := NewMVCCStateMachine(nil)
	src.enableTimeSeries = true
	srcDir := filepath.Join(t.TempDir(), "src")
	if _, err := src.Open(context.Background(), srcDir, nil); err != nil {
		t.Fatalf("src Open: %v", err)
	}
	t.Cleanup(func() { _ = src.Close(context.Background()) })

	at := time.Unix(1700000000, 0)
	applyMVCCEntries(t, src, []sm.Entry{
		mvccPutEntry(1, []byte("ts-key"), []byte("ts-val"), 0),
		{Index: 2, Cmd: mustEncode(protocol.EncodeTSWrite("snap-metric", at.UnixNano(), 42, nil))},
	})
	if err := src.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}

	snapCtx, err := src.PrepareSnapshot()
	if err != nil {
		t.Fatalf("PrepareSnapshot: %v", err)
	}
	var buf bytes.Buffer
	if err := src.SaveSnapshot(context.Background(), snapCtx, &buf, nil); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}

	dst := NewMVCCStateMachine(nil)
	dst.enableTimeSeries = true
	dstDir := filepath.Join(t.TempDir(), "dst")
	if _, err := dst.Open(context.Background(), dstDir, nil); err != nil {
		t.Fatalf("dst Open: %v", err)
	}
	t.Cleanup(func() { _ = dst.Close(context.Background()) })

	if err := dst.RecoverFromSnapshot(context.Background(), &buf, nil); err != nil {
		t.Fatalf("RecoverFromSnapshot: %v", err)
	}

	result, err := dst.Lookup(context.Background(), service.MVCCGetQuery{Key: []byte("ts-key")})
	if err != nil {
		t.Fatalf("Lookup ts-key: %v", err)
	}
	kv := result.(*service.KeyValue)
	if !bytes.Equal(kv.Value, []byte("ts-val")) {
		t.Fatalf("expected ts-val, got %q", kv.Value)
	}

	result, err = dst.Lookup(context.Background(), timeseries.TSQueryRequest{
		Metric: "snap-metric", Start: at.Add(-time.Minute), End: at.Add(time.Minute),
	})
	if err != nil {
		t.Fatalf("Lookup snap-metric: %v", err)
	}
	points := result.([]timeseries.DataPoint)
	if len(points) != 1 || points[0].Value != 42 {
		t.Fatalf("points after recovery = %+v, want the one written point", points)
	}
}

// ---------------------------------------------------------------------------
// MVCCStateMachine: Open with hub and lessor
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_OpenWithHubAndLessor(t *testing.T) {
	s := NewMVCCStateMachine(nil)
	hub := watch.NewHub()
	lr := lease.NewLessor()
	s.SetWatchHub(hub)
	s.SetLessor(lr)
	dir := filepath.Join(t.TempDir(), "db")

	_, err := s.Open(context.Background(), dir, nil)
	if err != nil {
		t.Fatalf("Open with hub+lessor: %v", err)
	}
	t.Cleanup(func() {
		lr.Close()
		_ = s.Close(context.Background())
	})
}

// ---------------------------------------------------------------------------
// MVCCStateMachine: readLastApplied with persisted value
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_ReadLastApplied_WithPersistedValue(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	s := NewMVCCStateMachine(nil)

	_, err := s.Open(context.Background(), dir, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	entries := []sm.Entry{
		{Index: 1, Cmd: mustEncode(protocol.EncodeMVCCPut([]byte("key"), []byte("val"), 0))},
		{Index: 2, Cmd: mustEncode(protocol.EncodeMVCCPut([]byte("key2"), []byte("val2"), 0))},
	}
	results := make([]sm.Result, len(entries))
	if err := s.Update(context.Background(), entries, results); err != nil {
		t.Fatalf("Update: %v", err)
	}

	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen — readLastApplied should load the persisted value.
	s2 := NewMVCCStateMachine(nil)
	lastApplied, err := s2.Open(context.Background(), dir, nil)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	t.Cleanup(func() { _ = s2.Close(context.Background()) })

	if lastApplied != 2 {
		t.Errorf("expected lastApplied=2, got %d", lastApplied)
	}
}

// ---------------------------------------------------------------------------
// MVCCStateMachine: Update — not open error
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_Update_NotOpen(t *testing.T) {
	s := NewMVCCStateMachine(nil)
	entries := []sm.Entry{{Index: 1, Cmd: mustEncode(protocol.EncodeMVCCPut([]byte("k"), []byte("v"), 0))}}
	results := make([]sm.Result, 1)
	err := s.Update(context.Background(), entries, results)
	if err == nil {
		t.Fatal("expected error for not-open state machine")
	}
	var ne *NotOpenError
	if !errors.As(err, &ne) {
		t.Fatalf("expected *NotOpenError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// MVCCStateMachine: clearAll — empty database path (iter.First() returns false)
// ---------------------------------------------------------------------------

// TestMVCCStateMachine_ClearAll_EmptyDB exercises the early-return path in
// clearAll when the PebbleDB has no keys (iter.First() == false).
// We recover from an empty snapshot on a freshly-opened machine that has no
// data, so clearAll operates on an empty database.
func TestMVCCStateMachine_ClearAll_EmptyDB(t *testing.T) {
	// Build an empty snapshot from a freshly-opened MVCC machine.
	src := newTestMVCCStateMachine(t)

	snapCtx, err := src.PrepareSnapshot()
	if err != nil {
		t.Fatalf("PrepareSnapshot: %v", err)
	}
	var buf bytes.Buffer
	if err := src.SaveSnapshot(context.Background(), snapCtx, &buf, nil); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}

	// Recover into a second empty machine — clearAll hits the no-keys path.
	dst := newTestMVCCStateMachine(t)
	if err := dst.RecoverFromSnapshot(context.Background(), &buf, nil); err != nil {
		t.Fatalf("RecoverFromSnapshot on empty snapshot: %v", err)
	}
}

// ---------------------------------------------------------------------------
// MVCCStateMachine: GetHash — not open
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_GetHash_NotOpen(t *testing.T) {
	s := NewMVCCStateMachine(nil)
	_, err := s.GetHash()
	if err == nil {
		t.Fatal("expected error for GetHash on closed state machine")
	}
	var ne *NotOpenError
	if !errors.As(err, &ne) {
		t.Fatalf("expected *NotOpenError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// PebbleStateMachine: Open — readLastApplied with persisted value
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_ReadLastApplied_WithPersistedValue(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	s := NewPebbleStateMachine(nil)

	idx, err := s.Open(context.Background(), dir, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if idx != 0 {
		t.Fatalf("expected 0 for fresh DB, got %d", idx)
	}

	cmd, err := kv.EncodePut([]byte("k"), []byte("v"))
	if err != nil {
		t.Fatalf("EncodePut: %v", err)
	}
	results := make([]sm.Result, 1)
	if err := s.Update(context.Background(), []sm.Entry{{Index: 5, Cmd: cmd}}, results); err != nil {
		t.Fatalf("Update: %v", err)
	}

	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	s2 := NewPebbleStateMachine(nil)
	lastApplied, err := s2.Open(context.Background(), dir, nil)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	t.Cleanup(func() { _ = s2.Close(context.Background()) })

	if lastApplied != 5 {
		t.Errorf("expected lastApplied=5, got %d", lastApplied)
	}
}

// ---------------------------------------------------------------------------
// PebbleStateMachine: SaveSnapshot/RecoverFromSnapshot with data
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_Snapshot_WithData(t *testing.T) {
	src := openExtendedStore(t)
	dst := openExtendedStore(t)

	applyExtEntries(t, src, []sm.Entry{
		{Index: 1, Cmd: mustEncode(protocol.EncodeMVCCPut([]byte("snap-key"), []byte("snap-val"), 0))},
	})

	snapCtx, err := src.PrepareSnapshot()
	if err != nil {
		t.Fatalf("PrepareSnapshot: %v", err)
	}
	var buf bytes.Buffer
	if err := src.SaveSnapshot(context.Background(), snapCtx, &buf, nil); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}

	// Put data in dst so clearAll is exercised.
	applyExtEntries(t, dst, []sm.Entry{
		{Index: 1, Cmd: mustEncode(protocol.EncodeMVCCPut([]byte("old-key"), []byte("old-val"), 0))},
	})

	if err := dst.RecoverFromSnapshot(context.Background(), &buf, nil); err != nil {
		t.Fatalf("RecoverFromSnapshot: %v", err)
	}

	val, err := dst.Lookup(context.Background(), []byte("snap-key"))
	if err != nil {
		t.Fatalf("Lookup snap-key: %v", err)
	}
	if !bytes.Equal(val.([]byte), []byte("snap-val")) {
		t.Errorf("expected snap-val, got %s", val)
	}

	_, err = dst.Lookup(context.Background(), []byte("old-key"))
	if err == nil {
		t.Fatal("expected old-key to be cleared after snapshot recovery")
	}
}

// ---------------------------------------------------------------------------
// PebbleStateMachine: clearAll — empty database path
// ---------------------------------------------------------------------------

// TestPebbleStateMachine_ClearAll_EmptySnapshotRecovery exercises the early-return
// path in PebbleStateMachine.clearAll when pebble has no keys, via RecoverFromSnapshot.
func TestPebbleStateMachine_ClearAll_EmptySnapshotRecovery(t *testing.T) {
	// Take a snapshot of a fresh pebble machine (empty DB).
	src := openExtendedStore(t)
	snapCtx, err := src.PrepareSnapshot()
	if err != nil {
		t.Fatalf("PrepareSnapshot: %v", err)
	}
	var buf bytes.Buffer
	if err := src.SaveSnapshot(context.Background(), snapCtx, &buf, nil); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}

	// Recover into another empty machine — clearAll hits iter.First()==false.
	dst := openExtendedStore(t)
	if err := dst.RecoverFromSnapshot(context.Background(), &buf, nil); err != nil {
		t.Fatalf("RecoverFromSnapshot on empty pebble snapshot: %v", err)
	}
}

// ---------------------------------------------------------------------------
// MVCCStateMachine: snapshot save/recover with data
// ---------------------------------------------------------------------------

func TestMVCCStateMachine_SnapshotWithData(t *testing.T) {
	src := newTestMVCCStateMachine(t)
	dst := newTestMVCCStateMachine(t)

	entries := []sm.Entry{
		{Index: 1, Cmd: mustEncode(protocol.EncodeMVCCPut([]byte("snap-key"), []byte("snap-val"), 0))},
	}
	results := make([]sm.Result, 1)
	if err := src.Update(context.Background(), entries, results); err != nil {
		t.Fatalf("Update src: %v", err)
	}

	snapCtx, err := src.PrepareSnapshot()
	if err != nil {
		t.Fatalf("PrepareSnapshot: %v", err)
	}
	var buf bytes.Buffer
	if err := src.SaveSnapshot(context.Background(), snapCtx, &buf, nil); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}

	// Apply data to dst so clearAll is exercised during recovery.
	dstEntries := []sm.Entry{
		{Index: 1, Cmd: mustEncode(protocol.EncodeMVCCPut([]byte("dst-key"), []byte("dst-val"), 0))},
	}
	dstResults := make([]sm.Result, 1)
	if err := dst.Update(context.Background(), dstEntries, dstResults); err != nil {
		t.Fatalf("Update dst: %v", err)
	}

	if err := dst.RecoverFromSnapshot(context.Background(), &buf, nil); err != nil {
		t.Fatalf("RecoverFromSnapshot: %v", err)
	}

	// snap-key should be readable in dst.
	_, err = dst.Lookup(context.Background(), []byte("snap-key"))
	if err != nil {
		t.Fatalf("Lookup snap-key after recover: %v", err)
	}
}

// ---------------------------------------------------------------------------
// pebble.go: clearAll on empty DB
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_ClearAllEmptyDB(t *testing.T) {
	s := openExtendedStore(t)

	// RecoverFromSnapshot on empty DB triggers clearAll with no keys.
	var buf bytes.Buffer
	if err := binary.Write(&buf, binary.LittleEndian, uint32(1)); err != nil {
		t.Fatal(err)
	}
	key := []byte("k")
	val := []byte("v")
	if err := binary.Write(&buf, binary.LittleEndian, uint32(len(key))); err != nil {
		t.Fatal(err)
	}
	buf.Write(key)
	if err := binary.Write(&buf, binary.LittleEndian, uint32(len(val))); err != nil {
		t.Fatal(err)
	}
	buf.Write(val)

	// This should succeed even though clearAll iterates empty DB.
	if err := s.RecoverFromSnapshot(context.Background(), bytes.NewReader(buf.Bytes()), nil); err != nil {
		t.Fatalf("RecoverFromSnapshot on empty DB: %v", err)
	}

	// Verify the recovered key exists.
	result, err := s.Lookup(context.Background(), []byte("k"))
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if !bytes.Equal(result.([]byte), []byte("v")) {
		t.Fatalf("expected 'v', got %s", result)
	}
}

// ---------------------------------------------------------------------------
// pebble.go: SaveSnapshot with failing writer (PebbleStateMachine)
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_SaveSnapshotWriteError(t *testing.T) {
	s := openStore(t)

	applyEntries(t, s, []sm.Entry{putEntry(1, "k", "v")})
	if err := s.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	snapCtx, err := s.PrepareSnapshot()
	if err != nil {
		t.Fatalf("PrepareSnapshot: %v", err)
	}

	err = s.SaveSnapshot(context.Background(), snapCtx, errWriter{}, nil)
	if err == nil {
		t.Fatal("expected error from SaveSnapshot with failing writer")
	}
	var se *SnapshotError
	if !errors.As(err, &se) {
		t.Fatalf("expected *SnapshotError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// pebble.go: PebbleStateMachine with corrupted lastApplied metadata
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_OpenWithCorruptedLastApplied(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")

	db, err := pebble.Open(dir, &pebble.Options{})
	if err != nil {
		t.Fatalf("pebble.Open: %v", err)
	}
	if err := db.Set([]byte(metaKeyLastApplied), []byte{1, 2, 3, 4, 5}, pebble.Sync); err != nil {
		t.Fatalf("Set corrupted metadata: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	s := NewPebbleStateMachine(nil)
	idx, err := s.Open(context.Background(), dir, nil)
	if err != nil {
		t.Fatalf("Open with corrupted metadata: %v", err)
	}
	if idx != 0 {
		t.Fatalf("expected last applied 0 for corrupted metadata, got %d", idx)
	}
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// ---------------------------------------------------------------------------
// pebble.go: isInternalKey helper
// ---------------------------------------------------------------------------

// TestPebbleStateMachine_ClearAllOnEmptyDB checks the empty-database path of
// the snapshot recovery helper: a node recovering into a store that holds
// nothing has no range to delete, and that is a no-op rather than an error.
func TestPebbleStateMachine_ClearAllOnEmptyDB(t *testing.T) {
	s := openStore(t)
	if err := s.clearAll(); err != nil {
		t.Fatalf("clearAll on an empty database: %v", err)
	}
}

// ---------------------------------------------------------------------------
// pebble.go: PebbleStateMachine SaveSnapshot empty DB count=0
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_SaveSnapshotEmptyDBVerifyCount(t *testing.T) {
	s := openStore(t)

	if err := s.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	snapCtx, err := s.PrepareSnapshot()
	if err != nil {
		t.Fatalf("PrepareSnapshot: %v", err)
	}

	var buf bytes.Buffer
	if err := s.SaveSnapshot(context.Background(), snapCtx, &buf, nil); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}

	if buf.Len() < 4 {
		t.Fatalf("expected at least 4 bytes, got %d", buf.Len())
	}
	count := binary.LittleEndian.Uint32(buf.Bytes()[:4])
	if count != 0 {
		t.Fatalf("expected count 0 for empty DB snapshot, got %d", count)
	}
}

// ---------------------------------------------------------------------------
// pebble.go: SnapshotExcludesMetadata for PebbleStateMachine
// ---------------------------------------------------------------------------

func TestPebbleStateMachine_SnapshotExcludesMetadata(t *testing.T) {
	s := openStore(t)

	applyEntries(t, s, []sm.Entry{putEntry(1, "userkey", "val")})

	if err := s.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	snapCtx, err := s.PrepareSnapshot()
	if err != nil {
		t.Fatalf("PrepareSnapshot: %v", err)
	}

	var buf bytes.Buffer
	if err := s.SaveSnapshot(context.Background(), snapCtx, &buf, nil); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}

	if bytes.Contains(buf.Bytes(), []byte(metaKeyLastApplied)) {
		t.Fatal("the snapshot carries the last-applied metadata key")
	}

	// Recover on a second store.
	s2 := openStore(t)
	if err := s2.RecoverFromSnapshot(context.Background(), bytes.NewReader(buf.Bytes()), nil); err != nil {
		t.Fatalf("RecoverFromSnapshot: %v", err)
	}

	val, err := s2.Lookup(context.Background(), []byte("userkey"))
	if err != nil {
		t.Fatalf("Lookup after recover: %v", err)
	}
	if !bytes.Equal(val.([]byte), []byte("val")) {
		t.Fatalf("expected 'val', got %q", val)
	}
}
