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
	"strings"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// ---------------------------------------------------------------------------
// pebble.go: pebbleEvaluateCompare - additional target branches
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

func TestMVCCStateMachine_SetWatchHub(t *testing.T) {
	s := NewMVCCStateMachine(nil)
	hub := watch.NewHub()
	s.SetWatchHub(hub)
	defer hub.Close()

	// Hub should be set (no public accessor, but exercise the path).
	if s.hub != hub {
		t.Fatal("expected hub to be set")
	}
}

func TestMVCCStateMachine_SetLessor(t *testing.T) {
	s := NewMVCCStateMachine(nil)
	lr := lease.NewLessor()
	s.SetLessor(lr)
	defer lr.Close()

	if s.Lessor() != lr {
		t.Fatal("expected lessor to be set")
	}
}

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
// factory.go: WithWALDir option
// ---------------------------------------------------------------------------

func TestWithWALDir_SetsWALDir(t *testing.T) {
	walDir := t.TempDir()
	opt := WithWALDir(walDir)
	pOpts := &pebble.Options{}
	opt(pOpts)
	if pOpts.WALDir != walDir {
		t.Fatalf("expected WALDir %q, got %q", walDir, pOpts.WALDir)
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

// TestPebbleStateMachine_PutIfAbsentNotifiesWatchers covers the notification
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

// TestPebbleStateMachine_ClearAllOnEmptyDB covers the empty-database path of
// the snapshot recovery helper: a node recovering into a store that holds
// nothing has no range to delete, and that is a no-op rather than an error.
func TestPebbleStateMachine_ClearAllOnEmptyDB(t *testing.T) {
	s := openStore(t)
	batch := s.db.NewIndexedBatch()
	defer func() { _ = batch.Close() }()
	if err := s.stageClearAll(batch); err != nil {
		t.Fatalf("stageClearAll on an empty database: %v", err)
	}
	if !batch.Empty() {
		t.Errorf("stageClearAll on an empty database staged %d operations; want none", batch.Count())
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
