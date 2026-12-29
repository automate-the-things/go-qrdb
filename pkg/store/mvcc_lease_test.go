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

package store

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/clock/clocktest"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// ---------------------------------------------------------------------------
// Lease integration helpers
// ---------------------------------------------------------------------------

// newTestMVCCWithLessor creates an MVCCStateMachine with a lessor attached,
// opens it, and registers cleanup. It returns both the state machine and lessor.
func newTestMVCCWithLessor(t *testing.T) (*MVCCStateMachine, *lease.Lessor) {
	t.Helper()
	s, lr, _ := newTestMVCCWithLessorClock(t)
	return s, lr
}

// newTestMVCCWithLessorClock is newTestMVCCWithLessor with the Lessor on a
// fake clock, returned so a test asserts lease expiry exactly instead of
// against the wall clock.
func newTestMVCCWithLessorClock(t *testing.T) (*MVCCStateMachine, *lease.Lessor, *clocktest.Fake) {
	t.Helper()
	dir := t.TempDir()
	clk := clocktest.New()
	lr := lease.NewLessor(lease.WithClock(clk))
	s := NewMVCCStateMachine(nil)
	s.SetLessor(lr)
	ctx := context.Background()
	_, err := s.Open(ctx, dir, make(chan struct{}))
	if err != nil {
		t.Fatalf("open mvcc sm: %v", err)
	}
	t.Cleanup(func() {
		lr.Close()
		_ = s.Close(ctx)
	})
	return s, lr, clk
}

// applyLeaseEntries applies a set of encoded commands through the state
// machine's Update method at consecutive indices starting from the given base.
func applyLeaseEntries(t *testing.T, s *MVCCStateMachine, baseIndex uint64, cmds ...[]byte) []sm.Result {
	t.Helper()
	entries := make([]sm.Entry, len(cmds))
	results := make([]sm.Result, len(cmds))
	for i, cmd := range cmds {
		entries[i] = sm.Entry{Index: baseIndex + uint64(i), Cmd: cmd}
	}
	if err := s.Update(context.Background(), entries, results); err != nil {
		t.Fatalf("Update failed: %v", err)
	}
	return results
}

// ---------------------------------------------------------------------------
// SetLessor
// ---------------------------------------------------------------------------

func TestMVCCLease_SetLessor_AttachesLessor(t *testing.T) {
	s := NewMVCCStateMachine(nil)
	if s.Lessor() != nil {
		t.Fatal("expected nil lessor before SetLessor")
	}

	lr := lease.NewLessor()
	s.SetLessor(lr)

	got := s.Lessor()
	if got == nil {
		t.Fatal("expected non-nil lessor after SetLessor")
	}
	if got != lr {
		t.Fatal("Lessor() returned a different lessor than what was set")
	}
}

func TestMVCCLease_SetLessor_Nil(t *testing.T) {
	s := NewMVCCStateMachine(nil)
	lr := lease.NewLessor()
	s.SetLessor(lr)

	if s.Lessor() == nil {
		t.Fatal("expected non-nil lessor")
	}

	// Setting nil should be safe and clear the lessor.
	s.SetLessor(nil)
	if s.Lessor() != nil {
		t.Fatal("expected nil lessor after SetLessor(nil)")
	}
}

// ---------------------------------------------------------------------------
// LeaseGrant
// ---------------------------------------------------------------------------

func TestMVCCLease_LeaseGrant_CreatesLease(t *testing.T) {
	s, lr := newTestMVCCWithLessor(t)

	cmd := mustEncode(protocol.EncodeLeaseGrant(60))
	results := applyLeaseEntries(t, s, 1, cmd)

	leaseID := int64(results[0].Value)
	if leaseID <= 0 {
		t.Fatalf("expected lease ID > 0, got %d", leaseID)
	}

	// Verify the lessor actually tracks the lease.
	info := lr.Lookup(leaseID)
	if info == nil {
		t.Fatalf("lessor does not know about lease %d", leaseID)
	}
	if info.TTL != 60 {
		t.Fatalf("expected TTL 60, got %d", info.TTL)
	}
	if info.GrantedTTL != 60 {
		t.Fatalf("expected GrantedTTL 60, got %d", info.GrantedTTL)
	}
}

func TestMVCCLease_LeaseGrant_InvalidTTL(t *testing.T) {
	s, _ := newTestMVCCWithLessor(t)

	// TTL of 0 should cause the lessor to reject the grant as a non-fatal
	// app-error (a Go error from Update() would stall the Raft group).
	cmd := mustEncode(protocol.EncodeLeaseGrant(0))
	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	if err := s.Update(context.Background(), entries, results); err != nil {
		t.Fatalf("Update must not return a fatal error for TTL=0: %v", err)
	}
	if _, kind, ok := protocol.DecodeAppErrorKind(results[0].Data); !ok || kind != protocol.AppErrorInvalid {
		t.Fatalf("TTL=0 result: ok=%v kind=%d; want an AppErrorInvalid refusal — the caller's "+
			"TTL is wrong, not the node (go-qrdb#557)", ok, kind)
	}
}

func TestMVCCLease_LeaseGrant_InvalidPayload(t *testing.T) {
	s, _ := newTestMVCCWithLessor(t)

	// Construct a command with OpLeaseGrant but a truncated payload (< 8 bytes).
	cmd := []byte{protocol.OpLeaseGrant, 0x01, 0x02}
	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	err := s.Update(context.Background(), entries, results)
	if err == nil {
		t.Fatal("expected error for invalid lease grant payload")
	}
}

func TestMVCCLease_LeaseGrant_NoLessor(t *testing.T) {
	dir := t.TempDir()
	s := NewMVCCStateMachine(nil)
	// Deliberately do NOT set a lessor.
	ctx := context.Background()
	_, err := s.Open(ctx, dir, make(chan struct{}))
	if err != nil {
		t.Fatalf("open mvcc sm: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(ctx) })

	cmd := mustEncode(protocol.EncodeLeaseGrant(60))
	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	if err = s.Update(context.Background(), entries, results); err != nil {
		t.Fatalf("Update must not return a fatal error granting lease without lessor: %v", err)
	}
	if _, kind, ok := protocol.DecodeAppErrorKind(results[0].Data); !ok || kind != protocol.AppErrorCapability {
		t.Fatalf("grant without a lessor: ok=%v kind=%d; want an AppErrorCapability refusal — "+
			"this state machine was built without leases (go-qrdb#557)", ok, kind)
	}
}

// ---------------------------------------------------------------------------
// LeaseRevoke
// ---------------------------------------------------------------------------

func TestMVCCLease_LeaseRevoke_NoLessor(t *testing.T) {
	dir := t.TempDir()
	s := NewMVCCStateMachine(nil)
	ctx := context.Background()
	_, err := s.Open(ctx, dir, make(chan struct{}))
	if err != nil {
		t.Fatalf("open mvcc sm: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(ctx) })

	cmd := mustEncode(protocol.EncodeLeaseRevoke(1))
	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	if err = s.Update(context.Background(), entries, results); err != nil {
		t.Fatalf("Update must not return a fatal error revoking lease without lessor: %v", err)
	}
	if _, kind, ok := protocol.DecodeAppErrorKind(results[0].Data); !ok || kind != protocol.AppErrorCapability {
		t.Fatalf("revoke without a lessor: ok=%v kind=%d; want AppErrorCapability", ok, kind)
	}
}

func TestMVCCLease_LeaseRevoke_InvalidPayload(t *testing.T) {
	s, _ := newTestMVCCWithLessor(t)

	// Construct a command with OpLeaseRevoke but a truncated payload.
	cmd := []byte{protocol.OpLeaseRevoke, 0x01}
	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	err := s.Update(context.Background(), entries, results)
	if err == nil {
		t.Fatal("expected error for invalid lease revoke payload")
	}
}

func TestMVCCLease_LeaseRevoke_NonExistentLease(t *testing.T) {
	s, _ := newTestMVCCWithLessor(t)

	// Revoking a non-existent lease is a no-op success (idempotent). A
	// non-nil error from a Raft Update() handler permanently stalls the
	// cluster, so revoke-not-found must succeed without error.
	cmd := mustEncode(protocol.EncodeLeaseRevoke(99999))
	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	if err := s.Update(context.Background(), entries, results); err != nil {
		t.Fatalf("revoke non-existent: expected no-op success, got error: %v", err)
	}
	// Value is 0: no attached keys were deleted.
	if results[0].Value != 0 {
		t.Fatalf("revoke non-existent: expected result 0, got %d", results[0].Value)
	}
}

func TestMVCCLease_LeaseRevoke_NoAttachedKeys(t *testing.T) {
	s, lr := newTestMVCCWithLessor(t)

	// Grant a lease but attach no keys.
	grantCmd := mustEncode(protocol.EncodeLeaseGrant(60))
	grantResults := applyLeaseEntries(t, s, 1, grantCmd)
	leaseID := int64(grantResults[0].Value)

	// Revoke should succeed with 0 detached keys.
	revokeCmd := mustEncode(protocol.EncodeLeaseRevoke(leaseID))
	revokeResults := applyLeaseEntries(t, s, 2, revokeCmd)

	if revokeResults[0].Value != 0 {
		t.Fatalf("expected 0 detached keys, got %d", revokeResults[0].Value)
	}

	// Lease should be gone.
	if lr.Lookup(leaseID) != nil {
		t.Fatal("expected lease to be revoked")
	}
}

func TestMVCCLease_LeaseRevoke_DeletesAttachedKeys(t *testing.T) {
	s, lr := newTestMVCCWithLessor(t)

	// 1. Grant a lease.
	grantCmd := mustEncode(protocol.EncodeLeaseGrant(300))
	grantResults := applyLeaseEntries(t, s, 1, grantCmd)
	leaseID := int64(grantResults[0].Value)

	// 2. Put a key with the lease.
	putCmd := mustEncode(protocol.EncodeMVCCPut([]byte("session/abc"), []byte("alive"), leaseID))
	applyLeaseEntries(t, s, 2, putCmd)

	// Verify key exists.
	val, err := s.Lookup(context.Background(), service.MVCCGetQuery{Key: []byte("session/abc")})
	if err != nil {
		t.Fatalf("expected key to exist: %v", err)
	}
	kv := val.(*service.KeyValue)
	if !bytes.Equal(kv.Value, []byte("alive")) {
		t.Fatalf("expected value 'alive', got %q", kv.Value)
	}

	// Verify key is attached to the lease.
	info := lr.Lookup(leaseID)
	if info == nil {
		t.Fatal("lease should exist before revoke")
	}
	if len(info.Keys) != 1 {
		t.Fatalf("expected 1 attached key, got %d", len(info.Keys))
	}

	// 3. Revoke the lease.
	revokeCmd := mustEncode(protocol.EncodeLeaseRevoke(leaseID))
	revokeResults := applyLeaseEntries(t, s, 3, revokeCmd)

	// Result.Value should contain the count of detached keys.
	if revokeResults[0].Value != 1 {
		t.Fatalf("expected 1 detached key, got %d", revokeResults[0].Value)
	}

	// 4. Verify the key is deleted (MVCC returns an error for deleted keys).
	_, err = s.Lookup(context.Background(), service.MVCCGetQuery{Key: []byte("session/abc")})
	if err == nil {
		t.Fatal("expected error for deleted key after lease revoke")
	}

	// 5. Verify the lease is gone.
	if lr.Lookup(leaseID) != nil {
		t.Fatal("expected lease to be revoked")
	}
}

// ---------------------------------------------------------------------------
// LeaseKeepAlive
// ---------------------------------------------------------------------------

func TestMVCCLease_LeaseKeepAlive_ResetsExpiry(t *testing.T) {
	s, lr, clk := newTestMVCCWithLessorClock(t)

	grantCmd := mustEncode(protocol.EncodeLeaseGrant(10))
	grantResults := applyLeaseEntries(t, s, 1, grantCmd)
	leaseID := int64(grantResults[0].Value)

	// Let most of the TTL run out so the reset is observable.
	clk.Advance(7 * time.Second)
	infoBefore := lr.Lookup(leaseID)
	if infoBefore == nil {
		t.Fatal("lease not found after grant")
	}
	if infoBefore.RemainingTTL != 3 {
		t.Fatalf("remaining TTL 7s into a 10s lease = %d, want 3", infoBefore.RemainingTTL)
	}

	keepAliveCmd := mustEncode(protocol.EncodeLeaseKeepAlive(leaseID))
	keepAliveResults := applyLeaseEntries(t, s, 2, keepAliveCmd)

	if int64(keepAliveResults[0].Value) != leaseID {
		t.Fatalf("expected keep-alive to return lease ID %d, got %d", leaseID, keepAliveResults[0].Value)
	}

	infoAfter := lr.Lookup(leaseID)
	if infoAfter == nil {
		t.Fatal("lease not found after keep-alive")
	}

	// Keep-alive resets expiry to the full TTL from the clock's now.
	if infoAfter.RemainingTTL != 10 {
		t.Fatalf("remaining TTL after keep-alive = %d, want 10", infoAfter.RemainingTTL)
	}
}

func TestMVCCLease_LeaseKeepAlive_NonExistentLease(t *testing.T) {
	s, _ := newTestMVCCWithLessor(t)

	// KeepAlive on a non-existent lease is a no-op success (idempotent). A
	// non-nil error from a Raft Update() handler permanently stalls the
	// cluster, so keepalive-not-found must succeed without error.
	cmd := mustEncode(protocol.EncodeLeaseKeepAlive(99999))
	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	if err := s.Update(context.Background(), entries, results); err != nil {
		t.Fatalf("keepalive non-existent: expected no-op success, got error: %v", err)
	}
	// Value is 0 when the lease is not found (no lease ID echoed back).
	if results[0].Value != 0 {
		t.Fatalf("keepalive non-existent: expected result 0, got %d", results[0].Value)
	}
}

func TestMVCCLease_LeaseKeepAlive_InvalidPayload(t *testing.T) {
	s, _ := newTestMVCCWithLessor(t)

	// Construct a command with OpLeaseKeepAlive but a truncated payload.
	cmd := []byte{protocol.OpLeaseKeepAlive, 0x01, 0x02, 0x03}
	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	err := s.Update(context.Background(), entries, results)
	if err == nil {
		t.Fatal("expected error for invalid lease keep-alive payload")
	}
}

func TestMVCCLease_LeaseKeepAlive_NoLessor(t *testing.T) {
	dir := t.TempDir()
	s := NewMVCCStateMachine(nil)
	ctx := context.Background()
	_, err := s.Open(ctx, dir, make(chan struct{}))
	if err != nil {
		t.Fatalf("open mvcc sm: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(ctx) })

	cmd := mustEncode(protocol.EncodeLeaseKeepAlive(999))
	entries := []sm.Entry{{Index: 1, Cmd: cmd}}
	results := make([]sm.Result, 1)
	if err = s.Update(context.Background(), entries, results); err != nil {
		t.Fatalf("Update must not return a fatal error on keep-alive without lessor: %v", err)
	}
	if _, ok := protocol.DecodeAppError(results[0].Data); !ok {
		t.Fatal("expected app-error payload when keep-alive without lessor")
	}
}

// ---------------------------------------------------------------------------
// Lookup: LeaseTimeToLiveQuery
// ---------------------------------------------------------------------------

func TestMVCCLease_Lookup_LeaseTimeToLive(t *testing.T) {
	s, _ := newTestMVCCWithLessor(t)

	// Grant a lease.
	grantCmd := mustEncode(protocol.EncodeLeaseGrant(120))
	grantResults := applyLeaseEntries(t, s, 1, grantCmd)
	leaseID := int64(grantResults[0].Value)

	// Lookup using LeaseTimeToLiveQuery.
	result, err := s.Lookup(context.Background(), service.LeaseTimeToLiveQuery{ID: leaseID})
	if err != nil {
		t.Fatalf("lookup lease TTL: %v", err)
	}

	l, ok := result.(*service.Lease)
	if !ok {
		t.Fatalf("expected *service.Lease, got %T", result)
	}
	if l.ID != leaseID {
		t.Fatalf("expected lease ID %d, got %d", leaseID, l.ID)
	}
	if l.TTL != 120 {
		t.Fatalf("expected TTL 120, got %d", l.TTL)
	}
	if l.GrantedTTL != 120 {
		t.Fatalf("expected GrantedTTL 120, got %d", l.GrantedTTL)
	}
	if l.RemainingTTL != 120 {
		t.Fatalf("expected RemainingTTL 120 on an unadvanced clock, got %d", l.RemainingTTL)
	}
}

func TestMVCCLease_Lookup_LeaseTimeToLive_WithKeys(t *testing.T) {
	s, _ := newTestMVCCWithLessor(t)

	// Grant a lease and attach keys.
	grantCmd := mustEncode(protocol.EncodeLeaseGrant(60))
	grantResults := applyLeaseEntries(t, s, 1, grantCmd)
	leaseID := int64(grantResults[0].Value)

	putCmd1 := mustEncode(protocol.EncodeMVCCPut([]byte("key1"), []byte("val1"), leaseID))
	putCmd2 := mustEncode(protocol.EncodeMVCCPut([]byte("key2"), []byte("val2"), leaseID))
	applyLeaseEntries(t, s, 2, putCmd1, putCmd2)

	// Lookup should include keys.
	result, err := s.Lookup(context.Background(), service.LeaseTimeToLiveQuery{ID: leaseID})
	if err != nil {
		t.Fatalf("lookup lease TTL: %v", err)
	}

	l := result.(*service.Lease)
	if len(l.Keys) != 2 {
		t.Fatalf("expected 2 attached keys, got %d", len(l.Keys))
	}

	// Verify both keys are present (order is not guaranteed).
	keySet := make(map[string]struct{})
	for _, k := range l.Keys {
		keySet[string(k)] = struct{}{}
	}
	if _, ok := keySet["key1"]; !ok {
		t.Fatal("expected key1 in lease keys")
	}
	if _, ok := keySet["key2"]; !ok {
		t.Fatal("expected key2 in lease keys")
	}
}

// ---------------------------------------------------------------------------
// Lookup: LeasesQuery
// ---------------------------------------------------------------------------

func TestMVCCLease_Lookup_LeasesQuery(t *testing.T) {
	s, _ := newTestMVCCWithLessor(t)

	// Grant multiple leases.
	grantCmd1 := mustEncode(protocol.EncodeLeaseGrant(30))
	grantCmd2 := mustEncode(protocol.EncodeLeaseGrant(60))
	grantCmd3 := mustEncode(protocol.EncodeLeaseGrant(90))
	results := applyLeaseEntries(t, s, 1, grantCmd1, grantCmd2, grantCmd3)

	leaseIDs := make(map[int64]struct{})
	for _, r := range results {
		leaseIDs[int64(r.Value)] = struct{}{}
	}

	// Lookup all leases.
	result, err := s.Lookup(context.Background(), service.LeasesQuery{})
	if err != nil {
		t.Fatalf("lookup leases: %v", err)
	}

	leases, ok := result.([]*service.Lease)
	if !ok {
		t.Fatalf("expected []*service.Lease, got %T", result)
	}
	if len(leases) != 3 {
		t.Fatalf("expected 3 leases, got %d", len(leases))
	}

	// Verify all lease IDs are present.
	for _, l := range leases {
		if _, ok := leaseIDs[l.ID]; !ok {
			t.Fatalf("unexpected lease ID %d in results", l.ID)
		}
		delete(leaseIDs, l.ID)
	}
	if len(leaseIDs) != 0 {
		t.Fatalf("missing lease IDs: %v", leaseIDs)
	}
}

func TestMVCCLease_Lookup_LeasesQuery_NoLessor(t *testing.T) {
	dir := t.TempDir()
	s := NewMVCCStateMachine(nil)
	ctx := context.Background()
	_, err := s.Open(ctx, dir, make(chan struct{}))
	if err != nil {
		t.Fatalf("open mvcc sm: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(ctx) })

	_, err = s.Lookup(context.Background(), service.LeasesQuery{})
	if err == nil {
		t.Fatal("expected error for leases lookup without lessor")
	}

	var iqe *engine.InvalidQueryError
	if !errors.As(err, &iqe) {
		t.Fatalf("expected *engine.InvalidQueryError, got %T: %v", err, err)
	}
}

func TestMVCCLease_Lookup_LeasesQuery_Empty(t *testing.T) {
	s, _ := newTestMVCCWithLessor(t)

	// No leases granted.
	result, err := s.Lookup(context.Background(), service.LeasesQuery{})
	if err != nil {
		t.Fatalf("lookup leases: %v", err)
	}

	leases, ok := result.([]*service.Lease)
	if !ok {
		t.Fatalf("expected []*service.Lease, got %T", result)
	}
	if len(leases) != 0 {
		t.Fatalf("expected 0 leases, got %d", len(leases))
	}
}

// ---------------------------------------------------------------------------
// Lookup: lease not found
// ---------------------------------------------------------------------------

// TestMVCCLease_Lookup_LeaseNotFound pins go-qrdb#387: MVCCStateMachine.Lookup
// delegates to engine.MVCCEngine.Lookup, which must answer a missing lease
// with *service.LeaseNotFoundError -- the typed error every transport's
// error mapping recognizes -- rather than the generic *engine.InvalidQueryError
// this used to pin.
func TestMVCCLease_Lookup_LeaseNotFound(t *testing.T) {
	s, _ := newTestMVCCWithLessor(t)

	_, err := s.Lookup(context.Background(), service.LeaseTimeToLiveQuery{ID: 999999})
	if err == nil {
		t.Fatal("expected error for non-existent lease")
	}

	var lnf *service.LeaseNotFoundError
	if !errors.As(err, &lnf) {
		t.Fatalf("expected *service.LeaseNotFoundError, got %T: %v", err, err)
	}
	if lnf.LeaseID != 999999 {
		t.Errorf("LeaseID = %d, want 999999", lnf.LeaseID)
	}
}

func TestMVCCLease_Lookup_LeaseNotFound_NoLessor(t *testing.T) {
	dir := t.TempDir()
	s := NewMVCCStateMachine(nil)
	ctx := context.Background()
	_, err := s.Open(ctx, dir, make(chan struct{}))
	if err != nil {
		t.Fatalf("open mvcc sm: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(ctx) })

	_, err = s.Lookup(context.Background(), service.LeaseTimeToLiveQuery{ID: 1})
	if err == nil {
		t.Fatal("expected error for lease lookup without lessor")
	}

	var iqe *engine.InvalidQueryError
	if !errors.As(err, &iqe) {
		t.Fatalf("expected *engine.InvalidQueryError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// Put: attaches key to lease
// ---------------------------------------------------------------------------

func TestMVCCLease_Put_AttachesKeyToLease(t *testing.T) {
	s, lr := newTestMVCCWithLessor(t)

	// Grant a lease.
	grantCmd := mustEncode(protocol.EncodeLeaseGrant(60))
	grantResults := applyLeaseEntries(t, s, 1, grantCmd)
	leaseID := int64(grantResults[0].Value)

	// Put a key with the lease.
	putCmd := mustEncode(protocol.EncodeMVCCPut([]byte("mykey"), []byte("myval"), leaseID))
	applyLeaseEntries(t, s, 2, putCmd)

	// Verify the key is attached to the lease.
	info := lr.Lookup(leaseID)
	if info == nil {
		t.Fatal("lease not found")
	}
	if len(info.Keys) != 1 {
		t.Fatalf("expected 1 key attached to lease, got %d", len(info.Keys))
	}
	if !bytes.Equal(info.Keys[0], []byte("mykey")) {
		t.Fatalf("expected attached key 'mykey', got %q", info.Keys[0])
	}

	// Verify the key value through lookup.
	val, err := s.Lookup(context.Background(), service.MVCCGetQuery{Key: []byte("mykey")})
	if err != nil {
		t.Fatalf("lookup key: %v", err)
	}
	kv := val.(*service.KeyValue)
	if !bytes.Equal(kv.Value, []byte("myval")) {
		t.Fatalf("expected value 'myval', got %q", kv.Value)
	}
	if kv.LeaseID != leaseID {
		t.Fatalf("expected leaseID %d on key, got %d", leaseID, kv.LeaseID)
	}
}

func TestMVCCLease_Put_AttachesMultipleKeysToLease(t *testing.T) {
	s, lr := newTestMVCCWithLessor(t)

	// Grant a lease.
	grantCmd := mustEncode(protocol.EncodeLeaseGrant(120))
	grantResults := applyLeaseEntries(t, s, 1, grantCmd)
	leaseID := int64(grantResults[0].Value)

	// Put multiple keys with the same lease.
	putCmd1 := mustEncode(protocol.EncodeMVCCPut([]byte("a"), []byte("1"), leaseID))
	putCmd2 := mustEncode(protocol.EncodeMVCCPut([]byte("b"), []byte("2"), leaseID))
	putCmd3 := mustEncode(protocol.EncodeMVCCPut([]byte("c"), []byte("3"), leaseID))
	applyLeaseEntries(t, s, 2, putCmd1, putCmd2, putCmd3)

	info := lr.Lookup(leaseID)
	if info == nil {
		t.Fatal("lease not found")
	}
	if len(info.Keys) != 3 {
		t.Fatalf("expected 3 keys attached to lease, got %d", len(info.Keys))
	}

	keySet := make(map[string]struct{})
	for _, k := range info.Keys {
		keySet[string(k)] = struct{}{}
	}
	for _, expected := range []string{"a", "b", "c"} {
		if _, ok := keySet[expected]; !ok {
			t.Fatalf("expected key %q in lease keys", expected)
		}
	}
}
