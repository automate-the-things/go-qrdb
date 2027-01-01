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

package lifecycle

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/homecoord"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// TestLocalHome_PoolMoveKeepsMemoryRecords: a volume-pool move closes the
// tenant's barrier and reopens it as a new StorageBarrier over the same key;
// the tenant's memory home comes back with its records.
func TestLocalHome_PoolMoveKeepsMemoryRecords(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	mem := f.newHomesOn(t, database.BackendMemory)
	before := f.addTenant(t, "acme")
	if err := openHome(t, mem, before).Store().Put(ctx, "user/1", []byte("alice")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := f.reg.CloseVolumeTenant(ctx, "acme"); err != nil {
		t.Fatalf("CloseVolumeTenant: %v", err)
	}
	if err := f.reg.ReopenVolumeTenant(ctx, "acme"); err != nil {
		t.Fatalf("ReopenVolumeTenant: %v", err)
	}
	after := f.barrier(t, "acme")
	if after.Barrier() == before.Barrier() {
		t.Fatal("the move did not build a new barrier; the test proves nothing")
	}
	if after.IsSealed() {
		if err := f.reg.UnsealTenant(ctx, "acme", seal.Credentials{}); err != nil {
			t.Fatalf("UnsealTenant: %v", err)
		}
	}
	v, err := openHome(t, mem, after).Store().Get(ctx, "user/1")
	if err != nil || string(v) != "alice" {
		t.Fatalf("Get after the move = %q, %v; want alice", v, err)
	}
}

// TestLocalHome_MemorySealKeepsRecords: on a memory node a seal and unseal
// of a tenant keeps its home's records (its IAM and keyring live there).
func TestLocalHome_MemorySealKeepsRecords(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	mem := f.newHomesOn(t, database.BackendMemory)
	tb := f.addTenant(t, "acme")
	h, err := mem.openUnleased(tb)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := h.Store().Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := f.reg.SealTenant("acme"); err != nil {
		t.Fatalf("SealTenant: %v", err)
	}
	if _, ok := mem.homes["acme"]; ok {
		t.Fatal("the memory home is still open after its barrier sealed")
	}
	if err := f.reg.UnsealTenant(ctx, "acme", seal.Credentials{}); err != nil {
		t.Fatalf("UnsealTenant: %v", err)
	}
	h, err = mem.openUnleased(f.barrier(t, "acme"))
	if err != nil {
		t.Fatalf("Open after unseal: %v", err)
	}
	if v, err := h.Store().Get(ctx, "k"); err != nil || string(v) != "v" {
		t.Fatalf("Get after seal and unseal = %q, %v; want v", v, err)
	}
	if err := mem.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if len(mem.mem) != 0 {
		t.Fatal("Close kept a memory home store")
	}
}

// TestLocalHome_SealedMemoryHomeHoldsNoPlaintext: once its barrier seals, a
// memory home keeps its records only encrypted under the barrier: no live
// store remains and the kept bytes do not hold the record.
func TestLocalHome_SealedMemoryHomeHoldsNoPlaintext(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	mem := f.newHomesOn(t, database.BackendMemory)
	marker := []byte("qrdb1729plaintextmarker")
	if err := openHome(t, mem, f.addTenant(t, "acme")).Store().Put(ctx, "user/1", marker); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := f.reg.SealTenant("acme"); err != nil {
		t.Fatalf("SealTenant: %v", err)
	}
	mem.mu.Lock()
	kept, ok := mem.mem["acme"]
	_, open := mem.homes["acme"]
	mem.mu.Unlock()
	if open {
		t.Fatal("the memory home is still open after its barrier sealed")
	}
	if !ok || len(kept) == 0 {
		t.Fatal("the memory home kept no records across the seal")
	}
	if bytes.Contains(kept, marker) {
		t.Fatal("the sealed memory home keeps the record in plaintext")
	}
}

// TestLocalHome_MemoryRecordsOfAnotherKeyDropped: records kept under a key
// the tenant's barrier does not hold (an earlier incarnation of the tenant)
// are not restored.
func TestLocalHome_MemoryRecordsOfAnotherKeyDropped(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	mem := f.newHomesOn(t, database.BackendMemory)
	other := f.addTenant(t, "other")
	plain, err := encodeMemHomeRecords(map[string]string{"user/1": "ghost"})
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	sealed, err := other.Barrier().Encrypt(plain)
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	tb := f.addTenant(t, "acme")
	mem.mu.Lock()
	mem.mem["acme"] = sealed
	mem.mu.Unlock()
	if ok, err := openHome(t, mem, tb).Store().Exists(ctx, "user/1"); err != nil || ok {
		t.Fatalf("Exists(user/1) = %v, %v; records of another key must not be restored", ok, err)
	}
}

// encodeMemHomeRecords encodes records as encodeMemHome does.
func encodeMemHomeRecords(records map[string]string) ([]byte, error) {
	stg, err := NewLocalStorage(database.BackendMemory, "", nil, qrdbconfig.StorageConfig{})
	if err != nil {
		return nil, err
	}
	defer func() { _ = stg.Close() }()
	for k, v := range records {
		if err := stg.Set([]byte(k), []byte(v)); err != nil {
			return nil, err
		}
	}
	return encodeMemHome(stg)
}

// A memory home whose seal drain times out takes its records with the
// home's writes fenced: an operation still running cannot report a write
// the taken records do not hold.
func TestLocalHome_TimedOutMemoryWriteFailsAfterTheRecordsAreTaken(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	mem := f.newHomesOn(t, database.BackendMemory)
	tb := f.addTenant(t, "acme")
	store, release, err := mem.OpenHome(ctx, tb)
	if err != nil {
		t.Fatalf("OpenHome: %v", err)
	}
	defer release()
	before := []byte("qrdb-written-before-the-seal")
	if err := store.Put(ctx, "user/1", before); err != nil {
		t.Fatalf("Put: %v", err)
	}
	mem.mu.Lock()
	h := mem.homes["acme"]
	mem.detachLocked(h)
	mem.mu.Unlock()
	deadline := make(chan time.Time)
	close(deadline)
	// Through closeDetached, as a seal closes the home: it ends the close
	// once the lease above is released, so the homes' Close joins it.
	if err := mem.closeDetached(h, deadline); !errors.Is(err, ErrLocalHomeDrainTimeout) {
		t.Fatalf("close past its deadline = %v; want ErrLocalHomeDrainTimeout", err)
	}
	mem.mu.Lock()
	sealed := mem.mem["acme"]
	mem.mu.Unlock()
	if sealed == nil {
		t.Fatal("the timed-out close kept no records")
	}
	after := []byte("qrdb-written-after-the-seal")
	if err := store.Put(ctx, "user/2", after); !errors.Is(err, ErrLocalHomeClosing) || !errors.Is(err, homecoord.ErrHomeUnavailable) {
		t.Fatalf("Put after the records were taken = %v; want ErrLocalHomeClosing", err)
	}
	plain, err := tb.Barrier().Decrypt(sealed)
	if err != nil {
		t.Fatalf("Decrypt: %v", err)
	}
	if !bytes.Contains(plain, before) {
		t.Fatal("the taken records lack the write acknowledged before the seal")
	}
	if bytes.Contains(plain, after) {
		t.Fatal("the taken records hold a write that was refused")
	}
}
