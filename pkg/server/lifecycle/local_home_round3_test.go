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

package lifecycle

import (
	"bytes"
	"context"
	"errors"
	"os"
	"testing"
	"time"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/objstore"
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

// TestLocalHome_CloseIsBoundedByDeadline: a close whose leased operation
// does not end returns ErrLocalHomeDrainTimeout at the deadline, refuses new
// operations at once, and releases the engine when the operation ends.
func TestLocalHome_CloseIsBoundedByDeadline(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	tb := f.addTenant(t, "acme")
	_, release, err := f.homes.OpenHome(ctx, tb)
	if err != nil {
		t.Fatalf("OpenHome: %v", err)
	}
	h := f.homes.homes["acme"]
	f.homes.mu.Lock()
	delete(f.homes.homes, "acme")
	f.homes.mu.Unlock()
	deadline := make(chan time.Time)
	close(deadline)
	done := make(chan error, 1)
	go func() {
		_, err := h.close(deadline)
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, ErrLocalHomeDrainTimeout) {
			t.Fatalf("close past its deadline = %v; want ErrLocalHomeDrainTimeout", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("close waited past its deadline")
	}
	if _, err := h.lease(); !errors.Is(err, ErrLocalHomeClosing) {
		t.Fatalf("lease after the timed-out close = %v; want ErrLocalHomeClosing", err)
	}
	release()
	stop := time.Now().Add(5 * time.Second)
	for {
		if _, err := h.services.KV.Get(ctx, "k"); err != nil {
			return
		}
		if time.Now().After(stop) {
			t.Fatal("the engine was not released when the operation ended")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestLocalHome_SealDoesNotHoldOtherTenants: while a seal waits for one
// tenant's leased operation, other tenants' homes still open: the wait does
// not hold the registry's lock, so an operation that calls another home does
// not deadlock. The sealing tenant's home is fenced, not reopened.
func TestLocalHome_SealDoesNotHoldOtherTenants(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	tb := f.addTenant(t, "acme")
	other := f.addTenant(t, "other")
	_, release, err := f.homes.OpenHome(ctx, tb)
	if err != nil {
		t.Fatalf("OpenHome: %v", err)
	}
	h := f.homes.homes["acme"]
	sealed := make(chan error, 1)
	go func() { sealed <- f.reg.SealTenant("acme") }()
	stop := time.Now().Add(10 * time.Second)
	for {
		h.gateMu.Lock()
		closing := h.closing
		h.gateMu.Unlock()
		if closing {
			break
		}
		if time.Now().After(stop) {
			t.Fatal("the seal never began closing the home")
		}
		time.Sleep(5 * time.Millisecond)
	}
	got := make(chan error, 1)
	go func() {
		_, rel, err := f.homes.OpenHome(ctx, other)
		if err == nil {
			rel()
		}
		got <- err
	}()
	select {
	case err := <-got:
		if err != nil {
			t.Fatalf("OpenHome(other) during the seal: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("another tenant's open waited for the seal")
	}
	if _, _, err := f.homes.OpenHome(ctx, tb); err == nil {
		t.Fatal("the sealing tenant's home reopened during its seal")
	}
	release()
	if err := <-sealed; err != nil {
		t.Fatalf("SealTenant: %v", err)
	}
	if f.homeIsOpen("acme") {
		t.Fatal("a home survived its barrier's seal")
	}
}

// TestLocalHome_FenceHoldsUntilUnseal: a seal fences opens of the tenant's
// home over that barrier, and a barrier whose quiesce gate is closed (a
// seal past its observers) opens no home; the fence lifts on unseal.
func TestLocalHome_FenceHoldsUntilUnseal(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	tb := f.addTenant(t, "acme")
	openHome(t, f.homes, tb)
	f.homes.mu.Lock()
	f.homes.sealing["acme"] = tb.Barrier()
	f.homes.mu.Unlock()
	if _, err := f.homes.openUnleased(tb); !errors.Is(err, seal.ErrSealed) {
		t.Fatalf("open while fenced = %v; want ErrSealed", err)
	}
	if f.homeIsOpen("acme") {
		t.Fatal("a fenced home was left open")
	}
	f.homes.liftFence("acme", tb.Barrier())

	tb.Barrier().Quiesce().Close()
	_, err := f.homes.openUnleased(tb)
	tb.Barrier().Quiesce().Reopen()
	if !errors.Is(err, seal.ErrSealed) {
		t.Fatalf("open while the barrier's quiesce gate is closed = %v; want ErrSealed", err)
	}

	if err := f.reg.SealTenant("acme"); err != nil {
		t.Fatalf("SealTenant: %v", err)
	}
	if err := f.reg.UnsealTenant(ctx, "acme", seal.Credentials{}); err != nil {
		t.Fatalf("UnsealTenant: %v", err)
	}
	if _, err := f.homes.openUnleased(f.barrier(t, "acme")); err != nil {
		t.Fatalf("open after unseal: %v", err)
	}
}

// TestLocalHome_RefusedHoldKeepsHomeOpen: a hold refused because the home
// cannot be re-encrypted leaves the home open, with its lease sweeper.
func TestLocalHome_RefusedHoldKeepsHomeOpen(t *testing.T) {
	f := encryptedHomeFixture(t)
	mem := f.newHomesOn(t, database.BackendMemory)
	h := openHome(t, mem, f.addTenant(t, "acme"))
	if _, _, err := mem.HoldHome("acme"); !errors.Is(err, ErrLocalHomeNotRecodable) {
		t.Fatalf("HoldHome = %v; want ErrLocalHomeNotRecodable", err)
	}
	mem.mu.Lock()
	still := mem.homes["acme"]
	mem.mu.Unlock()
	if still != h {
		t.Fatal("a refused hold closed the home")
	}
	h.gateMu.Lock()
	closing := h.closing
	h.gateMu.Unlock()
	if closing {
		t.Fatal("a refused hold began closing the home")
	}
}

// TestLocalHome_RetireRemovesHome: RetireTenantHome closes a pebble home and
// removes its directory, and deletes an objstore home's bucket prefix
// (another tenant's whose ID shares the prefix's characters is kept).
func TestLocalHome_RetireRemovesHome(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	writeMarkers(t, openHome(t, f.homes, f.addTenant(t, "acme")).Store(), "retire")
	dir := f.homes.HomeDir("acme")
	if err := f.homes.RetireTenantHome(ctx, "acme"); err != nil {
		t.Fatalf("RetireTenantHome(pebble): %v", err)
	}
	if f.homeIsOpen("acme") {
		t.Fatal("the retired home is still open")
	}
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the retired home's directory remains: stat = %v", err)
	}
	if err := f.homes.RetireTenantHome(ctx, "acme"); err != nil {
		t.Fatalf("second RetireTenantHome: %v", err)
	}

	obj := f.newHomesOn(t, database.BackendObjstore)
	withStore := func(fn func(objstore.Store)) {
		t.Helper()
		store, err := openObjstoreStore(obj.storage, obj.dataDir)
		if err != nil {
			t.Fatalf("openObjstoreStore: %v", err)
		}
		defer func() { _ = objstore.CloseStore(store) }()
		fn(store)
	}
	for _, id := range []string{"t1", "t10"} {
		writeMarkers(t, openHome(t, obj, f.addTenant(t, id)).Store(), "retire-"+id)
		if err := f.reg.SealTenant(id); err != nil {
			t.Fatalf("SealTenant(%s): %v", id, err)
		}
		withStore(func(store objstore.Store) {
			key := obj.objstorePrefix(id) + "/000001.sst"
			if err := store.PutWithContext(ctx, key, bytes.NewReader([]byte("sst"))); err != nil {
				t.Fatalf("PutWithContext: %v", err)
			}
		})
	}
	objects := func(id string) (n int) {
		t.Helper()
		withStore(func(store objstore.Store) {
			keys, err := store.ListWithContext(ctx, obj.objstorePrefix(id)+"/")
			if err != nil {
				t.Fatalf("List: %v", err)
			}
			n = len(keys)
		})
		return n
	}
	if err := obj.RetireTenantHome(ctx, "t1"); err != nil {
		t.Fatalf("RetireTenantHome(objstore): %v", err)
	}
	if n := objects("t1"); n != 0 {
		t.Fatalf("%d objects of the retired home remain in the bucket", n)
	}
	if objects("t10") == 0 {
		t.Fatal("retiring t1 deleted t10's objects")
	}
}

// TestLocalHome_RetireFencesALaterOpen: an open of the home queued before
// the retire -- the background open of the tenant's last unseal
// (openInBackground) -- that runs after it is refused. Unfenced, it opened
// a new engine in the home the retire was removing (RemoveAll: "directory
// not empty") or had removed, under the barrier the tenant's teardown
// destroys next, and that engine's failed writes ended the process
// (#2615's FIPS merge-group run).
func TestLocalHome_RetireFencesALaterOpen(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	tb := f.addTenant(t, "acme")
	writeMarkers(t, openHome(t, f.homes, tb).Store(), "fence")
	dir := f.homes.HomeDir("acme")
	if err := f.homes.RetireTenantHome(ctx, "acme"); err != nil {
		t.Fatalf("RetireTenantHome: %v", err)
	}

	if _, err := f.homes.openUnleased(tb); !errors.Is(err, errLocalHomeRetired) {
		t.Fatalf("background open after the retire = %v; want errLocalHomeRetired", err)
	}
	if _, _, err := f.homes.OpenHome(ctx, tb); !errors.Is(err, errLocalHomeRetired) {
		t.Fatalf("OpenHome after the retire = %v; want errLocalHomeRetired", err)
	}
	f.homes.openInBackground(ctx, "acme")
	f.homes.opens.Wait()
	if f.homeIsOpen("acme") {
		t.Fatal("an open after the retire reopened the home")
	}
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("an open after the retire recreated the home's directory: stat = %v", err)
	}

	// The teardown destroys the barrier; a tenant registered again under the
	// ID has a new barrier, which the fence does not hold back.
	if err := f.reg.DestroyTenant(ctx, "acme"); err != nil {
		t.Fatalf("DestroyTenant: %v", err)
	}
	again := f.addTenant(t, "acme")
	if raw, err := openHome(t, f.homes, again).Store().Get(ctx, "record/1"); err == nil && len(raw) > 0 {
		t.Fatalf("the new incarnation's home holds the retired home's records: %q", raw)
	}
}

// TestLocalHome_IndexLimit: a standalone home's index service enforces the
// node's index.max_indexes: a new name past the cap fails with
// *IndexLimitError.
func TestLocalHome_IndexLimit(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	homes, err := NewLocalTenantHomes(LocalTenantHomesConfig{
		Backend:    database.BackendPebble,
		DataDir:    t.TempDir(),
		MaxIndexes: 1,
		Registry:   f.reg,
	})
	if err != nil {
		t.Fatalf("NewLocalTenantHomes: %v", err)
	}
	t.Cleanup(func() { _ = homes.Close() })
	idx := openHome(t, homes, f.addTenant(t, "acme")).Services().Index
	if err := idx.CreateIndex(ctx, "first", "f", service.IndexConfig{}); err != nil {
		t.Fatalf("CreateIndex(first): %v", err)
	}
	var limit *service.IndexLimitError
	if err := idx.CreateIndex(ctx, "second", "g", service.IndexConfig{}); !errors.As(err, &limit) {
		t.Fatalf("CreateIndex past the cap = %v; want *IndexLimitError", err)
	}
}

// TestAttachLocalTenantHomes_OpensHomeOfTenantUnsealedAtBoot: a tenant the
// boot restore unsealed before AttachLocalTenantHomes set its unseal
// observer gets its home (and so its lease sweeper) at attach, without
// another unseal.
func TestAttachLocalTenantHomes_OpensHomeOfTenantUnsealedAtBoot(t *testing.T) {
	f := encryptedHomeFixture(t)
	tb := f.addTenant(t, "acme")
	if tb.IsSealed() {
		t.Fatal("fixture tenant is sealed; want it unsealed as a boot restore leaves it")
	}
	n := &Node{StoreResolver: &homeRouterResolver{}, homeBackend: database.BackendMemory}
	if !AttachLocalTenantHomes(n, f.reg, qrdbconfig.StorageConfig{}, nil) {
		t.Fatal("AttachLocalTenantHomes refused")
	}
	t.Cleanup(func() { _ = n.localHomes.Close() })
	n.localHomes.opens.Wait()

	n.localHomes.mu.Lock()
	h, ok := n.localHomes.homes["acme"]
	n.localHomes.mu.Unlock()
	if !ok {
		t.Fatal("no home open for a tenant unsealed before attach")
	}
	if h.barrier != tb {
		t.Fatal("home opened over another barrier than the tenant's")
	}
}
