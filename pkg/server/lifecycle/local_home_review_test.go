// Copyright (c) 2025 Jeremy Hahn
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
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/homestorage"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// newHomesOn returns a LocalTenantHomes of backend over the fixture's
// registry.
func (f *homeFixture) newHomesOn(t *testing.T, backend database.BackendType) *LocalTenantHomes {
	t.Helper()
	homes, err := NewLocalTenantHomes(LocalTenantHomesConfig{
		Backend:  backend,
		DataDir:  f.dataDir,
		Registry: f.reg,
	})
	if err != nil {
		t.Fatalf("NewLocalTenantHomes(%s): %v", backend, err)
	}
	t.Cleanup(func() { _ = homes.Close() })
	return homes
}

// writeLegacyHomeRecord writes a record under the tenant.HomeName keyspace
// of tb's barrier backend, where earlier builds kept the tenant's home.
func writeLegacyHomeRecord(t *testing.T, tb *seal.TenantBarrier, key string, value []byte) {
	t.Helper()
	kv, err := seal.NewTenantBarrierKVStore(tb)
	if err != nil {
		t.Fatalf("NewTenantBarrierKVStore: %v", err)
	}
	if err := kv.Put(context.Background(), tenant.HomeName+"/"+key, value); err != nil {
		t.Fatalf("Put(legacy %s): %v", key, err)
	}
}

// TestLocalHome_LegacyHomeRecordsRefused: a tenant whose barrier backend
// still holds the home records of an earlier build gets no new, empty home
// over them (which would lose its users and keyring): the open is refused
// with ErrLegacyHomeRecords, and no home directory is created.
func TestLocalHome_LegacyHomeRecordsRefused(t *testing.T) {
	f := encryptedHomeFixture(t)
	tb := f.addTenant(t, "acme")
	writeLegacyHomeRecord(t, tb, "user/1", []byte("legacy"))

	_, err := f.homes.openUnleased(tb)
	if !errors.Is(err, ErrLegacyHomeRecords) {
		t.Fatalf("Open over legacy home records = %v; want ErrLegacyHomeRecords", err)
	}
	if _, _, err := f.homes.OpenHome(context.Background(), tb); !errors.Is(err, ErrLegacyHomeRecords) {
		t.Fatalf("OpenHome over legacy home records = %v; want ErrLegacyHomeRecords", err)
	}
	if _, serr := os.Stat(f.homes.HomeDir("acme")); !errors.Is(serr, os.ErrNotExist) {
		t.Fatalf("a refused home left its directory: stat = %v", serr)
	}
	// A tenant without legacy records opens as before.
	openHome(t, f.homes, f.addTenant(t, "fresh"))
}

// TestLocalHome_MigrationReencryptsLegacyHomeRecords: an encryption
// migration re-encrypts the home records an earlier build left in the
// barrier backend, so none stays under the source key: after a none to
// passphrase migration the record still reads back through the keyed
// barrier.
func TestLocalHome_MigrationReencryptsLegacyHomeRecords(t *testing.T) {
	ctx := context.Background()
	f := newHomeFixture(t, seal.NewNoneStrategy())
	tb := f.addTenant(t, "vt")
	writeLegacyHomeRecord(t, tb, "user/1", []byte("qrdb1729legacy"))

	hostReg := server.NewTenantHostRegistryFromLookup(f.reg, nilTenantLookup{}, slog.New(slog.DiscardHandler))
	t.Cleanup(func() { _ = hostReg.CloseAll() })
	hostReg.SetLocalHomeHolder(f.homes)
	if _, err := hostReg.Services(ctx, "vt"); err != nil {
		t.Fatalf("Services: %v", err)
	}
	opts := seal.MigrationOptions{
		TargetStrategy: seal.StrategyPassphrase,
		Mechanism:      seal.MechanismSwap,
		Availability:   seal.AvailabilityQuiesced,
		Credentials:    seal.MustCredentials(ctx, []byte("legacy-migrate")),
	}
	if err := hostReg.MigrateEncryption(ctx, "vt", opts); err != nil {
		t.Fatalf("MigrateEncryption: %v", err)
	}
	kv, err := seal.NewTenantBarrierKVStore(f.barrier(t, "vt"))
	if err != nil {
		t.Fatalf("NewTenantBarrierKVStore: %v", err)
	}
	v, err := kv.Get(ctx, tenant.HomeName+"/user/1")
	if err != nil || string(v) != "qrdb1729legacy" {
		t.Fatalf("legacy home record after migration = %q, %v; want it re-encrypted under the keyed barrier", v, err)
	}
}

// TestLocalHome_HoldHomeReportsStoreDirUnderHold: HoldHome reads the home's
// store directory once the home is held: a tenant with no home reports
// none, and while held no open can create one; a tenant with a home
// reports its Pebble directory, wherever the home lives.
func TestLocalHome_HoldHomeReportsStoreDirUnderHold(t *testing.T) {
	f := encryptedHomeFixture(t)

	tb := f.addTenant(t, "empty")
	dir, release, err := f.homes.HoldHome("empty")
	if err != nil || dir != "" {
		t.Fatalf("HoldHome(no home) = %q, %v; want \"\", nil", dir, err)
	}
	if _, err := f.homes.openUnleased(tb); !errors.Is(err, ErrLocalHomeHeld) {
		t.Fatalf("Open while held = %v; want ErrLocalHomeHeld", err)
	}
	if _, serr := os.Stat(f.homes.HomeDir("empty")); !errors.Is(serr, os.ErrNotExist) {
		t.Fatalf("a held tenant's home was created: stat = %v", serr)
	}
	release()

	writeMarkers(t, openHome(t, f.homes, f.addTenant(t, "acme")).Store(), "held")
	dir, release, err = f.homes.HoldHome("acme")
	if err != nil {
		t.Fatalf("HoldHome: %v", err)
	}
	defer release()
	if want := filepath.Join(f.homes.HomeDir("acme"), "pebble"); dir != want {
		t.Fatalf("HoldHome dir = %q; want %q", dir, want)
	}
	if f.homeIsOpen("acme") {
		t.Fatal("the held home is still open")
	}
}

// TestLocalHome_HoldHomeRefusesHomeItCannotRecode: a memory home and an
// objstore home cannot be re-encrypted file by file, so HoldHome refuses
// them with ErrLocalHomeNotRecodable and does not hold them; a tenant with
// no home on either backend holds with no store.
// TestLocalHome_HoldReleaseOpensUnsealedHome pins that releasing a hold
// over an unsealed tenant opens its home again (and so starts its lease
// sweeper): the migration's unseal happened under the hold, so no unseal
// event will.
func TestLocalHome_HoldReleaseOpensUnsealedHome(t *testing.T) {
	f := encryptedHomeFixture(t)
	f.addTenant(t, "acme")
	_, release, err := f.homes.HoldHome("acme")
	if err != nil {
		t.Fatalf("HoldHome: %v", err)
	}
	release()
	deadline := time.Now().Add(5 * time.Second)
	for {
		f.homes.mu.Lock()
		_, open := f.homes.homes["acme"]
		f.homes.mu.Unlock()
		if open {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("home not opened after its hold was released")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestLocalHome_HoldHomeRefusesHomeItCannotRecode(t *testing.T) {
	f := encryptedHomeFixture(t)
	mem := f.newHomesOn(t, database.BackendMemory)
	tb := f.addTenant(t, "acme")
	if dir, release, err := mem.HoldHome("acme"); err != nil || dir != "" {
		t.Fatalf("memory HoldHome(no home) = %q, %v; want \"\", nil", dir, err)
	} else {
		release()
	}
	if _, err := mem.openUnleased(tb); err != nil {
		t.Fatalf("memory Open: %v", err)
	}
	if _, _, err := mem.HoldHome("acme"); !errors.Is(err, ErrLocalHomeNotRecodable) {
		t.Fatalf("memory HoldHome = %v; want ErrLocalHomeNotRecodable", err)
	}
	if _, err := mem.openUnleased(tb); err != nil {
		t.Fatalf("a refused hold left the memory home held: Open = %v", err)
	}

	obj := f.newHomesOn(t, database.BackendObjstore)
	if dir, release, err := obj.HoldHome("acme"); err != nil || dir != "" {
		t.Fatalf("objstore HoldHome(no home) = %q, %v; want \"\", nil", dir, err)
	} else {
		release()
	}
	if err := os.MkdirAll(obj.HomeDir("acme"), 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if _, _, err := obj.HoldHome("acme"); !errors.Is(err, ErrLocalHomeNotRecodable) {
		t.Fatalf("objstore HoldHome = %v; want ErrLocalHomeNotRecodable", err)
	}
	if obj.held["acme"] != 0 {
		t.Fatal("a refused hold was counted")
	}
}

// TestLocalHome_MigrationRefusesHomeItCannotRecode: an encryption migration
// of a tenant whose home it cannot re-encrypt fails with
// ErrLocalHomeNotRecodable before it swaps the barrier, and the tenant's
// home still serves its records afterwards.
func TestLocalHome_MigrationRefusesHomeItCannotRecode(t *testing.T) {
	ctx := context.Background()
	f := newHomeFixture(t, seal.NewNoneStrategy())
	mem := f.newHomesOn(t, database.BackendMemory)
	tb := f.addTenant(t, "vt")
	hostReg := server.NewTenantHostRegistryFromLookup(f.reg, nilTenantLookup{}, slog.New(slog.DiscardHandler))
	t.Cleanup(func() { _ = hostReg.CloseAll() })
	hostReg.SetLocalHomeHolder(mem)
	if _, err := hostReg.Services(ctx, "vt"); err != nil {
		t.Fatalf("Services: %v", err)
	}
	h, err := mem.openUnleased(tb)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := h.Store().Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	opts := seal.MigrationOptions{
		TargetStrategy: seal.StrategyPassphrase,
		Mechanism:      seal.MechanismSwap,
		Availability:   seal.AvailabilityQuiesced,
		Credentials:    seal.MustCredentials(ctx, []byte("refuse-migrate")),
	}
	if err := hostReg.MigrateEncryption(ctx, "vt", opts); !errors.Is(err, ErrLocalHomeNotRecodable) {
		t.Fatalf("MigrateEncryption over a memory home = %v; want ErrLocalHomeNotRecodable", err)
	}
	h, err = mem.openUnleased(f.barrier(t, "vt"))
	if err != nil {
		t.Fatalf("Open after the refused migration: %v", err)
	}
	if v, err := h.Store().Get(ctx, "k"); err != nil || string(v) != "v" {
		t.Fatalf("Get after the refused migration = %q, %v; want v", v, err)
	}
}

// TestLocalHome_SealWaitsForLeasedOperation: a seal closes the home only
// once the operations leased through OpenHome end, so none runs on a closed
// store; a lease on a closing home is refused.
func TestLocalHome_SealWaitsForLeasedOperation(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	tb := f.addTenant(t, "acme")
	store, release, err := f.homes.OpenHome(ctx, tb)
	if err != nil {
		t.Fatalf("OpenHome: %v", err)
	}
	h := f.homes.homes["acme"]

	sealed := make(chan error, 1)
	go func() { sealed <- f.reg.SealTenant("acme") }()
	deadline := time.Now().Add(10 * time.Second)
	for {
		h.gateMu.Lock()
		closing := h.closing
		h.gateMu.Unlock()
		if closing {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the seal never began closing the home")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if _, err := h.lease(); !errors.Is(err, ErrLocalHomeClosing) {
		t.Fatalf("lease on a closing home = %v; want ErrLocalHomeClosing", err)
	}
	select {
	case err := <-sealed:
		t.Fatalf("the seal finished while an operation was leased: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	// The leased operation still runs on an open store.
	if err := store.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("Put during the seal: %v", err)
	}
	release()
	select {
	case err := <-sealed:
		if err != nil {
			t.Fatalf("SealTenant: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the seal did not finish after the lease was released")
	}
	if f.homeIsOpen("acme") {
		t.Fatal("the home is still open after its barrier sealed")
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

// TestLocalHome_TenantIDMustNameADirectory: a tenant ID that cannot name a
// directory or bucket prefix of its own is refused before any path is
// built from it.
func TestLocalHome_TenantIDMustNameADirectory(t *testing.T) {
	f := encryptedHomeFixture(t)
	for _, id := range []string{"", ".", "..", "../x", "a/b", `a\b`, "/abs"} {
		if err := checkHomeTenantID(id); !errors.Is(err, ErrInvalidHomeTenantID) {
			t.Errorf("checkHomeTenantID(%q) = %v; want ErrInvalidHomeTenantID", id, err)
		}
		if _, _, err := f.homes.HoldHome(id); !errors.Is(err, ErrInvalidHomeTenantID) {
			t.Errorf("HoldHome(%q) = %v; want ErrInvalidHomeTenantID", id, err)
		}
	}
	if err := checkHomeTenantID("acme-1"); err != nil {
		t.Fatalf("checkHomeTenantID(acme-1) = %v; want nil", err)
	}
}

// TestLocalHome_CloseReleasesHubAndHooks: closing a home closes its watch
// hub, and a tenant's sealing hook is kept once per tenant, not once per
// barrier ever opened.
func TestLocalHome_CloseReleasesHubAndHooks(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	tb := f.addTenant(t, "acme")
	hub := openHome(t, f.homes, tb).hub
	_, release, err := f.homes.HoldHome("acme")
	if err != nil {
		t.Fatalf("HoldHome: %v", err)
	}
	release()
	if _, err := hub.Watch(ctx, "k"); err == nil {
		t.Fatal("the closed home's watch hub still accepts watchers")
	}
	for range 3 {
		openHome(t, f.homes, f.barrier(t, "acme"))
		if err := f.reg.SealTenant("acme"); err != nil {
			t.Fatalf("SealTenant: %v", err)
		}
		if err := f.reg.UnsealTenant(ctx, "acme", seal.Credentials{}); err != nil {
			t.Fatalf("UnsealTenant: %v", err)
		}
	}
	if n := len(f.homes.hooked); n != 1 {
		t.Fatalf("hooked holds %d entries for one tenant; want 1", n)
	}
}

// TestAttachLocalTenantHomes_PassesStorageSection: the homes are opened with
// the node's storage section, as the node's own store is.
func TestAttachLocalTenantHomes_PassesStorageSection(t *testing.T) {
	f := encryptedHomeFixture(t)
	cfg := qrdbconfig.StorageConfig{CacheSize: 64 << 20, MaxOpenFiles: 321, WALDir: "/wal"}
	n := &Node{StoreResolver: &homeRouterResolver{}, homeBackend: database.BackendMemory}
	if !homestorage.Set(n, cfg) {
		t.Fatal("homestorage.Set refused a lifecycle node")
	}
	if homestorage.Set(struct{}{}, cfg) {
		t.Fatal("homestorage.Set accepted a value that is not a lifecycle node")
	}
	if !AttachLocalTenantHomes(n, f.reg, nil) {
		t.Fatal("AttachLocalTenantHomes refused")
	}
	t.Cleanup(func() { _ = n.localHomes.Close() })
	got := n.localHomes.storage
	if got.CacheSize != cfg.CacheSize || got.MaxOpenFiles != cfg.MaxOpenFiles {
		t.Fatalf("homes storage = cache %d, open files %d; want %d, %d", got.CacheSize, got.MaxOpenFiles, cfg.CacheSize, cfg.MaxOpenFiles)
	}
	if got.WALDir != "" {
		t.Fatalf("homes storage WALDir = %q; want none (a home keeps its log beside its data)", got.WALDir)
	}
}

// TestAttachLocalTenantHomes_HomeHonorsMaxIndexes: a standalone home's index
// service refuses an index past the node's index.max_indexes, as the node's
// own and a raft home's do.
func TestAttachLocalTenantHomes_HomeHonorsMaxIndexes(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	n := &Node{StoreResolver: &homeRouterResolver{}, homeBackend: database.BackendMemory, homeMaxIndexes: 1}
	if !AttachLocalTenantHomes(n, f.reg, nil) {
		t.Fatal("AttachLocalTenantHomes refused")
	}
	t.Cleanup(func() { _ = n.localHomes.Close() })
	h, err := n.localHomes.openUnleased(f.addTenant(t, "acme"))
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	if err := h.Services().Index.CreateIndex(ctx, "a", "f", service.IndexConfig{}); err != nil {
		t.Fatalf("CreateIndex at the limit: %v", err)
	}
	err = h.Services().Index.CreateIndex(ctx, "b", "f", service.IndexConfig{})
	var le *service.IndexLimitError
	if !errors.As(err, &le) || le.Max != 1 {
		t.Fatalf("CreateIndex past the limit = %v, want *service.IndexLimitError{Max: 1}", err)
	}
}

// TestLocalHome_IndexCheckRefusesUnencodableDefinition: the home's index
// check refuses, at registration, a definition the index-create command
// cannot carry (a field name past its uint16 wire length), so an admitted
// home store never queues a declaration that would fail every later
// operation.
func TestLocalHome_IndexCheckRefusesUnencodableDefinition(t *testing.T) {
	f := encryptedHomeFixture(t)
	homes := f.newHomesOn(t, database.BackendMemory)
	long := string(make([]byte, 70000))
	err := homes.checkHomeIndexes("users", []kvstore.EntityIndex{{FieldName: "Email", JSONFieldName: long}})
	var reg *kvstore.IndexRegistrationError
	if !errors.As(err, &reg) {
		t.Fatalf("checkHomeIndexes(field of %d bytes) = %v, want *kvstore.IndexRegistrationError", len(long), err)
	}
	if err := homes.checkHomeIndexes("users", []kvstore.EntityIndex{{FieldName: "Email", JSONFieldName: "email"}}); err != nil {
		t.Fatalf("checkHomeIndexes(valid) = %v", err)
	}
}
