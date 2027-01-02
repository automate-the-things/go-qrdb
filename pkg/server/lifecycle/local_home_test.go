// Copyright (c) 2025 Jeremy Hahn
// Copyright (c) 2025 Automate The Things, LLC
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
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// homeFixture is a standalone node's view of its isolated tenants: a
// volume-pooled barrier registry (each tenant's data root under poolRoot)
// and the LocalTenantHomes that opens their Pebble homes.
type homeFixture struct {
	reg      *seal.BarrierRegistry
	alloc    volume.Allocator
	poolRoot string
	dataDir  string
	homes    *LocalTenantHomes
}

// newHomeFixture builds the registry with its system barrier sealed under
// sysStrat, unsealed, and a pebble LocalTenantHomes over it. Tenants inherit
// the system barrier's posture: a software strategy encrypts, none does not.
func newHomeFixture(t testing.TB, sysStrat seal.SealingStrategy) *homeFixture {
	t.Helper()
	logger := slog.New(slog.DiscardHandler)
	system, err := seal.NewStorageBarrier(logger, seal.NewMemoryBackend(),
		seal.BarrierConfig{RootKeyPath: "system/root-key"}, sysStrat)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	reg, root, alloc := sealtest.PooledRegistry(t, system)
	if err := system.Initialize(context.Background(), seal.Credentials{}); err != nil {
		t.Fatalf("system barrier Initialize: %v", err)
	}
	f := &homeFixture{reg: reg, alloc: alloc, poolRoot: root, dataDir: t.TempDir()}
	f.homes = f.newHomes(t)
	return f
}

// encryptedHomeFixture is newHomeFixture with a passphrase system barrier.
func encryptedHomeFixture(t *testing.T) *homeFixture {
	t.Helper()
	strategy, err := seal.NewSoftwareStrategy(context.Background(), []byte("local-home-test"))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	return newHomeFixture(t, strategy)
}

// newHomes returns a LocalTenantHomes over the fixture's registry, as a
// node (re)started over the same data would build.
func (f *homeFixture) newHomes(t testing.TB) *LocalTenantHomes {
	t.Helper()
	homes, err := NewLocalTenantHomes(LocalTenantHomesConfig{
		Backend:  database.BackendPebble,
		DataDir:  f.dataDir,
		Registry: f.reg,
	})
	if err != nil {
		t.Fatalf("NewLocalTenantHomes: %v", err)
	}
	t.Cleanup(func() { _ = homes.Close() })
	return homes
}

// addTenant reserves, registers and initializes an isolated tenant.
func (f *homeFixture) addTenant(t testing.TB, id string) *seal.TenantBarrier {
	t.Helper()
	ctx := context.Background()
	sealtest.ReserveVolumeTenant(t, f.alloc, id)
	if _, _, err := f.reg.RegisterVolumeTenant(ctx, id, false); err != nil {
		t.Fatalf("RegisterVolumeTenant(%s): %v", id, err)
	}
	if err := f.reg.InitializeTenant(ctx, id, seal.Credentials{}); err != nil {
		t.Fatalf("InitializeTenant(%s): %v", id, err)
	}
	return f.barrier(t, id)
}

// barrier returns the tenant's live barrier.
func (f *homeFixture) barrier(t testing.TB, id string) *seal.TenantBarrier {
	t.Helper()
	tb, err := f.reg.GetTenant(id)
	if err != nil {
		t.Fatalf("GetTenant(%s): %v", id, err)
	}
	return tb
}

// openHome opens the tenant's home through homes.
func openHome(t *testing.T, homes *LocalTenantHomes, tb *seal.TenantBarrier) *LocalTenantHome {
	t.Helper()
	h, err := homes.openUnleased(tb)
	if err != nil {
		t.Fatalf("Open(%s): %v", tb.TenantID(), err)
	}
	return h
}

// openHomeErr returns the error of an OpenHome the test expects to be
// refused. A lease it is given after all is returned at once, so the test
// fails instead of hanging in the fixture's Close.
func openHomeErr(ctx context.Context, homes *LocalTenantHomes, tb *seal.TenantBarrier) error {
	_, release, err := homes.OpenHome(ctx, tb)
	if err == nil {
		release()
	}
	return err
}

// leaseErr is openHomeErr for a lease taken on h itself.
func leaseErr(h *LocalTenantHome) error {
	release, err := h.lease()
	if err == nil {
		release()
	}
	return err
}

// teamIndex is a member entity's index on its team field.
var teamIndex = []kvstore.EntityIndex{{FieldName: "Team", JSONFieldName: "team", CaseSensitive: true}}

// emailIndex is a member entity's unique index on its email field.
var emailIndex = []kvstore.EntityIndex{{FieldName: "Email", JSONFieldName: "email", Unique: true, CaseSensitive: true}}

// sortedKeys returns keys as sorted strings.
func sortedKeys(keys [][]byte) []string {
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, string(k))
	}
	sort.Strings(out)
	return out
}

// indexScanKeys returns the entity keys of a ScanIndex answer, sorted.
func indexScanKeys(m map[string][][]byte) []string {
	var all [][]byte
	for _, keys := range m {
		all = append(all, keys...)
	}
	return sortedKeys(all)
}

// TestLocalHome_IndexAndRangeQuery: an isolated tenant's standalone home
// maintains a secondary index as a raft home group does -- an exact query
// and a range scan answer from the index.
func TestLocalHome_IndexAndRangeQuery(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	store := openHome(t, f.homes, f.addTenant(t, "acme")).Store()

	if err := store.RegisterEntityIndexes("member", teamIndex); err != nil {
		t.Fatalf("RegisterEntityIndexes: %v", err)
	}
	for key, team := range map[string]string{"member/1": "alpha", "member/2": "bravo", "member/3": "charlie", "member/4": "bravo"} {
		if err := store.Put(ctx, key, []byte(`{"team":"`+team+`"}`)); err != nil {
			t.Fatalf("Put(%s): %v", key, err)
		}
	}

	got, err := store.QueryIndex(ctx, "member.Team", []byte("bravo"))
	if err != nil {
		t.Fatalf("QueryIndex: %v", err)
	}
	if keys := sortedKeys(got); !equalStrings(keys, []string{"member/2", "member/4"}) {
		t.Fatalf("QueryIndex(bravo) = %v; want [member/2 member/4]", keys)
	}
	scanned, err := store.ScanIndex(ctx, "member.Team", []byte("b"), []byte("d"))
	if err != nil {
		t.Fatalf("ScanIndex: %v", err)
	}
	if keys := indexScanKeys(scanned); !equalStrings(keys, []string{"member/2", "member/3", "member/4"}) {
		t.Fatalf("ScanIndex[b,d) = %v; want [member/2 member/3 member/4]", keys)
	}
}

// TestLocalHome_UniqueIndexRefusesSecond: a unique index refuses a second
// record with the same value, and the refused record is not stored.
func TestLocalHome_UniqueIndexRefusesSecond(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	store := openHome(t, f.homes, f.addTenant(t, "acme")).Store()

	if err := store.RegisterEntityIndexes("member", emailIndex); err != nil {
		t.Fatalf("RegisterEntityIndexes: %v", err)
	}
	if err := store.Put(ctx, "member/1", []byte(`{"email":"a@example.com"}`)); err != nil {
		t.Fatalf("Put(first): %v", err)
	}
	if err := store.Put(ctx, "member/2", []byte(`{"email":"a@example.com"}`)); err == nil {
		t.Fatal("a second record with the same unique value was stored")
	}
	if ok, err := store.Exists(ctx, "member/2"); err != nil || ok {
		t.Fatalf("Exists(member/2) = %v, %v; the refused record must not be stored", ok, err)
	}
	got, err := store.QueryIndex(ctx, "member.Email", []byte("a@example.com"))
	if err != nil {
		t.Fatalf("QueryIndex: %v", err)
	}
	if keys := sortedKeys(got); !equalStrings(keys, []string{"member/1"}) {
		t.Fatalf("QueryIndex = %v; want [member/1]", keys)
	}
}

// TestLocalHome_GuardedWriteAndIndexInOneBatch: a guarded batch writes a
// claim and an indexed record together; a batch whose guard fails writes
// neither the record nor its index entry.
func TestLocalHome_GuardedWriteAndIndexInOneBatch(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	store := openHome(t, f.homes, f.addTenant(t, "acme")).Store()

	if err := store.RegisterEntityIndexes("member", teamIndex); err != nil {
		t.Fatalf("RegisterEntityIndexes: %v", err)
	}
	applied, err := store.PutAllIfAllUnchanged(ctx,
		[]kvstore.Guard{{Key: "claim/alice"}},
		[]kvstore.KV{
			{Key: "claim/alice", Value: []byte("member/1")},
			{Key: "member/1", Value: []byte(`{"team":"alpha"}`)},
		})
	if err != nil || !applied {
		t.Fatalf("first batch = %v, %v; want applied", applied, err)
	}
	applied, err = store.PutAllIfAllUnchanged(ctx,
		[]kvstore.Guard{{Key: "claim/alice"}},
		[]kvstore.KV{
			{Key: "claim/alice", Value: []byte("member/2")},
			{Key: "member/2", Value: []byte(`{"team":"alpha"}`)},
		})
	if err != nil || applied {
		t.Fatalf("second batch = %v, %v; want refused by its guard", applied, err)
	}

	if v, err := store.Get(ctx, "claim/alice"); err != nil || string(v) != "member/1" {
		t.Fatalf("claim = %q, %v; want member/1", v, err)
	}
	if ok, err := store.Exists(ctx, "member/2"); err != nil || ok {
		t.Fatalf("Exists(member/2) = %v, %v; the refused batch wrote its record", ok, err)
	}
	got, err := store.QueryIndex(ctx, "member.Team", []byte("alpha"))
	if err != nil {
		t.Fatalf("QueryIndex: %v", err)
	}
	if keys := sortedKeys(got); !equalStrings(keys, []string{"member/1"}) {
		t.Fatalf("QueryIndex(alpha) = %v; want [member/1]", keys)
	}
}

// TestLocalHome_SealedRefusesAndUnsealReopens: sealing the tenant's barrier
// closes its home and refuses to open it; unsealing reopens it, by itself,
// with the records written before.
func TestLocalHome_SealedRefusesAndUnsealReopens(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	f.reg.OnTenantUnsealed(f.homes.openOnUnseal)
	tb := f.addTenant(t, "acme")
	if err := openHome(t, f.homes, tb).Store().Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}

	if err := f.reg.SealTenant("acme"); err != nil {
		t.Fatalf("SealTenant: %v", err)
	}
	if f.homeIsOpen("acme") {
		t.Fatal("the home is still open after its barrier sealed")
	}
	if _, err := f.homes.openUnleased(f.barrier(t, "acme")); !errors.Is(err, seal.ErrSealed) {
		t.Fatalf("Open(sealed) = %v; want seal.ErrSealed", err)
	}

	if err := f.reg.UnsealTenant(ctx, "acme", seal.Credentials{}); err != nil {
		t.Fatalf("UnsealTenant: %v", err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for !f.homeIsOpen("acme") {
		if time.Now().After(deadline) {
			t.Fatal("the home was not reopened when its barrier unsealed")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if v, err := openHome(t, f.homes, f.barrier(t, "acme")).Store().Get(ctx, "k"); err != nil || string(v) != "v" {
		t.Fatalf("Get after unseal = %q, %v; want v", v, err)
	}
}

// homeIsOpen reports whether id's home is open.
func (f *homeFixture) homeIsOpen(id string) bool {
	f.homes.mu.Lock()
	defer f.homes.mu.Unlock()
	_, ok := f.homes.homes[id]
	return ok
}

// TestLocalHome_LeaseExpiryDeletesKeys: the home's own lease sweeper
// deletes a key when its lease expires.
func TestLocalHome_LeaseExpiryDeletesKeys(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	f := encryptedHomeFixture(t)
	h := openHome(t, f.homes, f.addTenant(t, "acme"))
	svcs := h.Services()

	l, err := svcs.Lease.Grant(ctx, 1)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	if _, err := svcs.MVCC.PutWithLease(ctx, "lock/holder", []byte("node-1"), l.ID); err != nil {
		t.Fatalf("PutWithLease: %v", err)
	}
	if ok, err := h.Store().Exists(ctx, "lock/holder"); err != nil || !ok {
		t.Fatalf("Exists before expiry = %v, %v; want true", ok, err)
	}
	for {
		ok, err := h.Store().Exists(ctx, "lock/holder")
		if err == nil && !ok {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("the key outlived its expired lease (exists=%v, err=%v)", ok, err)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// TestLocalHome_RestartKeepsRecords: a node restarted over the same data
// finds the tenant's records and its index catalog and entries.
func TestLocalHome_RestartKeepsRecords(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	tb := f.addTenant(t, "acme")
	store := openHome(t, f.homes, tb).Store()
	if err := store.RegisterEntityIndexes("member", teamIndex); err != nil {
		t.Fatalf("RegisterEntityIndexes: %v", err)
	}
	if err := store.Put(ctx, "member/1", []byte(`{"team":"alpha"}`)); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := f.homes.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	store = openHome(t, f.newHomes(t), tb).Store()
	if v, err := store.Get(ctx, "member/1"); err != nil || string(v) != `{"team":"alpha"}` {
		t.Fatalf("Get after restart = %q, %v", v, err)
	}
	got, err := store.QueryIndex(ctx, "member.Team", []byte("alpha"))
	if err != nil {
		t.Fatalf("QueryIndex after restart: %v", err)
	}
	if keys := sortedKeys(got); !equalStrings(keys, []string{"member/1"}) {
		t.Fatalf("QueryIndex after restart = %v; want [member/1]", keys)
	}
}

// copyTree copies every regular file under src to the same path under dst.
func copyTree(t *testing.T, src, dst string) {
	t.Helper()
	err := filepath.WalkDir(src, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o700)
		}
		if !d.Type().IsRegular() {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, 0o600)
	})
	if err != nil {
		t.Fatalf("copy %s: %v", src, err)
	}
}

// TestLocalHome_CrashBetweenWritesLeavesWholeEntry: the files of a home
// copied while it is open -- what a crash leaves on disk -- reopen with
// each entry whole: a record written with its index entry and its claim in
// one batch is found by the index and the claim, and a record the crash
// came before is in neither.
func TestLocalHome_CrashBetweenWritesLeavesWholeEntry(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	tb := f.addTenant(t, "acme")
	store := openHome(t, f.homes, tb).Store()
	if err := store.RegisterEntityIndexes("member", teamIndex); err != nil {
		t.Fatalf("RegisterEntityIndexes: %v", err)
	}
	applied, err := store.PutAllIfAllUnchanged(ctx,
		[]kvstore.Guard{{Key: "claim/alice"}},
		[]kvstore.KV{
			{Key: "claim/alice", Value: []byte("member/1")},
			{Key: "member/1", Value: []byte(`{"team":"alpha"}`)},
		})
	if err != nil || !applied {
		t.Fatalf("batch = %v, %v; want applied", applied, err)
	}

	// The crash: the files as they are now, before the home is closed.
	homeDir := f.homes.HomeDir("acme")
	crashed := t.TempDir()
	copyTree(t, homeDir, crashed)
	// A write after the crash point never reaches the crashed copy.
	if err := store.Put(ctx, "member/2", []byte(`{"team":"alpha"}`)); err != nil {
		t.Fatalf("Put(after): %v", err)
	}
	if err := f.homes.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := os.RemoveAll(homeDir); err != nil {
		t.Fatalf("RemoveAll: %v", err)
	}
	copyTree(t, crashed, homeDir)

	store = openHome(t, f.newHomes(t), tb).Store()
	if v, err := store.Get(ctx, "member/1"); err != nil || string(v) != `{"team":"alpha"}` {
		t.Fatalf("record after crash = %q, %v; want the batch's record", v, err)
	}
	if v, err := store.Get(ctx, "claim/alice"); err != nil || string(v) != "member/1" {
		t.Fatalf("claim after crash = %q, %v; want member/1", v, err)
	}
	if ok, err := store.Exists(ctx, "member/2"); err != nil || ok {
		t.Fatalf("Exists(member/2) after crash = %v, %v; want false", ok, err)
	}
	got, err := store.QueryIndex(ctx, "member.Team", []byte("alpha"))
	if err != nil {
		t.Fatalf("QueryIndex after crash: %v", err)
	}
	if keys := sortedKeys(got); !equalStrings(keys, []string{"member/1"}) {
		t.Fatalf("QueryIndex after crash = %v; want [member/1]: the index must agree with the records", keys)
	}
}

// filesContaining returns every file under the roots whose bytes contain
// marker.
func filesContaining(t *testing.T, marker []byte, roots ...string) []string {
	t.Helper()
	var hits []string
	for _, root := range roots {
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if !d.Type().IsRegular() {
				return nil
			}
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			if bytes.Contains(data, marker) {
				hits = append(hits, path)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("walk %s: %v", root, err)
		}
	}
	return hits
}

// writeMarkers writes marker as a key, as a record value and as an indexed
// value in store.
func writeMarkers(t *testing.T, store tenant.HomeKVStore, marker string) {
	t.Helper()
	ctx := context.Background()
	if err := store.RegisterEntityIndexes("member", teamIndex); err != nil {
		t.Fatalf("RegisterEntityIndexes: %v", err)
	}
	if err := store.Put(ctx, "secret/"+marker+"-key", []byte("v")); err != nil {
		t.Fatalf("Put(key): %v", err)
	}
	if err := store.Put(ctx, "record/1", []byte(marker+"-record")); err != nil {
		t.Fatalf("Put(record): %v", err)
	}
	if err := store.Put(ctx, "member/1", []byte(`{"team":"`+marker+`-indexed"}`)); err != nil {
		t.Fatalf("Put(indexed): %v", err)
	}
}

// TestLocalHome_NoPlaintextOnDisk: a key, a record and an indexed value
// written to an isolated tenant's home are readable in no file under the
// node's data directories, while the home is open and after it is closed.
func TestLocalHome_NoPlaintextOnDisk(t *testing.T) {
	ctx := context.Background()
	const marker = "qrdb1729plaintextmarker"
	f := encryptedHomeFixture(t)
	tb := f.addTenant(t, "acme")
	store := openHome(t, f.homes, tb).Store()
	writeMarkers(t, store, marker)
	got, err := store.QueryIndex(ctx, "member.Team", []byte(marker+"-indexed"))
	if err != nil || len(got) != 1 {
		t.Fatalf("QueryIndex = %v, %v; the marker must be indexed", sortedKeys(got), err)
	}
	if hits := filesContaining(t, []byte(marker), f.poolRoot, f.dataDir); len(hits) != 0 {
		t.Fatalf("the marker is readable on disk while the home is open: %v", hits)
	}
	if err := f.homes.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if hits := filesContaining(t, []byte(marker), f.poolRoot, f.dataDir); len(hits) != 0 {
		t.Fatalf("the marker is readable on disk after the home closed: %v", hits)
	}
	// The home did write: its files are under the tenant's data root.
	if _, err := os.Stat(filepath.Join(f.homes.HomeDir("acme"), "pebble")); err != nil {
		t.Fatalf("no home files under the tenant's data root: %v", err)
	}
}

// nilTenantLookup answers every tenant lookup with no metadata.
type nilTenantLookup struct{}

func (nilTenantLookup) GetTenant(context.Context, string) (*tenant.TenantInfo, error) {
	return nil, nil
}

// TestLocalHome_EnableEncryptionReencryptsHome: enabling encryption on a
// tenant re-encrypts its home with its other stores. The home's records
// and index read back under the adopted key, and no marker written before
// the migration is readable in the home's files afterwards.
func TestLocalHome_EnableEncryptionReencryptsHome(t *testing.T) {
	ctx := context.Background()
	const marker = "qrdb1729migratemarker"
	f := newHomeFixture(t, seal.NewNoneStrategy())
	tb := f.addTenant(t, "vt")

	hostReg := server.NewTenantHostRegistryFromLookup(f.reg, nilTenantLookup{}, slog.New(slog.DiscardHandler))
	t.Cleanup(func() { _ = hostReg.CloseAll() })
	hostReg.SetLocalHomeHolder(f.homes)
	// The migration recodes the live Host's stores, so the Host must exist.
	if _, err := hostReg.Services(ctx, "vt"); err != nil {
		t.Fatalf("Services: %v", err)
	}
	writeMarkers(t, openHome(t, f.homes, tb).Store(), marker)

	opts := seal.MigrationOptions{
		TargetStrategy: seal.StrategyPassphrase,
		Mechanism:      seal.MechanismSwap,
		Availability:   seal.AvailabilityQuiesced,
		Credentials:    seal.MustCredentials(ctx, []byte("local-home-migrate")),
	}
	if err := hostReg.MigrateEncryption(ctx, "vt", opts); err != nil {
		t.Fatalf("MigrateEncryption: %v", err)
	}

	store := openHome(t, f.homes, f.barrier(t, "vt")).Store()
	if v, err := store.Get(ctx, "record/1"); err != nil || string(v) != marker+"-record" {
		t.Fatalf("record after migration = %q, %v", v, err)
	}
	got, err := store.QueryIndex(ctx, "member.Team", []byte(marker+"-indexed"))
	if err != nil {
		t.Fatalf("QueryIndex after migration: %v", err)
	}
	if keys := sortedKeys(got); !equalStrings(keys, []string{"member/1"}) {
		t.Fatalf("QueryIndex after migration = %v; want [member/1]", keys)
	}
	if err := f.homes.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if hits := filesContaining(t, []byte(marker), f.homes.HomeDir("vt")); len(hits) != 0 {
		t.Fatalf("the home's files still hold the marker in plaintext after the migration: %v", hits)
	}
}

// faultyHomeStorage is a home's store with injected failures: a set error
// answers the call in place of the store's own answer. Close closes the
// store under it before it reports closeErr.
type faultyHomeStorage struct {
	storage.Storage
	listErr, getErr, closeErr error
	noValue                   bool
}

func (s *faultyHomeStorage) List(prefix []byte) ([][]byte, error) {
	if s.listErr != nil {
		return nil, s.listErr
	}
	return s.Storage.List(prefix)
}

func (s *faultyHomeStorage) Get(key []byte) ([]byte, error) {
	if s.getErr != nil || s.noValue {
		return nil, s.getErr
	}
	return s.Storage.Get(key)
}

func (s *faultyHomeStorage) Close() error {
	return errors.Join(s.Storage.Close(), s.closeErr)
}

// newMemHomeStore returns an empty memory store.
func newMemHomeStore(t *testing.T) storage.Storage {
	t.Helper()
	stg, err := NewLocalStorage(database.BackendMemory, "", nil, qrdbconfig.StorageConfig{})
	if err != nil {
		t.Fatalf("NewLocalStorage: %v", err)
	}
	t.Cleanup(func() { _ = stg.Close() })
	return stg
}

// TestEncodeMemHome_ReportsAnUnreadableStore: a store whose keys or values
// cannot be read gives an error and no partial copy, and a key deleted
// between the listing and its read is left out.
func TestEncodeMemHome_ReportsAnUnreadableStore(t *testing.T) {
	stg := newMemHomeStore(t)
	if err := stg.Set([]byte("user/1"), []byte("alice")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	errRead := errors.New("store cannot be read")
	for name, faulty := range map[string]*faultyHomeStorage{
		"list": {Storage: stg, listErr: errRead},
		"get":  {Storage: stg, getErr: errRead},
	} {
		if buf, err := encodeMemHome(faulty); !errors.Is(err, errRead) || buf != nil {
			t.Errorf("encodeMemHome with a failing %s = %q, %v; want no copy and the store's error", name, buf, err)
		}
	}
	buf, err := encodeMemHome(&faultyHomeStorage{Storage: stg, noValue: true})
	if err != nil || !bytes.Equal(buf, []byte{memHomeFormat}) {
		t.Fatalf("encodeMemHome of a key without a value = %q, %v; want the format byte alone", buf, err)
	}
}

// TestRestoreMemHome_RefusesCorruptRecords: records that do not decode are
// refused as corrupt, and a store that refuses a write fails the restore.
func TestRestoreMemHome_RefusesCorruptRecords(t *testing.T) {
	for name, plain := range map[string][]byte{
		"unknown format":        {memHomeFormat + 1, 1, 'k', 1, 'v'},
		"key past the end":      {memHomeFormat, 9, 'k'},
		"unterminated length":   {memHomeFormat, 0x80},
		"value missing":         {memHomeFormat, 1, 'k'},
		"value past the end":    {memHomeFormat, 1, 'k', 9, 'v'},
		"corrupt second record": {memHomeFormat, 1, 'k', 1, 'v', 5},
	} {
		if err := restoreMemHome(newMemHomeStore(t), plain); !errors.Is(err, errMemHomeCorrupt) {
			t.Errorf("restoreMemHome(%s) = %v; want errMemHomeCorrupt", name, err)
		}
	}
	errWrite := errors.New("store refused")
	err := restoreMemHome(&fenceRecordingStorage{err: errWrite}, []byte{memHomeFormat, 1, 'k', 1, 'v'})
	if !errors.Is(err, errWrite) {
		t.Fatalf("restoreMemHome into a refusing store = %v; want the store's error", err)
	}
}

// TestLocalHome_CorruptMemoryRecordsRefuseTheOpen: kept records that decrypt
// under the tenant's barrier but do not decode refuse the open, rather than
// opening an empty home in their place, and stay kept.
func TestLocalHome_CorruptMemoryRecordsRefuseTheOpen(t *testing.T) {
	f := encryptedHomeFixture(t)
	mem := f.newHomesOn(t, database.BackendMemory)
	tb := f.addTenant(t, "acme")
	sealed, err := tb.Barrier().Encrypt([]byte{memHomeFormat, 9, 'k'})
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	mem.mu.Lock()
	mem.mem["acme"] = sealed
	mem.mu.Unlock()
	_, err = mem.openUnleased(tb)
	var he *LocalTenantHomeError
	if !errors.Is(err, errMemHomeCorrupt) || !errors.As(err, &he) || he.TenantID != "acme" {
		t.Fatalf("open over corrupt records = %v; want errMemHomeCorrupt for acme", err)
	}
	mem.mu.Lock()
	defer mem.mu.Unlock()
	if !bytes.Equal(mem.mem["acme"], sealed) {
		t.Fatal("a refused open dropped the kept records")
	}
	if _, open := mem.homes["acme"]; open {
		t.Fatal("a refused open left a home open")
	}
}

// TestLocalHome_UnreadableMemoryHomeKeepsNoOlderCopy: when a seal cannot
// take a memory home's records, its hook reports it and an older copy is
// dropped, so no later open restores records the home had since changed.
func TestLocalHome_UnreadableMemoryHomeKeepsNoOlderCopy(t *testing.T) {
	f := encryptedHomeFixture(t)
	mem := f.newHomesOn(t, database.BackendMemory)
	tb := f.addTenant(t, "acme")
	h := openHome(t, mem, tb)
	errRead := errors.New("store cannot be read")
	h.stg = &faultyHomeStorage{Storage: h.stg, listErr: errRead}
	mem.mu.Lock()
	mem.mem["acme"] = []byte("older copy")
	mem.mu.Unlock()

	err := mem.closeOver("acme", tb.Barrier())
	var he *LocalTenantHomeError
	if !errors.Is(err, errRead) || !errors.As(err, &he) || he.TenantID != "acme" {
		t.Fatalf("closeOver = %v; want the store's error for acme", err)
	}
	mem.mu.Lock()
	defer mem.mu.Unlock()
	if _, kept := mem.mem["acme"]; kept {
		t.Fatal("an older copy of the records was kept")
	}
	if _, open := mem.homes["acme"]; open {
		t.Fatal("the home is still open after its seal")
	}
}

// TestLocalHome_FailedCloseRefusesHoldAndRetire: a home whose store does not
// close cleanly is neither handed to an encryption migration nor deleted:
// the hold is not taken, and the retire leaves the files for its retry.
func TestLocalHome_FailedCloseRefusesHoldAndRetire(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	tb := f.addTenant(t, "acme")
	errClose := errors.New("store close failed")
	failClose := func() {
		t.Helper()
		h := openHome(t, f.homes, tb)
		h.stg = &faultyHomeStorage{Storage: h.stg, closeErr: errClose}
	}

	failClose()
	if dir, unhold, err := f.homes.HoldHome("acme"); !errors.Is(err, errClose) || dir != "" || unhold != nil {
		t.Fatalf("HoldHome over a failing close = %q, %v; want the close's error and no hold", dir, err)
	}
	// The refused hold holds nothing: the home opens again.
	failClose()
	if err := f.homes.RetireTenantHome(ctx, "acme"); !errors.Is(err, errClose) {
		t.Fatalf("RetireTenantHome over a failing close = %v; want the close's error", err)
	}
	if _, err := os.Stat(f.homes.HomeDir("acme")); err != nil {
		t.Fatalf("a failed retire touched the home's files: %v", err)
	}
	if err := f.homes.RetireTenantHome(ctx, "acme"); err != nil {
		t.Fatalf("RetireTenantHome (retry): %v", err)
	}
	if _, err := os.Stat(f.homes.HomeDir("acme")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("home directory after the retry: stat = %v; want it removed", err)
	}
}

// TestLocalHome_HoldRefusesAnUnreadableHome: a home whose directory cannot
// be read as one is an error, never taken for a tenant without a home, and
// is not held.
func TestLocalHome_HoldRefusesAnUnreadableHome(t *testing.T) {
	for _, tc := range []struct {
		backend database.BackendType
		path    func(home string) string
	}{
		{database.BackendPebble, func(home string) string { return filepath.Join(home, "pebble") }},
		{database.BackendObjstore, func(home string) string { return home }},
	} {
		t.Run(string(tc.backend), func(t *testing.T) {
			f := encryptedHomeFixture(t)
			homes := f.newHomesOn(t, tc.backend)
			f.addTenant(t, "acme")
			path := tc.path(homes.HomeDir("acme"))
			blockHome(t, path)
			dir, unhold, err := homes.HoldHome("acme")
			var pathErr *os.PathError
			if !errors.As(err, &pathErr) || pathErr.Path != path || dir != "" || unhold != nil {
				t.Fatalf("HoldHome = %q, %v; want a PathError naming %s and no hold", dir, err, path)
			}
			homes.mu.Lock()
			defer homes.mu.Unlock()
			if n := homes.held["acme"]; n != 0 {
				t.Fatalf("a refused hold left the tenant held (%d)", n)
			}
		})
	}
}

// TestLocalHome_RetireDropsMemoryRecords: retiring a memory home drops its
// records, and no home opens over the retired barrier again.
func TestLocalHome_RetireDropsMemoryRecords(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	mem := f.newHomesOn(t, database.BackendMemory)
	tb := f.addTenant(t, "acme")
	if err := openHome(t, mem, tb).Store().Put(ctx, "user/1", []byte("alice")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := mem.RetireTenantHome(ctx, "acme"); err != nil {
		t.Fatalf("RetireTenantHome: %v", err)
	}
	mem.mu.Lock()
	_, kept := mem.mem["acme"]
	mem.mu.Unlock()
	if kept {
		t.Fatal("the retired home's records were kept")
	}
	if _, err := mem.openUnleased(tb); !errors.Is(err, errLocalHomeRetired) {
		t.Fatalf("open of a retired home = %v; want errLocalHomeRetired", err)
	}
}

// TestLocalHome_BackgroundOpenSkipsUnknownTenantAndClosedHomes: a background
// open of a tenant the registry does not hold opens nothing, and once the
// homes are closed none is started.
func TestLocalHome_BackgroundOpenSkipsUnknownTenantAndClosedHomes(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	f.homes.openInBackground(ctx, "ghost")
	f.homes.opens.Wait()
	if f.homeIsOpen("ghost") {
		t.Fatal("a home opened for a tenant that is not registered")
	}
	f.addTenant(t, "acme")
	if err := f.homes.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	f.homes.openInBackground(ctx, "acme")
	f.homes.opens.Wait()
	if f.homeIsOpen("acme") {
		t.Fatal("a background open ran after Close")
	}
}

// TestSealDrainTimeout_FollowsTheBarrier: a home's close waits as long as
// its barrier's own seal does: the configured timeout, or the default for
// zero.
func TestSealDrainTimeout_FollowsTheBarrier(t *testing.T) {
	for configured, want := range map[time.Duration]time.Duration{
		0:               seal.DefaultSealDrainTimeout,
		3 * time.Second: 3 * time.Second,
		-1:              -1,
	} {
		b, err := seal.NewStorageBarrier(slog.New(slog.DiscardHandler), seal.NewMemoryBackend(),
			seal.BarrierConfig{RootKeyPath: "system/root-key", SealDrainTimeout: configured}, seal.NewNoneStrategy())
		if err != nil {
			t.Fatalf("NewStorageBarrier: %v", err)
		}
		if got := sealDrainTimeout(b); got != want {
			t.Errorf("sealDrainTimeout(%v) = %v; want %v", configured, got, want)
		}
	}
}
