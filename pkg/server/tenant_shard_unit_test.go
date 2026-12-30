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

package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// shardUnitRegistry returns a registry with a running Host for each tenant.
func shardUnitRegistry(t *testing.T, tenants ...string) (*seal.BarrierRegistry, *TenantHostRegistry, map[string]*DatabaseServices) {
	t.Helper()
	reg := newVolumePooledRegistry(t)
	hosts := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = hosts.CloseAll() })
	svcs := make(map[string]*DatabaseServices, len(tenants))
	for _, id := range tenants {
		registerVolumeTenant(t, reg, id)
		s, err := hosts.Services(context.Background(), id)
		if err != nil {
			t.Fatalf("Services %s: %v", id, err)
		}
		svcs[id] = s
	}
	return reg, hosts, svcs
}

func putAll(t *testing.T, s *DatabaseServices, value string, keys ...string) {
	t.Helper()
	for _, k := range keys {
		if err := s.KV.Put(context.Background(), k, []byte(value+k)); err != nil {
			t.Fatalf("KV.Put %s: %v", k, err)
		}
	}
}

func wantAll(t *testing.T, s *DatabaseServices, value string, keys ...string) {
	t.Helper()
	ctx := context.Background()
	for _, k := range keys {
		got, err := getWhenReadable(ctx, t, s.KV.Get, k)
		if err != nil || string(got) != value+k {
			t.Fatalf("KV.Get %s = %q, %v; want %s", k, got, err, value+k)
		}
	}
}

// TestTenantShardUnit_ExportImportRoundTrip exports a written tenant host
// shard and imports it into another tenant: the import stops the target's
// shard, loads the stream and restarts it, so the target serves the exported
// data in place of its own and takes writes again, and the source keeps its
// state.
func TestTenantShardUnit_ExportImportRoundTrip(t *testing.T) {
	_, hosts, svcs := shardUnitRegistry(t, "acme", "fresh")
	ctx := context.Background()
	putAll(t, svcs["acme"], "v-", "a", "b", "c", "d")
	putAll(t, svcs["fresh"], "own-", "z")

	snap, err := NewTenantShardUnit(hosts, "acme").ExportSnapshot(ctx)
	if err != nil {
		t.Fatalf("ExportSnapshot: %v", err)
	}
	if len(snap) == 0 {
		t.Fatal("ExportSnapshot returned an empty stream")
	}
	if err := NewTenantShardUnit(hosts, "fresh").ImportSnapshot(ctx, snap); err != nil {
		t.Fatalf("ImportSnapshot: %v", err)
	}

	wantAll(t, svcs["fresh"], "v-", "a", "b", "c", "d")
	if got, err := getWhenReadable(ctx, t, svcs["fresh"].KV.Get, "z"); err == nil && got != nil {
		t.Fatalf("the target kept its own record z = %q after the import", got)
	}
	putAll(t, svcs["fresh"], "after-", "e")
	wantAll(t, svcs["fresh"], "after-", "e")
	wantAll(t, svcs["acme"], "v-", "a", "b", "c", "d")
	if got, err := getWhenReadable(ctx, t, svcs["acme"].KV.Get, "e"); err == nil && got != nil {
		t.Fatalf("a write to the target reached the source: e = %q", got)
	}
}

func TestTenantShardUnit_UnknownTenant(t *testing.T) {
	_, hosts, _ := shardUnitRegistry(t)
	ctx := context.Background()

	unit := NewTenantShardUnit(hosts, "ghost")
	var the *TenantHostError
	if _, err := unit.ExportSnapshot(ctx); !errors.As(err, &the) || the.TenantID != "ghost" || the.Op != "data-root" {
		t.Fatalf("ExportSnapshot unknown tenant = %v; want a data-root *TenantHostError for it", err)
	}
	the = nil
	if err := unit.ImportSnapshot(ctx, []byte("x")); !errors.As(err, &the) || the.TenantID != "ghost" || the.Op != "data-root" {
		t.Fatalf("ImportSnapshot unknown tenant = %v; want a data-root *TenantHostError for it", err)
	}
	if hosts.Started("ghost") {
		t.Fatal("a refused unit started a host for the unknown tenant")
	}

	unit = NewTenantShardUnit(nil, "acme")
	if _, err := unit.ExportSnapshot(ctx); !errors.Is(err, ErrTenantHostUnavailable) {
		t.Fatalf("ExportSnapshot without a registry = %v; want %v", err, ErrTenantHostUnavailable)
	}
	if err := unit.ImportSnapshot(ctx, []byte("x")); !errors.Is(err, ErrTenantHostUnavailable) {
		t.Fatalf("ImportSnapshot without a registry = %v; want %v", err, ErrTenantHostUnavailable)
	}
}

// TestTenantShardUnit_FailedImportKeepsTheShard imports streams that do not
// load: each is refused with an error that names the tenant and the cause,
// and the shard serves what it had and takes writes.
func TestTenantShardUnit_FailedImportKeepsTheShard(t *testing.T) {
	_, hosts, svcs := shardUnitRegistry(t, "acme", "donor")
	ctx := context.Background()
	unit := NewTenantShardUnit(hosts, "acme")
	// The donor's stream is newer than the shard, so only its missing end
	// refuses it.
	for range 40 {
		putAll(t, svcs["donor"], "donor-", "a")
	}
	newer, err := NewTenantShardUnit(hosts, "donor").ExportSnapshot(ctx)
	if err != nil {
		t.Fatalf("ExportSnapshot donor: %v", err)
	}
	putAll(t, svcs["acme"], "v-", "a")
	older, err := unit.ExportSnapshot(ctx)
	if err != nil {
		t.Fatalf("ExportSnapshot: %v", err)
	}
	putAll(t, svcs["acme"], "v-", "b", "c")

	var (
		stale  *service.StaleSnapshotImportError
		failed *service.ShardSnapshotError
	)
	for _, tc := range []struct {
		name string
		data []byte
		is   func(error) bool
	}{
		{"empty", nil, func(err error) bool { return errors.Is(err, errTenantShardSnapshotEmpty) }},
		{"malformed", []byte("not a snapshot"), func(err error) bool { return errors.As(err, &failed) && failed.Op == "import" }},
		{"truncated", newer[:len(newer)/2], func(err error) bool { return errors.As(err, &failed) && failed.Op == "import" }},
		{"older than the shard", older, func(err error) bool { return errors.As(err, &stale) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := unit.ImportSnapshot(ctx, tc.data)
			var the *TenantHostError
			if !errors.As(err, &the) || the.TenantID != "acme" || the.Op != "restore" || !tc.is(err) {
				t.Fatalf("ImportSnapshot = %v (%T); want a restore *TenantHostError of the cause", err, err)
			}
			wantAll(t, svcs["acme"], "v-", "a", "b", "c")
			putAll(t, svcs["acme"], "w-", "after")
			wantAll(t, svcs["acme"], "w-", "after")
		})
	}
}

// TestTenantShardUnit_ImportRefusedAfterTheSealPause imports between a
// whole-node seal's pause and its wipe: the import is refused before the
// shard is stopped, since its restart would leave a shard serving that the
// pause never saw.
func TestTenantShardUnit_ImportRefusedAfterTheSealPause(t *testing.T) {
	reg, hosts, svcs := shardUnitRegistry(t, "acme", "fresh")
	ctx := context.Background()
	putAll(t, svcs["acme"], "v-", "a", "b", "c")
	snap, err := NewTenantShardUnit(hosts, "acme").ExportSnapshot(ctx)
	if err != nil {
		t.Fatalf("ExportSnapshot: %v", err)
	}
	p := newShardPauser(&fakeShardHost{}, reg, nil)
	p.SetTenants(nil, hosts)
	p.setSealed(true)

	unit := NewTenantShardUnit(hosts, "fresh")
	if err := unit.ImportSnapshot(ctx, snap); !errors.Is(err, seal.ErrSealed) {
		t.Fatalf("ImportSnapshot after the pause = %v; want %v", err, seal.ErrSealed)
	}
	p.setSealed(false)
	putAll(t, svcs["fresh"], "own-", "z")
	wantAll(t, svcs["fresh"], "own-", "z")
}

// TestTenantShardUnit_ImportRefusedWithoutTheTenantKey imports into a tenant
// whose Host runs but whose barrier is sealed, or gone: the shard could not be
// started again, so it is not stopped.
func TestTenantShardUnit_ImportRefusedWithoutTheTenantKey(t *testing.T) {
	reg, hosts, _ := shardUnitRegistry(t, "acme")
	th, err := hosts.host(context.Background(), "acme")
	if err != nil {
		t.Fatalf("host: %v", err)
	}
	tb, err := reg.GetTenant("acme")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if err := tb.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if _, err := hosts.shardRestarter(th); !errors.Is(err, seal.ErrSealed) {
		t.Fatalf("shardRestarter under a sealed barrier = %v; want %v", err, seal.ErrSealed)
	}
	if _, err := hosts.shardRestarter(&tenantHost{tenantID: "ghost"}); !errors.Is(err, seal.ErrTenantNotFound) {
		t.Fatalf("shardRestarter without a barrier = %v; want %v", err, seal.ErrTenantNotFound)
	}
}

// TestTenantShardUnit_ClosedHost runs the unit's steps against a Host that was
// closed after it was resolved: each reports the tenant and the step.
func TestTenantShardUnit_ClosedHost(t *testing.T) {
	_, hosts, _ := shardUnitRegistry(t, "acme")
	th, err := hosts.host(context.Background(), "acme")
	if err != nil {
		t.Fatalf("host: %v", err)
	}
	r, err := hosts.shardRestarter(th)
	if err != nil {
		t.Fatalf("shardRestarter: %v", err)
	}
	if err := th.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	var the *TenantHostError
	if err := r.StopForRestore(tenantHostShardID); !errors.As(err, &the) || the.Op != "stop-shard" {
		t.Fatalf("StopForRestore = %v; want a stop-shard *TenantHostError", err)
	}
	if err := r.RestartAfterRestore(context.Background(), tenantHostShardID); !errors.As(err, &the) || the.Op != "start-shard" {
		t.Fatalf("RestartAfterRestore = %v; want a start-shard *TenantHostError", err)
	}
	if _, err := NewTenantShardUnit(hosts, "acme").ExportSnapshot(context.Background()); !errors.As(err, &the) || the.Op != "snapshot" {
		t.Fatalf("ExportSnapshot = %v; want a snapshot *TenantHostError", err)
	}
}

// TestTenantShardUnit_PinExportWaitsForItsOwnSnapshot pins the shard while
// other snapshots of it are being prepared: each pin holds the write made
// before it, so it did not settle for a snapshot begun earlier, and not the
// write made once PinExport returned, when a capture has released its fence.
func TestTenantShardUnit_PinExportWaitsForItsOwnSnapshot(t *testing.T) {
	_, hosts, svcs := shardUnitRegistry(t, "acme")
	ctx := context.Background()
	th, err := hosts.host(ctx, "acme")
	if err != nil {
		t.Fatalf("host: %v", err)
	}
	unit := NewTenantShardUnit(hosts, "acme")

	var unrelated sync.WaitGroup
	defer unrelated.Wait()
	for i := range 40 {
		early, late := fmt.Sprintf("early-marker-%02d", i), fmt.Sprintf("late-marker-%02d", i)
		asked := make(chan struct{})
		unrelated.Go(func() {
			close(asked)
			// Only its being prepared matters: it is refused when the pin's
			// own request came first.
			_, _ = th.host.SyncRequestSnapshot(ctx, tenantHostShardID, quicraft.SnapshotOption{})
		})
		<-asked
		if err := svcs["acme"].KV.Put(ctx, "pin/early", []byte(early)); err != nil {
			t.Fatalf("KV.Put early: %v", err)
		}
		pin, err := unit.PinExport(ctx, true)
		if err != nil {
			t.Fatalf("PinExport: %v", err)
		}
		if err := svcs["acme"].KV.Put(ctx, "pin/late", []byte(late)); err != nil {
			t.Fatalf("KV.Put late: %v", err)
		}
		snap, err := pin.ExportSnapshot(ctx)
		if err != nil {
			t.Fatalf("ExportSnapshot: %v", err)
		}
		if !bytes.Contains(snap, []byte(early)) {
			t.Fatalf("pin %d lacks the write made before it", i)
		}
		if bytes.Contains(snap, []byte(late)) {
			t.Fatalf("pin %d holds a write made after PinExport returned", i)
		}
		if err := pin.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}
}

// TestTenantShardUnit_CapturePinsTheShard captures the unit through the
// node's provider: the write that lands when the capture releases its fence is
// not in the backup.
func TestTenantShardUnit_CapturePinsTheShard(t *testing.T) {
	_, hosts, svcs := shardUnitRegistry(t, "acme")
	ctx := context.Background()
	put := func(value string) {
		if err := svcs["acme"].KV.Put(ctx, "k-"+value, []byte(value)); err != nil {
			t.Errorf("KV.Put %s: %v", value, err)
		}
	}
	put("early-marker")
	fence := service.BackupFenceFunc(func(context.Context) (func(), error) {
		return func() { put("late-marker") }, nil
	})
	unit := service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: "acme"}
	c, err := service.NewLocalUnitProvider(fence, func(context.Context, []service.BackupUnit) ([]service.StandaloneUnitSource, error) {
		return []service.StandaloneUnitSource{{Unit: unit, Shard: NewTenantShardUnit(hosts, "acme")}}, nil
	}, "").Capture(ctx, []service.BackupUnit{unit})
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}
	if !bytes.Contains(c.Units[0].Data, []byte("early-marker")) || bytes.Contains(c.Units[0].Data, []byte("late-marker")) {
		t.Fatal("the backup is not the shard's state at the capture's fence")
	}
}

// TestTenantShardUnit_PinExportRefusals: a pin that would hold nothing is
// refused, and one whose context ended or whose export failed returns no pin
// and the cause.
func TestTenantShardUnit_PinExportRefusals(t *testing.T) {
	_, hosts, _ := shardUnitRegistry(t, "acme")
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	refused := func(name string, ctx context.Context, tenantID string, snapshot bool, op string, cause error) {
		t.Helper()
		pin, err := NewTenantShardUnit(hosts, tenantID).PinExport(ctx, snapshot)
		var the *TenantHostError
		if pin != nil || !errors.As(err, &the) || the.TenantID != tenantID || the.Op != op || (cause != nil && !errors.Is(err, cause)) {
			t.Fatalf("%s: PinExport = %v, %v; want no pin and a %s *TenantHostError of %v", name, pin, err, op, cause)
		}
	}
	refused("without the snapshot", context.Background(), "acme", false, "pin", errTenantShardPinNeedsSnapshot)
	refused("ended context", ended, "acme", true, "snapshot", context.Canceled)
	refused("unknown tenant", context.Background(), "ghost", true, "data-root", nil)

	th, err := hosts.host(context.Background(), "acme")
	if err != nil {
		t.Fatalf("host: %v", err)
	}
	if err := th.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	refused("closed host", context.Background(), "acme", true, "snapshot", nil)
}

// TestTenantShardPin_Close: a pin reads only its own state, refuses an import
// that would reach the live shard, and once closed holds and gives nothing.
func TestTenantShardPin_Close(t *testing.T) {
	_, hosts, svcs := shardUnitRegistry(t, "acme")
	ctx := context.Background()
	putAll(t, svcs["acme"], "v-", "a")
	pin, err := NewTenantShardUnit(hosts, "acme").PinExport(ctx, true)
	if err != nil {
		t.Fatalf("PinExport: %v", err)
	}
	snap, err := pin.ExportSnapshot(ctx)
	if err != nil {
		t.Fatalf("ExportSnapshot: %v", err)
	}
	if err := pin.ImportSnapshot(ctx, snap); !errors.Is(err, errTenantShardPinReadOnly) {
		t.Fatalf("ImportSnapshot = %v; want %v", err, errTenantShardPinReadOnly)
	}
	ended, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := pin.ExportSnapshot(ended); !errors.Is(err, context.Canceled) {
		t.Fatalf("ExportSnapshot with an ended context = %v; want %v", err, context.Canceled)
	}
	for i := range 2 {
		if err := pin.Close(); err != nil {
			t.Fatalf("Close %d: %v", i+1, err)
		}
		if got, err := pin.ExportSnapshot(ctx); got != nil || !errors.Is(err, errTenantShardPinClosed) {
			t.Fatalf("ExportSnapshot after Close %d = %d bytes, %v; want %v", i+1, len(got), err, errTenantShardPinClosed)
		}
	}
	if held := pin.(*tenantShardPin).snapshot; held != nil {
		t.Fatalf("the closed pin still holds %d bytes", len(held))
	}
}

func TestTenantShardUnit_FloorPrefix(t *testing.T) {
	unit := NewTenantShardUnit(nil, "acme")
	for _, tc := range []struct {
		name   string
		stored []byte
		prefix string
		floor  bool
	}{
		{"a database's floor", mvcc.CompactionFloorKey([]byte("acme/sales/")), "acme/sales/", true},
		{"the whole store's floor", mvcc.CompactionFloorKey(nil), "", true},
		{"the node keyspace's floor", mvcc.NodeCompactionFloorKey(), "", false},
		{"the revision counter", mvcc.RevisionKey(), "", false},
		{"no key", nil, "", false},
	} {
		prefix, ok := unit.FloorPrefix(tc.stored)
		if string(prefix) != tc.prefix || ok != tc.floor {
			t.Errorf("%s: FloorPrefix = %q, %v; want %q, %v", tc.name, prefix, ok, tc.prefix, tc.floor)
		}
		if got := isFloorKey(tc.stored); got != tc.floor {
			t.Errorf("%s: isFloorKey = %v; want %v", tc.name, got, tc.floor)
		}
	}
}

func TestHomeCatalog_ListsDatabasesAndTheDedicatedOnes(t *testing.T) {
	home := memory.NewStorage()
	t.Cleanup(func() { _ = home.Close() })
	put := func(name string, meta database.DatabaseMeta) {
		t.Helper()
		v, err := json.Marshal(meta)
		if err != nil {
			t.Fatal(err)
		}
		if err := home.Set(HomeCatalogKey("acme", name), v); err != nil {
			t.Fatal(err)
		}
	}
	put("orders", database.DatabaseMeta{Name: "orders"})
	put("vault", database.DatabaseMeta{DataDir: "/data/vault", Barrier: &database.DatabaseBarrierConfig{Enabled: true}})
	put(tenant.DefaultDatabase, database.DatabaseMeta{Name: tenant.DefaultDatabase})
	if err := home.Set(HomeCatalogKey("other", "elsewhere"), []byte("{}")); err != nil {
		t.Fatal(err)
	}

	dbs, err := homeCatalogDatabases(home, "acme")
	if err != nil {
		t.Fatalf("homeCatalogDatabases: %v", err)
	}
	if want := []string{tenant.DefaultDatabase, "orders", "vault"}; !sameNames(dbs, want) {
		t.Fatalf("databases = %v; want %v", dbs, want)
	}
	dedicated, err := homeCatalogDedicated(home, "acme")
	if err != nil {
		t.Fatalf("homeCatalogDedicated: %v", err)
	}
	if want := []string{"vault"}; !reflect.DeepEqual(dedicated, want) {
		t.Fatalf("dedicated = %v; want %v", dedicated, want)
	}

	if err := home.Set(HomeCatalogKey("acme", "broken"), []byte("not json")); err != nil {
		t.Fatal(err)
	}
	if _, err := homeCatalogDedicated(home, "acme"); err == nil || !strings.Contains(err.Error(), "broken") {
		t.Fatalf("homeCatalogDedicated over a corrupt record = %v; want an error naming it", err)
	}
}

// sameNames reports whether got holds exactly the names of want, sorted.
func sameNames(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	have := make(map[string]bool, len(got))
	for i, n := range got {
		if i > 0 && got[i-1] >= n {
			return false
		}
		have[n] = true
	}
	for _, n := range want {
		if !have[n] {
			return false
		}
	}
	return true
}

// TestHomeCatalogKey_IsTheKeyTheCatalogWrites creates a database through the
// catalog and lists it from the records it left: a key of another layout
// would list none, and a backup would miss the database without an error.
func TestHomeCatalogKey_IsTheKeyTheCatalogWrites(t *testing.T) {
	ctx := context.Background()
	kv := kvstoretest.NewGuardedMemoryStore()
	cat, err := database.NewKVCatalog(kv, nil)
	if err != nil {
		t.Fatalf("NewKVCatalog: %v", err)
	}
	if err := cat.Create(ctx, database.DatabaseMeta{TenantID: "acme", Name: "orders"}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	home := memory.NewStorage()
	t.Cleanup(func() { _ = home.Close() })
	if err := kv.Scan(ctx, "", func(key string, value []byte) error { return home.Set([]byte(key), value) }); err != nil {
		t.Fatalf("Scan: %v", err)
	}
	dbs, err := homeCatalogDatabases(home, "acme")
	if err != nil {
		t.Fatalf("homeCatalogDatabases: %v", err)
	}
	if want := []string{tenant.DefaultDatabase, "orders"}; !sameNames(dbs, want) {
		t.Fatalf("databases = %v; want %v", dbs, want)
	}
}

// faultyCatalog is a home store whose iterator ends with an error, or fails
// to close.
type faultyCatalog struct {
	storage.Reader
	readErr, closeErr error
	closed            int
}

func (f *faultyCatalog) NewIterator(opts *storage.IteratorOptions) storage.Iterator {
	return &faultyIterator{Iterator: f.Reader.NewIterator(opts), home: f}
}

type faultyIterator struct {
	storage.Iterator
	home *faultyCatalog
}

func (i *faultyIterator) Error() error { return i.home.readErr }

func (i *faultyIterator) Close() error {
	i.home.closed++
	return errors.Join(i.Iterator.Close(), i.home.closeErr)
}

// TestHomeCatalog_UnreadableStoreIsNotAShortList fails the listing when the
// store cannot be read to its end or a record names no database, and closes
// the iterator each time.
func TestHomeCatalog_UnreadableStoreIsNotAShortList(t *testing.T) {
	boom := errors.New("boom")
	for _, tc := range []struct {
		name string
		home *faultyCatalog
		key  string
		want error
	}{
		{"read", &faultyCatalog{readErr: boom}, "orders", boom},
		{"close", &faultyCatalog{closeErr: boom}, "orders", boom},
		{"unnamed record", &faultyCatalog{}, "", errHomeCatalogRecordUnnamed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewStorage()
			t.Cleanup(func() { _ = mem.Close() })
			if err := mem.Set(HomeCatalogKey("acme", tc.key), []byte("{}")); err != nil {
				t.Fatal(err)
			}
			tc.home.Reader = mem
			var the *TenantHostError
			if got, err := homeCatalogDatabases(tc.home, "acme"); got != nil || !errors.Is(err, tc.want) || !errors.As(err, &the) || the.TenantID != "acme" {
				t.Fatalf("homeCatalogDatabases = %v, %v; want %v naming the tenant", got, err, tc.want)
			}
			if got, err := homeCatalogDedicated(tc.home, "acme"); got != nil || !errors.Is(err, tc.want) {
				t.Fatalf("homeCatalogDedicated = %v, %v; want %v", got, err, tc.want)
			}
			if tc.home.closed != 2 {
				t.Fatalf("closed %d iterators; want 2", tc.home.closed)
			}
		})
	}
}

// TestOpenEach_OpensInOrderAndStopsAtTheFirstFailure skips the default
// database, which has no record to open, and names the one that failed.
func TestOpenEach_OpensInOrderAndStopsAtTheFirstFailure(t *testing.T) {
	boom := errors.New("boom")
	var opened []string
	open := openEach("acme", func(_ context.Context, tenantID, name string) error {
		opened = append(opened, tenantID+"/"+name)
		if name == "bad" {
			return boom
		}
		return nil
	})
	if err := open(context.Background(), []string{tenant.DefaultDatabase, "orders"}); err != nil {
		t.Fatalf("open: %v", err)
	}
	err := open(context.Background(), []string{"bad", "never"})
	var the *TenantHostError
	if !errors.Is(err, boom) || !errors.As(err, &the) || the.TenantID != "acme" || !strings.Contains(err.Error(), `"bad"`) {
		t.Fatalf("open = %v; want %v naming the tenant and the database", err, boom)
	}
	if want := []string{"acme/orders", "acme/bad"}; !reflect.DeepEqual(opened, want) {
		t.Fatalf("opened = %v; want %v", opened, want)
	}
}
