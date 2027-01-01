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

//go:build qrdb_etcd

package server

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/api/etcd"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

var etcdListenCfg = &database.EtcdConfig{Enabled: true, ListenAddr: "127.0.0.1:0"}

func TestStartEtcd_Success(t *testing.T) {
	f := newEtcdScopeFixture(t, true)
	etcdSrv, err := startEtcd(f.srv, "acme", "app", etcdListenCfg)
	if err != nil {
		t.Fatalf("startEtcd failed: %v", err)
	}
	defer stopEtcd(etcdSrv)

	addr := etcdSrv.Addr()
	if addr == "" || addr == "127.0.0.1:0" {
		t.Fatalf("etcd server Addr = %q, want a bound address", addr)
	}
	if got := f.srv.EtcdAddr("acme", "app"); got != addr {
		t.Fatalf("EtcdAddr = %q, want %q", got, addr)
	}
}

// TestStartEtcd_TwoTenantsHoldingOneName checks each tenant's etcd listener
// serves that tenant's own database when another tenant holds a database of
// the same name: the database is looked up as the tenant's, not by a name
// that is ambiguous, and the two listeners run side by side.
func TestStartEtcd_TwoTenantsHoldingOneName(t *testing.T) {
	f := newEtcdScopeFixture(t, true)
	if _, err := f.mgr.Create(database.DatabaseConfig{TenantID: "globex", Name: "app", Backend: database.BackendMemory}); err != nil {
		t.Fatalf("create globex's app: %v", err)
	}

	acme, err := startEtcd(f.srv, "acme", "app", etcdListenCfg)
	if err != nil {
		t.Fatalf("startEtcd for acme's app: %v", err)
	}
	t.Cleanup(func() { f.srv.StopEtcd("acme", "app") })
	globex, err := startEtcd(f.srv, "globex", "app", etcdListenCfg)
	if err != nil {
		t.Fatalf("startEtcd for globex's app: %v", err)
	}
	t.Cleanup(func() { f.srv.StopEtcd("globex", "app") })
	if got := f.srv.EtcdAddr("acme", "app"); got != acme.Addr() {
		t.Fatalf("EtcdAddr(acme, app) = %q, want acme's listener %q", got, acme.Addr())
	}
	if got := f.srv.EtcdAddr("globex", "app"); got != globex.Addr() {
		t.Fatalf("EtcdAddr(globex, app) = %q, want globex's listener %q", got, globex.Addr())
	}

	// The fixture's caller is alice of acme: acme's listener serves her
	// acme's keyspace.
	kv := f.kv(t, acme.Addr(), f.clientTLS)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := kv.Range(ctx, &pb.RangeRequest{Key: []byte{0}, RangeEnd: []byte{0}})
	if err != nil {
		t.Fatalf("Range: %v", err)
	}
	if len(resp.Kvs) != 1 || string(resp.Kvs[0].Key) != "visible" {
		t.Fatalf("Range over acme's app listener returned %d keys, want exactly [visible]", len(resp.Kvs))
	}

	// Stopping one tenant's listener leaves the other's running.
	f.srv.StopEtcd("acme", "app")
	if got := f.srv.EtcdAddr("acme", "app"); got != "" {
		t.Fatalf("EtcdAddr(acme, app) after StopEtcd = %q, want none", got)
	}
	if got := f.srv.EtcdAddr("globex", "app"); got != globex.Addr() {
		t.Fatalf("EtcdAddr(globex, app) after acme's StopEtcd = %q, want %q", got, globex.Addr())
	}
}

func TestStartEtcd_Failure_PortOccupied(t *testing.T) {
	blocker, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to create blocker listener: %v", err)
	}
	defer func() { _ = blocker.Close() }()
	_, portStr, _ := net.SplitHostPort(blocker.Addr().String())
	blockedPort, _ := strconv.Atoi(portStr)

	f := newEtcdScopeFixture(t, true)
	etcdSrv, err := startEtcd(f.srv, "acme", "app", &database.EtcdConfig{
		Enabled:    true,
		ListenAddr: net.JoinHostPort("127.0.0.1", strconv.Itoa(blockedPort)),
	})
	if err == nil {
		stopEtcd(etcdSrv)
		t.Fatal("expected startEtcd to fail on occupied port")
	}
}

func TestStartEtcd_NilConfig(t *testing.T) {
	f := newEtcdScopeFixture(t, true)
	if etcdSrv, err := startEtcd(f.srv, "acme", "app", nil); err == nil {
		stopEtcd(etcdSrv)
		t.Fatal("expected startEtcd to fail with nil config")
	}
}

func TestStartEtcd_MissingListenAddr(t *testing.T) {
	f := newEtcdScopeFixture(t, true)
	if etcdSrv, err := startEtcd(f.srv, "acme", "app", &database.EtcdConfig{Enabled: true}); err == nil {
		stopEtcd(etcdSrv)
		t.Fatal("expected startEtcd to fail with empty ListenAddr")
	}
}

// Without TLS there is no client certificate to authenticate, so the
// listener is refused exactly as it is without an authorizer.
func TestStartEtcd_RefusedWithoutTLS(t *testing.T) {
	f := newEtcdScopeFixture(t, true)
	f.srv.opts.tlsConfig = nil
	etcdSrv, err := startEtcd(f.srv, "acme", "app", etcdListenCfg)
	var required *etcd.AuthRequiredError
	if !errors.As(err, &required) {
		if etcdSrv != nil {
			stopEtcd(etcdSrv)
		}
		t.Fatalf("startEtcd without TLS = %v, want *etcd.AuthRequiredError", err)
	}
}

// A listener that cannot be confined to its database is refused rather than
// served over the raw store.
func TestStartEtcd_RefusedWithoutScope(t *testing.T) {
	t.Run("no catalog", func(t *testing.T) {
		f := newEtcdScopeFixture(t, true)
		f.srv.opts.dbManager = nil
		etcdSrv, err := startEtcd(f.srv, "acme", "app", etcdListenCfg)
		var unscoped *etcd.ScopeUnavailableError
		if !errors.As(err, &unscoped) {
			if etcdSrv != nil {
				stopEtcd(etcdSrv)
			}
			t.Fatalf("err = %v, want *etcd.ScopeUnavailableError", err)
		}
	})
	t.Run("no registry", func(t *testing.T) {
		f := newEtcdScopeFixture(t, true)
		f.srv.opts.dbRegistry = nil
		etcdSrv, err := startEtcd(f.srv, "acme", "app", etcdListenCfg)
		var unscoped *etcd.ScopeUnavailableError
		if !errors.As(err, &unscoped) {
			if etcdSrv != nil {
				stopEtcd(etcdSrv)
			}
			t.Fatalf("err = %v, want *etcd.ScopeUnavailableError", err)
		}
	})
	t.Run("unknown database", func(t *testing.T) {
		f := newEtcdScopeFixture(t, true)
		if etcdSrv, err := startEtcd(f.srv, "acme", "nosuchdb", etcdListenCfg); err == nil {
			stopEtcd(etcdSrv)
			t.Fatal("startEtcd served a database that does not exist")
		}
	})
	// MVCC, leases and watches are raft-only on every transport; a standalone
	// node's registry refuses them, and so does its etcd listener, which
	// would otherwise serve them over the ungated registry.
	t.Run("standalone mode", func(t *testing.T) {
		f := newEtcdScopeFixture(t, true)
		f.srv.opts.standaloneMode = true
		etcdSrv, err := startEtcd(f.srv, "acme", "app", etcdListenCfg)
		var unsupported *service.CapabilityUnsupportedError
		if !errors.As(err, &unsupported) || !strings.Contains(err.Error(), StandaloneModeHint) {
			if etcdSrv != nil {
				stopEtcd(etcdSrv)
			}
			t.Fatalf("startEtcd in standalone mode = %v, want *service.CapabilityUnsupportedError naming %q", err, StandaloneModeHint)
		}
	})
	// Every etcd put and delete is one transaction entry, so a database whose
	// registry serves MVCC but no transactions gets no listener.
	t.Run("no transaction service", func(t *testing.T) {
		shared := newSharedMVCC()
		reg := NewDatabaseServiceRegistry("default")
		reg.Register("default", &DatabaseServices{Name: "default", KV: shared, MVCC: shared})
		f := newEtcdScopeFixture(t, true, WithDatabaseServiceRegistry(reg))
		etcdSrv, err := startEtcd(f.srv, "acme", "app", etcdListenCfg)
		if err == nil {
			stopEtcd(etcdSrv)
			t.Fatal("startEtcd served a database without a transaction service")
		}
		var unsupported *service.CapabilityUnsupportedError
		if !errors.As(err, &unsupported) || !strings.Contains(err.Error(), `transaction service of database "app"`) {
			t.Fatalf("err = %v, want *service.CapabilityUnsupportedError naming the database's transaction service", err)
		}
		if got := f.srv.EtcdAddr("acme", "app"); got != "" {
			t.Fatalf("EtcdAddr after the refusal = %q, want none", got)
		}
	})
	t.Run("sealed database", func(t *testing.T) {
		f := newEtcdScopeFixture(t, true)
		db, _ := f.mgr.Get("app")
		db.SetStatus(database.StatusSealed)
		if etcdSrv, err := startEtcd(f.srv, "acme", "app", etcdListenCfg); err == nil {
			stopEtcd(etcdSrv)
			t.Fatal("startEtcd served a sealed database")
		}
	})
}

func TestStopEtcd_Active(t *testing.T) {
	f := newEtcdScopeFixture(t, true)
	etcdSrv, err := startEtcd(f.srv, "acme", "app", etcdListenCfg)
	if err != nil {
		t.Fatalf("startEtcd failed: %v", err)
	}
	stopEtcd(etcdSrv)
}

// An etcd configuration update drives the listener: enabling starts it,
// enabling again with the same setting leaves it, another address replaces it
// (never two listeners for one database), and disabling stops it, so no listener holding this fixture's certificate
// answers on its address any more.
func TestApplyEtcdConfig_EnableReplaceDisable(t *testing.T) {
	// UpdateEtcd refuses to enable etcd on the fixture's memory database.
	mgr := newEtcdPathManager(t)
	if _, err := mgr.CreateForTenant(etcdPathCtx(), raftDB(nil)); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	f := newEtcdScopeFixture(t, true, WithDatabaseManager(mgr))
	t.Cleanup(func() { f.srv.StopEtcd("acme", "app") })
	// apply records cfg on the database and its catalog record, as the
	// manager does before it notifies, and notifies: applyEtcdConfig applies
	// the setting the database holds. The fixture's server is not started,
	// so no observer is registered and the update notifies nothing itself.
	apply := func(cfg *database.EtcdConfig) error {
		if err := mgr.UpdateEtcdForTenant(etcdPathCtx(), "app", cfg); err != nil {
			t.Fatalf("UpdateEtcdForTenant: %v", err)
		}
		return f.srv.applyEtcdConfig("acme", "app", cfg)
	}

	if err := apply(etcdListenCfg); err != nil {
		t.Fatalf("applyEtcdConfig(enabled): %v", err)
	}
	first := f.srv.EtcdAddr("acme", "app")
	if first == "" {
		t.Fatal("EtcdAddr after enabling = \"\", want a bound address")
	}
	assertEtcdAddrServing(t, f.clientTLS, first)

	if err := apply(etcdListenCfg); err != nil {
		t.Fatalf("applyEtcdConfig(enabled again): %v", err)
	}
	if got := f.srv.EtcdAddr("acme", "app"); got != first {
		t.Fatalf("EtcdAddr after re-enabling = %q, want the listener left at %q", got, first)
	}
	assertEtcdAddrServing(t, f.clientTLS, first)

	second := freeTCPAddr(t)
	if err := apply(&database.EtcdConfig{Enabled: true, ListenAddr: second}); err != nil {
		t.Fatalf("applyEtcdConfig(moved): %v", err)
	}
	if got := f.srv.EtcdAddr("acme", "app"); got != second {
		t.Fatalf("EtcdAddr after the move = %q, want %q", got, second)
	}
	assertEtcdAddrServing(t, f.clientTLS, second)
	assertEtcdAddrRefused(t, f.clientTLS, first)

	if err := apply(&database.EtcdConfig{Enabled: false, ListenAddr: "127.0.0.1:0"}); err != nil {
		t.Fatalf("applyEtcdConfig(disabled): %v", err)
	}
	if got := f.srv.EtcdAddr("acme", "app"); got != "" {
		t.Fatalf("EtcdAddr after disabling = %q, want none", got)
	}
	assertEtcdAddrRefused(t, f.clientTLS, second)

	// Disabling a database with no listener is a no-op.
	if err := apply(nil); err != nil {
		t.Fatalf("applyEtcdConfig(nil) with no listener: %v", err)
	}
}

// errCatalogUnreadable is what an unreadableCatalog answers a read with.
var errCatalogUnreadable = errors.New("catalog has no leader")

// unreadableCatalog is a catalog whose records cannot be read while down, but
// for the first reads of them.
type unreadableCatalog struct {
	*database.KVCatalog
	down  atomic.Bool
	reads atomic.Int64
}

func (c *unreadableCatalog) Get(ctx context.Context, tenantID, name string) (database.DatabaseMeta, error) {
	if c.down.Load() && c.reads.Add(-1) < 0 {
		return database.DatabaseMeta{}, errCatalogUnreadable
	}
	return c.KVCatalog.Get(ctx, tenantID, name)
}

// TestApplyEtcdConfig_UnreadableRecord: a listener whose database cannot be
// resolved, because its record cannot be read now, goes on serving and the
// failure is returned. One whose database this node knows to be disabled,
// dropped or replaced stops all the same.
func TestApplyEtcdConfig_UnreadableRecord(t *testing.T) {
	cases := map[string]struct {
		// change is made while nodeB's listener is not told of it.
		change func(t *testing.T, nodeA, nodeB *database.Manager)
		down   bool
		serves bool
	}{
		"unchanged": {
			change: func(*testing.T, *database.Manager, *database.Manager) {},
			down:   true,
			serves: true,
		},
		"disabled": {
			change: func(t *testing.T, _, nodeB *database.Manager) {
				if err := nodeB.UpdateEtcdForTenant(etcdPathCtx(), "app", &database.EtcdConfig{}); err != nil {
					t.Fatalf("UpdateEtcdForTenant: %v", err)
				}
			},
			down: true,
		},
		"dropped": {
			change: func(t *testing.T, nodeA, _ *database.Manager) {
				if err := nodeA.DropForTenant(etcdPathCtx(), "app"); err != nil {
					t.Fatalf("DropForTenant: %v", err)
				}
			},
		},
		"replaced": {
			change: func(t *testing.T, nodeA, nodeB *database.Manager) {
				if err := nodeA.DropForTenant(etcdPathCtx(), "app"); err != nil {
					t.Fatalf("DropForTenant: %v", err)
				}
				if _, err := nodeA.CreateForTenant(etcdPathCtx(), raftDB(etcdListenCfg)); err != nil {
					t.Fatalf("CreateForTenant again: %v", err)
				}
				before, _ := nodeB.Local("app", "acme")
				after, err := nodeB.GetOwned("app", "acme")
				if err != nil || after == before {
					t.Fatalf("GetOwned on node B = (%p, %v), want the successor of %p", after, err, before)
				}
			},
			down: true,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			nodeA := claimingManager(t, etcdPathLogger(), dir)
			// A manager with a reclaimer gives each database an incarnation
			// of its own, which tells a replaced one apart.
			nodeA.SetKeyspaceReclaimer(service.NewKeyspaceReclaimService(service.ReclaimTarget{KV: newMockKVService()}))
			t.Cleanup(func() { _ = nodeA.Close() })
			nodeB := database.NewManager(etcdPathLogger(), t.TempDir())
			cat := &unreadableCatalog{KVCatalog: databasetest.Catalog(dir)}
			nodeB.SetCatalog(cat)
			nodeB.SetShardIDClaimer(testShardClaimer(t))
			t.Cleanup(func() { _ = nodeB.Close() })
			if _, err := nodeA.CreateForTenant(etcdPathCtx(), raftDB(etcdListenCfg)); err != nil {
				t.Fatalf("CreateForTenant: %v", err)
			}
			srv := startEtcdPathServer(t, nodeB)
			if _, err := nodeB.GetOwned("app", "acme"); err != nil {
				t.Fatalf("GetOwned on node B: %v", err)
			}
			addr := assertEtcdServing(t, srv)

			nodeB.SetEtcdObserver(func(string, string, *database.EtcdConfig) error { return nil })
			tc.change(t, nodeA, nodeB)
			cat.down.Store(tc.down)
			err := srv.applyEtcdConfig("acme", "app", etcdListenCfg)
			cat.down.Store(false)
			if err == nil || errors.Is(err, errCatalogUnreadable) != tc.down {
				t.Errorf("applyEtcdConfig = %v, want the failed resolution (record unreadable: %t)", err, tc.down)
			}
			if !tc.serves {
				assertEtcdStopped(t, srv, addr)
				return
			}
			if got := assertEtcdServing(t, srv); got != addr {
				t.Fatalf("EtcdAddr = %q, want the listener left at %q", got, addr)
			}
		})
	}
}

// TestApplyEtcdConfig_UnreadableWhileResolvingServices: the record can be read
// when the database is resolved and no longer when what its new listener needs
// is. The running listener goes on serving, and the same setting applied once
// the record can be read moves it. The listener of a replaced database stops.
func TestApplyEtcdConfig_UnreadableWhileResolvingServices(t *testing.T) {
	cases := map[string]struct {
		reads    int64 // reads answered before the catalog fails
		replaced bool
	}{
		"mvcc":               {reads: 1},
		"transactions":       {reads: 2},
		"replaced, and mvcc": {reads: 1, replaced: true},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			mgr := claimingManager(t, etcdPathLogger(), dir)
			mgr.SetKeyspaceReclaimer(service.NewKeyspaceReclaimService(service.ReclaimTarget{KV: newMockKVService()}))
			cat := &unreadableCatalog{KVCatalog: databasetest.Catalog(dir)}
			mgr.SetCatalog(cat)
			t.Cleanup(func() { _ = mgr.Close() })
			if _, err := mgr.CreateForTenant(etcdPathCtx(), raftDB(etcdListenCfg)); err != nil {
				t.Fatalf("CreateForTenant: %v", err)
			}
			srv := startEtcdPathServer(t, mgr)
			addr := assertEtcdServing(t, srv)

			// The setting changes while the listener is not told of it.
			mgr.SetEtcdObserver(nil)
			moved := &database.EtcdConfig{Enabled: true, ListenAddr: freeTCPAddr(t)}
			if tc.replaced {
				if err := mgr.DropForTenant(etcdPathCtx(), "app"); err != nil {
					t.Fatalf("DropForTenant: %v", err)
				}
				if _, err := mgr.CreateForTenant(etcdPathCtx(), raftDB(moved)); err != nil {
					t.Fatalf("CreateForTenant again: %v", err)
				}
			} else if err := mgr.UpdateEtcdForTenant(etcdPathCtx(), "app", moved); err != nil {
				t.Fatalf("UpdateEtcdForTenant: %v", err)
			}

			cat.reads.Store(tc.reads)
			cat.down.Store(true)
			err := srv.applyEtcdConfig("acme", "app", moved)
			cat.down.Store(false)
			if !errors.Is(err, errCatalogUnreadable) {
				t.Errorf("applyEtcdConfig = %v, want %v", err, errCatalogUnreadable)
			}
			if tc.replaced {
				assertEtcdStopped(t, srv, addr)
			} else if got := assertEtcdServing(t, srv); got != addr {
				t.Fatalf("EtcdAddr = %q, want the listener left at %q", got, addr)
			}

			if err := srv.applyEtcdConfig("acme", "app", moved); err != nil {
				t.Fatalf("applyEtcdConfig with the record readable: %v", err)
			}
			if got := assertEtcdServing(t, srv); got != moved.ListenAddr {
				t.Fatalf("EtcdAddr = %q, want the listener moved to %q", got, moved.ListenAddr)
			}
		})
	}
}

// updatedCatalog is a catalog that calls updated, once, after an update is
// recorded and before its writer learns so.
type updatedCatalog struct {
	*database.KVCatalog
	updated func()
}

func (c *updatedCatalog) Update(ctx context.Context, tenantID, name, incarnation string, mutate func(*database.DatabaseMeta) error) error {
	err := c.KVCatalog.Update(ctx, tenantID, name, incarnation, mutate)
	if updated := c.updated; updated != nil {
		c.updated = nil
		updated()
	}
	return err
}

// TestUpdateEtcd_SupersededLeavesTheListener: another node's newer setting
// reaches the listener while an update of this node is still under way. The
// listener already serves that setting when the update ends, and goes on with
// the connections it has.
func TestUpdateEtcd_SupersededLeavesTheListener(t *testing.T) {
	dir := t.TempDir()
	nodeA := claimingManager(t, etcdPathLogger(), dir)
	cat := &updatedCatalog{KVCatalog: databasetest.Catalog(dir)}
	nodeA.SetCatalog(cat)
	t.Cleanup(func() { _ = nodeA.Close() })
	if _, err := nodeA.CreateForTenant(etcdPathCtx(), raftDB(etcdListenCfg)); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	srv := startEtcdPathServer(t, nodeA)
	assertEtcdServing(t, srv)
	nodeB := database.NewManager(etcdPathLogger(), t.TempDir())
	nodeB.SetCatalog(databasetest.Catalog(dir))
	nodeB.SetShardIDClaimer(testShardClaimer(t))
	t.Cleanup(func() { _ = nodeB.Close() })
	if _, err := nodeB.GetOwned("app", "acme"); err != nil {
		t.Fatalf("GetOwned on node B: %v", err)
	}

	older := &database.EtcdConfig{Enabled: true, ListenAddr: freeTCPAddr(t)}
	newer := &database.EtcdConfig{Enabled: true, ListenAddr: freeTCPAddr(t)}
	var serving any
	cat.updated = func() {
		if err := nodeB.UpdateEtcdForTenant(etcdPathCtx(), "app", newer); err != nil {
			t.Errorf("UpdateEtcdForTenant on node B: %v", err)
		}
		if err := nodeA.FollowCatalogRecord(context.Background(), "acme", "app"); err != nil {
			t.Errorf("FollowCatalogRecord: %v", err)
		}
		if got := assertEtcdServing(t, srv); got != newer.ListenAddr {
			t.Errorf("EtcdAddr = %q, want the newer setting's %q", got, newer.ListenAddr)
		}
		serving, _ = srv.etcdServers.Load(newEtcdServerKey("acme", "app"))
	}
	if err := nodeA.UpdateEtcdForTenant(etcdPathCtx(), "app", older); err != nil {
		t.Fatalf("UpdateEtcdForTenant: %v", err)
	}
	if got := assertEtcdServing(t, srv); got != newer.ListenAddr {
		t.Fatalf("EtcdAddr = %q, want %q", got, newer.ListenAddr)
	}
	if now, _ := srv.etcdServers.Load(newEtcdServerKey("acme", "app")); serving == nil || now != serving {
		t.Fatalf("the update ended with listener %p, want the one that served its setting already, %p", now, serving)
	}
}

// TestUpdateEtcd_RetriesAListenerThatDidNotStart: an update whose listener
// cannot bind its address reports it, and the same update starts the listener
// once the address is free.
func TestUpdateEtcd_RetriesAListenerThatDidNotStart(t *testing.T) {
	mgr := newEtcdPathManager(t)
	if _, err := mgr.CreateForTenant(etcdPathCtx(), raftDB(etcdListenCfg)); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	srv := startEtcdPathServer(t, mgr)
	assertEtcdServing(t, srv)

	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer func() { _ = taken.Close() }()
	cfg := &database.EtcdConfig{Enabled: true, ListenAddr: taken.Addr().String()}
	var notApplied *database.SettingsNotAppliedError
	if err := mgr.UpdateEtcdForTenant(etcdPathCtx(), "app", cfg); !errors.As(err, &notApplied) {
		t.Fatalf("UpdateEtcdForTenant with the address taken = %v, want *SettingsNotAppliedError", err)
	}
	if err := taken.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := mgr.UpdateEtcdForTenant(etcdPathCtx(), "app", cfg); err != nil {
		t.Fatalf("UpdateEtcdForTenant again: %v", err)
	}
	if got := assertEtcdServing(t, srv); got != cfg.ListenAddr {
		t.Fatalf("EtcdAddr = %q, want %q", got, cfg.ListenAddr)
	}
}

// etcdListenerServes reports whether addr is served by an etcd listener of
// this fixture: one that completes a TLS handshake verified against the
// fixture's own freshly generated CA. A stopped listener's port can be bound
// again at once by another test in the package; that listener holds another
// key, so its handshake fails verification and it is not mistaken for ours.
func etcdListenerServes(t *testing.T, clientTLS *tls.Config, addr string) (bool, error) {
	t.Helper()
	cfg := clientTLS.Clone()
	cfg.NextProtos = []string{"h2"}
	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp", addr, cfg)
	if err != nil {
		return false, err
	}
	_ = conn.Close()
	return true, nil
}

// assertEtcdAddrServing proves the probe recognises a live listener of this
// fixture, so a later "not serving" result means the listener stopped.
func assertEtcdAddrServing(t *testing.T, clientTLS *tls.Config, addr string) {
	t.Helper()
	if ok, err := etcdListenerServes(t, clientTLS, addr); !ok {
		t.Fatalf("TLS handshake with the live etcd listener %s failed: %v", addr, err)
	}
}

// assertEtcdAddrRefused fails if this fixture's etcd listener still serves addr.
func assertEtcdAddrRefused(t *testing.T, clientTLS *tls.Config, addr string) {
	t.Helper()
	if ok, _ := etcdListenerServes(t, clientTLS, addr); ok {
		t.Fatalf("etcd listener %s still completes a TLS handshake with this fixture's certificate, want it stopped", addr)
	}
}

func TestEtcdAddr_NotRunning(t *testing.T) {
	srv := New(testConfig(t, false, false), newMockKVService(), &mockAdminService{}, WithCeremonyCA(testServerCA))
	if addr := srv.EtcdAddr("acme", "nonexistent"); addr != "" {
		t.Fatalf("expected empty EtcdAddr for non-existent database, got %q", addr)
	}
}

// An authenticated caller from another tenant is refused: the listener
// serves exactly one tenant's database.
func TestEtcdListener_RefusesOtherTenant(t *testing.T) {
	f := newEtcdScopeFixture(t, true)
	f.srv.opts.authMW = authmw.New(allowAll{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)), authmw.WithAuthenticator(
		&etcdPeerIdentity{identity: &auth.Identity{Subject: "mallory", TenantID: "globex"}}))
	var logs lockedBuffer
	f.srv.logger = slog.New(slog.NewTextHandler(&logs, nil))
	etcdSrv, err := startEtcd(f.srv, "acme", "app", etcdListenCfg)
	if err != nil {
		t.Fatalf("startEtcd: %v", err)
	}
	t.Cleanup(func() { stopEtcd(etcdSrv) })
	kv := f.kv(t, etcdSrv.Addr(), f.clientTLS)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_, err = kv.Range(ctx, &pb.RangeRequest{Key: []byte("visible")})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("another tenant's Range: code %v (%v), want PermissionDenied", status.Code(err), err)
	}
	// The refusal must not say whose database this is: naming the owning
	// tenant or the database tells a stranger what exists on the port.
	msg := status.Convert(err).Message()
	for _, leak := range []string{"acme", "app"} {
		if strings.Contains(msg, leak) {
			t.Fatalf("the refusal %q names %q", msg, leak)
		}
	}
	// The operator still learns who knocked on which database.
	logged := logs.String()
	for _, want := range []string{"mallory", "globex", "acme", "app"} {
		if !strings.Contains(logged, want) {
			t.Fatalf("the server log %q does not record %q", logged, want)
		}
	}
}

// The etcd listener applies the one ownership rule (database.OwnedBy) in
// both directions: the system tenant is refused on acme's database, and is
// admitted on a database it owns -- one recorded with no owner included --
// while acme is refused there. The owner of each database reads its own key.
func TestEtcdListener_OwnerAdmittedEveryoneElseRefused(t *testing.T) {
	f := newEtcdScopeFixture(t, true)
	if _, err := f.mgr.Create(database.DatabaseConfig{Name: "sysapp", Backend: database.BackendMemory}); err != nil {
		t.Fatalf("create the untagged system database: %v", err)
	}
	f.shared.put("system/sysapp/visible", []byte("v"))
	callers := map[string]*auth.Identity{
		"acme":   {Subject: "alice", TenantID: "acme"},
		"system": {Subject: "root", TenantID: "system"},
	}
	cases := []struct {
		db, caller string
		admitted   bool
	}{
		{"app", "acme", true},
		{"app", "system", false},
		{"sysapp", "system", true},
		{"sysapp", "acme", false},
	}
	owners := map[string]string{"app": "acme", "sysapp": ""}
	for _, c := range cases {
		t.Run(c.db+" as "+c.caller, func(t *testing.T) {
			f.srv.opts.authMW = authmw.New(allowAll{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)), authmw.WithAuthenticator(&etcdPeerIdentity{identity: callers[c.caller]}))
			etcdSrv, err := startEtcd(f.srv, owners[c.db], c.db, etcdListenCfg)
			if err != nil {
				t.Fatalf("startEtcd: %v", err)
			}
			t.Cleanup(func() { stopEtcd(etcdSrv) })
			kv := f.kv(t, etcdSrv.Addr(), f.clientTLS)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			resp, err := kv.Range(ctx, &pb.RangeRequest{Key: []byte("visible")})
			if !c.admitted {
				if status.Code(err) != codes.PermissionDenied {
					t.Fatalf("Range = %v, want PermissionDenied", err)
				}
				return
			}
			if err != nil || len(resp.Kvs) != 1 {
				t.Fatalf("the owner's Range = %v, %v; want its one key", resp, err)
			}
		})
	}
}

// The authorizer's refusal reaches the client, and nothing is written.
func TestEtcdListener_RefusesWithoutPermission(t *testing.T) {
	f := newEtcdScopeFixture(t, true)
	f.srv.opts.authMW = authmw.New(denyAll{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)), authmw.WithAuthenticator(
		&etcdPeerIdentity{identity: &auth.Identity{Subject: "alice", TenantID: "acme"}}))
	etcdSrv, err := startEtcd(f.srv, "acme", "app", etcdListenCfg)
	if err != nil {
		t.Fatalf("startEtcd: %v", err)
	}
	t.Cleanup(func() { stopEtcd(etcdSrv) })
	kv := f.kv(t, etcdSrv.Addr(), f.clientTLS)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if _, err := kv.Put(ctx, &pb.PutRequest{Key: []byte("k"), Value: []byte("v")}); err == nil {
		t.Fatal("Put succeeded without kv:put")
	}
	f.shared.mu.Lock()
	_, written := f.shared.data["acme/app/k"]
	f.shared.mu.Unlock()
	if written {
		t.Fatal("a refused Put reached the store")
	}
}

// Sealing the database after the listener started refuses the next request:
// the listener re-resolves the database on every call.
func TestEtcdListener_SealedAfterStartFailsClosed(t *testing.T) {
	f := newEtcdScopeFixture(t, true)
	etcdSrv, err := startEtcd(f.srv, "acme", "app", etcdListenCfg)
	if err != nil {
		t.Fatalf("startEtcd: %v", err)
	}
	t.Cleanup(func() { stopEtcd(etcdSrv) })
	kv := f.kv(t, etcdSrv.Addr(), f.clientTLS)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	db, _ := f.mgr.Get("app")
	db.SetStatus(database.StatusSealed)
	_, err = kv.Range(ctx, &pb.RangeRequest{Key: []byte("visible")})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("Range on a sealed database: code %v (%v), want Unavailable", status.Code(err), err)
	}
}

// denyAll is an authorizer refusing every permission.
type denyAll struct{}

func (denyAll) Authorize(context.Context, *auth.Identity, string, string) error {
	return auth.ErrUnauthorized
}
