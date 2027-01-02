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
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/api/etcd"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
)

// heldGetCatalog is a Catalog whose next Get, once hold is called, reads its
// record and then waits: the read is of the record as it was, and the caller
// acts on it only after release.
type heldGetCatalog struct {
	database.Catalog
	mu   sync.Mutex
	held *heldGet
}

// heldGet is one held read: read is closed once the record is read, and the
// read returns when release is closed.
type heldGet struct{ read, release chan struct{} }

// hold arms the next Get.
func (c *heldGetCatalog) hold() *heldGet {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.held = &heldGet{read: make(chan struct{}), release: make(chan struct{})}
	return c.held
}

func (c *heldGetCatalog) Get(ctx context.Context, tenantID, name string) (database.DatabaseMeta, error) {
	c.mu.Lock()
	held := c.held
	c.held = nil
	c.mu.Unlock()
	meta, err := c.Catalog.Get(ctx, tenantID, name)
	if held != nil {
		close(held.read)
		<-held.release
	}
	return meta, err
}

// TestEtcdListener_DisableRacingAnOlderFollowStaysOff turns etcd off while a
// follow of the catalog record, started by an earlier change, still holds the
// record it read before (etcd on), and lets that follow finish after the
// update was recorded and before the server is told of it (go-qrdb#3830). The
// update succeeds, the database keeps etcd off and no listener runs, on a node
// that can serve etcd and on one that refuses it for want of authentication,
// where the update used to answer the old setting's refusal.
func TestEtcdListener_DisableRacingAnOlderFollowStaysOff(t *testing.T) {
	for name, authenticated := range map[string]bool{"node with authentication": true, "node without authentication": false} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			mgr := claimingManager(t, etcdPathLogger(), dir)
			t.Cleanup(func() { _ = mgr.Close() })
			cat := &heldGetCatalog{Catalog: databasetest.Catalog(dir)}
			mgr.SetCatalog(cat)
			f := newEtcdScopeFixture(t, authenticated, WithDatabaseManager(mgr))
			t.Cleanup(func() { f.srv.StopEtcd("acme", "app") })
			ctx := etcdPathCtx()
			if _, err := mgr.CreateForTenant(ctx, raftDB(etcdListenCfg)); err != nil {
				t.Fatalf("CreateForTenant: %v", err)
			}

			held := cat.hold()
			followed := make(chan error, 1)
			go func() { followed <- mgr.FollowCatalogRecord(context.Background(), "acme", "app") }()
			<-held.read

			// The first notification of a disabled setting is the update's: its
			// record is written. The older follow then runs to its end, or to
			// its own notification of the enabled setting if it adopted that
			// one, before the server's observer, applyEtcdConfig, sees the
			// update's notification; the follow's waits for the update.
			var armed, disabling, enabling atomic.Bool
			adopted, updated := make(chan struct{}), make(chan struct{})
			ended := make(chan struct{})
			var followErr error
			go func() { followErr = <-followed; close(ended) }()
			mgr.SetEtcdObserver(func(tenantID, name string, cfg *database.EtcdConfig) error {
				switch on := cfg != nil && cfg.Enabled; {
				case !armed.Load():
				case !on && disabling.CompareAndSwap(false, true):
					close(held.release)
					select {
					case <-adopted:
					case <-ended:
					}
				case on && enabling.CompareAndSwap(false, true):
					close(adopted)
					<-updated
				}
				return f.srv.applyEtcdConfig(tenantID, name, cfg)
			})
			armed.Store(true)

			// Bounded: starting the enabled setting the older follow brought
			// back resolves the database under etcdMu, which notifies
			// applyEtcdConfig again on that goroutine and never returns.
			disabled := make(chan error, 1)
			go func() { disabled <- mgr.UpdateEtcdForTenant(ctx, "app", &database.EtcdConfig{}) }()
			select {
			case err := <-disabled:
				if err != nil {
					t.Errorf("UpdateEtcdForTenant(disabled) = %v, want nil", err)
				}
			case <-time.After(30 * time.Second):
				close(updated)
				t.Fatal("UpdateEtcdForTenant(disabled) did not return")
			}
			if addr := f.srv.EtcdAddr("acme", "app"); addr != "" {
				t.Errorf("EtcdAddr when the disable returned = %q, want no listener", addr)
			}
			close(updated)
			<-ended
			if followErr != nil {
				t.Errorf("FollowCatalogRecord: %v", followErr)
			}
			if enabling.Load() {
				t.Error("the older follow applied the enabled setting again after the disable was recorded")
			}
			if addr := f.srv.EtcdAddr("acme", "app"); addr != "" {
				t.Errorf("EtcdAddr after the older follow ended = %q, want no listener", addr)
			}
			db, ok := mgr.Local("app", "acme")
			if !ok {
				t.Fatal("the database is not open after the update")
			}
			if cfg := db.ProtocolConfig().Etcd; cfg != nil && cfg.Enabled {
				t.Errorf("etcd setting after the disable = %+v, want it off", cfg)
			}
		})
	}
}

// TestApplyEtcdConfig_DisableDoesNotAnswerAnotherSettingsFailure notifies a
// disable while the database holds an enabled setting written after it, which
// this node cannot serve: the disable succeeds, and the enabled setting's own
// notification still answers its refusal.
func TestApplyEtcdConfig_DisableDoesNotAnswerAnotherSettingsFailure(t *testing.T) {
	mgr := newEtcdPathManager(t)
	if _, err := mgr.CreateForTenant(etcdPathCtx(), raftDB(etcdListenCfg)); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	f := newEtcdScopeFixture(t, false, WithDatabaseManager(mgr))

	for name, cfg := range map[string]*database.EtcdConfig{"disabled": {}, "absent": nil} {
		if err := f.srv.applyEtcdConfig("acme", "app", cfg); err != nil {
			t.Errorf("applyEtcdConfig(%s) = %v, want nil", name, err)
		}
	}
	var required *etcd.AuthRequiredError
	if err := f.srv.applyEtcdConfig("acme", "app", etcdListenCfg); !errors.As(err, &required) {
		t.Errorf("applyEtcdConfig(enabled) = %v, want *etcd.AuthRequiredError", err)
	}

	f.srv.stopAllEtcd()
	if err := f.srv.applyEtcdConfig("acme", "app", nil); err != nil {
		t.Errorf("applyEtcdConfig(absent) on a stopped server = %v, want nil", err)
	}
	if err := f.srv.applyEtcdConfig("acme", "app", etcdListenCfg); !errors.Is(err, errEtcdServerStopped) {
		t.Errorf("applyEtcdConfig(enabled) on a stopped server = %v, want %v", err, errEtcdServerStopped)
	}
}

// TestApplyEtcdConfig_DelayedDisableKeepsTheListenerOfANewerEnable delivers a
// disable's notification after a newer enable has started the listener, on a
// node where no listener can start any more: the running one already serves
// the database's setting, so it is left alone and goes on serving. A listener
// whose setting or database has changed is still replaced.
func TestApplyEtcdConfig_DelayedDisableKeepsTheListenerOfANewerEnable(t *testing.T) {
	t.Cleanup(saveEtcdFns())
	mgr := newEtcdPathManager(t)
	ctx := etcdPathCtx()
	if _, err := mgr.CreateForTenant(ctx, raftDB(etcdListenCfg)); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	f := newEtcdScopeFixture(t, true, WithDatabaseManager(mgr))
	t.Cleanup(func() { f.srv.StopEtcd("acme", "app") })
	apply := func(cfg *database.EtcdConfig) {
		t.Helper()
		if err := f.srv.applyEtcdConfig("acme", "app", cfg); err != nil {
			t.Fatalf("applyEtcdConfig(%+v): %v", cfg, err)
		}
	}
	apply(etcdListenCfg)
	addr := f.srv.EtcdAddr("acme", "app")
	assertEtcdAddrServing(t, f.clientTLS, addr)

	startEtcdServerFn = func(*Server, string, string, *database.Database, *database.EtcdConfig) (EtcdProtocolServer, error) {
		return nil, errors.New("listen address in use")
	}
	apply(&database.EtcdConfig{})
	if got := f.srv.EtcdAddr("acme", "app"); got != addr {
		t.Fatalf("EtcdAddr after the delayed disable = %q, want the enable's listener %q", got, addr)
	}
	assertEtcdAddrServing(t, f.clientTLS, addr)

	// A changed setting moves the listener. The fixture's server is not
	// started, so the update notifies nothing itself.
	startEtcdServerFn = startEtcdOn
	moved := &database.EtcdConfig{Enabled: true, ListenAddr: freeTCPAddr(t)}
	if err := mgr.UpdateEtcdForTenant(ctx, "app", moved); err != nil {
		t.Fatalf("UpdateEtcdForTenant(moved): %v", err)
	}
	apply(moved)
	if got := f.srv.EtcdAddr("acme", "app"); got != moved.ListenAddr {
		t.Fatalf("EtcdAddr after the move = %q, want %q", got, moved.ListenAddr)
	}
	assertEtcdAddrRefused(t, f.clientTLS, addr)

	// A database created again under the name gets a listener of its own,
	// although its setting is the same.
	old, _ := f.srv.etcdServers.Load(newEtcdServerKey("acme", "app"))
	if err := mgr.DropForTenant(ctx, "app"); err != nil {
		t.Fatalf("DropForTenant: %v", err)
	}
	if _, err := mgr.CreateForTenant(ctx, raftDB(moved)); err != nil {
		t.Fatalf("CreateForTenant again: %v", err)
	}
	apply(moved)
	if cur, ok := f.srv.etcdServers.Load(newEtcdServerKey("acme", "app")); !ok || cur == old {
		t.Errorf("listener of the database created again = %v (running %v), want a new one", cur, ok)
	}
}
