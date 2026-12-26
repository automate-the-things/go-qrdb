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
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
)

// The tests below cover the re-entry the review of #2069 found: starting a
// listener resolves the database (GetOwned), which reconciles it with its
// catalog record, and that reconcile can notify the etcd observer --
// applyEtcdConfig itself -- on the same goroutine: when it adopts an etcd
// setting another node wrote, and when it releases a replaced incarnation
// and opens its successor. A listener start under etcdMu then waited for
// etcdMu forever.

// reentryWait bounds one applyEtcdConfig call: a re-entry deadlock never
// returns, and the test fails on the bound instead of hanging the package.
const reentryWait = 30 * time.Second

// etcdReentryNodes is two raft nodes over one catalog, acme/app created on
// node A with etcd off and opened on node B, and a started Server over node
// B.
func etcdReentryNodes(t *testing.T) (nodeA, nodeB *database.Manager, srvB *etcdPathServer) {
	t.Helper()
	dirA := t.TempDir()
	nodeA = claimingManager(t, etcdPathLogger(), dirA)
	t.Cleanup(func() { _ = nodeA.Close() })
	nodeB = database.NewManager(etcdPathLogger(), t.TempDir())
	nodeB.SetCatalog(databasetest.Catalog(dirA))
	nodeB.SetShardIDClaimer(testShardClaimer(t))
	t.Cleanup(func() { _ = nodeB.Close() })

	if _, err := nodeA.CreateForTenant(etcdPathCtx(), raftDB(nil)); err != nil {
		t.Fatalf("CreateForTenant on node A: %v", err)
	}
	if _, err := nodeB.GetOwned("app", "acme"); err != nil {
		t.Fatalf("GetOwned on node B: %v", err)
	}
	srvB = startEtcdPathServer(t, nodeB)
	assertEtcdStopped(t, srvB, "")
	return nodeA, nodeB, srvB
}

// applyWithin runs srv.applyEtcdConfig(acme, app, cfg) and fails the test if
// it has not returned within reentryWait.
func applyWithin(t *testing.T, srv *etcdPathServer, cfg *database.EtcdConfig) error {
	t.Helper()
	errc := make(chan error, 1)
	go func() { errc <- srv.applyEtcdConfig("acme", "app", cfg) }()
	select {
	case err := <-errc:
		return err
	case <-time.After(reentryWait):
		t.Fatalf("applyEtcdConfig did not return within %s: a notification re-entered etcdMu", reentryWait)
		return nil
	}
}

// TestEtcdListener_StartAdoptingAnotherNodesSettingDoesNotDeadlock starts a
// listener on node B while the catalog holds an etcd setting node A wrote
// and node B has not adopted: resolving the database adopts it and notifies
// on the same goroutine. The start returns, and node B serves the setting it
// now holds -- node A's, the latest -- not the one the start carried.
func TestEtcdListener_StartAdoptingAnotherNodesSettingDoesNotDeadlock(t *testing.T) {
	nodeA, _, srvB := etcdReentryNodes(t)

	latest := freeTCPAddr(t)
	if err := nodeA.UpdateEtcdForTenant(etcdPathCtx(), "app", &database.EtcdConfig{Enabled: true, ListenAddr: latest}); err != nil {
		t.Fatalf("UpdateEtcdForTenant on node A: %v", err)
	}

	stale := freeTCPAddr(t)
	if err := applyWithin(t, srvB, &database.EtcdConfig{Enabled: true, ListenAddr: stale}); err != nil {
		t.Fatalf("applyEtcdConfig on node B: %v", err)
	}
	if got := assertEtcdServing(t, srvB); got != latest {
		t.Fatalf("EtcdAddr on node B = %q, want node A's setting %q (the start carried %q)", got, latest, stale)
	}
}

// TestEtcdListener_StartReleasingAReplacedIncarnationDoesNotDeadlock starts
// a listener on node B after node A dropped acme/app and created it again
// with etcd on: resolving the database releases node B's old incarnation
// (a nil notification) and opens the new one (an enabled notification),
// both on the same goroutine. The start returns, and node B serves the new
// incarnation's setting.
func TestEtcdListener_StartReleasingAReplacedIncarnationDoesNotDeadlock(t *testing.T) {
	nodeA, _, srvB := etcdReentryNodes(t)

	ctx := etcdPathCtx()
	if err := nodeA.DropForTenant(ctx, "app"); err != nil {
		t.Fatalf("DropForTenant on node A: %v", err)
	}
	latest := freeTCPAddr(t)
	if _, err := nodeA.CreateForTenant(ctx, raftDB(&database.EtcdConfig{Enabled: true, ListenAddr: latest})); err != nil {
		t.Fatalf("CreateForTenant again on node A: %v", err)
	}

	if err := applyWithin(t, srvB, &database.EtcdConfig{Enabled: true, ListenAddr: freeTCPAddr(t)}); err != nil {
		t.Fatalf("applyEtcdConfig on node B: %v", err)
	}
	if got := assertEtcdServing(t, srvB); got != latest {
		t.Fatalf("EtcdAddr on node B = %q, want the new incarnation's %q", got, latest)
	}
}
