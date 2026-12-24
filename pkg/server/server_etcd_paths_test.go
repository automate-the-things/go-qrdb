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

//go:build qrdb_etcd

package server

import (
	"context"
	"crypto/tls"
	"io"
	"log/slog"
	"net"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// The tests below cover go-qrdb#2015: a database's etcd listener follows the
// etcd setting the database applies on this node on every path -- create,
// update through a transport other than REST, disable, drop, boot, and a
// setting another raft node wrote -- not only on REST PATCH .../etcd. Each
// drives a started Server over a real database.Manager and a raft-backend
// database, and dials the listener it reports.

func etcdPathLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// etcdPathCtx is the context of tenant acme, the owner of every database
// these tests create.
func etcdPathCtx() context.Context { return tenant.WithTenantID(context.Background(), "acme") }

// raftDB is the config of acme's raft-backend database app, with etcd set
// to etcdCfg (nil leaves it off).
func raftDB(etcdCfg *database.EtcdConfig) database.DatabaseConfig {
	return database.DatabaseConfig{
		TenantID: "acme",
		Name:     "app",
		Backend:  database.BackendRaft,
		Protocol: database.ProtocolConfig{Etcd: etcdCfg},
	}
}

// etcdPathServer is a started Server with the client TLS config that
// verifies its certificate, which the etcd listener probes need.
type etcdPathServer struct {
	*Server
	clientTLS *tls.Config
}

// startEtcdPathServer starts a Server over mgr, with the TLS and
// authentication an etcd listener requires, and stops it at cleanup.
func startEtcdPathServer(t *testing.T, mgr *database.Manager, extra ...ServerOption) *etcdPathServer {
	t.Helper()
	return startEtcdPathServerWith(t, testConfig(t, false, false), mgr, extra...)
}

// startEtcdPathServerWith is startEtcdPathServer with cfg, for a test that
// needs a transport (REST) the default config leaves off.
func startEtcdPathServerWith(t *testing.T, cfg *config.Config, mgr *database.Manager, extra ...ServerOption) *etcdPathServer {
	t.Helper()
	shared := newSharedMVCC()
	reg := NewDatabaseServiceRegistry("default")
	reg.Register("default", &DatabaseServices{Name: "default", KV: shared, MVCC: shared, Transaction: &sharedTxn{m: shared}})
	serverTLS, clientTLS := selfSignedMTLS(t)
	opts := []ServerOption{
		WithTLS(serverTLS),
		WithMVCC(shared),
		WithDatabaseServiceRegistry(reg),
		WithDatabaseManager(mgr),
		WithAuthMiddleware(authmw.New(allowAll{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)),
			authmw.WithAuthenticator(&etcdPeerIdentity{identity: &auth.Identity{Subject: "alice", TenantID: "acme"}}))),
	}
	srv := New(cfg, newMockKVService(), &mockAdminService{}, append(opts, extra...)...)
	if err := srv.Start(); err != nil {
		t.Fatalf("Server.Start: %v", err)
	}
	t.Cleanup(srv.Stop)
	return &etcdPathServer{Server: srv, clientTLS: clientTLS}
}

// newEtcdPathManager is a manager on its own data dir and catalog.
func newEtcdPathManager(t *testing.T) *database.Manager {
	t.Helper()
	mgr := claimingManager(t, etcdPathLogger(), t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	return mgr
}

// assertEtcdServing checks srv runs acme/app's etcd listener and that it
// accepts a connection, and returns its address.
func assertEtcdServing(t *testing.T, srv *etcdPathServer) string {
	t.Helper()
	addr := srv.EtcdAddr("acme", "app")
	if addr == "" {
		t.Fatal("EtcdAddr(acme, app) = \"\", want a running listener")
	}
	assertEtcdAddrServing(t, srv.clientTLS, addr)
	return addr
}

// assertEtcdStopped checks srv runs no listener for acme/app and that the
// one it ran at addr ("" for none) refuses connections.
func assertEtcdStopped(t *testing.T, srv *etcdPathServer, addr string) {
	t.Helper()
	if got := srv.EtcdAddr("acme", "app"); got != "" {
		t.Fatalf("EtcdAddr(acme, app) = %q, want no listener", got)
	}
	if addr != "" {
		assertEtcdAddrRefused(t, srv.clientTLS, addr)
	}
}

// freeTCPAddr is a loopback address no listener holds right now.
func freeTCPAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	return addr
}

func TestEtcdListener_StartsOnCreate(t *testing.T) {
	mgr := newEtcdPathManager(t)
	srv := startEtcdPathServer(t, mgr)

	if _, err := mgr.CreateForTenant(etcdPathCtx(), raftDB(etcdListenCfg)); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	assertEtcdServing(t, srv)
}

func TestEtcdListener_FollowsServiceUpdatesAndDrop(t *testing.T) {
	mgr := newEtcdPathManager(t)
	srv := startEtcdPathServer(t, mgr)
	svc := service.NewDatabaseService(mgr)
	ctx := etcdPathCtx()

	if _, err := mgr.CreateForTenant(ctx, raftDB(nil)); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	assertEtcdStopped(t, srv, "")

	// Enabled through the service every non-REST transport (gRPC, QUIC,
	// MCP) calls.
	if _, err := svc.UpdateEtcdForTenant(ctx, "app", etcdListenCfg); err != nil {
		t.Fatalf("UpdateEtcdForTenant(enabled): %v", err)
	}
	first := assertEtcdServing(t, srv)

	// Moved by another etcd update.
	moved := freeTCPAddr(t)
	if _, err := svc.UpdateEtcdForTenant(ctx, "app", &database.EtcdConfig{Enabled: true, ListenAddr: moved}); err != nil {
		t.Fatalf("UpdateEtcdForTenant(moved): %v", err)
	}
	if got := assertEtcdServing(t, srv); got != moved {
		t.Fatalf("EtcdAddr after the move = %q, want %q", got, moved)
	}
	assertEtcdAddrRefused(t, srv.clientTLS, first)

	// Left alone by a MySQL or PostgreSQL update.
	if _, err := svc.UpdateProtocolForTenant(ctx, "app", database.ProtocolConfig{MySQL: true}); err != nil {
		t.Fatalf("UpdateProtocolForTenant(mysql): %v", err)
	}
	if got := assertEtcdServing(t, srv); got != moved {
		t.Fatalf("EtcdAddr after a protocol update = %q, want %q", got, moved)
	}

	// Disabled.
	if _, err := svc.UpdateEtcdForTenant(ctx, "app", &database.EtcdConfig{Enabled: false}); err != nil {
		t.Fatalf("UpdateEtcdForTenant(disabled): %v", err)
	}
	assertEtcdStopped(t, srv, moved)

	// Enabled again, then dropped.
	if _, err := svc.UpdateEtcdForTenant(ctx, "app", etcdListenCfg); err != nil {
		t.Fatalf("UpdateEtcdForTenant(re-enabled): %v", err)
	}
	again := assertEtcdServing(t, srv)
	if err := svc.DropForTenant(ctx, "app"); err != nil {
		t.Fatalf("DropForTenant: %v", err)
	}
	assertEtcdStopped(t, srv, again)
}

func TestEtcdListener_StartsOnBoot(t *testing.T) {
	dir := t.TempDir()
	before := claimingManager(t, etcdPathLogger(), dir)
	if _, err := before.CreateForTenant(etcdPathCtx(), raftDB(etcdListenCfg)); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	if err := before.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// The node restarts: a new manager on the same data dir and catalog
	// opens the catalog's databases, then the server starts.
	after := claimingManager(t, etcdPathLogger(), dir)
	t.Cleanup(func() { _ = after.Close() })
	if err := after.OpenAll(context.Background()); err != nil {
		t.Fatalf("OpenAll: %v", err)
	}
	srv := startEtcdPathServer(t, after)
	assertEtcdServing(t, srv)
}

func TestEtcdListener_StopsWithServer(t *testing.T) {
	mgr := newEtcdPathManager(t)
	srv := startEtcdPathServer(t, mgr)
	if _, err := mgr.CreateForTenant(etcdPathCtx(), raftDB(etcdListenCfg)); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	addr := assertEtcdServing(t, srv)

	srv.Stop()
	assertEtcdStopped(t, srv, addr)

	// A stopped server no longer follows the manager.
	if err := mgr.UpdateEtcdForTenant(etcdPathCtx(), "app", etcdListenCfg); err != nil {
		t.Fatalf("UpdateEtcdForTenant after Stop: %v", err)
	}
	assertEtcdStopped(t, srv, "")
}

// TestEtcdListener_SecondRaftNodeFollowsOnAccess covers a setting written on
// another raft node: this node adopts it from the shared catalog the next
// time it accesses the database, and its listener follows then.
func TestEtcdListener_SecondRaftNodeFollowsOnAccess(t *testing.T) {
	dirA := t.TempDir()
	nodeA := claimingManager(t, etcdPathLogger(), dirA)
	t.Cleanup(func() { _ = nodeA.Close() })
	nodeB := database.NewManager(etcdPathLogger(), t.TempDir())
	nodeB.SetCatalog(databasetest.Catalog(dirA))
	nodeB.SetShardIDClaimer(testShardClaimer(t))
	t.Cleanup(func() { _ = nodeB.Close() })

	ctx := etcdPathCtx()
	if _, err := nodeA.CreateForTenant(ctx, raftDB(nil)); err != nil {
		t.Fatalf("CreateForTenant on node A: %v", err)
	}
	if _, err := nodeB.GetOwned("app", "acme"); err != nil {
		t.Fatalf("GetOwned on node B: %v", err)
	}
	srvB := startEtcdPathServer(t, nodeB)
	assertEtcdStopped(t, srvB, "")

	if err := nodeA.UpdateEtcdForTenant(ctx, "app", etcdListenCfg); err != nil {
		t.Fatalf("UpdateEtcdForTenant on node A: %v", err)
	}
	if _, err := nodeB.GetOwned("app", "acme"); err != nil {
		t.Fatalf("GetOwned on node B after the enable: %v", err)
	}
	addr := assertEtcdServing(t, srvB)

	if err := nodeA.UpdateEtcdForTenant(ctx, "app", &database.EtcdConfig{Enabled: false}); err != nil {
		t.Fatalf("UpdateEtcdForTenant(disabled) on node A: %v", err)
	}
	if _, err := nodeB.GetOwned("app", "acme"); err != nil {
		t.Fatalf("GetOwned on node B after the disable: %v", err)
	}
	assertEtcdStopped(t, srvB, addr)
}

// TestEtcdListener_SecondRaftNodeFollowsCatalogPush covers a setting written
// on another raft node that this node never accesses again: the catalog watch
// hands each change of the record to FollowCatalogRecord, and the listener
// follows the setting through that alone, a create included.
func TestEtcdListener_SecondRaftNodeFollowsCatalogPush(t *testing.T) {
	dirA := t.TempDir()
	nodeA := claimingManager(t, etcdPathLogger(), dirA)
	t.Cleanup(func() { _ = nodeA.Close() })
	nodeB := database.NewManager(etcdPathLogger(), t.TempDir())
	nodeB.SetCatalog(databasetest.Catalog(dirA))
	nodeB.SetShardIDClaimer(testShardClaimer(t))
	t.Cleanup(func() { _ = nodeB.Close() })

	ctx := etcdPathCtx()
	if _, err := nodeA.CreateForTenant(ctx, raftDB(nil)); err != nil {
		t.Fatalf("CreateForTenant on node A: %v", err)
	}
	srvB := startEtcdPathServer(t, nodeB)
	if err := nodeB.FollowCatalogRecord(ctx, "acme", "app"); err != nil {
		t.Fatalf("FollowCatalogRecord on node B after the create: %v", err)
	}
	if _, ok := nodeB.Local("app", "acme"); !ok {
		t.Fatal("node B does not hold the database created on node A after following its record")
	}
	assertEtcdStopped(t, srvB, "")

	if err := nodeA.UpdateEtcdForTenant(ctx, "app", etcdListenCfg); err != nil {
		t.Fatalf("UpdateEtcdForTenant on node A: %v", err)
	}
	if err := nodeB.FollowCatalogRecord(ctx, "acme", "app"); err != nil {
		t.Fatalf("FollowCatalogRecord on node B after the enable: %v", err)
	}
	addr := assertEtcdServing(t, srvB)

	if err := nodeA.UpdateEtcdForTenant(ctx, "app", &database.EtcdConfig{Enabled: false}); err != nil {
		t.Fatalf("UpdateEtcdForTenant(disabled) on node A: %v", err)
	}
	if err := nodeB.FollowCatalogRecord(ctx, "acme", "app"); err != nil {
		t.Fatalf("FollowCatalogRecord on node B after the disable: %v", err)
	}
	assertEtcdStopped(t, srvB, addr)
}

// TestEtcdListener_StandaloneStartsNone covers standalone mode, where the
// etcd listener is not offered: a database created with etcd enabled starts
// no listener, and the node keeps serving.
func TestEtcdListener_StandaloneStartsNone(t *testing.T) {
	mgr := newEtcdPathManager(t)
	srv := startEtcdPathServer(t, mgr, WithStandaloneMode())

	if _, err := mgr.CreateForTenant(etcdPathCtx(), raftDB(etcdListenCfg)); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	assertEtcdStopped(t, srv, "")
}
