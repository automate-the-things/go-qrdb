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

package lifecycle_test

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal/clustersealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// TestBuildServices_WiresTheDatabaseUnsealGate pins the composition: a node
// built with a cluster sealer gives its database barrier manager the record
// gate, so the node unseal leaves sealed a database whose own cluster seal
// record is sealed, and only that one.
func TestBuildServices_WiresTheDatabaseUnsealGate(t *testing.T) {
	host := newLocalHost()
	defer func() { _ = host.Close() }()
	hub := watch.NewHub()
	defer hub.Close()
	barrier, registry, credSvc := newTestBarrier(t)
	dbs := databasetest.NewManager(nil, t.TempDir())
	sealer := clustersealtest.New(true)

	node, err := lifecycle.BuildServices(context.Background(), lifecycle.Infra{
		Host:              host,
		WatchHub:          hub,
		DataDir:           t.TempDir(),
		SealBarrier:       barrier,
		BarrierRegistry:   registry,
		CredentialCoreSvc: credSvc,
		DatabaseManager:   dbs,
		ClusterSealer:     sealer,
	})
	if err != nil {
		t.Fatalf("BuildServices: %v", err)
	}
	defer func() { _ = node.Stop(context.Background()) }()

	for _, name := range []string{"orders", "ledger"} {
		if _, err := dbs.Create(database.DatabaseConfig{
			TenantID: "acme", Name: name, Backend: database.BackendMemory,
		}); err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
	}
	sealer.Put(clusterseal.Record{Barrier: clusterseal.DatabaseBarrier("acme", "orders"), Epoch: 1, Sealed: true})

	bm := dbs.BarrierManager()
	if bm == nil {
		t.Fatal("BuildServices wired no database barrier manager")
	}
	if !bm.UnsealRefused("orders", "acme") {
		t.Fatal("the database barrier manager does not veto a database whose record is sealed: the gate is not wired")
	}
	if bm.UnsealRefused("ledger", "acme") {
		t.Fatal("the database barrier manager vetoes a database whose record is clear")
	}
	if bm.UnsealRefused("orders", "beta") {
		t.Fatal("the database barrier manager vetoes another tenant's database of the same name")
	}
}
