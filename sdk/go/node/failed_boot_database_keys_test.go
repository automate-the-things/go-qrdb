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

//go:build !integration

package node

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// TestClusteredNode_FailedBootLeavesNoDatabaseKey: a clustered boot that fails
// after its database manager is built -- here, cancelled once the tenant
// infrastructure exists, with a passphrase database's barrier unsealed in
// memory -- leaves no database key behind: the failure path closes the
// database manager, and closing it wipes every database barrier.
func TestClusteredNode_FailedBootLeavesNoDatabaseKey(t *testing.T) {
	ctx := context.Background()
	cfg := sealClustered(newRaftIsolationConfig(t))
	creds := func() seal.Credentials {
		return seal.MustCredentials(context.Background(), []byte("failed-boot-db-keys"))
	}

	n, err := NewClusteredNode(ctx, cfg, raftMembers(), nil,
		WithTenantIsolation(), WithDefaultTenantEntitlements(volumeEntitlements()))
	if err != nil {
		t.Fatalf("NewClusteredNode: %v", err)
	}
	t.Cleanup(func() { _ = n.Close() })

	cancelCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var bm *database.DatabaseBarrierManager
	prevHook := tenantInfraBuiltHook
	tenantInfraBuiltHook = func() {
		bm = n.dbManager.BarrierManager()
		if bm == nil {
			t.Error("the boot built no database barrier manager")
			cancel()
			return
		}
		if _, err := n.dbManager.CreateWithCredentials(ctx, database.DatabaseConfig{
			TenantID: "acme", Name: "secure", Backend: database.BackendMemory,
			DataDir: t.TempDir(),
			Barrier: &database.DatabaseBarrierConfig{Enabled: true, Mode: database.BarrierModePassphrase},
		}, seal.MustCredentials(context.Background(), []byte("db-pass-123456"))); err != nil {
			t.Errorf("create the database mid-boot: %v", err)
		}
		if st, err := bm.BarrierStatus("secure", "acme"); err != nil || st.Sealed {
			t.Errorf("precondition: the database barrier is not unsealed mid-boot (%+v, %v)", st, err)
		}
		cancel()
	}
	err = n.Unseal(cancelCtx, creds())
	tenantInfraBuiltHook = prevHook
	if err == nil {
		t.Fatal("the cancelled boot succeeded")
	}
	if bm == nil {
		t.Fatal("the hook never ran")
	}
	enc := bm.GetBarrier("secure", "acme")
	st, serr := bm.BarrierStatus("secure", "acme")
	if serr != nil || !st.Sealed || enc == nil || !enc.IsSealed() {
		t.Fatalf("the database key outlived the failed boot (status %+v, %v)", st, serr)
	}
}
