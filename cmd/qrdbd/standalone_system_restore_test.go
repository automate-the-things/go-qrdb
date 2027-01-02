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

package main

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// TestComposeStandaloneSystem_BootRestoreRebuildsTheEngine: a boot restore
// of the system unit imports keys written at revisions past 1 and bound to a
// lease. The engine the standalone composition builds must see that state:
// the lease is held, the key keeps its lease, and the next write continues
// the restored revision instead of starting over at 1 (#1777).
func TestComposeStandaloneSystem_BootRestoreRebuildsTheEngine(t *testing.T) {
	ctx := context.Background()

	// Source node: the same composition, no restore, written through the
	// engine so the store holds real revisions and the lease table.
	srcStore := memory.NewStorage()
	t.Cleanup(func() { _ = srcStore.Close() })
	srcUnits := server.NewStandaloneUnits([]string{"default"})
	srcUnits.AttachCatalog(bootCatalog{})
	srcLocal, err := composeStandaloneSystem(database.BackendMemory, srcStore, "", watch.NewHub(), lease.NewLessor(), srcUnits, nil)
	if err != nil {
		t.Fatalf("compose source: %v", err)
	}
	srcLease := service.NewLeaseService(srcLocal, 1)
	srcKV := service.NewMVCCKVService(srcLocal, 1)
	for _, k := range []string{"a", "b", "c"} {
		if err := srcKV.Put(ctx, k, []byte(k)); err != nil {
			t.Fatalf("put %s: %v", k, err)
		}
	}
	l, err := srcLease.Grant(ctx, 3600)
	if err != nil {
		t.Fatalf("grant: %v", err)
	}
	held, err := srcKV.PutWithLease(ctx, "held", []byte("x"), l.ID)
	if err != nil {
		t.Fatalf("put with lease: %v", err)
	}
	srcRev, err := srcKV.CurrentRevision(ctx)
	if err != nil {
		t.Fatalf("source revision: %v", err)
	}
	if srcRev <= 1 || held.ModRevision <= 1 {
		t.Fatalf("source revision = %d, held mod = %d; want past 1", srcRev, held.ModRevision)
	}
	backupDir := t.TempDir()
	keyDir, _ := seedStandaloneBackupFrom(t, backupDir, "sys", srcUnits.Provider(complianceAuditPath(t.TempDir())))

	// Target node: an empty store, booted with --restore-backup-id.
	dstStore := memory.NewStorage()
	t.Cleanup(func() { _ = dstStore.Close() })
	f := &startFlags{dataDir: t.TempDir(), backupDir: backupDir, backupKeyDir: keyDir, restoreBackupID: "sys"}
	local, err := composeStandaloneSystem(database.BackendMemory, dstStore, "", watch.NewHub(), lease.NewLessor(),
		server.NewStandaloneUnits([]string{"default"}), func() error {
			return bootRestoreSystem(ctx, f, dstStore, nil, audit.FailClosed)
		})
	if err != nil {
		t.Fatalf("compose with boot restore: %v", err)
	}
	assertRestoredEngine(ctx, t, local, srcRev, l.ID)
}

func assertRestoredEngine(ctx context.Context, t *testing.T, local *backend.LocalBackend, srcRev, leaseID int64) {
	t.Helper()
	kvSvc := service.NewMVCCKVService(local, 1)
	leaseSvc := service.NewLeaseService(local, 1)

	rev, err := kvSvc.CurrentRevision(ctx)
	if err != nil {
		t.Fatalf("restored revision: %v", err)
	}
	if rev != srcRev {
		t.Fatalf("restored engine revision = %d, want %d", rev, srcRev)
	}
	if v, err := kvSvc.Get(ctx, "b"); err != nil || string(v) != "b" {
		t.Fatalf("Get(b) = %q, %v; want the restored value", v, err)
	}
	if ttl, err := leaseSvc.TimeToLive(ctx, leaseID); err != nil || ttl == nil || ttl.ID != leaseID {
		t.Fatalf("TimeToLive(%d) = %+v, %v; want the restored lease held", leaseID, ttl, err)
	}
	kvs, _, _, err := kvSvc.Range(ctx, []byte("held"), nil)
	if err != nil || len(kvs) != 1 || kvs[0].LeaseID != leaseID {
		t.Fatalf("Range(held) = %+v, %v; want one key bound to lease %d", kvs, err, leaseID)
	}
	if err := kvSvc.Put(ctx, "after", []byte("y")); err != nil {
		t.Fatalf("put after restore: %v", err)
	}
	next, err := kvSvc.CurrentRevision(ctx)
	if err != nil {
		t.Fatalf("revision after put: %v", err)
	}
	if next != srcRev+1 {
		t.Fatalf("revision after a write = %d, want %d (continues the restored one)", next, srcRev+1)
	}
}
