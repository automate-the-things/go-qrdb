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

package service

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// OD-7 at create: a volume- or raft-isolated tenant keeps every database's
// data under its tenant root, so an objstore database (data named outside
// it) is refused before the manager is asked, with no catalog record and no
// provider I/O. Other isolation modes are not refused by this check.
func TestCreateForTenant_ObjstoreRefusedUnderTenantRootIsolation(t *testing.T) {
	for _, mode := range []tenant.IsolationType{tenant.IsolationVolume, tenant.IsolationRaft} {
		t.Run(string(mode), func(t *testing.T) {
			logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
			mgr := databasetest.NewManager(logger, t.TempDir())
			t.Cleanup(func() { _ = mgr.Close() })
			svc := NewDatabaseService(mgr,
				WithEntitlementChecker(&mockEntitlementChecker{}),
				WithTenantInfoLookup(&fakeTenantInfoLookup{info: &tenant.TenantInfo{ID: "acme", IsolationType: mode}}),
				WithDatabaseLogger(logger),
			)
			ctx := tenant.WithTenantID(context.Background(), "acme")
			root := filepath.Join(t.TempDir(), "objects")

			_, err := svc.CreateForTenant(ctx, database.DatabaseConfig{
				Name:    "blobs",
				Backend: database.BackendObjstore,
				Objstore: &database.DatabaseObjstoreConfig{
					Provider: "local",
					Settings: map[string]string{"path": root},
				},
			})
			var conflict *database.BackendIsolationConflictError
			if !errors.As(err, &conflict) {
				t.Fatalf("CreateForTenant under %s isolation = %v, want *database.BackendIsolationConflictError", mode, err)
			}
			if _, err := mgr.GetOwned("blobs", "acme"); err == nil {
				t.Fatal("the refused create left a catalog record")
			}
			if _, err := os.Stat(root); !os.IsNotExist(err) {
				t.Fatalf("the refused create touched the provider root: %v", err)
			}
		})
	}
}

func TestRefuseIsolationConflict_OnlyTenantRootModes(t *testing.T) {
	for _, mode := range []tenant.IsolationType{"", tenant.IsolationPrefix, tenant.IsolationBarrier} {
		if err := database.RefuseIsolationConflict("blobs", database.BackendObjstore, mode); err != nil {
			t.Errorf("RefuseIsolationConflict(objstore, %q) = %v, want nil", mode, err)
		}
	}
	if err := database.RefuseIsolationConflict("orders", database.BackendPebble, tenant.IsolationVolume); err != nil {
		t.Errorf("RefuseIsolationConflict(pebble, volume) = %v, want nil", err)
	}
}
