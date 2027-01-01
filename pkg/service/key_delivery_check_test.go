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
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

var errKeyRefused = errors.New("node2 cannot take the key")

// A database or home group whose replica cannot take the tenant's key is not
// placed, and no key is sent; once the replica can, the same call places it.
func TestPlacement_KeyDeliveryRefusedStoresNothing(t *testing.T) {
	for name, tc := range map[string]struct {
		db    string
		place func(context.Context, *DatabaseService) error
	}{
		"database": {"orders", func(ctx context.Context, svc *DatabaseService) error {
			cfg := testDBConfig("orders")
			cfg.Replicas = 2
			_, err := svc.CreateForTenant(ctx, cfg)
			return err
		}},
		"tenant home": {database.TenantHomeName, func(ctx context.Context, svc *DatabaseService) error {
			_, err := svc.ProvisionTenantHome(ctx, "rt")
			return err
		}},
	} {
		t.Run(name, func(t *testing.T) {
			dist := &captureDistributor{checkErr: errKeyRefused}
			lookup := &fakeTenantBarrierLookup{tb: newTestTenantBarrier(t, "rt")}
			svcI, store := newDistributorDatabaseService(t, raftTenant(t), dist, lookup, "node1", healthyNodes("node1", "node2"))
			svc := svcI.(*DatabaseService)
			ctx := tenant.WithTenantID(context.Background(), "rt")

			if err := tc.place(ctx, svc); !errors.Is(err, errKeyRefused) {
				t.Fatalf("place = %v, want the key-delivery refusal", err)
			}
			if _, err := store.Get(ctx, "rt", tc.db); !errors.Is(err, placement.ErrPlacementNotFound) {
				t.Fatalf("placement Get = %v, want ErrPlacementNotFound", err)
			}
			if len(dist.calls) != 0 {
				t.Fatalf("%d key deliveries for a refused placement, want none", len(dist.calls))
			}

			dist.checkErr = nil
			if err := tc.place(ctx, svc); err != nil {
				t.Fatalf("place once the replica takes the key: %v", err)
			}
			if _, err := store.Get(ctx, "rt", tc.db); err != nil {
				t.Fatalf("placement Get: %v", err)
			}
			if len(dist.calls) != 1 {
				t.Fatalf("%d key deliveries, want 1", len(dist.calls))
			}
		})
	}
}

// A platform-custody tenant's replicas hold keys of their own, and a tenant
// whose barrier cannot be looked up has its failure reported by the delivery:
// neither is asked about before the placement is stored.
func TestPlacement_KeyDeliveryNotChecked(t *testing.T) {
	platform := raftTenant(t)
	platform.BarrierAutoUnseal = true
	for name, tc := range map[string]struct {
		info   *tenant.TenantInfo
		lookup TenantBarrierLookup
	}{
		"platform custody": {platform, &fakeTenantBarrierLookup{tb: newTestTenantBarrier(t, "rt")}},
		"barrier not looked up": {raftTenant(t), &fakeBarrierLookup{getFn: func(string) (*seal.TenantBarrier, error) {
			return nil, seal.ErrTenantNotFound
		}}},
	} {
		t.Run(name, func(t *testing.T) {
			dist := &captureDistributor{checkErr: errKeyRefused}
			svc, store := newDistributorDatabaseService(t, tc.info, dist, tc.lookup, "node1", healthyNodes("node1", "node2"))
			ctx := tenant.WithTenantID(context.Background(), "rt")
			cfg := testDBConfig("orders")
			cfg.Replicas = 2
			if _, err := svc.CreateForTenant(ctx, cfg); err != nil {
				t.Fatalf("CreateForTenant: %v", err)
			}
			if dist.checks != 0 {
				t.Fatalf("%d key-delivery checks, want none", dist.checks)
			}
			if _, err := store.Get(ctx, "rt", "orders"); err != nil {
				t.Fatalf("placement Get: %v", err)
			}
		})
	}
}

// A replica added by a scale-up or a rebalance move whose node cannot take the
// tenant's key is refused before the placement names it or the Raft group
// learns of it; once the node can, the same call adds it.
func TestPlacement_KeyDeliveryRefusedAddsNoReplica(t *testing.T) {
	lookup := &fakeTenantBarrierLookup{tb: newTestTenantBarrier(t, scaleTenantID)}

	t.Run("scale-up", func(t *testing.T) {
		host := &fakeRaftHost{leaderOK: true}
		svc, store, _ := newScaleDatabaseService(t, healthyNodes("n1", "n2"),
			&quota.Quotas{MaxReplicasPerGroup: 5, MaxTotalReplicas: 100}, host)
		createScaleDB(t, svc, "db1", 1)
		dist := &captureDistributor{checkErr: errKeyRefused}
		svc.SetDistributor(dist, lookup, "n1")
		before := storedPlacement(t, store, scaleTenantID, "db1")

		if _, err := svc.ScaleForTenant(scaleCtx(), "db1", 2); !errors.Is(err, errKeyRefused) {
			t.Fatalf("ScaleForTenant = %v, want the key-delivery refusal", err)
		}
		if after := storedPlacement(t, store, scaleTenantID, "db1"); !reflect.DeepEqual(after, before) {
			t.Fatalf("placement changed to %+v, want %+v", after, before)
		}
		if n := len(host.observerCalls); n != 0 {
			t.Fatalf("%d AddObserver calls, want none", n)
		}

		dist.checkErr = nil
		if _, err := svc.ScaleForTenant(scaleCtx(), "db1", 2); err != nil {
			t.Fatalf("ScaleForTenant once the node takes the key: %v", err)
		}
		if after := storedPlacement(t, store, scaleTenantID, "db1"); len(after.Replicas) != len(before.Replicas)+1 {
			t.Fatalf("placement has %d replicas, want %d", len(after.Replicas), len(before.Replicas)+1)
		}
	})

	t.Run("move", func(t *testing.T) {
		p := newTestPlacement("acme", "db1", 10)
		store := newTestPlacementStore(t, p)
		host := &fakeRaftHost{leaderID: 2, leaderOK: true}
		deliverer := &fakeKeyDeliverer{checkErr: errKeyRefused}
		svc := &RebalanceService{
			host:           hostForMove(t),
			placementStore: store,
			selfNodeID:     "node-b:9100",
			raftHost:       host,
			logger:         testLogger(),
			keyDeliverer:   deliverer,
			barrierLookup:  lookup,
		}
		before := storedPlacement(t, store, "acme", "db1")

		move := RebalanceMovePlan{ShardID: 10, FromNode: "node-a:9100", ToNode: "node-c:9100"}
		if err := svc.moveTenantGroupShard(context.Background(), move, p); !errors.Is(err, errKeyRefused) {
			t.Fatalf("moveTenantGroupShard = %v, want the key-delivery refusal", err)
		}
		if after := storedPlacement(t, store, "acme", "db1"); !reflect.DeepEqual(after, before) {
			t.Fatalf("placement changed to %+v, want %+v", after, before)
		}
		if len(host.observerCalls) != 0 || len(host.removeCalls) != 0 {
			t.Fatalf("AddObserver %d, RemoveFollowerNode %d calls, want none", len(host.observerCalls), len(host.removeCalls))
		}

		deliverer.checkErr = nil
		if err := svc.moveTenantGroupShard(context.Background(), move, p); err != nil {
			t.Fatalf("moveTenantGroupShard once the node takes the key: %v", err)
		}
		if len(host.observerCalls) != 1 {
			t.Fatalf("%d AddObserver calls, want 1", len(host.observerCalls))
		}
	})
}

func storedPlacement(t *testing.T, store *placement.Store, tenantID, db string) *placement.Placement {
	t.Helper()
	p, err := store.Get(context.Background(), tenantID, db)
	if err != nil {
		t.Fatalf("placement Get: %v", err)
	}
	return p
}
