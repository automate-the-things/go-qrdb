//go:build qrdb_ts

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
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// namedPlacements answers an empty database name from the placement table, as
// a cluster's source does, and the table refuses that name.
type namedPlacements struct{ raftDatabaseInfoSource }

func (n namedPlacements) databaseInfo(tenantID, db string, ignoreFence bool) (shardID uint64, dataDir string, ok bool) {
	if db == "" {
		return 0, "", true
	}
	return n.raftDatabaseInfoSource.databaseInfo(tenantID, db, ignoreFence)
}

func (n namedPlacements) placementInfo(tenantID, db string) (*placement.Placement, bool, error) {
	if db == "" {
		return nil, false, placement.ErrEmptyDatabase
	}
	return n.raftDatabaseInfoSource.placementInfo(tenantID, db)
}

// TestMetricQuota_DedicatedRaftShard: a shard attached before any registry
// exists holds its tenant's limit once the registry serves it.
func TestMetricQuota_DedicatedRaftShard(t *testing.T) {
	f, reg, src := newRaftFactory(t)
	f.dbInfo = namedPlacements{src}
	ctx := tenant.WithTenantID(context.Background(), "rq")
	dataRoot, _ := registerVolumeTenant(t, reg, "rq")
	src.add("rq", "app", 1000, dataRoot)
	if err := f.Attach(ctx, "rq", "app"); err != nil {
		t.Fatalf("Attach: %v", err)
	}
	store := newFakeTenantStore()
	store.add(&tenant.TenantInfo{ID: "rq", IsolationType: tenant.IsolationRaft, Quotas: &quota.Quotas{MaxTSMetrics: new(int64(1))}})
	rr := newRESTRegistry(NewDatabaseServiceRegistry("system"), reg, tenantid.System,
		WithTenantServicer(countingTenantStore{usageTenantStore{store}}), withRaftBackendFactory(f))
	rr.catalog = raftCatalogStub{tenantID: "rq", db: "app"}

	svc, err := rr.TimeSeriesService("rq", "app")
	if err != nil {
		t.Fatalf("TimeSeriesService: %v", err)
	}
	write := func(metric string) error { return svc.Write(ctx, metric, 1, metricLimitNow, nil) }
	if err := write("one"); err != nil {
		t.Fatalf("write: %v", err)
	}
	if exceeded, ok := errors.AsType[*quota.ExceededError](write("two")); !ok || exceeded.Resource != quota.ResourceTSMetrics {
		t.Fatal("a metric past the limit was not refused with the quota error")
	}
	if err := svc.DeleteSeries(ctx, &service.DeleteRequest{Metric: "one"}); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if err := write("two"); err != nil {
		t.Fatalf("write after the delete: %v", err)
	}
}
