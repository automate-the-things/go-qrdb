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

package lifecycle_test

import (
	"context"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

var metricQuotaNow = time.Unix(1_700_000_000, 0)

// metricQuotaNode is a composed node with time-series storage, served by a
// server, with the tenant "acme" held to limits.
type metricQuotaNode struct {
	*lifecycle.Node
	ctx context.Context
	reg service.Registry
}

func newMetricQuotaNode(t *testing.T, limits *quota.Quotas) *metricQuotaNode {
	t.Helper()
	dbs := databasetest.NewManager(nil, t.TempDir(), database.WithDefaults(database.Defaults{Backend: database.BackendMemory}))
	t.Cleanup(func() { _ = dbs.Close() })
	stg := memory.NewStorage()
	ts, err := timeseries.New(stg)
	if err != nil {
		t.Fatalf("timeseries.New: %v", err)
	}
	eng, err := engine.NewMVCCEngine(stg, engine.WithMVCCLessor(lease.NewLessor()),
		engine.WithMVCCLogs(vlog.NewChain()), engine.WithMVCCTimeSeries(ts))
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	host := backend.NewLocalBackend(eng)
	t.Cleanup(func() { _ = host.Close() })
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	built, err := lifecycle.BuildServices(context.Background(), lifecycle.Infra{
		Host: host, WatchHub: hub, DataDir: t.TempDir(), DatabaseManager: dbs,
	})
	if err != nil {
		t.Fatalf("BuildServices: %v", err)
	}
	t.Cleanup(func() { _ = built.Stop(context.Background()) })
	node, ctx := newQuotaTenantOn(t, built, limits)
	dbReg := server.NewDatabaseServiceRegistry(lifecycle.SystemDatabase)
	dbReg.Register(lifecycle.SystemDatabase, node.DatabaseServices(lifecycle.SystemDatabase, 0))
	srv := server.New(&config.Config{}, node.KV, node.Admin,
		server.WithDatabaseServiceRegistry(dbReg),
		server.WithDatabaseService(node.Database),
		server.WithDatabaseManager(dbs),
		server.WithTenantService(node.Tenant))
	return &metricQuotaNode{Node: node, ctx: ctx, reg: srv.ServiceRegistry()}
}

// write writes one point through the service a transport resolves for db.
func (n *metricQuotaNode) write(t *testing.T, db, metric string) error {
	t.Helper()
	svc, err := n.reg.TimeSeriesService("acme", db)
	if err != nil {
		t.Fatalf("TimeSeriesService(%q): %v", db, err)
	}
	return svc.Write(n.ctx, metric, 1, metricQuotaNow, nil)
}

func (n *metricQuotaNode) mustWrite(t *testing.T, db, metric string) {
	t.Helper()
	if err := n.write(t, db, metric); err != nil {
		t.Fatalf("write %s in %q: %v", metric, db, err)
	}
}

// TestMetricQuota_OneLimitForAllDatabases: one name in two databases is two
// metrics, those that hold no unit yet are counted, and a delete in one
// database makes room in the other.
func TestMetricQuota_OneLimitForAllDatabases(t *testing.T) {
	n := newMetricQuotaNode(t, &quota.Quotas{MaxDatabases: new(int64(-1)), MaxTSMetrics: new(int64(3))})
	mustCreateDB(t, n.ctx, n.Node, "app")
	n.mustWrite(t, lifecycle.SystemDatabase, "cpu")
	n.mustWrite(t, "app", "cpu")
	n.mustWrite(t, "app", "mem")
	setUsage(t, n.Node, quota.ResourceTSMetrics, 0)
	wantExceeded(t, n.write(t, lifecycle.SystemDatabase, "mem"), quota.ResourceTSMetrics)
	wantUsage(t, n.Node, quota.ResourceTSMetrics, 3)
	n.mustWrite(t, "app", "mem")

	app, err := n.reg.TimeSeriesService("acme", "app")
	if err != nil {
		t.Fatalf("TimeSeriesService: %v", err)
	}
	if err := app.DeleteSeries(n.ctx, &service.DeleteRequest{Metric: "cpu"}); err != nil {
		t.Fatalf("delete: %v", err)
	}
	wantUsage(t, n.Node, quota.ResourceTSMetrics, 2)
	n.mustWrite(t, lifecycle.SystemDatabase, "mem")
	wantExceeded(t, n.write(t, "app", "cpu"), quota.ResourceTSMetrics)
}

// TestMetricQuota_LimitSetLaterCountsWhatExists: a tenant without a limit is
// not counted, and a limit set later meets what exists.
func TestMetricQuota_LimitSetLaterCountsWhatExists(t *testing.T) {
	n := newMetricQuotaNode(t, &quota.Quotas{MaxTSMetrics: new(int64(-1))})
	n.mustWrite(t, lifecycle.SystemDatabase, "one")
	n.mustWrite(t, lifecycle.SystemDatabase, "two")
	setUsage(t, n.Node, quota.ResourceTSMetrics, 0)
	if _, err := n.Tenant.UpdateQuotas(context.Background(), "acme", &quota.Quotas{MaxTSMetrics: new(int64(2))}); err != nil {
		t.Fatalf("UpdateQuotas: %v", err)
	}
	wantExceeded(t, n.write(t, lifecycle.SystemDatabase, "three"), quota.ResourceTSMetrics)
	wantUsage(t, n.Node, quota.ResourceTSMetrics, 2)
}

// TestMetricQuota_DatabaseDropGivesTheUnitsBack: dropping a database frees
// the units of the metrics in it, and only those.
func TestMetricQuota_DatabaseDropGivesTheUnitsBack(t *testing.T) {
	n := newMetricQuotaNode(t, &quota.Quotas{MaxDatabases: new(int64(-1)), MaxTSMetrics: new(int64(3))})
	mustCreateDB(t, n.ctx, n.Node, "app")
	n.mustWrite(t, lifecycle.SystemDatabase, "kept")
	n.mustWrite(t, "app", "one")
	n.mustWrite(t, "app", "two")
	wantExceeded(t, n.write(t, lifecycle.SystemDatabase, "more"), quota.ResourceTSMetrics)

	if err := n.Database.DropForTenant(n.ctx, "app"); err != nil {
		t.Fatalf("drop: %v", err)
	}
	wantUsage(t, n.Node, quota.ResourceTSMetrics, 1)
	n.mustWrite(t, lifecycle.SystemDatabase, "more")
	n.mustWrite(t, lifecycle.SystemDatabase, "last")
	wantExceeded(t, n.write(t, lifecycle.SystemDatabase, "past"), quota.ResourceTSMetrics)
}

// TestMetricQuota_NodeServiceIsMetered: the node's own time-series service
// holds the limit before any registry serves it.
func TestMetricQuota_NodeServiceIsMetered(t *testing.T) {
	stg := memory.NewStorage()
	ts, err := timeseries.New(stg)
	if err != nil {
		t.Fatalf("timeseries.New: %v", err)
	}
	eng, err := engine.NewMVCCEngine(stg, engine.WithMVCCLessor(lease.NewLessor()), engine.WithMVCCTimeSeries(ts))
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	host := backend.NewLocalBackend(eng)
	t.Cleanup(func() { _ = host.Close() })
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	built, err := lifecycle.BuildServices(context.Background(), lifecycle.Infra{Host: host, WatchHub: hub, DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("BuildServices: %v", err)
	}
	t.Cleanup(func() { _ = built.Stop(context.Background()) })
	node, ctx := newQuotaTenantOn(t, built, &quota.Quotas{MaxTSMetrics: new(int64(1))})
	if err := node.TimeSeries.Write(ctx, "one", 1, metricQuotaNow, nil); err != nil {
		t.Fatalf("write: %v", err)
	}
	wantExceeded(t, node.TimeSeries.Write(ctx, "two", 1, metricQuotaNow, nil), quota.ResourceTSMetrics)
}

// TestMetricQuota_SystemTenantIsNotMetered: the system tenant has no usage
// record to hold.
func TestMetricQuota_SystemTenantIsNotMetered(t *testing.T) {
	n := newMetricQuotaNode(t, &quota.Quotas{MaxTSMetrics: new(int64(1))})
	svc, err := n.reg.TimeSeriesService(tenantid.System, lifecycle.SystemDatabase)
	if err != nil {
		t.Fatalf("TimeSeriesService: %v", err)
	}
	for _, metric := range []string{"one", "two"} {
		if err := svc.Write(context.Background(), metric, 1, metricQuotaNow, nil); err != nil {
			t.Fatalf("write %s by the system tenant: %v", metric, err)
		}
	}
	wantUsage(t, n.Node, quota.ResourceTSMetrics, 0)
}
