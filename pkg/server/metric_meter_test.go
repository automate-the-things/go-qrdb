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
	"slices"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

var errMetricStore = errors.New("store unreadable")

// listedMetrics is a time-series service that only lists names, or fails to.
type listedMetrics struct {
	service.TimeSeriesServicer
	names []string
	err   error
}

func (l listedMetrics) ListMetricsWithConsistency(_ context.Context, prefix string, limit int, ropts consistency.ReadOptions) ([]string, error) {
	if limit != 0 || ropts.Consistency != consistency.Linearizable {
		return nil, errors.New("the count is not a linearizable read of every name")
	}
	return slices.DeleteFunc(slices.Clone(l.names), func(n string) bool { return !strings.HasPrefix(n, prefix) }), l.err
}

// newMetricTenantStore holds the tenant "acme" to maxMetrics.
func newMetricTenantStore(maxMetrics int64) countingTenantStore {
	store := newFakeTenantStore()
	store.add(&tenant.TenantInfo{ID: "acme", Quotas: &quota.Quotas{MaxTSMetrics: new(maxMetrics)}})
	return countingTenantStore{usageTenantStore{store}}
}

func wantMetricUsage(t *testing.T, store countingTenantStore, want int64) {
	t.Helper()
	if used, err := store.GetQuotaUsage(context.Background(), "acme", quota.ResourceTSMetrics); err != nil || used != want {
		t.Fatalf("recorded usage = %d, %v; want %d", used, err, want)
	}
}

// TestNewMetricMeter_CountsOnlyUnderALimit: a tenant without a limit is not
// counted, one that may hold none is, and one whose limit cannot be read is
// an error.
func TestNewMetricMeter_CountsOnlyUnderALimit(t *testing.T) {
	if newMetricMeter(nil, holding(1)) != nil {
		t.Fatal("a meter was built without a tenant service")
	}
	ctx := context.Background()
	recordsOnly := func(limit int64) tenant.TenantServicer {
		return struct{ tenant.TenantServicer }{newMetricTenantStore(limit)}
	}
	for name, tc := range map[string]struct {
		svc  tenant.TenantServicer
		want int64
	}{
		"limit":                  {newMetricTenantStore(9), 7},
		"unlimited":              {newMetricTenantStore(-1), 0},
		"none":                   {newMetricTenantStore(0), 7},
		"limit in the record":    {recordsOnly(9), 7},
		"no limit in the record": {recordsOnly(-1), 0},
	} {
		t.Run(name, func(t *testing.T) {
			if n, err := newMetricMeter(tc.svc, holding(7)).count(ctx, "acme"); err != nil || n != tc.want {
				t.Fatalf("count = %d, %v; want %d", n, err, tc.want)
			}
		})
	}
	if _, err := newMetricMeter(recordsOnly(9), holding(7)).count(ctx, "ghost"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("count of an unknown tenant = %v, want ErrTenantNotFound", err)
	}
}

// TestCountTenantMetrics counts a tenant's databases once each. A database
// being dropped and another tenant's metrics count none, and a database that
// cannot be listed is an error that names it.
func TestCountTenantMetrics(t *testing.T) {
	dir := t.TempDir()
	mgr := databasetest.NewManager(nil, dir)
	t.Cleanup(func() { _ = mgr.Close() })
	for _, name := range []string{"app", "old"} {
		db, err := mgr.Create(database.DatabaseConfig{Name: name, TenantID: "acme", Backend: database.BackendMemory})
		if err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
		if name == "old" {
			fenceDropping(t, dir, db)
		}
	}
	listed := listedMetrics{names: []string{
		tenant.ComposeNamespace("acme", "app") + "one",
		tenant.ComposeNamespace("acme", "app") + "two",
		tenant.ComposeNamespace("acme", "default") + "one",
		tenant.ComposeNamespace("acme", "old") + "four",
		tenant.ComposeNamespace("globex", "default") + "five",
	}}
	svcs := newFilledServices("default")
	svcs.TimeSeries = listed
	dbReg := NewDatabaseServiceRegistry("default")
	dbReg.Register("default", svcs)
	dbReg.Register("app", svcs)
	rr := newRESTRegistry(dbReg, nil, tenantid.System, WithRegistryDatabaseManager(mgr))
	ctx := context.Background()
	if n, err := rr.countTenantMetrics(ctx, "acme"); err != nil || n != 3 {
		t.Fatalf("count = %d, %v; want 3", n, err)
	}

	svcs.TimeSeries = nil
	if n, err := rr.countTenantMetrics(ctx, "acme"); err != nil || n != 0 {
		t.Fatalf("count without a time-series engine = %d, %v; want 0", n, err)
	}

	listed.err = errMetricStore
	svcs.TimeSeries = listed
	_, err := rr.countTenantMetrics(ctx, "acme")
	refused, ok := errors.AsType[*metricCountError](err)
	if !ok || refused.TenantID != "acme" || refused.Database != "app" || !errors.Is(err, errMetricStore) ||
		!strings.Contains(err.Error(), `"app"`) {
		t.Fatalf("count over an unreadable store = %v, want a *metricCountError naming app and its cause", err)
	}
	bare := newRESTRegistry(dbReg, nil, tenantid.System)
	if _, err := bare.countTenantMetrics(ctx, "acme"); !errors.Is(err, errMetricStore) {
		t.Fatalf("count over an unreadable unrecorded database = %v, want its cause", err)
	}
}

// TestCountDatabaseMetrics_UnresolvedDatabase: a database the catalog still
// records but that does not resolve cannot be counted; one with no record
// holds nothing.
func TestCountDatabaseMetrics_UnresolvedDatabase(t *testing.T) {
	f, reg, _ := newRaftFactory(t)
	registerVolumeTenant(t, reg, "rq")
	mgr := databasetest.NewManager(nil, t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	if _, err := mgr.Create(database.DatabaseConfig{Name: "app", TenantID: "rq", Backend: database.BackendMemory}); err != nil {
		t.Fatalf("create: %v", err)
	}
	store := newFakeTenantStore()
	store.add(&tenant.TenantInfo{ID: "rq", IsolationType: tenant.IsolationRaft, Quotas: &quota.Quotas{MaxTSMetrics: new(int64(1))}})
	rr := newRESTRegistry(NewDatabaseServiceRegistry("system"), reg, tenantid.System,
		WithTenantServicer(usageTenantStore{store}), withRaftBackendFactory(f), WithRegistryDatabaseManager(mgr))
	ctx := context.Background()
	_, err := rr.countDatabaseMetrics(ctx, "rq", "app", true)
	if _, ok := errors.AsType[*rest.DatabaseNotFoundError](err); !ok {
		t.Fatalf("count of a recorded database that does not resolve = %v (%T), want *rest.DatabaseNotFoundError", err, err)
	}
	for _, recorded := range []bool{true, false} {
		if n, err := rr.countDatabaseMetrics(ctx, "rq", "gone", recorded); err != nil || n != 0 {
			t.Fatalf("count of a database with no record (recorded=%t) = %d, %v; want 0", recorded, n, err)
		}
	}
	_, err = rr.countDatabaseMetrics(ctx, "ghost", "app", false)
	if _, ok := errors.AsType[*service.TenantNotFoundError](err); !ok {
		t.Fatalf("count for an unknown tenant = %v (%T), want *service.TenantNotFoundError", err, err)
	}
}

// TestMetricDropRelease: a drop gives back the units of the metrics in the
// database, once it is done. One that cannot be counted gives none back, and
// the next hook's release runs in every case.
func TestMetricDropRelease(t *testing.T) {
	two := listedMetrics{names: []string{"one", "two"}}
	for name, tc := range map[string]struct {
		tenantID string
		noMeter  bool
		ts       service.TimeSeriesServicer
		tsErr    error
		counted  int64 // usage once the drop is prepared
		after    int64
	}{
		"two metrics":         {tenantID: "acme", ts: two, counted: 5, after: 3},
		"no metrics":          {tenantID: "acme", ts: listedMetrics{}, counted: 5, after: 5},
		"unreadable store":    {tenantID: "acme", ts: listedMetrics{err: errMetricStore}, counted: 5, after: 5},
		"unresolved database": {tenantID: "acme", tsErr: errMetricStore},
		"system tenant":       {tenantID: tenantid.System, ts: two},
		"no meter":            {tenantID: "acme", noMeter: true, ts: two},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			store := newMetricTenantStore(9)
			var released bool
			hook := metricDropRelease{
				meter:      newMetricMeter(store, holding(5)),
				timeSeries: func(string, string) (service.TimeSeriesServicer, error) { return tc.ts, tc.tsErr },
				next:       dropHookStub{&released},
			}
			if tc.noMeter {
				hook.meter = nil
			}
			step := hook.PrepareDrop(ctx, tc.tenantID, "app")
			wantMetricUsage(t, store, tc.counted)
			release := step(ctx)
			wantMetricUsage(t, store, tc.counted)
			release(ctx)
			wantMetricUsage(t, store, tc.after)
			if !released {
				t.Fatal("the next hook's release did not run")
			}
		})
	}

	t.Run("no next hook", func(t *testing.T) {
		ctx := context.Background()
		store := newMetricTenantStore(9)
		hook := metricDropRelease{
			meter:      newMetricMeter(store, holding(5)),
			timeSeries: func(string, string) (service.TimeSeriesServicer, error) { return two, nil },
		}
		hook.PrepareDrop(ctx, "acme", "app")(ctx)(ctx)
		wantMetricUsage(t, store, 3)
	})
}
