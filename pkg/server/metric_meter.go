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
	"fmt"

	"github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// metricMeter holds time-series services to their tenant's ts_metrics limit,
// as collectionMeter holds collection services to the collection limit. count
// finds the metrics a tenant holds in every database it owns.
type metricMeter struct {
	checker quota.Checker
	usage   service.QuotaUsageRecorder
	count   func(ctx context.Context, tenantID string) (int64, error)
}

// newMetricMeter builds the meter over the tenant service. held counts a
// tenant's metrics; a tenant without a limit is not counted. nil when
// tenantSvc records no usage.
func newMetricMeter(tenantSvc tenant.TenantServicer, held func(ctx context.Context, tenantID string) (int64, error)) *metricMeter {
	if tenantSvc == nil {
		return nil
	}
	usage, ok := tenantSvc.(service.QuotaUsageRecorder)
	if !ok {
		return nil
	}
	provider, ok := tenantSvc.(quota.QuotaProvider)
	if !ok {
		provider = tenantRecordQuotas{svc: tenantSvc}
	}
	checker, err := quota.NewService(provider, nil)
	if err != nil {
		return nil
	}
	checker.RegisterCounter(quota.ResourceTSMetrics, func(ctx context.Context, tenantID string) (int64, error) {
		return tenantSvc.GetQuotaUsage(ctx, tenantID, quota.ResourceTSMetrics)
	})
	return &metricMeter{checker: checker, usage: usage, count: func(ctx context.Context, tenantID string) (int64, error) {
		quotas, err := provider.Quotas(ctx, tenantID)
		if err != nil {
			return 0, err
		}
		limit, err := quotas.Limit(quota.ResourceTSMetrics)
		if err != nil || limit == -1 {
			return 0, err
		}
		return held(ctx, tenantID)
	}}
}

// apply meters the time-series service of one store. The service is shared
// by the databases of that store and may be in use; the first meter with a
// count stays.
func (m *metricMeter) apply(svc service.TimeSeriesServicer) {
	if m == nil {
		return
	}
	if ts, ok := svc.(interface {
		SetMetricQuota(quota.Checker, service.QuotaUsageRecorder, func(context.Context, string) (int64, error))
	}); ok {
		ts.SetMetricQuota(m.checker, m.usage, m.count)
	}
}

// raise counts tenantID's metrics into its usage record.
func (m *metricMeter) raise(ctx context.Context, tenantID string) error {
	counter, ok := m.usage.(interface {
		CountQuotaUsage(ctx context.Context, tenantID string, resource quota.Resource, count func(context.Context) (int64, error)) error
	})
	if !ok {
		return nil
	}
	return counter.CountQuotaUsage(ctx, tenantID, quota.ResourceTSMetrics, func(ctx context.Context) (int64, error) {
		return m.count(ctx, tenantID)
	})
}

// metricCountError refuses a new metric because one of the tenant's databases
// could not be counted: a limit that cannot be checked is not taken as met.
type metricCountError struct {
	TenantID, Database string
	Err                error
}

func (e *metricCountError) Error() string {
	return fmt.Sprintf("metric quota: counting the metrics of tenant %q in database %q: %v", e.TenantID, e.Database, e.Err)
}

func (e *metricCountError) Unwrap() error { return e.Err }

// countTenantMetrics counts the metrics tenantID holds, over the databases
// countTenantCollections counts collections in.
func (r *restServiceRegistry) countTenantMetrics(ctx context.Context, tenantID string) (int64, error) {
	seen := make(map[string]struct{})
	var total int64
	count := func(db string, recorded bool) error {
		ns := tenant.ComposeNamespace(tenantID, db)
		if _, dup := seen[ns]; dup || database.IsTenantHome(db) {
			return nil
		}
		n, err := r.countDatabaseMetrics(ctx, tenantID, db, recorded)
		if err != nil {
			return &metricCountError{TenantID: tenantID, Database: db, Err: err}
		}
		seen[ns] = struct{}{}
		total += n
		return nil
	}
	if r.dbManager != nil {
		metas, err := r.dbManager.TenantRecords(ctx, tenantID)
		if err != nil {
			return 0, err
		}
		for _, meta := range metas {
			if err := count(meta.Name, true); err != nil {
				return 0, err
			}
		}
	}
	isolation, _, err := r.resolveTenant(tenantID)
	if err != nil {
		return 0, err
	}
	for _, db := range append([]string{"", r.sqlDefaultDB}, r.dbReg.List()...) {
		if db == "" && isolation == tenant.IsolationRaft {
			// Each database of a raft tenant is a shard placed by its name;
			// the empty name, the default database elsewhere, is none of them.
			continue
		}
		if err := count(db, false); err != nil {
			return 0, err
		}
	}
	return total, nil
}

// countDatabaseMetrics counts the metrics of one database. One being dropped
// counts none: its drop gives their units back. recorded says the catalog
// lists the database, so one that does not resolve is counted as empty only
// once its record is gone.
func (r *restServiceRegistry) countDatabaseMetrics(ctx context.Context, tenantID, db string, recorded bool) (int64, error) {
	svcs, err := r.resolve(tenantID, db)
	if err == nil {
		return countListedMetrics(ctx, svcs.TimeSeries)
	}
	if _, dropping := errors.AsType[*database.DroppingError](err); dropping {
		return 0, nil
	}
	_, unknown := errors.AsType[*rest.DatabaseNotFoundError](err)
	if !unknown {
		_, unknown = errors.AsType[*database.NotFoundError](err)
	}
	if !unknown {
		return 0, err
	}
	if !recorded {
		return 0, nil
	}
	metas, lerr := r.dbManager.TenantRecords(ctx, tenantID)
	if lerr != nil {
		return 0, lerr
	}
	for _, meta := range metas {
		if meta.Name == db {
			return 0, err
		}
	}
	return 0, nil
}

// countListedMetrics counts the metrics the database ts serves lists; a
// database without a time-series engine holds none.
func countListedMetrics(ctx context.Context, ts service.TimeSeriesServicer) (int64, error) {
	if ts == nil {
		return 0, nil
	}
	names, err := ts.ListMetricsWithConsistency(ctx, "", 0, consistency.ReadOptions{Consistency: consistency.Linearizable})
	return int64(len(names)), err
}

// metricDropRelease is the service.DatabaseDropHook that gives back the units
// of a dropped database's metrics, which no DeleteSeries releases. It runs
// beside next, the hook of the database's other limits.
type metricDropRelease struct {
	meter      *metricMeter
	timeSeries func(tenantID, db string) (service.TimeSeriesServicer, error)
	next       service.DatabaseDropHook
}

var _ service.DatabaseDropHook = metricDropRelease{}

// PrepareDrop resolves name's store while the database still resolves; the
// step it returns counts the metrics once the drop has fenced it. A database
// that cannot be resolved or counted releases nothing: the count stays an
// over-count, and the drop is never refused for it.
func (d metricDropRelease) PrepareDrop(ctx context.Context, tenantID, name string) service.DropFencedStep {
	var next service.DropFencedStep
	if d.next != nil {
		next = d.next.PrepareDrop(ctx, tenantID, name)
	}
	if d.meter == nil || tenantid.IsSystem(tenantID) {
		return next
	}
	ts, err := d.timeSeries(tenantID, name)
	if err != nil {
		return next
	}
	// A first write counting at the same moment must see this drop move the
	// counter, which one that never counted these metrics cannot do.
	_ = d.meter.raise(ctx, tenantID)
	return func(ctx context.Context) func(context.Context) {
		var release func(context.Context)
		if next != nil {
			release = next(ctx)
		}
		n, err := countListedMetrics(ctx, ts)
		if err != nil || n == 0 {
			return release
		}
		return func(ctx context.Context) {
			if release != nil {
				release(ctx)
			}
			_, _ = d.meter.usage.DecrementQuotaUsage(ctx, tenantID, quota.ResourceTSMetrics, n)
		}
	}
}
