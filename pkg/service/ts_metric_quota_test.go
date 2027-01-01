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
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
)

// meteredMetrics is one shard, the tenant "acme" held to a ts_metrics limit,
// and a time-series service over the shard that is metered against it.
type meteredMetrics struct {
	*TimeSeriesService
	host    *metricIndexHost
	tenants tenant.TenantServicer
	ctx     context.Context

	// write, when set, answers a proposed write in place of the shard.
	write func(apply func() (sm.Result, error)) (sm.Result, error)
}

func newMeteredMetrics(t *testing.T, limit int64, names ...string) *meteredMetrics {
	t.Helper()
	tenants, err := tenant.NewKVTenantService(kvstore.NewMemoryKVStore(), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	ctx := context.Background()
	if _, err := tenants.CreateTenant(ctx, "acme", "acme", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if _, err := tenants.UpdateQuotas(ctx, "acme", &quota.Quotas{MaxTSMetrics: new(limit)}); err != nil {
		t.Fatalf("UpdateQuotas: %v", err)
	}
	m := &meteredMetrics{host: newMetricIndexHost(names...), tenants: tenants, ctx: tenant.WithTenantID(ctx, "acme")}
	apply := m.host.syncProposeFn
	m.host.syncProposeFn = func(ctx context.Context, shard uint64, cmd []byte) (sm.Result, error) {
		if c, err := protocol.DecodeCommand(cmd); err != nil {
			return sm.Result{}, err
		} else if c.Op == protocol.OpTSDeleteSeries {
			return m.host.deleteSeries(c.Payload)
		}
		if m.write != nil {
			return m.write(func() (sm.Result, error) { return apply(ctx, shard, cmd) })
		}
		return apply(ctx, shard, cmd)
	}
	m.host.syncReadFn = func(_ context.Context, _ uint64, req interface{}) (interface{}, error) {
		list, ok := req.(timeseries.TSListMetricsRequest)
		if !ok {
			return nil, errors.New("unexpected read")
		}
		return m.host.list(list), nil
	}
	m.TimeSeriesService = m.node(t)
	return m
}

// node returns another metered service over the same shard and tenant, as
// another node of the cluster runs one.
func (m *meteredMetrics) node(t *testing.T) *TimeSeriesService {
	t.Helper()
	provider, ok := m.tenants.(quota.QuotaProvider)
	if !ok {
		t.Fatal("the tenant service provides no quotas")
	}
	usage, ok := m.tenants.(QuotaUsageRecorder)
	if !ok {
		t.Fatal("the tenant service records no usage")
	}
	checker, err := quota.NewService(provider, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("quota.NewService: %v", err)
	}
	checker.RegisterCounter(quota.ResourceTSMetrics, func(ctx context.Context, tenantID string) (int64, error) {
		return m.tenants.GetQuotaUsage(ctx, tenantID, quota.ResourceTSMetrics)
	})
	svc, ok := NewTimeSeriesService(m.host, 1).(*TimeSeriesService)
	if !ok {
		t.Fatal("NewTimeSeriesService returned another type")
	}
	svc.SetMetricQuota(checker, usage, func(context.Context, string) (int64, error) {
		return int64(len(m.host.held())), nil
	})
	return svc
}

func (m *meteredMetrics) wantUsage(t *testing.T, want int64) {
	t.Helper()
	got, err := m.tenants.GetQuotaUsage(context.Background(), "acme", quota.ResourceTSMetrics)
	if err != nil || got != want {
		t.Fatalf("ts_metrics usage = %d, %v, want %d", got, err, want)
	}
}

func (m *meteredMetrics) wantHeld(t *testing.T, want ...string) {
	t.Helper()
	got := m.host.held()
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Fatalf("metrics = %v, want %v", got, want)
	}
}

func wantMetricsExceeded(t *testing.T, err error, current, limit int64) {
	t.Helper()
	exceeded, ok := errors.AsType[*quota.ExceededError](err)
	want := quota.ExceededError{TenantID: "acme", Resource: quota.ResourceTSMetrics, Current: current, Limit: limit}
	if !ok || *exceeded != want {
		t.Fatalf("err = %v, want %+v", err, want)
	}
	if !errors.Is(err, ErrNotStored) {
		t.Fatalf("err = %v, want it to prove that nothing was stored", err)
	}
}

// list answers a metric listing as the engine does: in key order.
func (h *metricIndexHost) list(req timeseries.TSListMetricsRequest) []string {
	names := slices.DeleteFunc(h.held(), func(n string) bool { return !strings.HasPrefix(n, req.Prefix) })
	slices.Sort(names)
	if req.Limit > 0 && len(names) > req.Limit {
		names = names[:req.Limit]
	}
	return names
}

// deleteSeries removes the name from the list as the engine does: only for a
// delete without tags and without a time range.
func (h *metricIndexHost) deleteSeries(payload []byte) (sm.Result, error) {
	p, err := protocol.DecodeTSDeleteSeries(payload)
	if err != nil {
		return sm.Result{}, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(p.Tags) == 0 && p.StartNs == 0 && p.EndNs == 0 {
		h.names = slices.DeleteFunc(h.names, func(n string) bool { return n == p.Metric })
	}
	return sm.Result{Value: 1}, nil
}

func tsPoint(metric string) DataPoint {
	return DataPoint{Metric: metric, Value: 1, Timestamp: tsLimitNow}
}

// writers are the calls that write one point, by name.
func (m *meteredMetrics) writers() map[string]func(metric string) error {
	return map[string]func(string) error{
		"Write": func(metric string) error { return m.Write(m.ctx, metric, 1, tsLimitNow, nil) },
		"WritePoint": func(metric string) error {
			return m.WritePoint(m.ctx, new(tsPoint(metric)))
		},
		"WriteBatch": func(metric string) error { return m.WriteBatch(m.ctx, []DataPoint{tsPoint(metric)}) },
	}
}

// TestTSWrite_NewMetricAboveTheLimitRefused: the metric past the limit is
// refused by every call that writes, and nothing is proposed for it.
func TestTSWrite_NewMetricAboveTheLimitRefused(t *testing.T) {
	for _, name := range []string{"Write", "WritePoint", "WriteBatch"} {
		t.Run(name, func(t *testing.T) {
			m := newMeteredMetrics(t, 2)
			write := m.writers()[name]
			for _, metric := range []string{"cpu", "mem"} {
				if err := write(metric); err != nil {
					t.Fatalf("write %s: %v", metric, err)
				}
			}
			wantMetricsExceeded(t, write("disk"), 2, 2)
			m.wantHeld(t, "cpu", "mem")
			m.wantUsage(t, 2)
			if n := m.host.proposals.Load(); n != 2 {
				t.Fatalf("proposals = %d, want 2", n)
			}
		})
	}
}

// TestTSWrite_KnownMetricNeverRefused: a metric the shard lists takes no
// unit, whatever the limit has become, and a longer name that a listed one
// starts is another metric.
func TestTSWrite_KnownMetricNeverRefused(t *testing.T) {
	m := newMeteredMetrics(t, 0, "cpu", "mem_free")
	for name, write := range m.writers() {
		if err := write("cpu"); err != nil {
			t.Fatalf("%s to a listed metric: %v", name, err)
		}
		if _, ok := errors.AsType[*quota.ExceededError](write("mem")); !ok {
			t.Fatalf("%s created a metric under a limit of zero", name)
		}
	}
	m.wantHeld(t, "cpu", "mem_free")
}

// TestTSWriteBatch_RefusedWholeWritesNothing: a batch takes its new metrics
// in one reservation, each name once, or writes none of its points.
func TestTSWriteBatch_RefusedWholeWritesNothing(t *testing.T) {
	m := newMeteredMetrics(t, 3, "cpu")
	batch := func(metrics ...string) error {
		points := make([]DataPoint, len(metrics))
		for i, metric := range metrics {
			points[i] = tsPoint(metric)
		}
		return m.WriteBatch(m.ctx, points)
	}
	wantMetricsExceeded(t, batch("cpu", "a", "b", "c"), 1, 3)
	m.wantHeld(t, "cpu")
	m.wantUsage(t, 1)
	if n := m.host.proposals.Load(); n != 0 {
		t.Fatalf("proposals = %d, want 0", n)
	}
	if err := batch("b", "cpu", "a", "b", "a"); err != nil {
		t.Fatalf("a batch with room: %v", err)
	}
	m.wantHeld(t, "a", "b", "cpu")
	m.wantUsage(t, 3)
}

// TestTSDeleteSeries_GivesTheMetricBack: the delete that takes the name off
// the list gives its unit back, once; one that leaves it listed gives none.
func TestTSDeleteSeries_GivesTheMetricBack(t *testing.T) {
	m := newMeteredMetrics(t, 2)
	for _, metric := range []string{"cpu", "mem"} {
		if err := m.Write(m.ctx, metric, 1, tsLimitNow, nil); err != nil {
			t.Fatalf("write %s: %v", metric, err)
		}
	}
	for name, req := range map[string]*DeleteRequest{
		"by tag":      {Metric: "cpu", Tags: map[string]string{"host": "a"}},
		"from a time": {Metric: "cpu", StartTime: tsLimitNow},
		"to a time":   {Metric: "cpu", EndTime: tsLimitNow},
		"not listed":  {Metric: "disk"},
	} {
		if err := m.DeleteSeries(m.ctx, req); err != nil {
			t.Fatalf("delete %s: %v", name, err)
		}
		m.wantUsage(t, 2)
	}
	wantMetricsExceeded(t, m.Write(m.ctx, "disk", 1, tsLimitNow, nil), 2, 2)

	for range 2 {
		if err := m.DeleteSeries(m.ctx, &DeleteRequest{Metric: "cpu"}); err != nil {
			t.Fatalf("delete: %v", err)
		}
		m.wantUsage(t, 1)
	}
	if err := m.Write(m.ctx, "disk", 1, tsLimitNow, nil); err != nil {
		t.Fatalf("write after the delete: %v", err)
	}
	m.wantUsage(t, 2)
}

// TestTSMetrics_ExistingOnesCount: metrics that hold no unit yet take theirs
// before a new one is admitted.
func TestTSMetrics_ExistingOnesCount(t *testing.T) {
	m := newMeteredMetrics(t, 3, "a", "b", "c")
	m.wantUsage(t, 0)
	wantMetricsExceeded(t, m.Write(m.ctx, "d", 1, tsLimitNow, nil), 3, 3)
	m.wantUsage(t, 3)
}

// TestTSWrite_FailedWriteKeepsNoMetric: a write that stored nothing gives its
// metrics back, and one that may have stored keeps them.
func TestTSWrite_FailedWriteKeepsNoMetric(t *testing.T) {
	refused := protocol.EncodeAppError(protocol.AppErrorInvalid, "refused")
	for name, tc := range map[string]struct {
		result sm.Result
		err    error
		want   int64
	}{
		"refused before the log": {err: markNotStored(errors.New("refused")), want: 0},
		"refused by the shard":   {result: sm.Result{Data: refused}, want: 0},
		"lost":                   {err: context.DeadlineExceeded, want: 2},
	} {
		t.Run(name, func(t *testing.T) {
			m := newMeteredMetrics(t, 2)
			m.write = func(func() (sm.Result, error)) (sm.Result, error) { return tc.result, tc.err }
			if err := m.WriteBatch(m.ctx, []DataPoint{tsPoint("a"), tsPoint("b")}); err == nil {
				t.Fatal("the failed write passed")
			}
			m.wantUsage(t, tc.want)
		})
	}
}

// unguardedUsage refuses every change of the usage record that carries a
// write guard, as a shard does that does not hold the guard's key.
type unguardedUsage struct {
	QuotaUsageRecorder
	quotaUsageCounter
}

var errGuardedUsage = errors.New("the usage record was written under the data write's guard")

func (u unguardedUsage) IncrementQuotaUsage(ctx context.Context, tenantID string, resource quota.Resource, n int64) (*tenant.TenantInfo, error) {
	if !WriteGuardFrom(ctx).IsZero() {
		return nil, errGuardedUsage
	}
	return u.QuotaUsageRecorder.IncrementQuotaUsage(ctx, tenantID, resource, n)
}

func (u unguardedUsage) DecrementQuotaUsage(ctx context.Context, tenantID string, resource quota.Resource, n int64) (*tenant.TenantInfo, error) {
	if !WriteGuardFrom(ctx).IsZero() {
		return nil, errGuardedUsage
	}
	return u.QuotaUsageRecorder.DecrementQuotaUsage(ctx, tenantID, resource, n)
}

func (u unguardedUsage) CountQuotaUsage(ctx context.Context, tenantID string, resource quota.Resource, count func(context.Context) (int64, error)) error {
	if !WriteGuardFrom(ctx).IsZero() {
		return errGuardedUsage
	}
	return u.quotaUsageCounter.CountQuotaUsage(ctx, tenantID, resource, count)
}

// TestTSWrite_GuardStaysOnTheDataWrite: a write in a database that can be
// dropped carries the drop guard to its own shard alone, and the tenant's
// usage record is written without it.
func TestTSWrite_GuardStaysOnTheDataWrite(t *testing.T) {
	m := newMeteredMetrics(t, 2)
	q := *m.quota.Load()
	counter, ok := q.usage.(quotaUsageCounter)
	if !ok {
		t.Fatal("the tenant service counts no usage")
	}
	q.usage = unguardedUsage{q.usage, counter}
	m.quota.Store(&q)
	guard, err := DropFenceGuard("acme", "app", "")
	if err != nil {
		t.Fatalf("DropFenceGuard: %v", err)
	}
	ctx := WithWriteGuard(m.ctx, guard)
	var answer error
	m.host.syncProposeFn = func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
		if c, err := protocol.DecodeCommand(cmd); err != nil || c.Op != protocol.OpGuarded {
			t.Errorf("the data write was proposed without its guard: %v", err)
		}
		return sm.Result{}, answer
	}
	if err := m.Write(ctx, "cpu", 1, tsLimitNow, nil); err != nil {
		t.Fatalf("write: %v", err)
	}
	m.wantUsage(t, 1)
	answer = markNotStored(errors.New("refused"))
	if err := m.Write(ctx, "mem", 1, tsLimitNow, nil); !errors.Is(err, answer) {
		t.Fatalf("write = %v, want the shard's refusal", err)
	}
	m.wantUsage(t, 1)
}

// TestTSWrite_FirstWritesAtOnceTakeOneUnit: of many first writes of one
// metric through one service, one takes the unit.
func TestTSWrite_FirstWritesAtOnceTakeOneUnit(t *testing.T) {
	m := newMeteredMetrics(t, 2)
	var wg sync.WaitGroup
	errs := make([]error, 16)
	for i := range errs {
		wg.Go(func() { errs[i] = m.WriteBatch(m.ctx, []DataPoint{tsPoint("b"), tsPoint("a")}) })
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		t.Fatalf("writes: %v", err)
	}
	m.wantHeld(t, "a", "b")
	m.wantUsage(t, 2)
}

// TestTSWrite_FirstWritesThroughTwoNodesAreCorrected: two nodes that create
// one metric at the same moment take a unit each. The unit too many is given
// back by a later count, and not before every write that could still be using
// it has ended.
func TestTSWrite_FirstWritesThroughTwoNodesAreCorrected(t *testing.T) {
	m := newMeteredMetrics(t, 2)
	other := m.node(t)
	now := tsLimitNow
	m.surplus.now = func() time.Time { return now }

	var both sync.WaitGroup
	both.Add(2)
	m.write = func(apply func() (sm.Result, error)) (sm.Result, error) {
		both.Done()
		both.Wait()
		return apply()
	}
	errs := make([]error, 2)
	var wg sync.WaitGroup
	for i, node := range []*TimeSeriesService{m.TimeSeriesService, other} {
		wg.Go(func() { errs[i] = node.Write(m.ctx, "cpu", 1, tsLimitNow, nil) })
	}
	wg.Wait()
	m.write = nil
	if err := errors.Join(errs...); err != nil {
		t.Fatalf("writes: %v", err)
	}
	m.wantHeld(t, "cpu")
	m.wantUsage(t, 2)

	wantMetricsExceeded(t, m.Write(m.ctx, "mem", 1, tsLimitNow, nil), 2, 2)
	now = now.Add(metricSurplusAge - 1)
	wantMetricsExceeded(t, m.Write(m.ctx, "mem", 1, tsLimitNow, nil), 2, 2)
	now = now.Add(1)
	if err := m.Write(m.ctx, "mem", 1, tsLimitNow, nil); err != nil {
		t.Fatalf("write after the count was corrected: %v", err)
	}
	m.wantHeld(t, "cpu", "mem")
	m.wantUsage(t, 2)
	wantMetricsExceeded(t, m.Write(m.ctx, "disk", 1, tsLimitNow, nil), 2, 2)
}

// TestMetricSurplus: units are stale only as far as they were there at both
// counts, with no reservation between them.
func TestMetricSurplus(t *testing.T) {
	now := tsLimitNow
	later := func() { now = now.Add(metricSurplusAge) }
	s := metricSurplus{now: func() time.Time { return now }}
	observe := func(units, want int64) {
		t.Helper()
		if got := s.observe("acme", units); got != want {
			t.Fatalf("observe(%d) = %d, want %d", units, got, want)
		}
	}
	observe(3, 0)
	later()
	observe(1, 1)
	later()
	observe(1, 0) // what was given back is forgotten
	later()
	observe(0, 0)
	observe(2, 0) // a count without a surplus starts over
	later()
	s.clear("acme")
	observe(2, 0)
	later()
	observe(5, 2)
}

// TestTSWrite_WaitingWriteEndsWithItsContext: a write that waits for another
// first write of its metric ends with its context, and takes no unit.
func TestTSWrite_WaitingWriteEndsWithItsContext(t *testing.T) {
	m := newMeteredMetrics(t, 2)
	unlock, err := m.names.lock(context.Background(), []string{"cpu"})
	if err != nil {
		t.Fatalf("lock: %v", err)
	}
	ctx, cancel := context.WithTimeout(m.ctx, 10*time.Millisecond)
	defer cancel()
	err = m.WriteBatch(ctx, []DataPoint{tsPoint("a"), tsPoint("cpu")})
	if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, ErrNotStored) {
		t.Fatalf("err = %v, want the deadline, with nothing stored", err)
	}
	if err := m.DeleteSeries(ctx, &DeleteRequest{Metric: "cpu"}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("delete = %v, want the deadline", err)
	}
	m.wantUsage(t, 0)
	unlock()
	if err := m.WriteBatch(m.ctx, []DataPoint{tsPoint("a"), tsPoint("cpu")}); err != nil {
		t.Fatalf("write once the name is free: %v", err)
	}
	m.wantUsage(t, 2)
}

// TestTSWrite_SystemTenantIsNotMetered: the system tenant has no usage record.
func TestTSWrite_SystemTenantIsNotMetered(t *testing.T) {
	m := newMeteredMetrics(t, 0)
	if err := m.Write(context.Background(), "cpu", 1, tsLimitNow, nil); err != nil {
		t.Fatalf("write by the system tenant: %v", err)
	}
	if err := m.DeleteSeries(context.Background(), &DeleteRequest{Metric: "cpu"}); err != nil {
		t.Fatalf("delete by the system tenant: %v", err)
	}
	m.wantUsage(t, 0)
}

// TestSetMetricQuota_KeepsTheFirstCount: a quota without a count is replaced,
// and one with a count stays.
func TestSetMetricQuota_KeepsTheFirstCount(t *testing.T) {
	m := newMeteredMetrics(t, 2)
	first := m.quota.Load()
	svc := &TimeSeriesService{}
	svc.SetMetricQuota(nil, first.usage, first.count)
	svc.SetMetricQuota(first.checker, nil, first.count)
	if svc.quota.Load() != nil {
		t.Fatal("a quota without a checker or a recorder was set")
	}
	svc.SetMetricQuota(first.checker, first.usage, nil)
	svc.SetMetricQuota(first.checker, first.usage, first.count)
	set := svc.quota.Load()
	if set == nil || set.count == nil {
		t.Fatal("the count was not set")
	}
	svc.SetMetricQuota(first.checker, first.usage, first.count)
	if svc.quota.Load() != set {
		t.Fatal("a later call replaced the count")
	}
}
