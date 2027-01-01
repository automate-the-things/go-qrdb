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
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
)

// TimeSeriesServicer is an alias for the canonical timeseries.TimeSeriesServicer interface.
type TimeSeriesServicer = timeseries.TimeSeriesServicer

// TimeSeriesService implements TimeSeriesServicer backed by a QuicRaft
// host running an MVCCStateMachine with an attached time-series storage
// engine.
type TimeSeriesService struct {
	host    Host
	shardID uint64

	// maxMetrics caps the metric names the shard holds
	// (timeseries.max_metrics); zero is unlimited. It travels in every write
	// command and the apply path enforces it, so it holds across every node
	// serving the shard and orders against deletes in the log.
	maxMetrics int

	// quota holds tenants to their ts_metrics limit; nil meters nothing.
	quota   atomic.Pointer[metricQuota]
	names   metricNameLocks
	surplus metricSurplus
}

// metricQuota is what SetMetricQuota gave the service.
type metricQuota struct {
	checker quota.Checker
	usage   QuotaUsageRecorder
	count   func(ctx context.Context, tenantID string) (int64, error)
}

const (
	// metricWriteTimeout bounds a write that holds reserved metrics, so a
	// unit without its metric is older than any write that could still
	// create it after metricSurplusAge.
	metricWriteTimeout = 30 * time.Second
	metricSurplusAge   = 2 * metricWriteTimeout

	// metricReleaseTimeout bounds giving metrics back to the quota.
	metricReleaseTimeout = 5 * time.Second

	// metricLookups bounds the concurrent index reads of one batch.
	metricLookups = 16
)

// TimeSeriesServiceOption configures a TimeSeriesService.
type TimeSeriesServiceOption func(*TimeSeriesService)

// WithMaxMetrics caps the metric names the shard holds at n
// (timeseries.max_metrics): a write that would create a metric past the cap
// is refused with *MetricLimitError, and a write to a metric that exists is
// never refused. Zero or less leaves the shard unlimited.
func WithMaxMetrics(n int) TimeSeriesServiceOption {
	return func(s *TimeSeriesService) { s.maxMetrics = n }
}

// NewTimeSeriesService creates a new TimeSeriesServicer that operates on
// the specified shard. The shard must be running an MVCCStateMachine
// with attached time-series storage for operations to succeed.
func NewTimeSeriesService(host Host, shardID uint64, opts ...TimeSeriesServiceOption) TimeSeriesServicer {
	s := &TimeSeriesService{
		host:    host,
		shardID: shardID,
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// Write stores a single time-series data point through Raft consensus.
func (s *TimeSeriesService) Write(ctx context.Context, metric string, value float64, timestamp time.Time, tags map[string]string) error {
	cmd, encErr := protocol.EncodeTSWrite(metric, timestamp.UnixNano(), value, tags)
	if encErr != nil {
		return &EncodeRequestError{Err: encErr}
	}
	return s.proposeWrite(ctx, cmd, []string{metric})
}

// WriteBatch stores multiple time-series data points atomically through
// Raft consensus. Like every write of time-series data, it is refused until
// featuregate.TimeSeriesData is recorded or active (dataFeatureRequired).
func (s *TimeSeriesService) WriteBatch(ctx context.Context, points []DataPoint) error {
	params := make([]protocol.TSWriteParams, len(points))
	metrics := make([]string, len(points))
	for i, p := range points {
		metrics[i] = p.Metric
		params[i] = protocol.TSWriteParams{
			Metric:    p.Metric,
			Timestamp: p.Timestamp.UnixNano(),
			Value:     p.Value,
			Tags:      p.Tags,
		}
	}
	cmd, encErr := protocol.EncodeTSWriteBatch(params)
	if encErr != nil {
		return &EncodeRequestError{Err: encErr}
	}
	return s.proposeWrite(ctx, cmd, metrics)
}

// proposeWrite proposes cmd, which writes to metrics. The names among them
// that the shard does not list are reserved from the caller's ts_metrics
// limit first, in one call, and given back when the write stored nothing. A
// write whose outcome is unknown keeps them: it may have created the metrics,
// and a unit that proves to have none is given back by reserveMetrics.
func (s *TimeSeriesService) proposeWrite(ctx context.Context, cmd []byte, metrics []string) error {
	if err := dataFeatureRequired(s.host, s.shardID, featuregate.TimeSeriesData); err != nil {
		return err
	}
	// The shard's metric cap travels in the command and the apply path
	// decides it against the replicated metric set (go-qrdb#1088).
	cmd = protocol.AppendTSMetricCap(cmd, gatedCommandCap(s.host, s.shardID, s.maxMetrics))
	reserved, unlock, err := s.reserveNewMetrics(ctx, metrics)
	if err != nil {
		if errors.Is(err, ErrNotStored) {
			return err
		}
		return markNotStored(err)
	}
	defer unlock()
	writeCtx := ctx
	if reserved > 0 {
		var cancel context.CancelFunc
		writeCtx, cancel = context.WithTimeout(ctx, metricWriteTimeout)
		defer cancel()
	}
	result, err := propose(writeCtx, s.host, s.shardID, cmd)
	if err != nil {
		err = translateProposeError(err)
		if errors.Is(err, ErrNotStored) {
			s.releaseMetrics(ctx, reserved)
		}
		return err
	}
	// Surface a state-machine-encoded application error (e.g. time-series
	// subsystem not configured, validation failure) that the SM placed in the
	// result payload instead of stalling consensus.
	if resultErr := checkResultError(result); resultErr != nil {
		s.releaseMetrics(ctx, reserved)
		return resultErr
	}
	return nil
}

// SetMetricQuota holds every tenant that writes through the service to its
// ts_metrics limit. checker refuses a write past the limit, usage records the
// units, and count, when non-nil, returns how many metrics a tenant holds
// over all its databases, so that each of them holds its unit. A metric
// counts as long as the shard lists its name. It is safe to call while the
// service is in use; once a count is set, later calls change nothing.
func (s *TimeSeriesService) SetMetricQuota(checker quota.Checker, usage QuotaUsageRecorder, count func(ctx context.Context, tenantID string) (int64, error)) {
	if checker == nil || usage == nil {
		return
	}
	for {
		current := s.quota.Load()
		if current != nil && current.count != nil {
			return
		}
		if s.quota.CompareAndSwap(current, &metricQuota{checker: checker, usage: usage, count: count}) {
			return
		}
	}
}

// metered returns the quota and the tenant a call is held to, or a nil quota.
// The system tenant has no usage record.
func (s *TimeSeriesService) metered(ctx context.Context) (*metricQuota, string) {
	tenantID := tenant.FromContext(ctx)
	if tenantid.IsSystem(tenantID) {
		return nil, tenantID
	}
	return s.quota.Load(), tenantID
}

// reserveNewMetrics reserves the distinct names of metrics that the shard
// does not list, and returns how many those are. Until unlock, no other write
// of this service creates them and no delete removes them, so of several
// first writes of one metric here only one reserves it.
func (s *TimeSeriesService) reserveNewMetrics(ctx context.Context, metrics []string) (reserved int64, unlock func(), err error) {
	q, tenantID := s.metered(ctx)
	if q == nil {
		return 0, func() {}, nil
	}
	names := slices.Clone(metrics)
	slices.Sort(names)
	fresh, err := s.unlistedMetrics(ctx, slices.Compact(names))
	if err != nil || len(fresh) == 0 {
		return 0, func() {}, err
	}
	unlock, err = s.names.lock(ctx, fresh)
	if err != nil {
		return 0, nil, err
	}
	// The write that held a name before may have created it.
	fresh, err = s.unlistedMetrics(ctx, fresh)
	if err == nil && len(fresh) > 0 {
		err = s.reserveMetrics(ctx, q, tenantID, int64(len(fresh)))
	}
	if err != nil {
		unlock()
		return 0, nil, err
	}
	return int64(len(fresh)), unlock, nil
}

// unlistedMetrics returns the names the shard does not list, in their order.
func (s *TimeSeriesService) unlistedMetrics(ctx context.Context, names []string) ([]string, error) {
	listed := make([]bool, len(names))
	group, groupCtx := errgroup.WithContext(ctx)
	group.SetLimit(metricLookups)
	for i, name := range names {
		group.Go(func() (err error) {
			listed[i], err = s.metricListed(groupCtx, name)
			return err
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	var unlisted []string
	for i, name := range names {
		if !listed[i] {
			unlisted = append(unlisted, name)
		}
	}
	return unlisted, nil
}

// metricListed reports whether the shard lists metric, by a linearizable read.
func (s *TimeSeriesService) metricListed(ctx context.Context, metric string) (bool, error) {
	result, err := s.host.SyncRead(ctx, s.shardID, timeseries.MetricExistsRequest(metric))
	if err != nil {
		return false, s.translateReadError(err)
	}
	names, ok := result.([]string)
	if !ok {
		return false, &unexpectedResultTypeError{}
	}
	return timeseries.MetricExists(metric, names), nil
}

// reserveMetrics takes n metrics from the tenant's limit, or refuses with
// *quota.ExceededError. The metrics the tenant holds are counted into its
// usage first. A refusal that units without a metric caused gives those back
// and reserves again, once they are old enough that no write can still be
// using them: two nodes that create one metric at the same moment leave such
// a unit, and so does a write that was lost.
func (s *TimeSeriesService) reserveMetrics(ctx context.Context, q *metricQuota, tenantID string, n int64) error {
	ctx = usageContext(ctx)
	held, counted, err := s.countMetrics(ctx, q, tenantID)
	if err != nil {
		return err
	}
	err = takeMetrics(ctx, q, tenantID, n)
	if err == nil {
		s.surplus.clear(tenantID)
		return nil
	}
	exceeded, ok := errors.AsType[*quota.ExceededError](err)
	if !ok || !counted {
		return err
	}
	stale := s.surplus.observe(tenantID, exceeded.Current-held)
	if stale == 0 {
		return err
	}
	if _, derr := q.usage.DecrementQuotaUsage(ctx, tenantID, quota.ResourceTSMetrics, stale); derr != nil {
		return derr
	}
	// Another node may have given the same units back: count again.
	if _, _, cerr := s.countMetrics(ctx, q, tenantID); cerr != nil {
		return cerr
	}
	return takeMetrics(ctx, q, tenantID, n)
}

// usageContext returns ctx without the write guard of the data write. The
// guard compares keys of the shard that write goes to, and the tenant's usage
// record is in another one; the data write itself still carries it.
func usageContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, writeGuardKey{}, WriteGuard{})
}

// takeMetrics records n more metrics against the tenant's limit.
func takeMetrics(ctx context.Context, q *metricQuota, tenantID string, n int64) error {
	if err := q.checker.CheckN(ctx, tenantID, quota.ResourceTSMetrics, n); err != nil {
		return err
	}
	_, err := q.usage.IncrementQuotaUsage(ctx, tenantID, quota.ResourceTSMetrics, n)
	if exceeded, ok := errors.AsType[*tenant.QuotaExceededError](err); ok {
		return &quota.ExceededError{TenantID: tenantID, Resource: quota.ResourceTSMetrics, Current: exceeded.Current, Limit: exceeded.Limit}
	}
	return err
}

// countMetrics raises the tenant's usage to the metrics it holds and returns
// that number. counted is false when the service was given no count.
func (s *TimeSeriesService) countMetrics(ctx context.Context, q *metricQuota, tenantID string) (held int64, counted bool, err error) {
	counter, ok := q.usage.(quotaUsageCounter)
	if !ok || q.count == nil {
		return 0, false, nil
	}
	err = counter.CountQuotaUsage(ctx, tenantID, quota.ResourceTSMetrics, func(ctx context.Context) (int64, error) {
		n, cerr := q.count(ctx, tenantID)
		held, counted = n, cerr == nil
		return n, cerr
	})
	return held, counted, err
}

// releaseMetrics gives n metrics back to the caller's tenant. It outlives the
// caller's cancellation; a recorder error leaves units without a metric,
// which reserveMetrics gives back.
func (s *TimeSeriesService) releaseMetrics(ctx context.Context, n int64) {
	q, tenantID := s.metered(ctx)
	if q == nil || n == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(usageContext(context.WithoutCancel(ctx)), metricReleaseTimeout)
	defer cancel()
	_, _ = q.usage.DecrementQuotaUsage(ctx, tenantID, quota.ResourceTSMetrics, n)
}

// metricNameLocks serializes the calls of one service that create or remove a
// metric, by name. Its zero value is ready.
type metricNameLocks struct {
	mu   sync.Mutex
	held map[string]chan struct{}
}

// lock takes names, which are sorted and distinct, or returns ctx's error.
func (l *metricNameLocks) lock(ctx context.Context, names []string) (unlock func(), err error) {
	for i, name := range names {
		if err := l.lockOne(ctx, name); err != nil {
			l.unlock(names[:i])
			return nil, err
		}
	}
	return func() { l.unlock(names) }, nil
}

func (l *metricNameLocks) lockOne(ctx context.Context, name string) error {
	for {
		l.mu.Lock()
		released, busy := l.held[name]
		if !busy {
			if l.held == nil {
				l.held = make(map[string]chan struct{})
			}
			l.held[name] = make(chan struct{})
			l.mu.Unlock()
			return nil
		}
		l.mu.Unlock()
		select {
		case <-released:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (l *metricNameLocks) unlock(names []string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, name := range names {
		close(l.held[name])
		delete(l.held, name)
	}
}

// metricSurplus remembers the units of each tenant that no listed metric
// accounts for. A unit is without its metric while its write is on the way,
// so a surplus counts as stale only when it was there metricSurplusAge ago
// and nothing was reserved since. Its zero value is ready.
type metricSurplus struct {
	mu   sync.Mutex
	seen map[string]surplusSeen
	now  func() time.Time // nil is time.Now
}

type surplusSeen struct {
	since time.Time
	units int64
}

// observe records that units of tenantID have no metric, and returns how many
// of them are stale.
func (m *metricSurplus) observe(tenantID string, units int64) int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if units <= 0 {
		delete(m.seen, tenantID)
		return 0
	}
	now := time.Now
	if m.now != nil {
		now = m.now
	}
	seen, ok := m.seen[tenantID]
	if !ok {
		seen = surplusSeen{since: now(), units: units}
	}
	seen.units = min(seen.units, units)
	if ok && now().Sub(seen.since) >= metricSurplusAge {
		delete(m.seen, tenantID)
		return seen.units
	}
	if m.seen == nil {
		m.seen = make(map[string]surplusSeen)
	}
	m.seen[tenantID] = seen
	return 0
}

// clear forgets tenantID's surplus.
func (m *metricSurplus) clear(tenantID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.seen, tenantID)
}

// commandCap is a configured shard cap as the command carries it: zero, no
// cap, for a non-positive n, and n clamped to the wire's uint32 range.
func commandCap(n int) uint32 {
	if n <= 0 {
		return 0
	}
	return uint32(min(uint64(n), math.MaxUint32))
}

// gatedCommandCap is the cap a command proposed to shardID carries: n as
// commandCap encodes it once featuregate.CommandCaps is active for the
// group, and zero, the encoding a binary from before the cap proposes,
// until then. Every replica enforces the cap its command carries, so a cap
// proposed while a replica that ignores it is still in the group would
// admit there what its peers refuse. A host that gates nothing (standalone,
// embedded) runs one binary and carries the cap at once.
func gatedCommandCap(host Host, shardID uint64, n int) uint32 {
	if n <= 0 {
		return 0
	}
	if gated, ok := host.(FeatureGatedHost); ok && !gated.FeatureEnabled(shardID, featuregate.CommandCaps) {
		return 0
	}
	return commandCap(n)
}

// Query retrieves data points for a metric within the given time range.
func (s *TimeSeriesService) Query(ctx context.Context, metric string, start, end time.Time, opts ...TSQueryOption) ([]DataPoint, error) {
	result, err := s.host.SyncRead(ctx, s.shardID, TSQueryRequest{
		Metric: metric,
		Start:  start,
		End:    end,
		Opts:   opts,
	})
	if err != nil {
		return nil, s.translateReadError(err)
	}

	points, ok := result.([]DataPoint)
	if !ok {
		return nil, &unexpectedResultTypeError{}
	}
	return points, nil
}

// QueryWithConsistency retrieves data points for a metric within the given
// time range using the specified read-consistency level.
func (s *TimeSeriesService) QueryWithConsistency(ctx context.Context, metric string, start, end time.Time, ropts consistency.ReadOptions, opts ...TSQueryOption) ([]DataPoint, error) {
	result, err := s.host.ReadWithConsistency(ctx, s.shardID, TSQueryRequest{
		Metric: metric,
		Start:  start,
		End:    end,
		Opts:   opts,
	}, ropts)
	if err != nil {
		return nil, s.translateReadError(err)
	}

	points, ok := result.([]DataPoint)
	if !ok {
		return nil, &unexpectedResultTypeError{}
	}
	return points, nil
}

// Aggregate computes an aggregation function over data points for a
// metric within the given time range, grouped by the specified interval.
func (s *TimeSeriesService) Aggregate(ctx context.Context, metric string, start, end time.Time, fn AggFunc, interval time.Duration) ([]AggResult, error) {
	result, err := s.host.SyncRead(ctx, s.shardID, TSAggregateRequest{
		Metric:   metric,
		Start:    start,
		End:      end,
		Func:     fn,
		Interval: interval,
	})
	if err != nil {
		return nil, s.translateReadError(err)
	}

	results, ok := result.([]AggResult)
	if !ok {
		return nil, &unexpectedResultTypeError{}
	}
	return results, nil
}

// AggregateWithConsistency computes an aggregation using the specified
// read-consistency level.
func (s *TimeSeriesService) AggregateWithConsistency(ctx context.Context, metric string, start, end time.Time, fn AggFunc, interval time.Duration, ropts consistency.ReadOptions) ([]AggResult, error) {
	result, err := s.host.ReadWithConsistency(ctx, s.shardID, TSAggregateRequest{
		Metric:   metric,
		Start:    start,
		End:      end,
		Func:     fn,
		Interval: interval,
	}, ropts)
	if err != nil {
		return nil, s.translateReadError(err)
	}

	results, ok := result.([]AggResult)
	if !ok {
		return nil, &unexpectedResultTypeError{}
	}
	return results, nil
}

// WritePoint stores a single validated data point through Raft consensus.
func (s *TimeSeriesService) WritePoint(ctx context.Context, point *DataPoint) error {
	cmd, encErr := protocol.EncodeTSWritePoint(point.Metric, point.Timestamp.UnixNano(), point.Value, point.Tags)
	if encErr != nil {
		return &EncodeRequestError{Err: encErr}
	}
	return s.proposeWrite(ctx, cmd, []string{point.Metric})
}

// QueryRich performs a rich query with filtering, aggregation,
// downsampling, and grouping through linearizable read.
func (s *TimeSeriesService) QueryRich(ctx context.Context, req *QueryRequest) (*QueryResult, error) {
	result, err := s.host.SyncRead(ctx, s.shardID, TSRichQueryRequest{
		Request: req,
	})
	if err != nil {
		return nil, s.translateReadError(err)
	}

	qr, ok := result.(*QueryResult)
	if !ok {
		return nil, &unexpectedResultTypeError{}
	}
	return qr, nil
}

// QueryRichWithConsistency performs a rich query using the specified
// read-consistency level.
func (s *TimeSeriesService) QueryRichWithConsistency(ctx context.Context, req *QueryRequest, ropts consistency.ReadOptions) (*QueryResult, error) {
	result, err := s.host.ReadWithConsistency(ctx, s.shardID, TSRichQueryRequest{
		Request: req,
	}, ropts)
	if err != nil {
		return nil, s.translateReadError(err)
	}

	qr, ok := result.(*QueryResult)
	if !ok {
		return nil, &unexpectedResultTypeError{}
	}
	return qr, nil
}

// DeleteSeries deletes data points matching the request criteria through
// Raft consensus. A delete without tags or a time range removes the metric's
// name from the shard's list and gives its unit of the tenant's ts_metrics
// limit back; any other delete leaves the name listed, and counted.
func (s *TimeSeriesService) DeleteSeries(ctx context.Context, req *DeleteRequest) error {
	var startNs, endNs int64
	if !req.StartTime.IsZero() {
		startNs = req.StartTime.UnixNano()
	}
	if !req.EndTime.IsZero() {
		endNs = req.EndTime.UnixNano()
	}
	cmd, encErr := protocol.EncodeTSDeleteSeries(req.Metric, startNs, endNs, req.Tags)
	if encErr != nil {
		return &EncodeRequestError{Err: encErr}
	}
	var held int64
	if q, _ := s.metered(ctx); q != nil && len(req.Tags) == 0 && startNs == 0 && endNs == 0 {
		unlock, err := s.names.lock(ctx, []string{req.Metric})
		if err != nil {
			return markNotStored(err)
		}
		defer unlock()
		// A lookup that fails does not stop the delete: the unit it would
		// give back is then one without a metric (reserveMetrics).
		if listed, lerr := s.metricListed(ctx, req.Metric); lerr == nil && listed {
			held = 1
		}
	}
	result, err := propose(ctx, s.host, s.shardID, cmd)
	if err != nil {
		return translateProposeError(err)
	}
	// Surface a state-machine-encoded application error (e.g. time-series
	// subsystem not configured, validation failure) that the SM placed in the
	// result payload instead of stalling consensus.
	if resultErr := checkResultError(result); resultErr != nil {
		return resultErr
	}
	s.releaseMetrics(ctx, held)
	return nil
}

// GetRetentionPolicy retrieves the retention policy for a metric through
// linearizable read.
func (s *TimeSeriesService) GetRetentionPolicy(metric string) (*RetentionPolicy, error) {
	result, err := s.host.SyncRead(context.Background(), s.shardID, TSGetRetentionRequest{
		Metric: metric,
	})
	if err != nil {
		return nil, s.translateReadError(err)
	}

	policy, ok := result.(*RetentionPolicy)
	if !ok {
		return nil, &unexpectedResultTypeError{}
	}
	return policy, nil
}

// SetRetentionPolicy sets the retention policy for a metric through
// Raft consensus.
func (s *TimeSeriesService) SetRetentionPolicy(ctx context.Context, metric string, policy *RetentionPolicy) error {
	cmd, encErr := protocol.EncodeTSSetRetention(
		metric,
		int64(policy.Duration),
		int64(policy.Resolution),
		byte(policy.Aggregation),
	)
	if encErr != nil {
		return &EncodeRequestError{Err: encErr}
	}
	if err := dataFeatureRequired(s.host, s.shardID, featuregate.TimeSeriesData); err != nil {
		return err
	}
	result, err := propose(ctx, s.host, s.shardID, cmd)
	if err != nil {
		return translateProposeError(err)
	}
	if resultErr := checkResultError(result); resultErr != nil {
		return resultErr
	}
	return nil
}

// checkTimeSeriesRetentionEnabled refuses with *feature.NotActiveError
// until every replica of this shard's group can apply
// protocol.OpTSApplyRetention: go-quicraft replays a group's committed log
// to catch up a new member, so an opcode applied under a narrower
// membership that already used it would be in that log for a replica
// admitted later that cannot apply it.
func (s *TimeSeriesService) checkTimeSeriesRetentionEnabled() error {
	gated, ok := s.host.(FeatureGatedHost)
	if ok && !gated.FeatureEnabled(s.shardID, featuregate.TimeSeriesRetention) {
		return &feature.NotActiveError{Feature: featuregate.TimeSeriesRetention, ShardID: s.shardID}
	}
	return nil
}

// ApplyRetention deletes points for metric older than cutoff through Raft
// consensus, so every replica deletes the identical set of points. Refused
// with *feature.NotActiveError until every replica of the group can
// apply protocol.OpTSApplyRetention (see checkTimeSeriesRetentionEnabled).
func (s *TimeSeriesService) ApplyRetention(ctx context.Context, metric string, cutoff time.Time) error {
	if err := s.checkTimeSeriesRetentionEnabled(); err != nil {
		return err
	}
	cmd, encErr := protocol.EncodeTSApplyRetention(metric, cutoff.UnixNano())
	if encErr != nil {
		return &EncodeRequestError{Err: encErr}
	}
	result, err := propose(ctx, s.host, s.shardID, cmd)
	if err != nil {
		return translateProposeError(err)
	}
	// Surface a state-machine-encoded application error (e.g. time-series
	// subsystem not configured) that the SM placed in the result payload
	// instead of stalling consensus.
	if resultErr := checkResultError(result); resultErr != nil {
		return resultErr
	}
	return nil
}

// ListMetrics returns metric names matching the optional prefix through
// linearizable read.
func (s *TimeSeriesService) ListMetrics(prefix string, limit int) ([]string, error) {
	result, err := s.host.SyncRead(context.Background(), s.shardID, TSListMetricsRequest{
		Prefix: prefix,
		Limit:  limit,
	})
	if err != nil {
		return nil, s.translateReadError(err)
	}

	metrics, ok := result.([]string)
	if !ok {
		return nil, &unexpectedResultTypeError{}
	}
	return metrics, nil
}

// ListMetricsWithConsistency returns metric names using the specified
// read-consistency level.
func (s *TimeSeriesService) ListMetricsWithConsistency(ctx context.Context, prefix string, limit int, ropts consistency.ReadOptions) ([]string, error) {
	result, err := s.host.ReadWithConsistency(ctx, s.shardID, TSListMetricsRequest{
		Prefix: prefix,
		Limit:  limit,
	}, ropts)
	if err != nil {
		return nil, s.translateReadError(err)
	}

	metrics, ok := result.([]string)
	if !ok {
		return nil, &unexpectedResultTypeError{}
	}
	return metrics, nil
}

// translateReadError converts QuicRaft read errors to service-level
// typed errors. A read the store refuses for its arguments (an empty metric,
// a zero timestamp, a reversed range, an unknown aggregation) is the same
// *CommandRejectedError a refused write is, so every transport answers it as
// an invalid argument; statemachine.RefusalKind decides both.
func (s *TimeSeriesService) translateReadError(err error) error {
	var nle *quicraft.NotLeaderError
	if errors.As(err, &nle) {
		return &NotLeaderError{
			ShardID:       nle.ShardID,
			LeaderID:      nle.LeaderID,
			LeaderAddress: nle.LeaderAddress,
		}
	}
	if statemachine.RefusalKind(err) == protocol.AppErrorInvalid {
		return &CommandRejectedError{Message: err.Error()}
	}
	return &ReadError{Err: err}
}
