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
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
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
}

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
	if err := dataFeatureRequired(s.host, s.shardID, featuregate.TimeSeriesData); err != nil {
		return err
	}
	// The shard's metric cap travels in the command and the apply path
	// decides it against the replicated metric set (go-qrdb#1088).
	cmd = protocol.AppendTSMetricCap(cmd, gatedCommandCap(s.host, s.shardID, s.maxMetrics), s.compoundKeysEnabled())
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
	return nil
}

// WriteBatch stores multiple time-series data points atomically through
// Raft consensus. Like every write of time-series data, it is refused until
// featuregate.TimeSeriesData is recorded or active (dataFeatureRequired).
func (s *TimeSeriesService) WriteBatch(ctx context.Context, points []DataPoint) error {
	params := make([]protocol.TSWriteParams, len(points))
	for i, p := range points {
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
	if err := dataFeatureRequired(s.host, s.shardID, featuregate.TimeSeriesData); err != nil {
		return err
	}
	// The shard's metric cap travels in the command and the apply path
	// decides it against the replicated metric set (go-qrdb#1088).
	cmd = protocol.AppendTSMetricCap(cmd, gatedCommandCap(s.host, s.shardID, s.maxMetrics), s.compoundKeysEnabled())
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
	return nil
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

// timeSeriesCompoundKeys is the cluster feature that lets a write, delete or
// retention command carry the compound-keys marker. pkg/cluster/featuregate
// declares and advertises it under the same name.
const timeSeriesCompoundKeys feature.Feature = "timeseries-compound-keys"

// compoundKeysEnabled reports whether a write, delete or retention command
// proposed to this shard carries the compound-keys marker: once every replica
// of the group applies the marker, and not before, because a replica from
// before it would refuse the write or delete other points than its peers. A
// host that gates nothing (standalone, embedded) runs one binary and marks at
// once. A read carries no choice of keys: this is the view of one node, and
// the shard's own state decides (timeseries.SelectKeys).
func (s *TimeSeriesService) compoundKeysEnabled() bool {
	gated, ok := s.host.(FeatureGatedHost)
	return !ok || gated.FeatureEnabled(s.shardID, timeSeriesCompoundKeys)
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
	if err := dataFeatureRequired(s.host, s.shardID, featuregate.TimeSeriesData); err != nil {
		return err
	}
	// The shard's metric cap travels in the command and the apply path
	// decides it against the replicated metric set (go-qrdb#1088).
	cmd = protocol.AppendTSMetricCap(cmd, gatedCommandCap(s.host, s.shardID, s.maxMetrics), s.compoundKeysEnabled())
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
	return nil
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
// Raft consensus. Both bounds are included, and a zero time is no bound; the
// first nanosecond of 1970 is a bound like any other. A request no replica
// would accept, such as a reversed range, is refused before it is proposed,
// and one whose range holds no time a point can have is not proposed either:
// there is nothing to delete.
func (s *TimeSeriesService) DeleteSeries(ctx context.Context, req *DeleteRequest) error {
	if err := req.Validate(); err != nil {
		return &EncodeRequestError{Err: err}
	}
	if outsidePointTimes(req) {
		return nil
	}
	compoundKeys, err := s.selectKeys()
	if err != nil {
		return err
	}
	startNs, endNs, err := s.deleteBounds(req, compoundKeys)
	if err != nil {
		return err
	}
	cmd, encErr := protocol.EncodeTSDeleteSeries(req.Metric, startNs, endNs, req.Tags, compoundKeys)
	if encErr != nil {
		return &EncodeRequestError{Err: encErr}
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
	return nil
}

// selectKeys reports whether a delete or a retention carries the compound-keys
// marker. The first marked command stores the layout record, which a release
// without time series cannot keep, so a marked one needs the data feature too,
// like a write.
func (s *TimeSeriesService) selectKeys() (bool, error) {
	if !s.compoundKeysEnabled() {
		return false, nil
	}
	return true, dataFeatureRequired(s.host, s.shardID, featuregate.TimeSeriesData)
}

// deleteBounds returns the two bounds of req as its command carries them. A
// marked command names every bound: a missing one is the smallest or largest
// timestamp. In an unmarked command, 0 stands for a missing bound, and what a
// missing bound means is the store's choice. So until the feature is active a
// start or an end of exactly 0 is refused, and so is every other range the
// previous keys cannot hold (previousKeysHold). A delete without an end is
// refused as well: a replica that applies it ends it by its own clock, and
// two replicas would keep different points.
func (s *TimeSeriesService) deleteBounds(req *DeleteRequest, compoundKeys bool) (startNs, endNs int64, err error) {
	if compoundKeys {
		startNs, endNs = math.MinInt64, math.MaxInt64
	}
	if !req.StartTime.IsZero() {
		startNs = clampedUnixNano(req.StartTime)
	}
	if !req.EndTime.IsZero() {
		endNs = clampedUnixNano(req.EndTime)
	}
	if !compoundKeys && !previousKeysHold(req, startNs, endNs) {
		return 0, 0, &feature.NotActiveError{Feature: timeSeriesCompoundKeys, ShardID: s.shardID}
	}
	return startNs, endNs, nil
}

// outsidePointTimes reports whether the range of req lies whole before or
// after every timestamp a point can have. Its command would carry the nearest
// timestamp for both bounds, and a point can have that one.
func outsidePointTimes(req *DeleteRequest) bool {
	return (!req.EndTime.IsZero() && req.EndTime.Before(time.Unix(0, math.MinInt64))) ||
		req.StartTime.After(time.Unix(0, math.MaxInt64))
}

// previousKeysHold reports whether an unmarked delete of req, from startNs to
// endNs, removes the points of that range and no others on every replica. The
// previous keys hold a timestamp as an unsigned number, which puts every time
// before 1970 after every later one, and the scan ends at the timestamp after
// endNs. So a range must have an end, and lie on one side of 1970 together
// with the timestamp after it. A bound of exactly 0 is a missing one to the
// store.
func previousKeysHold(req *DeleteRequest, startNs, endNs int64) bool {
	switch {
	case req.EndTime.IsZero():
		return false
	case startNs < 0:
		return endNs < -1
	case startNs == 0 && !req.StartTime.IsZero():
		return false
	default:
		return endNs > 0
	}
}

// clampedUnixNano returns t in nanoseconds, or the nearest timestamp a point
// can have when t lies outside their range.
func clampedUnixNano(t time.Time) int64 {
	switch {
	case t.Before(time.Unix(0, math.MinInt64)):
		return math.MinInt64
	case t.After(time.Unix(0, math.MaxInt64)):
		return math.MaxInt64
	default:
		return t.UnixNano()
	}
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
// A cutoff in 1970's first nanosecond or before it is refused the same way
// until the compound keys are in use: the previous keys put a time before 1970
// after every later one, so the sweep would either leave the points before
// 1970 or delete every point since. A cutoff past the last timestamp a point
// can have is refused with *RetentionCutoffError: the command cannot carry it,
// and the last timestamp itself would keep the point that has it.
func (s *TimeSeriesService) ApplyRetention(ctx context.Context, metric string, cutoff time.Time) error {
	if err := s.checkTimeSeriesRetentionEnabled(); err != nil {
		return err
	}
	if metric == "" {
		return &EncodeRequestError{Err: &timeseries.InvalidMetricError{}}
	}
	if cutoff.After(time.Unix(0, math.MaxInt64)) {
		return &EncodeRequestError{Err: &RetentionCutoffError{Cutoff: cutoff}}
	}
	compoundKeys, err := s.selectKeys()
	if err != nil {
		return err
	}
	cutoffNs := clampedUnixNano(cutoff)
	if cutoffNs <= 0 && !compoundKeys {
		return &feature.NotActiveError{Feature: timeSeriesCompoundKeys, ShardID: s.shardID}
	}
	cmd, encErr := protocol.EncodeTSApplyRetention(metric, cutoffNs, compoundKeys)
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
