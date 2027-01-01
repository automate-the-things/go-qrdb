// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package unix

import (
	"context"
	"sync"
	"testing"
	"time"

	unixserver "github.com/jeremyhahn/go-qrdb/pkg/api/unix"
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// readRecorder keeps the read options each service method last saw.
type readRecorder struct {
	mu  sync.Mutex
	got map[string]consistency.ReadOptions
}

func (r *readRecorder) record(method string, ropts consistency.ReadOptions) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.got == nil {
		r.got = make(map[string]consistency.ReadOptions)
	}
	r.got[method] = ropts
}

func (r *readRecorder) seen(method string) (consistency.ReadOptions, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	ropts, ok := r.got[method]
	return ropts, ok
}

// recordingKVService is the KV mock with its consistency reads recorded.
type recordingKVService struct {
	*mockKVService
	rec *readRecorder
}

func (m *recordingKVService) GetWithConsistency(ctx context.Context, key string, ropts consistency.ReadOptions) ([]byte, error) {
	m.rec.record("Get", ropts)
	return m.mockKVService.GetWithConsistency(ctx, key, ropts)
}

func (m *recordingKVService) ListWithConsistency(ctx context.Context, prefix string, ropts consistency.ReadOptions) ([]string, error) {
	m.rec.record("List", ropts)
	return m.mockKVService.ListWithConsistency(ctx, prefix, ropts)
}

func (m *recordingKVService) ScanWithConsistency(ctx context.Context, prefix string, ropts consistency.ReadOptions) (map[string][]byte, error) {
	m.rec.record("Scan", ropts)
	return m.mockKVService.ScanWithConsistency(ctx, prefix, ropts)
}

// recordingMVCCSvc is the MVCC mock with its consistency reads recorded.
type recordingMVCCSvc struct {
	*mockMVCCSvc
	rec *readRecorder
}

func (m *recordingMVCCSvc) GetRevisionWithConsistency(ctx context.Context, key string, ropts consistency.ReadOptions) (*kv.KeyValue, error) {
	m.rec.record("GetRevision", ropts)
	return m.mockMVCCSvc.GetRevisionWithConsistency(ctx, key, ropts)
}

func (m *recordingMVCCSvc) GetAtRevisionWithConsistency(ctx context.Context, key string, revision int64, ropts consistency.ReadOptions) (*kv.KeyValue, error) {
	m.rec.record("GetAtRevision", ropts)
	return m.mockMVCCSvc.GetAtRevisionWithConsistency(ctx, key, revision, ropts)
}

func (m *recordingMVCCSvc) RangeWithConsistency(ctx context.Context, start, end []byte, ropts consistency.ReadOptions, opts ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
	m.rec.record("Range", ropts)
	return m.mockMVCCSvc.RangeWithConsistency(ctx, start, end, ropts, opts...)
}

// recordingTimeSeriesSvc is the time-series mock with its consistency reads
// recorded.
type recordingTimeSeriesSvc struct {
	*mockTimeSeriesSvc
	rec *readRecorder
}

func (m *recordingTimeSeriesSvc) QueryWithConsistency(ctx context.Context, metric string, start, end time.Time, ropts consistency.ReadOptions, opts ...timeseries.TSQueryOption) ([]timeseries.DataPoint, error) {
	m.rec.record("TSQuery", ropts)
	return m.mockTimeSeriesSvc.QueryWithConsistency(ctx, metric, start, end, ropts, opts...)
}

func (m *recordingTimeSeriesSvc) AggregateWithConsistency(ctx context.Context, metric string, start, end time.Time, fn timeseries.AggFunc, interval time.Duration, ropts consistency.ReadOptions) ([]timeseries.AggResult, error) {
	m.rec.record("TSAggregate", ropts)
	return m.mockTimeSeriesSvc.AggregateWithConsistency(ctx, metric, start, end, fn, interval, ropts)
}

func (m *recordingTimeSeriesSvc) QueryRichWithConsistency(ctx context.Context, req *timeseries.QueryRequest, ropts consistency.ReadOptions) (*timeseries.QueryResult, error) {
	m.rec.record("TSRichQuery", ropts)
	return m.mockTimeSeriesSvc.QueryRichWithConsistency(ctx, req, ropts)
}

func (m *recordingTimeSeriesSvc) ListMetricsWithConsistency(ctx context.Context, prefix string, limit int, ropts consistency.ReadOptions) ([]string, error) {
	m.rec.record("TSListMetrics", ropts)
	return m.mockTimeSeriesSvc.ListMetricsWithConsistency(ctx, prefix, limit, ropts)
}

// TestUnixRT_FollowerRead_EveryReadReachesTheService: a follower read on each
// read RPC reaches the service as consistency.FollowerRead, not the default
// read.
func TestUnixRT_FollowerRead_EveryReadReachesTheService(t *testing.T) {
	rec := &readRecorder{}
	kvSvc := &recordingKVService{mockKVService: newMockKVService(), rec: rec}
	_ = kvSvc.Put(context.Background(), "k", []byte("v"))
	tr, cleanup := startAuthServer(t,
		unixserver.WithKVService(kvSvc),
		unixserver.WithMVCC(&recordingMVCCSvc{mockMVCCSvc: newMockMVCCSvc(), rec: rec}),
		unixserver.WithTimeSeries(&recordingTimeSeriesSvc{mockTimeSeriesSvc: &mockTimeSeriesSvc{}, rec: rec}),
	)
	t.Cleanup(cleanup)

	follower := transport.WithConsistency(transport.ConsistencyFollower)
	now := time.Now()
	start, end := now.Add(-time.Hour).UnixNano(), now.UnixNano()
	const followerRead = "follower_read"

	for _, tc := range []struct {
		method string
		call   func(ctx context.Context) error
	}{
		{"Get", func(ctx context.Context) error { _, err := tr.Get(ctx, "k", follower); return err }},
		{"List", func(ctx context.Context) error { _, err := tr.List(ctx, "", follower); return err }},
		{"Scan", func(ctx context.Context) error { _, err := tr.Scan(ctx, "", follower); return err }},
		{"GetRevision", func(ctx context.Context) error { _, err := tr.GetRevision(ctx, "k", follower); return err }},
		{"GetAtRevision", func(ctx context.Context) error { _, err := tr.GetAtRevision(ctx, "k", 3, follower); return err }},
		{"Range", func(ctx context.Context) error {
			_, err := tr.Range(ctx, []byte("a"), []byte("z"), transport.RangeOptions{Limit: 10}, follower)
			return err
		}},
		{"TSQuery", func(ctx context.Context) error {
			_, err := tr.TSQuery(ctx, &transport.TSQueryRequest{Metric: "cpu", StartNs: start, EndNs: end, Consistency: followerRead})
			return err
		}},
		{"TSAggregate", func(ctx context.Context) error {
			_, err := tr.TSAggregate(ctx, &transport.TSAggregateRequest{Metric: "cpu", StartNs: start, EndNs: end,
				Function: transport.AggAvg, IntervalNs: int64(time.Minute), Consistency: followerRead})
			return err
		}},
		{"TSRichQuery", func(ctx context.Context) error {
			_, err := tr.TSRichQuery(ctx, &transport.TSRichQueryRequest{Metric: "cpu", StartNs: start, EndNs: end, Consistency: followerRead})
			return err
		}},
		{"TSListMetrics", func(ctx context.Context) error {
			_, err := tr.TSListMetrics(ctx, &transport.TSListMetricsRequest{Prefix: "cpu", Consistency: followerRead})
			return err
		}},
	} {
		t.Run(tc.method, func(t *testing.T) {
			if err := tc.call(context.Background()); err != nil {
				t.Fatalf("%s (follower read): %v", tc.method, err)
			}
			got, ok := rec.seen(tc.method)
			if !ok {
				t.Fatalf("%s never reached the service's consistency read", tc.method)
			}
			if got.Consistency != consistency.FollowerRead {
				t.Fatalf("%s: service read options = %+v; want FollowerRead", tc.method, got)
			}
		})
	}
}
