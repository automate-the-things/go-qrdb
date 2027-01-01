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

package grpc

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	googlegrpc "google.golang.org/grpc"

	grpcpkg "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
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

// recordingMVCCServicer is the MVCC fake with its consistency reads recorded.
type recordingMVCCServicer struct {
	*fakeMVCCServicer
	rec *readRecorder
}

func (f *recordingMVCCServicer) GetRevisionWithConsistency(ctx context.Context, key string, ropts consistency.ReadOptions) (*kv.KeyValue, error) {
	f.rec.record("GetRevision", ropts)
	return f.fakeMVCCServicer.GetRevisionWithConsistency(ctx, key, ropts)
}

func (f *recordingMVCCServicer) GetAtRevisionWithConsistency(ctx context.Context, key string, revision int64, ropts consistency.ReadOptions) (*kv.KeyValue, error) {
	f.rec.record("GetAtRevision", ropts)
	return f.fakeMVCCServicer.GetAtRevisionWithConsistency(ctx, key, revision, ropts)
}

func (f *recordingMVCCServicer) RangeWithConsistency(ctx context.Context, start, end []byte, ropts consistency.ReadOptions, opts ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
	f.rec.record("Range", ropts)
	return f.fakeMVCCServicer.RangeWithConsistency(ctx, start, end, ropts, opts...)
}

// recordingTSService is the time-series mock with its consistency reads
// recorded.
type recordingTSService struct {
	*mockTSService
	rec *readRecorder
}

func (m *recordingTSService) QueryWithConsistency(ctx context.Context, metric string, start, end time.Time, ropts consistency.ReadOptions, opts ...timeseries.TSQueryOption) ([]timeseries.DataPoint, error) {
	m.rec.record("TSQuery", ropts)
	return m.mockTSService.QueryWithConsistency(ctx, metric, start, end, ropts, opts...)
}

func (m *recordingTSService) AggregateWithConsistency(ctx context.Context, metric string, start, end time.Time, fn timeseries.AggFunc, interval time.Duration, ropts consistency.ReadOptions) ([]timeseries.AggResult, error) {
	m.rec.record("TSAggregate", ropts)
	return m.mockTSService.AggregateWithConsistency(ctx, metric, start, end, fn, interval, ropts)
}

func (m *recordingTSService) QueryRichWithConsistency(ctx context.Context, req *timeseries.QueryRequest, ropts consistency.ReadOptions) (*timeseries.QueryResult, error) {
	m.rec.record("TSRichQuery", ropts)
	return m.mockTSService.QueryRichWithConsistency(ctx, req, ropts)
}

func (m *recordingTSService) ListMetricsWithConsistency(ctx context.Context, prefix string, limit int, ropts consistency.ReadOptions) ([]string, error) {
	m.rec.record("TSListMetrics", ropts)
	return m.mockTSService.ListMetricsWithConsistency(ctx, prefix, limit, ropts)
}

// TestFollowerRead_EveryReadReachesTheService: a follower read on each read
// RPC reaches the service as consistency.FollowerRead, not the default read.
func TestFollowerRead_EveryReadReachesTheService(t *testing.T) {
	rec := &readRecorder{}

	kvSvc := &recordingKVService{mockKVService: newMockKVService(), rec: rec}
	_ = kvSvc.Put(context.Background(), "k", []byte("v"))
	mvccSvc := &recordingMVCCServicer{fakeMVCCServicer: &fakeMVCCServicer{mockKVService: kvSvc.mockKVService}, rec: rec}
	srv := googlegrpc.NewServer()
	grpcpkg.RegisterService(srv, kvSvc, newMockAdminService(), grpcpkg.WithRegisterMVCC(mvccSvc))
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	tr, cleanup := connectMVCCTransport(t, lis.Addr().String())
	t.Cleanup(cleanup)

	tsMock := newMockTSService()
	tsMock.richQueryResult = &timeseries.QueryResult{Metric: "cpu", Points: []*timeseries.DataPoint{}}
	tsTr, tsCleanup := connectTSTransport(t, &recordingTSService{mockTSService: tsMock, rec: rec})
	t.Cleanup(tsCleanup)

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
			_, err := tsTr.TSQuery(ctx, &transport.TSQueryRequest{Metric: "cpu", StartNs: start, EndNs: end, Consistency: followerRead})
			return err
		}},
		{"TSAggregate", func(ctx context.Context) error {
			_, err := tsTr.TSAggregate(ctx, &transport.TSAggregateRequest{Metric: "cpu", StartNs: start, EndNs: end,
				Function: transport.AggAvg, IntervalNs: int64(time.Minute), Consistency: followerRead})
			return err
		}},
		{"TSRichQuery", func(ctx context.Context) error {
			_, err := tsTr.TSRichQuery(ctx, &transport.TSRichQueryRequest{Metric: "cpu", StartNs: start, EndNs: end, Consistency: followerRead})
			return err
		}},
		{"TSListMetrics", func(ctx context.Context) error {
			_, err := tsTr.TSListMetrics(ctx, &transport.TSListMetricsRequest{Prefix: "cpu", Consistency: followerRead})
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
