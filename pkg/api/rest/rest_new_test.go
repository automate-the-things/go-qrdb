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

package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// ---------------------------------------------------------------------------
// Mock: MVCCKVServicer
// ---------------------------------------------------------------------------

type mockMVCCService struct {
	mockKVService
	putWithLeaseFn    func(ctx context.Context, key string, value []byte, leaseID int64) (*kv.KeyValue, error)
	getRevisionFn     func(ctx context.Context, key string) (*kv.KeyValue, error)
	getAtRevisionFn   func(ctx context.Context, key string, revision int64) (*kv.KeyValue, error)
	rangeFn           func(ctx context.Context, start, end []byte, opts ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error)
	rangeRevision     int64
	compactFn         func(ctx context.Context, revision int64) error
	currentRevisionFn func(ctx context.Context) (int64, error)
	restoreFn         func(ctx context.Context, req *service.RestoreRevisionRequest) (*service.RestoreRevisionResult, error)
}

func (m *mockMVCCService) PutWithLease(ctx context.Context, key string, value []byte, leaseID int64) (*kv.KeyValue, error) {
	if m.putWithLeaseFn != nil {
		return m.putWithLeaseFn(ctx, key, value, leaseID)
	}
	return nil, nil
}

func (m *mockMVCCService) GetRevision(ctx context.Context, key string) (*kv.KeyValue, error) {
	if m.getRevisionFn != nil {
		return m.getRevisionFn(ctx, key)
	}
	return nil, nil
}

func (m *mockMVCCService) GetAtRevision(ctx context.Context, key string, revision int64) (*kv.KeyValue, error) {
	if m.getAtRevisionFn != nil {
		return m.getAtRevisionFn(ctx, key, revision)
	}
	return nil, nil
}

func (m *mockMVCCService) Range(ctx context.Context, start, end []byte, opts ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
	if m.rangeFn != nil {
		return m.rangeFn(ctx, start, end, opts...)
	}
	return nil, 0, m.rangeRevision, nil
}

func (m *mockMVCCService) Compact(ctx context.Context, revision int64) error {
	if m.compactFn != nil {
		return m.compactFn(ctx, revision)
	}
	return nil
}

func (m *mockMVCCService) CurrentRevision(ctx context.Context) (int64, error) {
	if m.currentRevisionFn != nil {
		return m.currentRevisionFn(ctx)
	}
	return 0, nil
}

func (m *mockMVCCService) GetAtRevisionWithConsistency(_ context.Context, _ string, _ int64, _ consistency.ReadOptions) (*kv.KeyValue, error) {
	return nil, nil
}

func (m *mockMVCCService) GetRevisionWithConsistency(_ context.Context, _ string, _ consistency.ReadOptions) (*kv.KeyValue, error) {
	return nil, nil
}

func (m *mockMVCCService) PutWithLeaseAndMode(_ context.Context, _ string, _ []byte, _ int64, _ writemode.Mode) (*kv.KeyValue, error) {
	return nil, nil
}

func (m *mockMVCCService) RangeWithConsistency(_ context.Context, _, _ []byte, _ consistency.ReadOptions, _ ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
	return nil, 0, m.rangeRevision, nil
}

// ---------------------------------------------------------------------------
// Mock: TransactionServicer
// ---------------------------------------------------------------------------

type mockTransactionService struct {
	executeFn func(ctx context.Context, compares []service.Compare, successOps, failureOps []service.Op) (*service.TransactionResponse, error)
}

func (m *mockTransactionService) Execute(ctx context.Context, compares []service.Compare, successOps, failureOps []service.Op) (*service.TransactionResponse, error) {
	if m.executeFn != nil {
		return m.executeFn(ctx, compares, successOps, failureOps)
	}
	return nil, nil
}

func (m *mockTransactionService) ExecuteEntity(_ context.Context, _ *service.TransactionEntityRequest) (*service.TransactionEntityResponse, error) {
	return nil, nil
}

func (m *mockTransactionService) ExecuteWithMode(_ context.Context, _ []service.Compare, _, _ []service.Op, _ writemode.Mode) (*service.TransactionResponse, error) {
	return nil, nil
}

// ---------------------------------------------------------------------------
// Mock: BatchServicer
// ---------------------------------------------------------------------------

type mockBatchService struct {
	executeFn      func(ctx context.Context, ops []service.Op) ([]service.OpResponse, error)
	importFn       func(ctx context.Context, file io.Reader, opts service.ImportOptions) (*service.ImportResult, error)
	importBeginFn  func(ctx context.Context, opts service.ImportOptions) (string, error)
	importAppendFn func(ctx context.Context, sessionID string, seq uint64, chunk []byte) error
	importCommitFn func(ctx context.Context, sessionID string) (*service.ImportResult, error)
	importAbortFn  func(ctx context.Context, sessionID string) error
	revision       int64 // the batch revision Execute reports
}

func (m *mockBatchService) Execute(ctx context.Context, ops []service.Op) (*service.BatchResponse, error) {
	var resp []service.OpResponse
	if m.executeFn != nil {
		var err error
		if resp, err = m.executeFn(ctx, ops); err != nil {
			return nil, err
		}
	}
	return &service.BatchResponse{Revision: m.revision, Responses: resp}, nil
}

func (m *mockBatchService) ExecuteEntity(_ context.Context, _ *service.BatchEntityRequest) (*service.BatchEntityResponse, error) {
	return nil, nil
}

func (m *mockBatchService) Import(ctx context.Context, file io.Reader, opts service.ImportOptions) (*service.ImportResult, error) {
	if m.importFn != nil {
		return m.importFn(ctx, file, opts)
	}
	return nil, nil
}

func (m *mockBatchService) ImportBegin(ctx context.Context, opts service.ImportOptions) (string, error) {
	if m.importBeginFn != nil {
		return m.importBeginFn(ctx, opts)
	}
	return "", nil
}

func (m *mockBatchService) ImportAppend(ctx context.Context, sessionID string, seq uint64, chunk []byte) error {
	if m.importAppendFn != nil {
		return m.importAppendFn(ctx, sessionID, seq, chunk)
	}
	return nil
}

func (m *mockBatchService) ImportCommit(ctx context.Context, sessionID string) (*service.ImportResult, error) {
	if m.importCommitFn != nil {
		return m.importCommitFn(ctx, sessionID)
	}
	return nil, nil
}

func (m *mockBatchService) ImportAbort(ctx context.Context, sessionID string) error {
	if m.importAbortFn != nil {
		return m.importAbortFn(ctx, sessionID)
	}
	return nil
}

func (m *mockBatchService) ExecuteWithMode(_ context.Context, _ []service.Op, _ writemode.Mode) (*service.BatchResponse, error) {
	return nil, nil
}

// ---------------------------------------------------------------------------
// Mock: WatchServicer
// ---------------------------------------------------------------------------

type mockWatchService struct {
	watchFn       func(ctx context.Context, key string, opts ...watch.WatchOption) (watch.Watcher, error)
	watchPrefixFn func(ctx context.Context, prefix string, opts ...watch.WatchOption) (watch.Watcher, error)
}

func (m *mockWatchService) Watch(ctx context.Context, key string, opts ...watch.WatchOption) (watch.Watcher, error) {
	if m.watchFn != nil {
		return m.watchFn(ctx, key, opts...)
	}
	return nil, nil
}

func (m *mockWatchService) WatchPrefix(ctx context.Context, prefix string, opts ...watch.WatchOption) (watch.Watcher, error) {
	if m.watchPrefixFn != nil {
		return m.watchPrefixFn(ctx, prefix, opts...)
	}
	return nil, nil
}

func (m *mockWatchService) WatchEntity(_ context.Context, _ *service.WatchEntityRequest) (<-chan service.WatchEntityEvent, error) {
	return nil, nil
}

func (m *mockWatchService) WatchEntityType(_ context.Context, _ *service.WatchEntityTypeRequest) (<-chan service.WatchEntityEvent, error) {
	return nil, nil
}

// mockWatcher implements watch.Watcher for testing.
type mockWatcher struct {
	eventsCh chan watch.WatchResponse
	id       int64
	closeErr error
	watchErr error
}

func (w *mockWatcher) Events() <-chan watch.WatchResponse { return w.eventsCh }
func (w *mockWatcher) WatchID() int64                     { return w.id }
func (w *mockWatcher) Close() error                       { return w.closeErr }
func (w *mockWatcher) Err() error                         { return w.watchErr }

// ---------------------------------------------------------------------------
// Mock: LeaseServicer
// ---------------------------------------------------------------------------

type mockLeaseService struct {
	grantFn      func(ctx context.Context, ttl int64) (*lease.Lease, error)
	revokeFn     func(ctx context.Context, leaseID int64) error
	keepAliveFn  func(ctx context.Context, leaseID int64) (*lease.Lease, error)
	timeToLiveFn func(ctx context.Context, leaseID int64) (*lease.Lease, error)
	leasesFn     func(ctx context.Context) ([]*lease.Lease, error)
}

func (m *mockLeaseService) Grant(ctx context.Context, ttl int64) (*lease.Lease, error) {
	if m.grantFn != nil {
		return m.grantFn(ctx, ttl)
	}
	return nil, nil
}

func (m *mockLeaseService) Revoke(ctx context.Context, leaseID int64) error {
	if m.revokeFn != nil {
		return m.revokeFn(ctx, leaseID)
	}
	return nil
}

func (m *mockLeaseService) KeepAlive(ctx context.Context, leaseID int64) (*lease.Lease, error) {
	if m.keepAliveFn != nil {
		return m.keepAliveFn(ctx, leaseID)
	}
	return nil, nil
}

func (m *mockLeaseService) TimeToLive(ctx context.Context, leaseID int64) (*lease.Lease, error) {
	if m.timeToLiveFn != nil {
		return m.timeToLiveFn(ctx, leaseID)
	}
	return nil, nil
}

func (m *mockLeaseService) Leases(ctx context.Context) ([]*lease.Lease, error) {
	if m.leasesFn != nil {
		return m.leasesFn(ctx)
	}
	return nil, nil
}

// ---------------------------------------------------------------------------
// Mock: IndexServicer
// ---------------------------------------------------------------------------

type mockIndexService struct {
	createIndexFn func(ctx context.Context, name, fieldName string, config index.IndexConfig) error
	dropIndexFn   func(ctx context.Context, name string) error
	queryFn       func(ctx context.Context, indexName string, value []byte) ([][]byte, error)
	scanFn        func(ctx context.Context, indexName string, start, end []byte) (map[string][][]byte, error)
	listIndexesFn func(ctx context.Context) ([]string, error)
}

func (m *mockIndexService) CreateIndex(ctx context.Context, name, fieldName string, config index.IndexConfig) error {
	if m.createIndexFn != nil {
		return m.createIndexFn(ctx, name, fieldName, config)
	}
	return nil
}

func (m *mockIndexService) DropIndex(ctx context.Context, name string) error {
	if m.dropIndexFn != nil {
		return m.dropIndexFn(ctx, name)
	}
	return nil
}

// DropOwnedIndex answers as DropIndex does: this double records no
// ownership, and no test that uses it exercises an owner-checked drop.
func (m *mockIndexService) DropOwnedIndex(ctx context.Context, name, _ string) error {
	return m.DropIndex(ctx, name)
}

func (m *mockIndexService) Query(ctx context.Context, indexName string, value []byte) ([][]byte, error) {
	if m.queryFn != nil {
		return m.queryFn(ctx, indexName, value)
	}
	return nil, nil
}

func (m *mockIndexService) Scan(ctx context.Context, indexName string, start, end []byte) (map[string][][]byte, error) {
	if m.scanFn != nil {
		return m.scanFn(ctx, indexName, start, end)
	}
	return nil, nil
}

func (m *mockIndexService) Page(_ context.Context, req index.IndexPageRequest) (*index.Page, error) {
	return nil, &index.PageUnsupportedError{IndexName: req.IndexName}
}

func (m *mockIndexService) ListIndexes(ctx context.Context) ([]string, error) {
	if m.listIndexesFn != nil {
		return m.listIndexesFn(ctx)
	}
	return nil, nil
}

// ---------------------------------------------------------------------------
// Mock: TimeSeriesServicer
// ---------------------------------------------------------------------------

type mockTimeSeriesService struct {
	writeFn                      func(ctx context.Context, metric string, value float64, timestamp time.Time, tags map[string]string) error
	writeBatchFn                 func(ctx context.Context, points []timeseries.DataPoint) error
	queryFn                      func(ctx context.Context, metric string, start, end time.Time, opts ...timeseries.TSQueryOption) ([]timeseries.DataPoint, error)
	queryWithConsistencyFn       func(ctx context.Context, metric string, start, end time.Time, ropts consistency.ReadOptions, opts ...timeseries.TSQueryOption) ([]timeseries.DataPoint, error)
	aggregateFn                  func(ctx context.Context, metric string, start, end time.Time, fn timeseries.AggFunc, interval time.Duration) ([]timeseries.AggResult, error)
	aggregateWithConsistencyFn   func(ctx context.Context, metric string, start, end time.Time, fn timeseries.AggFunc, interval time.Duration, ropts consistency.ReadOptions) ([]timeseries.AggResult, error)
	listMetricsWithConsistencyFn func(ctx context.Context, prefix string, limit int, ropts consistency.ReadOptions) ([]string, error)
	queryRichWithConsistencyFn   func(ctx context.Context, req *timeseries.QueryRequest, ropts consistency.ReadOptions) (*timeseries.QueryResult, error)
}

func (m *mockTimeSeriesService) Write(ctx context.Context, metric string, value float64, timestamp time.Time, tags map[string]string) error {
	if m.writeFn != nil {
		return m.writeFn(ctx, metric, value, timestamp, tags)
	}
	return nil
}

func (m *mockTimeSeriesService) WriteBatch(ctx context.Context, points []timeseries.DataPoint) error {
	if m.writeBatchFn != nil {
		return m.writeBatchFn(ctx, points)
	}
	return nil
}

func (m *mockTimeSeriesService) Query(ctx context.Context, metric string, start, end time.Time, opts ...timeseries.TSQueryOption) ([]timeseries.DataPoint, error) {
	if m.queryFn != nil {
		return m.queryFn(ctx, metric, start, end, opts...)
	}
	return nil, nil
}

func (m *mockTimeSeriesService) QueryWithConsistency(ctx context.Context, metric string, start, end time.Time, ropts consistency.ReadOptions, opts ...timeseries.TSQueryOption) ([]timeseries.DataPoint, error) {
	if m.queryWithConsistencyFn != nil {
		return m.queryWithConsistencyFn(ctx, metric, start, end, ropts, opts...)
	}
	return m.Query(ctx, metric, start, end, opts...)
}

func (m *mockTimeSeriesService) Aggregate(ctx context.Context, metric string, start, end time.Time, fn timeseries.AggFunc, interval time.Duration) ([]timeseries.AggResult, error) {
	if m.aggregateFn != nil {
		return m.aggregateFn(ctx, metric, start, end, fn, interval)
	}
	return nil, nil
}

func (m *mockTimeSeriesService) AggregateWithConsistency(ctx context.Context, metric string, start, end time.Time, fn timeseries.AggFunc, interval time.Duration, ropts consistency.ReadOptions) ([]timeseries.AggResult, error) {
	if m.aggregateWithConsistencyFn != nil {
		return m.aggregateWithConsistencyFn(ctx, metric, start, end, fn, interval, ropts)
	}
	return m.Aggregate(ctx, metric, start, end, fn, interval)
}

func (m *mockTimeSeriesService) DeleteSeries(_ context.Context, _ *timeseries.DeleteRequest) error {
	return nil
}

func (m *mockTimeSeriesService) WritePoint(_ context.Context, _ *timeseries.DataPoint) error {
	return nil
}

func (m *mockTimeSeriesService) QueryRich(ctx context.Context, req *timeseries.QueryRequest) (*timeseries.QueryResult, error) {
	return nil, nil
}

func (m *mockTimeSeriesService) QueryRichWithConsistency(ctx context.Context, req *timeseries.QueryRequest, ropts consistency.ReadOptions) (*timeseries.QueryResult, error) {
	if m.queryRichWithConsistencyFn != nil {
		return m.queryRichWithConsistencyFn(ctx, req, ropts)
	}
	return m.QueryRich(ctx, req)
}

func (m *mockTimeSeriesService) GetRetentionPolicy(_ string) (*timeseries.RetentionPolicy, error) {
	return nil, nil
}

func (m *mockTimeSeriesService) SetRetentionPolicy(_ context.Context, _ string, _ *timeseries.RetentionPolicy) error {
	return nil
}

func (m *mockTimeSeriesService) ApplyRetention(_ context.Context, _ string, _ time.Time) error {
	return nil
}

func (m *mockTimeSeriesService) ListMetrics(_ string, _ int) ([]string, error) {
	return nil, nil
}

func (m *mockTimeSeriesService) ListMetricsWithConsistency(ctx context.Context, prefix string, limit int, ropts consistency.ReadOptions) ([]string, error) {
	if m.listMetricsWithConsistencyFn != nil {
		return m.listMetricsWithConsistencyFn(ctx, prefix, limit, ropts)
	}
	return m.ListMetrics(prefix, limit)
}

// ---------------------------------------------------------------------------
// Mock: flushableRecorder for SSE tests
// ---------------------------------------------------------------------------

type flushableRecorder struct {
	*httptest.ResponseRecorder
	flushed int
}

func newFlushableRecorder() *flushableRecorder {
	return &flushableRecorder{ResponseRecorder: httptest.NewRecorder()}
}

func (f *flushableRecorder) Flush() { f.flushed++ }

// ---------------------------------------------------------------------------
// Server option tests
// ---------------------------------------------------------------------------

func TestWithMVCC(t *testing.T) {
	svc := &mockMVCCService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithMVCC(svc))
	if srv.mvccSvc == nil {
		t.Fatal("mvccSvc should not be nil after WithMVCC")
	}
}

func TestWithTransaction(t *testing.T) {
	svc := &mockTransactionService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTransaction(svc))
	if srv.txSvc == nil {
		t.Fatal("txSvc should not be nil after WithTransaction")
	}
}

func TestWithBatch(t *testing.T) {
	svc := &mockBatchService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithBatch(svc))
	if srv.batchSvc == nil {
		t.Fatal("batchSvc should not be nil after WithBatch")
	}
}

func TestWithWatch(t *testing.T) {
	svc := &mockWatchService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithWatch(svc))
	if srv.watchSvc == nil {
		t.Fatal("watchSvc should not be nil after WithWatch")
	}
}

func TestWithLease(t *testing.T) {
	svc := &mockLeaseService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithLease(svc))
	if srv.leaseSvc == nil {
		t.Fatal("leaseSvc should not be nil after WithLease")
	}
}

func TestWithIndex(t *testing.T) {
	svc := &mockIndexService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithIndex(svc))
	if srv.indexSvc == nil {
		t.Fatal("indexSvc should not be nil after WithIndex")
	}
}

func TestWithTimeSeries(t *testing.T) {
	svc := &mockTimeSeriesService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTimeSeries(svc))
	if srv.tsSvc == nil {
		t.Fatal("tsSvc should not be nil after WithTimeSeries")
	}
}

func TestWithCACertPool(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithCACertPool(nil))
	if srv.caCertPool != nil {
		t.Fatal("caCertPool should be nil when nil is passed")
	}
}

// ---------------------------------------------------------------------------
// KV Put with lease-id (MVCC extension in handlers.go)
// ---------------------------------------------------------------------------

func TestHandleKVPut_WithLeaseID_Success(t *testing.T) {
	mvccSvc := &mockMVCCService{
		putWithLeaseFn: func(_ context.Context, key string, value []byte, leaseID int64) (*kv.KeyValue, error) {
			return &kv.KeyValue{
				Key: []byte(key), Value: value,
				CreateRevision: 1, ModRevision: 2, Version: 1, LeaseID: leaseID,
			}, nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithMVCC(mvccSvc))

	req := httptest.NewRequest(http.MethodPut, "/kv/mykey?lease-id=42", strings.NewReader("val"))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)
	var resp kvResponse
	decodeJSON(t, rec, &resp)
	if resp.LeaseID != 42 {
		t.Fatalf("lease_id = %d, want 42", resp.LeaseID)
	}
	if string(resp.Key) != "mykey" {
		t.Fatalf("key = %q, want %q", resp.Key, "mykey")
	}
}

func TestHandleKVPut_WithLeaseID_NilMVCC(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	req := httptest.NewRequest(http.MethodPut, "/kv/mykey?lease-id=42", strings.NewReader("val"))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleKVPut_WithLeaseID_InvalidID(t *testing.T) {
	mvccSvc := &mockMVCCService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithMVCC(mvccSvc))

	req := httptest.NewRequest(http.MethodPut, "/kv/mykey?lease-id=abc", strings.NewReader("val"))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleKVPut_WithLeaseID_ServiceError(t *testing.T) {
	mvccSvc := &mockMVCCService{
		putWithLeaseFn: func(_ context.Context, _ string, _ []byte, _ int64) (*kv.KeyValue, error) {
			return nil, &service.LeaseNotFoundError{LeaseID: 42}
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithMVCC(mvccSvc))

	req := httptest.NewRequest(http.MethodPut, "/kv/mykey?lease-id=42", strings.NewReader("val"))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotFound)
}

func TestHandleKVPut_WithLeaseID_ForwardOnNotLeader(t *testing.T) {
	mvccSvc := &mockMVCCService{
		putWithLeaseFn: func(_ context.Context, _ string, _ []byte, _ int64) (*kv.KeyValue, error) {
			return nil, &service.NotLeaderError{ShardID: 1, LeaderID: 2, LeaderAddress: "10.0.0.2:63001"}
		},
	}
	// No resolver -> forward returns false -> mapHTTPError
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithMVCC(mvccSvc))

	req := httptest.NewRequest(http.MethodPut, "/kv/mykey?lease-id=42", strings.NewReader("val"))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusServiceUnavailable)
}

// ---------------------------------------------------------------------------
// KV Get with revision (MVCC extension in handlers.go)
// ---------------------------------------------------------------------------

func TestHandleKVGet_WithRevision_Success(t *testing.T) {
	mvccSvc := &mockMVCCService{
		getRevisionFn: func(_ context.Context, key string) (*kv.KeyValue, error) {
			return &kv.KeyValue{
				Key: []byte(key), Value: []byte("val"),
				CreateRevision: 1, ModRevision: 5, Version: 3,
			}, nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithMVCC(mvccSvc))

	req := httptest.NewRequest(http.MethodGet, "/kv/mykey?revision=true", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)
	var resp kvResponse
	decodeJSON(t, rec, &resp)
	if resp.ModRevision != 5 {
		t.Fatalf("mod_revision = %d, want 5", resp.ModRevision)
	}
}

func TestHandleKVGet_WithRevision_NilMVCC(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	req := httptest.NewRequest(http.MethodGet, "/kv/mykey?revision=true", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleKVGet_WithRevision_ServiceError(t *testing.T) {
	mvccSvc := &mockMVCCService{
		getRevisionFn: func(_ context.Context, _ string) (*kv.KeyValue, error) {
			return nil, &service.KeyNotFoundError{Key: "mykey"}
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithMVCC(mvccSvc))

	req := httptest.NewRequest(http.MethodGet, "/kv/mykey?revision=true", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotFound)
}

func TestHandleKVGet_WithAtRevision_Success(t *testing.T) {
	mvccSvc := &mockMVCCService{
		getAtRevisionFn: func(_ context.Context, key string, rev int64) (*kv.KeyValue, error) {
			return &kv.KeyValue{
				Key: []byte(key), Value: []byte("old-val"),
				CreateRevision: 1, ModRevision: rev, Version: 2,
			}, nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithMVCC(mvccSvc))

	req := httptest.NewRequest(http.MethodGet, "/kv/mykey?at-revision=5", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)
	var resp kvResponse
	decodeJSON(t, rec, &resp)
	if resp.ModRevision != 5 {
		t.Fatalf("mod_revision = %d, want 5", resp.ModRevision)
	}
}

func TestHandleKVGet_WithAtRevision_NilMVCC(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	req := httptest.NewRequest(http.MethodGet, "/kv/mykey?at-revision=5", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleKVGet_WithAtRevision_InvalidParam(t *testing.T) {
	mvccSvc := &mockMVCCService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithMVCC(mvccSvc))

	req := httptest.NewRequest(http.MethodGet, "/kv/mykey?at-revision=abc", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleKVGet_WithAtRevision_ServiceError(t *testing.T) {
	mvccSvc := &mockMVCCService{
		getAtRevisionFn: func(_ context.Context, _ string, _ int64) (*kv.KeyValue, error) {
			return nil, &service.RevisionCompactedError{Requested: 2, Compacted: 5}
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithMVCC(mvccSvc))

	req := httptest.NewRequest(http.MethodGet, "/kv/mykey?at-revision=2", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusRequestedRangeNotSatisfiable)
}

// ---------------------------------------------------------------------------
// handlers_mvcc.go: Range
// ---------------------------------------------------------------------------

func TestHandleRange_Success(t *testing.T) {
	mvccSvc := &mockMVCCService{
		rangeFn: func(_ context.Context, start, end []byte, _ ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
			return []*kv.KeyValue{
				{Key: start, Value: []byte("v1"), ModRevision: 10},
			}, 1, 42, nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithMVCC(mvccSvc))

	req := httptest.NewRequest(http.MethodGet, "/kv/range?start=a&end=z", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)
	var resp rangeResponse
	decodeJSON(t, rec, &resp)
	if resp.Count != 1 {
		t.Fatalf("count = %d, want 1", resp.Count)
	}
	if len(resp.Kvs) != 1 {
		t.Fatalf("kvs length = %d, want 1", len(resp.Kvs))
	}
	// Revision is distinct from count and must be threaded through from the
	// MVCC read, not left at its zero value.
	if resp.Revision != 42 {
		t.Fatalf("revision = %d, want 42", resp.Revision)
	}
}

func TestHandleRange_NilService(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	req := httptest.NewRequest(http.MethodGet, "/kv/range?start=a", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleRange_MissingStart(t *testing.T) {
	mvccSvc := &mockMVCCService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithMVCC(mvccSvc))

	req := httptest.NewRequest(http.MethodGet, "/kv/range", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleRange_InvalidLimit(t *testing.T) {
	mvccSvc := &mockMVCCService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithMVCC(mvccSvc))

	req := httptest.NewRequest(http.MethodGet, "/kv/range?start=a&limit=xyz", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleRange_InvalidRevision(t *testing.T) {
	mvccSvc := &mockMVCCService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithMVCC(mvccSvc))

	req := httptest.NewRequest(http.MethodGet, "/kv/range?start=a&revision=xyz", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleRange_ServiceError(t *testing.T) {
	mvccSvc := &mockMVCCService{
		rangeFn: func(_ context.Context, _, _ []byte, _ ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
			return nil, 0, 0, &service.KeyNotFoundError{Key: "a"}
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithMVCC(mvccSvc))

	req := httptest.NewRequest(http.MethodGet, "/kv/range?start=a", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotFound)
}

func TestHandleRange_WithAllOptions(t *testing.T) {
	mvccSvc := &mockMVCCService{
		rangeFn: func(_ context.Context, _, _ []byte, _ ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
			return nil, 5, 7, nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithMVCC(mvccSvc))

	req := httptest.NewRequest(http.MethodGet,
		"/kv/range?start=a&end=z&limit=10&revision=5&count-only=true&keys-only=true&sort-order=descend&sort-target=mod_revision", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)
}

func TestHandleRange_WrongMethod(t *testing.T) {
	mvccSvc := &mockMVCCService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithMVCC(mvccSvc))

	req := httptest.NewRequest(http.MethodPost, "/kv/range?start=a", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusMethodNotAllowed)
}

// ---------------------------------------------------------------------------
// handlers_mvcc.go: Compact
// ---------------------------------------------------------------------------

func TestHandleCompact_Success(t *testing.T) {
	mvccSvc := &mockMVCCService{
		compactFn: func(_ context.Context, rev int64) error {
			if rev != 10 {
				t.Fatalf("compact revision = %d, want 10", rev)
			}
			return nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithMVCC(mvccSvc))

	req := httptest.NewRequest(http.MethodPost, "/kv/compact", strings.NewReader(`{"revision":10}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)
	var resp okResponse
	decodeJSON(t, rec, &resp)
	if resp.Status != "ok" {
		t.Fatalf("status = %q, want %q", resp.Status, "ok")
	}
}

func TestHandleCompact_NilService(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	req := httptest.NewRequest(http.MethodPost, "/kv/compact", strings.NewReader(`{"revision":10}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleCompact_BadBody(t *testing.T) {
	mvccSvc := &mockMVCCService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithMVCC(mvccSvc))

	req := httptest.NewRequest(http.MethodPost, "/kv/compact", strings.NewReader("not-json"))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleCompact_ServiceError(t *testing.T) {
	mvccSvc := &mockMVCCService{
		compactFn: func(_ context.Context, _ int64) error {
			return &service.RevisionNotFoundError{Revision: 999}
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithMVCC(mvccSvc))

	req := httptest.NewRequest(http.MethodPost, "/kv/compact", strings.NewReader(`{"revision":999}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotFound)
}

// ---------------------------------------------------------------------------
// handlers_mvcc.go: CurrentRevision
// ---------------------------------------------------------------------------

func TestHandleCurrentRevision_Success(t *testing.T) {
	mvccSvc := &mockMVCCService{
		currentRevisionFn: func(_ context.Context) (int64, error) {
			return 42, nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithMVCC(mvccSvc))

	req := httptest.NewRequest(http.MethodGet, "/kv/revision", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)
	var resp revisionResponse
	decodeJSON(t, rec, &resp)
	if resp.Revision != 42 {
		t.Fatalf("revision = %d, want 42", resp.Revision)
	}
}

func TestHandleCurrentRevision_NilService(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	req := httptest.NewRequest(http.MethodGet, "/kv/revision", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleCurrentRevision_ServiceError(t *testing.T) {
	mvccSvc := &mockMVCCService{
		currentRevisionFn: func(_ context.Context) (int64, error) {
			return 0, errors.New("internal")
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithMVCC(mvccSvc))

	req := httptest.NewRequest(http.MethodGet, "/kv/revision", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusInternalServerError)
}

// ---------------------------------------------------------------------------
// Sort parsing helpers
// ---------------------------------------------------------------------------

func TestParseSortOrder_AllValues(t *testing.T) {
	tests := []struct {
		input string
		want  service.SortOrder
	}{
		{"", service.SortNone},
		{"none", service.SortNone},
		{"ascend", service.SortAscend},
		{"descend", service.SortDescend},
		{"invalid", service.SortNone},
	}
	for _, tt := range tests {
		got := parseSortOrder(tt.input)
		if got != tt.want {
			t.Fatalf("parseSortOrder(%q) = %d, want %d", tt.input, got, tt.want)
		}
	}
}

func TestParseSortTarget_AllValues(t *testing.T) {
	tests := []struct {
		input string
		want  service.SortTarget
	}{
		{"", service.SortByKey},
		{"key", service.SortByKey},
		{"version", service.SortByVersion},
		{"create_revision", service.SortByCreateRevision},
		{"mod_revision", service.SortByModRevision},
		{"value", service.SortByValue},
		{"invalid", service.SortByKey},
	}
	for _, tt := range tests {
		got := parseSortTarget(tt.input)
		if got != tt.want {
			t.Fatalf("parseSortTarget(%q) = %d, want %d", tt.input, got, tt.want)
		}
	}
}

// ---------------------------------------------------------------------------
// handlers_transaction.go
// ---------------------------------------------------------------------------

func TestHandleTransaction_Success(t *testing.T) {
	txSvc := &mockTransactionService{
		executeFn: func(_ context.Context, compares []service.Compare, successOps, _ []service.Op) (*service.TransactionResponse, error) {
			return &service.TransactionResponse{
				Succeeded: true,
				Revision:  10,
				Responses: []service.OpResponse{
					{Succeeded: true},
				},
			}, nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTransaction(txSvc))

	body := `{
		"compares": [{"key":"k","target":"version","result":"equal","version":1}],
		"success_ops": [{"type":"put","key":"k","value":"v"}],
		"failure_ops": []
	}`
	req := httptest.NewRequest(http.MethodPost, "/tx", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)
	var resp transactionResponseJSON
	decodeJSON(t, rec, &resp)
	if !resp.Succeeded {
		t.Fatal("succeeded = false, want true")
	}
	if resp.Revision != 10 {
		t.Fatalf("revision = %d, want 10", resp.Revision)
	}
}

func TestHandleTransaction_FailureBranch(t *testing.T) {
	txSvc := &mockTransactionService{
		executeFn: func(_ context.Context, _ []service.Compare, _, _ []service.Op) (*service.TransactionResponse, error) {
			return &service.TransactionResponse{
				Succeeded: false,
				Revision:  11,
				Responses: []service.OpResponse{
					{Succeeded: true, Kvs: []*kv.KeyValue{{Key: []byte("k"), Value: []byte("v")}}},
				},
			}, nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTransaction(txSvc))

	body := `{
		"compares": [{"key":"k","target":"value","result":"equal","value":"expected"}],
		"success_ops": [],
		"failure_ops": [{"type":"get","key":"k"}]
	}`
	req := httptest.NewRequest(http.MethodPost, "/tx", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)
	var resp transactionResponseJSON
	decodeJSON(t, rec, &resp)
	if resp.Succeeded {
		t.Fatal("succeeded = true, want false")
	}
}

func TestHandleTransaction_NilService(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	req := httptest.NewRequest(http.MethodPost, "/tx", strings.NewReader(`{}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleTransaction_BadJSON(t *testing.T) {
	txSvc := &mockTransactionService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTransaction(txSvc))

	req := httptest.NewRequest(http.MethodPost, "/tx", strings.NewReader("not-json"))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleTransaction_ServiceError(t *testing.T) {
	txSvc := &mockTransactionService{
		executeFn: func(_ context.Context, _ []service.Compare, _, _ []service.Op) (*service.TransactionResponse, error) {
			return nil, &service.TransactionConflictError{Key: "k"}
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTransaction(txSvc))

	body := `{"compares":[],"success_ops":[],"failure_ops":[]}`
	req := httptest.NewRequest(http.MethodPost, "/tx", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusConflict)
}

// A guard naming a compare target or result that does not exist is refused
// before the transaction runs: read as version == 0 it would be satisfied by
// an absent key and the success ops would run.
func TestHandleTransaction_UnknownCompareIsBadRequest(t *testing.T) {
	for name, compare := range map[string]string{
		"target": `{"key":"k","target":"createRevision","result":"equal","create_revision":42}`,
		"result": `{"key":"k","target":"create_revision","result":"eq","create_revision":42}`,
	} {
		t.Run(name, func(t *testing.T) {
			called := false
			txSvc := &mockTransactionService{
				executeFn: func(_ context.Context, _ []service.Compare, _, _ []service.Op) (*service.TransactionResponse, error) {
					called = true
					return &service.TransactionResponse{Succeeded: true}, nil
				},
			}
			srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTransaction(txSvc))
			body := `{"compares":[` + compare + `],"success_ops":[{"type":"put","key":"k","value":"v"}],"failure_ops":[]}`
			req := httptest.NewRequest(http.MethodPost, "/tx", strings.NewReader(body))
			rec := httptest.NewRecorder()
			srv.dispatch(rec, req)

			assertStatus(t, rec, http.StatusBadRequest)
			if called {
				t.Fatal("transaction ran despite a malformed guard")
			}
		})
	}
}

// ---------------------------------------------------------------------------
// JSON-to-service conversion helpers
// ---------------------------------------------------------------------------

func TestJsonToOps_AllTypes(t *testing.T) {
	ops := []opJSON{
		{Type: "put", Key: "k1", Value: "v1", LeaseID: 5},
		{Type: "get", Key: "k2"},
		{Type: "delete", Key: "k3"},
		{Type: "range", Key: "k4", RangeEnd: "k9"},
	}
	result, err := jsonToOps(ops)
	if err != nil {
		t.Fatalf("jsonToOps: %v", err)
	}
	if len(result) != 4 {
		t.Fatalf("len = %d, want 4", len(result))
	}
	if result[0].Type != service.OpPut {
		t.Fatalf("ops[0].Type = %d, want OpPut", result[0].Type)
	}
	if result[0].LeaseID != 5 {
		t.Fatalf("ops[0].LeaseID = %d, want 5", result[0].LeaseID)
	}
	if result[1].Type != service.OpGet {
		t.Fatalf("ops[1].Type = %d, want OpGet", result[1].Type)
	}
	if result[2].Type != service.OpDelete {
		t.Fatalf("ops[2].Type = %d, want OpDelete", result[2].Type)
	}
	if result[3].Type != service.OpRange || string(result[3].RangeEnd) != "k9" {
		t.Fatalf("ops[3] = %+v, want OpRange to k9", result[3])
	}
}

// An unknown op type refuses the whole list rather than becoming a put that
// would overwrite its key.
func TestJsonToOps_UnknownTypeRefusesTheList(t *testing.T) {
	result, err := jsonToOps([]opJSON{{Type: "put", Key: "k1"}, {Type: "Get", Key: "k5"}})
	var unknown *UnknownOpTypeError
	if !errors.As(err, &unknown) || unknown.Type != "Get" {
		t.Fatalf("err = %v, want *UnknownOpTypeError for \"Get\"", err)
	}
	if result != nil {
		t.Fatalf("result = %+v, want nil", result)
	}
}

func TestParseCompareTarget_AllValues(t *testing.T) {
	tests := []struct {
		input string
		want  service.CompareTarget
	}{
		{"version", service.CompareVersion},
		{"create_revision", service.CompareCreateRevision},
		{"mod_revision", service.CompareModRevision},
		{"value", service.CompareValue},
	}
	for _, tt := range tests {
		got, err := parseCompareTarget(tt.input)
		if err != nil || got != tt.want {
			t.Fatalf("parseCompareTarget(%q) = %d, %v, want %d", tt.input, got, err, tt.want)
		}
	}
	for _, input := range []string{"unknown", "createRevision", "Version", ""} {
		var unknown *UnknownCompareTargetError
		if _, err := parseCompareTarget(input); !errors.As(err, &unknown) || unknown.Target != input {
			t.Fatalf("parseCompareTarget(%q) err = %v, want *UnknownCompareTargetError", input, err)
		}
	}
}

func TestParseCompareResult_AllValues(t *testing.T) {
	tests := []struct {
		input string
		want  service.CompareResult
	}{
		{"equal", service.CompareEqual},
		{"greater", service.CompareGreater},
		{"less", service.CompareLess},
		{"not_equal", service.CompareNotEqual},
	}
	for _, tt := range tests {
		got, err := parseCompareResult(tt.input)
		if err != nil || got != tt.want {
			t.Fatalf("parseCompareResult(%q) = %d, %v, want %d", tt.input, got, err, tt.want)
		}
	}
	for _, input := range []string{"unknown", "eq", "EQUAL", ""} {
		var unknown *UnknownCompareResultError
		if _, err := parseCompareResult(input); !errors.As(err, &unknown) || unknown.Result != input {
			t.Fatalf("parseCompareResult(%q) err = %v, want *UnknownCompareResultError", input, err)
		}
	}
}

func TestUnknownCompareErrors_AreBadRequests(t *testing.T) {
	if got := mapHTTPError(&UnknownCompareTargetError{Target: "createRevision"}); got != http.StatusBadRequest {
		t.Fatalf("mapHTTPError(UnknownCompareTargetError) = %d, want %d", got, http.StatusBadRequest)
	}
	if got := mapHTTPError(&UnknownCompareResultError{Result: "eq"}); got != http.StatusBadRequest {
		t.Fatalf("mapHTTPError(UnknownCompareResultError) = %d, want %d", got, http.StatusBadRequest)
	}
}

func TestParseOpType_AllValues(t *testing.T) {
	tests := []struct {
		input string
		want  service.OpType
	}{
		{"put", service.OpPut},
		{"get", service.OpGet},
		{"delete", service.OpDelete},
		{"range", service.OpRange},
	}
	for _, tt := range tests {
		got, err := parseOpType(tt.input)
		if err != nil || got != tt.want {
			t.Fatalf("parseOpType(%q) = (%d, %v), want %d", tt.input, got, err, tt.want)
		}
	}
	for _, input := range []string{"unknown", "", "PUT"} {
		if _, err := parseOpType(input); err == nil {
			t.Fatalf("parseOpType(%q) accepted an unknown type", input)
		}
	}
}

func TestUnknownOpTypeError_IsABadRequest(t *testing.T) {
	_, err := jsonToOps([]opJSON{{Type: "upsert", Key: "k"}})
	if err == nil {
		t.Fatal("jsonToOps accepted an unknown op type")
	}
	if got := mapHTTPError(err); got != http.StatusBadRequest {
		t.Fatalf("mapHTTPError(%v) = %d, want %d", err, got, http.StatusBadRequest)
	}
	if got := mapHTTPError(&UnknownOpTypeError{}); got != http.StatusBadRequest {
		t.Fatalf("mapHTTPError(empty UnknownOpTypeError) = %d, want %d", got, http.StatusBadRequest)
	}
}

// ---------------------------------------------------------------------------
// handlers_batch.go
// ---------------------------------------------------------------------------

func TestHandleBatch_Success(t *testing.T) {
	batchSvc := &mockBatchService{
		executeFn: func(_ context.Context, ops []service.Op) ([]service.OpResponse, error) {
			resp := make([]service.OpResponse, len(ops))
			for i := range ops {
				resp[i] = service.OpResponse{Succeeded: true}
			}
			return resp, nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithBatch(batchSvc))

	body := `{"ops":[{"type":"put","key":"k1","value":"v1"},{"type":"delete","key":"k2"}]}`
	req := httptest.NewRequest(http.MethodPost, "/batch", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)
	var resp batchResponse
	decodeJSON(t, rec, &resp)
	if len(resp.Responses) != 2 {
		t.Fatalf("responses count = %d, want 2", len(resp.Responses))
	}
}

func TestHandleBatch_NilService(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	req := httptest.NewRequest(http.MethodPost, "/batch", strings.NewReader(`{}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleBatch_BadBody(t *testing.T) {
	batchSvc := &mockBatchService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithBatch(batchSvc))

	req := httptest.NewRequest(http.MethodPost, "/batch", strings.NewReader("not-json"))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleBatch_ServiceError(t *testing.T) {
	batchSvc := &mockBatchService{
		executeFn: func(_ context.Context, _ []service.Op) ([]service.OpResponse, error) {
			return nil, &service.BatchError{Index: 0, Err: errors.New("fail")}
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithBatch(batchSvc))

	body := `{"ops":[{"type":"put","key":"k","value":"v"}]}`
	req := httptest.NewRequest(http.MethodPost, "/batch", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusInternalServerError)
}

func TestHandleBatch_EmptyOps(t *testing.T) {
	batchSvc := &mockBatchService{
		executeFn: func(_ context.Context, ops []service.Op) ([]service.OpResponse, error) {
			return []service.OpResponse{}, nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithBatch(batchSvc))

	body := `{"ops":[]}`
	req := httptest.NewRequest(http.MethodPost, "/batch", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)
}

// ---------------------------------------------------------------------------
// handlers_watch.go
// ---------------------------------------------------------------------------

func TestHandleWatch_NilService(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	req := httptest.NewRequest(http.MethodGet, "/watch?key=mykey", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleWatch_MissingKey(t *testing.T) {
	watchSvc := &mockWatchService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithWatch(watchSvc))

	req := httptest.NewRequest(http.MethodGet, "/watch", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleWatch_InvalidStartRevision(t *testing.T) {
	watchSvc := &mockWatchService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithWatch(watchSvc))

	req := httptest.NewRequest(http.MethodGet, "/watch?key=mykey&start-revision=abc", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleWatch_WatchError(t *testing.T) {
	watchSvc := &mockWatchService{
		watchFn: func(_ context.Context, _ string, _ ...watch.WatchOption) (watch.Watcher, error) {
			return nil, &service.WatchCanceledError{Reason: "test"}
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithWatch(watchSvc))

	req := httptest.NewRequest(http.MethodGet, "/watch?key=mykey", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusInternalServerError)
}

// nonFlushableWriter is a ResponseWriter that does NOT implement http.Flusher.
type nonFlushableWriter struct {
	code   int
	header http.Header
	body   []byte
}

func (w *nonFlushableWriter) Header() http.Header {
	if w.header == nil {
		w.header = make(http.Header)
	}
	return w.header
}

func (w *nonFlushableWriter) Write(b []byte) (int, error) {
	w.body = append(w.body, b...)
	return len(b), nil
}

func (w *nonFlushableWriter) WriteHeader(code int) { w.code = code }

func TestHandleWatch_SSENotSupported(t *testing.T) {
	ch := make(chan watch.WatchResponse)
	close(ch)
	watcher := &mockWatcher{eventsCh: ch, id: 1}

	watchSvc := &mockWatchService{
		watchFn: func(_ context.Context, _ string, _ ...watch.WatchOption) (watch.Watcher, error) {
			return watcher, nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithWatch(watchSvc))

	// Use a writer that does NOT implement http.Flusher.
	req := httptest.NewRequest(http.MethodGet, "/watch?key=mykey", nil)
	w := &nonFlushableWriter{}
	srv.handleWatch(w, req)

	if w.code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d", w.code, http.StatusInternalServerError)
	}
}

func TestHandleWatch_SSEStream(t *testing.T) {
	ch := make(chan watch.WatchResponse, 1)
	ch <- watch.WatchResponse{
		WatchID:  1,
		Revision: 5,
		Events: []*watch.Event{
			{Type: watch.EventPut, Kv: &kv.KeyValue{Key: []byte("k"), Value: []byte("v")}},
		},
		Canceled:     true,
		CancelReason: "done",
	}
	watcher := &mockWatcher{eventsCh: ch, id: 1}

	watchSvc := &mockWatchService{
		watchFn: func(_ context.Context, _ string, _ ...watch.WatchOption) (watch.Watcher, error) {
			return watcher, nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithWatch(watchSvc))

	req := httptest.NewRequest(http.MethodGet, "/watch?key=mykey&prev-kv=true", nil)
	rec := newFlushableRecorder()
	srv.handleWatch(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if rec.flushed < 1 {
		t.Fatal("expected at least one Flush call")
	}
	body := rec.Body.String()
	if !strings.Contains(body, "data: ") {
		t.Fatalf("body should contain SSE data frame, got: %s", body)
	}
	if !strings.Contains(body, `"type":"PUT"`) {
		t.Fatalf("body should contain PUT event type, got: %s", body)
	}
}

func TestHandleWatch_SSEStreamPrefix(t *testing.T) {
	ch := make(chan watch.WatchResponse, 1)
	ch <- watch.WatchResponse{
		WatchID:  2,
		Revision: 3,
		Events: []*watch.Event{
			{Type: watch.EventDelete, Kv: &kv.KeyValue{Key: []byte("prefix/k")}},
		},
		Canceled: true,
	}
	watcher := &mockWatcher{eventsCh: ch, id: 2}

	watchSvc := &mockWatchService{
		watchPrefixFn: func(_ context.Context, _ string, _ ...watch.WatchOption) (watch.Watcher, error) {
			return watcher, nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithWatch(watchSvc))

	req := httptest.NewRequest(http.MethodGet, "/watch?key=prefix/&prefix=true&start-revision=1", nil)
	rec := newFlushableRecorder()
	srv.handleWatch(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, `"type":"DELETE"`) {
		t.Fatalf("body should contain DELETE event type, got: %s", body)
	}
}

func TestHandleWatch_SSEStreamContextCancel(t *testing.T) {
	ch := make(chan watch.WatchResponse) // blocking channel
	watcher := &mockWatcher{eventsCh: ch, id: 1}

	watchSvc := &mockWatchService{
		watchFn: func(_ context.Context, _ string, _ ...watch.WatchOption) (watch.Watcher, error) {
			return watcher, nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithWatch(watchSvc))

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel immediately

	req := httptest.NewRequest(http.MethodGet, "/watch?key=mykey", nil)
	req = req.WithContext(ctx)
	rec := newFlushableRecorder()
	srv.handleWatch(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
}

func TestHandleWatch_SSEStreamChannelClose(t *testing.T) {
	ch := make(chan watch.WatchResponse)
	close(ch) // closed immediately
	watcher := &mockWatcher{eventsCh: ch, id: 1}

	watchSvc := &mockWatchService{
		watchFn: func(_ context.Context, _ string, _ ...watch.WatchOption) (watch.Watcher, error) {
			return watcher, nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithWatch(watchSvc))

	req := httptest.NewRequest(http.MethodGet, "/watch?key=mykey", nil)
	rec := newFlushableRecorder()
	srv.handleWatch(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
}

func TestEventTypeToString(t *testing.T) {
	if got := eventTypeToString(watch.EventPut); got != "PUT" {
		t.Fatalf("eventTypeToString(EventPut) = %q, want PUT", got)
	}
	if got := eventTypeToString(watch.EventDelete); got != "DELETE" {
		t.Fatalf("eventTypeToString(EventDelete) = %q, want DELETE", got)
	}
}

func TestHandleWatch_WatchPrefixError(t *testing.T) {
	watchSvc := &mockWatchService{
		watchPrefixFn: func(_ context.Context, _ string, _ ...watch.WatchOption) (watch.Watcher, error) {
			return nil, errors.New("prefix watch failed")
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithWatch(watchSvc))

	req := httptest.NewRequest(http.MethodGet, "/watch?key=prefix/&prefix=true", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusInternalServerError)
}

// ---------------------------------------------------------------------------
// handlers_lease.go
// ---------------------------------------------------------------------------

func TestHandleLeaseGrant_Success(t *testing.T) {
	leaseSvc := &mockLeaseService{
		grantFn: func(_ context.Context, ttl int64) (*lease.Lease, error) {
			return &lease.Lease{ID: 100, TTL: ttl, GrantedTTL: ttl, Keys: [][]byte{[]byte("k1")}}, nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithLease(leaseSvc))

	req := httptest.NewRequest(http.MethodPost, "/lease/grant", strings.NewReader(`{"ttl":60}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)
	var resp leaseResponse
	decodeJSON(t, rec, &resp)
	if resp.ID != 100 {
		t.Fatalf("id = %d, want 100", resp.ID)
	}
	if resp.TTL != 60 {
		t.Fatalf("ttl = %d, want 60", resp.TTL)
	}
	if len(resp.Keys) != 1 || resp.Keys[0] != "k1" {
		t.Fatalf("keys = %v, want [k1]", resp.Keys)
	}
}

func TestHandleLeaseGrant_NilService(t *testing.T) {
	// The route is attached without a lease service and the handler refuses
	// with the typed not-implemented answer before anything is proposed, as
	// every other transport does.
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	req := httptest.NewRequest(http.MethodPost, "/lease/grant", strings.NewReader(`{"ttl":60}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleLeaseGrant_BadBody(t *testing.T) {
	leaseSvc := &mockLeaseService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithLease(leaseSvc))

	req := httptest.NewRequest(http.MethodPost, "/lease/grant", strings.NewReader("bad"))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleLeaseGrant_ServiceError(t *testing.T) {
	leaseSvc := &mockLeaseService{
		grantFn: func(_ context.Context, _ int64) (*lease.Lease, error) {
			return nil, &service.LeaseExistsError{LeaseID: 100}
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithLease(leaseSvc))

	req := httptest.NewRequest(http.MethodPost, "/lease/grant", strings.NewReader(`{"ttl":60}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusConflict)
}

func TestHandleLeaseRevoke_Success(t *testing.T) {
	leaseSvc := &mockLeaseService{
		revokeFn: func(_ context.Context, id int64) error {
			if id != 100 {
				t.Fatalf("revoke id = %d, want 100", id)
			}
			return nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithLease(leaseSvc))

	req := httptest.NewRequest(http.MethodPost, "/lease/revoke", strings.NewReader(`{"lease_id":100}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)
}

func TestHandleLeaseRevoke_NilService(t *testing.T) {
	// Route not registered without lease service — 404 from dispatcher.
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	req := httptest.NewRequest(http.MethodPost, "/lease/revoke", strings.NewReader(`{"lease_id":100}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleLeaseRevoke_BadBody(t *testing.T) {
	leaseSvc := &mockLeaseService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithLease(leaseSvc))

	req := httptest.NewRequest(http.MethodPost, "/lease/revoke", strings.NewReader("bad"))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleLeaseRevoke_ServiceError(t *testing.T) {
	leaseSvc := &mockLeaseService{
		revokeFn: func(_ context.Context, _ int64) error {
			return &service.LeaseNotFoundError{LeaseID: 100}
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithLease(leaseSvc))

	req := httptest.NewRequest(http.MethodPost, "/lease/revoke", strings.NewReader(`{"lease_id":100}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotFound)
}

func TestHandleLeaseKeepAlive_Success(t *testing.T) {
	leaseSvc := &mockLeaseService{
		keepAliveFn: func(_ context.Context, id int64) (*lease.Lease, error) {
			return &lease.Lease{ID: id, TTL: 60, GrantedTTL: 60, RemainingTTL: 60}, nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithLease(leaseSvc))

	req := httptest.NewRequest(http.MethodPost, "/lease/keepalive", strings.NewReader(`{"lease_id":100}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)
	var resp leaseResponse
	decodeJSON(t, rec, &resp)
	if resp.ID != 100 {
		t.Fatalf("id = %d, want 100", resp.ID)
	}
}

func TestHandleLeaseKeepAlive_NilService(t *testing.T) {
	// Route not registered without lease service — 404 from dispatcher.
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	req := httptest.NewRequest(http.MethodPost, "/lease/keepalive", strings.NewReader(`{"lease_id":100}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleLeaseKeepAlive_BadBody(t *testing.T) {
	leaseSvc := &mockLeaseService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithLease(leaseSvc))

	req := httptest.NewRequest(http.MethodPost, "/lease/keepalive", strings.NewReader("bad"))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleLeaseKeepAlive_ServiceError(t *testing.T) {
	leaseSvc := &mockLeaseService{
		keepAliveFn: func(_ context.Context, _ int64) (*lease.Lease, error) {
			return nil, &service.LeaseExpiredError{LeaseID: 100}
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithLease(leaseSvc))

	req := httptest.NewRequest(http.MethodPost, "/lease/keepalive", strings.NewReader(`{"lease_id":100}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotFound)
}

func TestHandleLeaseTimeToLive_Success(t *testing.T) {
	leaseSvc := &mockLeaseService{
		timeToLiveFn: func(_ context.Context, id int64) (*lease.Lease, error) {
			return &lease.Lease{ID: id, TTL: 60, GrantedTTL: 120, RemainingTTL: 45}, nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithLease(leaseSvc))

	req := httptest.NewRequest(http.MethodGet, "/lease/ttl?lease_id=100", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)
	var resp leaseResponse
	decodeJSON(t, rec, &resp)
	if resp.RemainingTTL != 45 {
		t.Fatalf("remaining_ttl = %d, want 45", resp.RemainingTTL)
	}
}

// TestHandleLeaseTimeToLive_FollowerForwardsToTheLeader pins review 5188 on
// REST: a follower's TimeToLive names the leader, the only node that knows
// the remaining TTL after in-memory renewals, and the request is answered
// there.
func TestHandleLeaseTimeToLive_FollowerForwardsToTheLeader(t *testing.T) {
	var forwarded string
	leaderSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		forwarded = r.Method + " " + r.URL.RequestURI()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":100,"ttl":10,"granted_ttl":10,"remaining_ttl":9}`))
	}))
	defer leaderSrv.Close()

	leaseSvc := &mockLeaseService{
		timeToLiveFn: func(_ context.Context, id int64) (*lease.Lease, error) {
			return nil, &service.LeaseTTLNotLeaderError{
				NotLeaderError: service.NotLeaderError{ShardID: 1, LeaderID: 2, LeaderAddress: "127.0.0.1:9001"},
				Lease:          &lease.Lease{ID: id, TTL: 10, RemainingTTL: 1},
			}
		},
	}
	registry := NewPeerAdminRegistry("")
	registry.Register("127.0.0.1:9001", leaderSrv.URL)
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
		WithLease(leaseSvc), WithLeaderForwarding(registry))

	req := httptest.NewRequest(http.MethodGet, "/lease/ttl?lease_id=100", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)
	if forwarded != "GET /lease/ttl?lease_id=100" {
		t.Fatalf("leader received %q, want the TimeToLive request", forwarded)
	}
	var resp leaseResponse
	decodeJSON(t, rec, &resp)
	if resp.RemainingTTL != 9 {
		t.Fatalf("remaining_ttl = %d, want the leader's 9", resp.RemainingTTL)
	}
}

func TestHandleLeaseTimeToLive_FollowerWithoutLeaderIsUnavailable(t *testing.T) {
	leaseSvc := &mockLeaseService{
		timeToLiveFn: func(_ context.Context, id int64) (*lease.Lease, error) {
			return nil, &service.LeaseTTLNotLeaderError{
				NotLeaderError: service.NotLeaderError{ShardID: 1},
				Lease:          &lease.Lease{ID: id},
			}
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
		WithLease(leaseSvc), WithLeaderForwarding(NewPeerAdminRegistry("")))

	req := httptest.NewRequest(http.MethodGet, "/lease/ttl?lease_id=100", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusServiceUnavailable)
}

func TestHandleLeaseTimeToLive_NilService(t *testing.T) {
	// Route not registered without lease service — 404 from dispatcher.
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	req := httptest.NewRequest(http.MethodGet, "/lease/ttl?lease_id=100", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleLeaseTimeToLive_MissingParam(t *testing.T) {
	leaseSvc := &mockLeaseService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithLease(leaseSvc))

	req := httptest.NewRequest(http.MethodGet, "/lease/ttl", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleLeaseTimeToLive_InvalidParam(t *testing.T) {
	leaseSvc := &mockLeaseService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithLease(leaseSvc))

	req := httptest.NewRequest(http.MethodGet, "/lease/ttl?lease_id=abc", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleLeaseTimeToLive_ServiceError(t *testing.T) {
	leaseSvc := &mockLeaseService{
		timeToLiveFn: func(_ context.Context, _ int64) (*lease.Lease, error) {
			return nil, &service.LeaseNotFoundError{LeaseID: 999}
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithLease(leaseSvc))

	req := httptest.NewRequest(http.MethodGet, "/lease/ttl?lease_id=999", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotFound)
}

func TestHandleLeaseList_Success(t *testing.T) {
	leaseSvc := &mockLeaseService{
		leasesFn: func(_ context.Context) ([]*lease.Lease, error) {
			return []*lease.Lease{
				{ID: 1, TTL: 60, GrantedTTL: 60},
				{ID: 2, TTL: 120, GrantedTTL: 120},
			}, nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithLease(leaseSvc))

	req := httptest.NewRequest(http.MethodGet, "/lease/list", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)
	var resp leasesResponse
	decodeJSON(t, rec, &resp)
	if len(resp.Leases) != 2 {
		t.Fatalf("leases count = %d, want 2", len(resp.Leases))
	}
}

func TestHandleLeaseList_NilService(t *testing.T) {
	// Route not registered without lease service — 404 from dispatcher.
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	req := httptest.NewRequest(http.MethodGet, "/lease/list", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleLeaseList_ServiceError(t *testing.T) {
	leaseSvc := &mockLeaseService{
		leasesFn: func(_ context.Context) ([]*lease.Lease, error) {
			return nil, errors.New("list failed")
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithLease(leaseSvc))

	req := httptest.NewRequest(http.MethodGet, "/lease/list", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusInternalServerError)
}

func TestLeaseToResponse_Nil(t *testing.T) {
	resp := leaseToResponse(nil)
	if resp != nil {
		t.Fatal("leaseToResponse(nil) should return nil")
	}
}

// ---------------------------------------------------------------------------
// handlers_index.go
// ---------------------------------------------------------------------------

func TestHandleIndexCreate_Success(t *testing.T) {
	indexSvc := &mockIndexService{
		createIndexFn: func(_ context.Context, name, fieldName string, config index.IndexConfig) error {
			if name != "idx1" || fieldName != "email" {
				t.Fatalf("CreateIndex(%q, %q) unexpected", name, fieldName)
			}
			if !config.Unique {
				t.Fatal("expected unique=true")
			}
			return nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithIndex(indexSvc))

	body := `{"name":"idx1","field_name":"email","unique":true,"sparse":false}`
	req := httptest.NewRequest(http.MethodPost, "/index/create", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)
}

func TestHandleIndexCreate_NilService(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	req := httptest.NewRequest(http.MethodPost, "/index/create", strings.NewReader(`{}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleIndexCreate_BadBody(t *testing.T) {
	indexSvc := &mockIndexService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithIndex(indexSvc))

	req := httptest.NewRequest(http.MethodPost, "/index/create", strings.NewReader("bad"))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleIndexCreate_ServiceError(t *testing.T) {
	indexSvc := &mockIndexService{
		createIndexFn: func(_ context.Context, _ string, _ string, _ index.IndexConfig) error {
			return &service.IndexExistsError{Name: "idx1"}
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithIndex(indexSvc))

	body := `{"name":"idx1","field_name":"email"}`
	req := httptest.NewRequest(http.MethodPost, "/index/create", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusConflict)
}

func TestHandleIndexDrop_Success(t *testing.T) {
	indexSvc := &mockIndexService{
		dropIndexFn: func(_ context.Context, name string) error {
			if name != "idx1" {
				t.Fatalf("DropIndex(%q) unexpected", name)
			}
			return nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithIndex(indexSvc))

	req := httptest.NewRequest(http.MethodPost, "/index/drop", strings.NewReader(`{"name":"idx1"}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)
}

func TestHandleIndexDrop_NilService(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	req := httptest.NewRequest(http.MethodPost, "/index/drop", strings.NewReader(`{"name":"idx1"}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleIndexDrop_BadBody(t *testing.T) {
	indexSvc := &mockIndexService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithIndex(indexSvc))

	req := httptest.NewRequest(http.MethodPost, "/index/drop", strings.NewReader("bad"))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleIndexDrop_ServiceError(t *testing.T) {
	indexSvc := &mockIndexService{
		dropIndexFn: func(_ context.Context, _ string) error {
			return &service.IndexNotFoundError{Name: "idx1"}
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithIndex(indexSvc))

	req := httptest.NewRequest(http.MethodPost, "/index/drop", strings.NewReader(`{"name":"idx1"}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotFound)
}

func TestHandleIndexQuery_Success(t *testing.T) {
	indexSvc := &mockIndexService{
		queryFn: func(_ context.Context, _ string, _ []byte) ([][]byte, error) {
			return [][]byte{[]byte("1"), []byte("2"), []byte("3")}, nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithIndex(indexSvc))

	req := httptest.NewRequest(http.MethodGet, "/index/query?index_name=idx1&value=foo", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)
	var resp indexQueryResponse
	decodeJSON(t, rec, &resp)
	if len(resp.Keys) != 3 {
		t.Fatalf("keys count = %d, want 3", len(resp.Keys))
	}
}

func TestHandleIndexQuery_NilService(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	req := httptest.NewRequest(http.MethodGet, "/index/query?index_name=idx1&value=foo", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleIndexQuery_MissingIndexName(t *testing.T) {
	indexSvc := &mockIndexService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithIndex(indexSvc))

	req := httptest.NewRequest(http.MethodGet, "/index/query?value=foo", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleIndexQuery_MissingValue(t *testing.T) {
	indexSvc := &mockIndexService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithIndex(indexSvc))

	req := httptest.NewRequest(http.MethodGet, "/index/query?index_name=idx1", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleIndexQuery_ServiceError(t *testing.T) {
	indexSvc := &mockIndexService{
		queryFn: func(_ context.Context, _ string, _ []byte) ([][]byte, error) {
			return nil, &service.IndexNotFoundError{Name: "idx1"}
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithIndex(indexSvc))

	req := httptest.NewRequest(http.MethodGet, "/index/query?index_name=idx1&value=foo", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotFound)
}

func TestHandleIndexScan_Success(t *testing.T) {
	indexSvc := &mockIndexService{
		scanFn: func(_ context.Context, _ string, _, _ []byte) (map[string][][]byte, error) {
			return map[string][][]byte{"a": {[]byte("1")}, "b": {[]byte("2"), []byte("3")}}, nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithIndex(indexSvc))

	req := httptest.NewRequest(http.MethodPost, "/index/scan", strings.NewReader(`{"index_name":"idx1","start":"a","end":"z"}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)
	var resp indexScanResponse
	decodeJSON(t, rec, &resp)
	if len(resp.Entries) != 2 {
		t.Fatalf("entries count = %d, want 2", len(resp.Entries))
	}
}

func TestHandleIndexScan_NilService(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	req := httptest.NewRequest(http.MethodPost, "/index/scan", strings.NewReader(`{"index_name":"idx1","start":"a","end":"z"}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

// TestHandleIndexScan_Bounds pins what the service gets for each form of the
// body: an absent bound is nil (open), a present one, even empty, is not
// (go-qrdb#36).
func TestHandleIndexScan_Bounds(t *testing.T) {
	tests := []struct {
		name       string
		body       string
		start, end []byte
	}{
		{"both", `{"index_name":"idx1","start":"a","end":"z"}`, []byte("a"), []byte("z")},
		{"only start", `{"index_name":"idx1","start":"beta"}`, []byte("beta"), nil},
		{"only end", `{"index_name":"idx1","end":"z"}`, nil, []byte("z")},
		{"none", `{"index_name":"idx1"}`, nil, nil},
		{"empty start", `{"index_name":"idx1","start":""}`, []byte{}, nil},
		{"empty end", `{"index_name":"idx1","end":""}`, nil, []byte{}},
		{"exclusive numeric start", `{"index_name":"idx1","start":"2\u0000"}`, []byte("2\x00"), nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var gotName string
			var gotStart, gotEnd []byte
			indexSvc := &mockIndexService{
				scanFn: func(_ context.Context, name string, start, end []byte) (map[string][][]byte, error) {
					gotName, gotStart, gotEnd = name, start, end
					return map[string][][]byte{"beta": {[]byte("1")}}, nil
				},
			}
			srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithIndex(indexSvc))

			req := httptest.NewRequest(http.MethodPost, "/index/scan", strings.NewReader(tt.body))
			rec := httptest.NewRecorder()
			srv.dispatch(rec, req)

			assertStatus(t, rec, http.StatusOK)
			if gotName != "idx1" {
				t.Errorf("index name = %q, want idx1", gotName)
			}
			// DeepEqual tells a nil slice from an empty one.
			if !reflect.DeepEqual(gotStart, tt.start) {
				t.Errorf("start = %#v, want %#v", gotStart, tt.start)
			}
			if !reflect.DeepEqual(gotEnd, tt.end) {
				t.Errorf("end = %#v, want %#v", gotEnd, tt.end)
			}
			var resp indexScanResponse
			decodeJSON(t, rec, &resp)
			if len(resp.Entries) != 1 {
				t.Errorf("entries count = %d, want 1", len(resp.Entries))
			}
		})
	}
}

func TestHandleIndexScan_BadRequest(t *testing.T) {
	tests := []struct {
		name, target, body string
	}{
		{"missing index name", "/index/scan", `{"start":"a","end":"z"}`},
		{"index name in the query only", "/index/scan?index_name=idx1", `{}`},
		{"malformed body", "/index/scan", `{"index_name":`},
		{"empty body", "/index/scan", ``},
		{"bound of another type", "/index/scan", `{"index_name":"idx1","start":1}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			indexSvc := &mockIndexService{
				scanFn: func(context.Context, string, []byte, []byte) (map[string][][]byte, error) {
					t.Error("the service was reached")
					return nil, nil
				},
			}
			srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithIndex(indexSvc))

			req := httptest.NewRequest(http.MethodPost, tt.target, strings.NewReader(tt.body))
			rec := httptest.NewRecorder()
			srv.dispatch(rec, req)

			assertStatus(t, rec, http.StatusBadRequest)
		})
	}
}

func TestHandleIndexScan_GetIsNotARoute(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithIndex(&mockIndexService{}))

	req := httptest.NewRequest(http.MethodGet, "/index/scan?index_name=idx1&start=a&end=z", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusMethodNotAllowed)
	if allow := rec.Header().Get("Allow"); allow != http.MethodPost {
		t.Errorf("Allow = %q, want POST", allow)
	}
}

func TestHandleIndexScan_ServiceError(t *testing.T) {
	indexSvc := &mockIndexService{
		scanFn: func(_ context.Context, _ string, _, _ []byte) (map[string][][]byte, error) {
			return nil, &service.IndexNotFoundError{Name: "idx1"}
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithIndex(indexSvc))

	req := httptest.NewRequest(http.MethodPost, "/index/scan", strings.NewReader(`{"index_name":"idx1","start":"a","end":"z"}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotFound)
}

// ---------------------------------------------------------------------------
// handlers_timeseries.go
// ---------------------------------------------------------------------------

func TestHandleTSWrite_Success(t *testing.T) {
	tsSvc := &mockTimeSeriesService{
		writeFn: func(_ context.Context, metric string, value float64, ts time.Time, tags map[string]string) error {
			if metric != "cpu" {
				t.Fatalf("metric = %q, want cpu", metric)
			}
			if value != 95.5 {
				t.Fatalf("value = %f, want 95.5", value)
			}
			return nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTimeSeries(tsSvc))

	body := `{"metric":"cpu","value":95.5,"timestamp":1000000000,"tags":{"host":"a"}}`
	req := httptest.NewRequest(http.MethodPost, "/ts/write", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)
}

func TestHandleTSWrite_NilService(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	req := httptest.NewRequest(http.MethodPost, "/ts/write", strings.NewReader(`{}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleTSWrite_BadBody(t *testing.T) {
	tsSvc := &mockTimeSeriesService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTimeSeries(tsSvc))

	req := httptest.NewRequest(http.MethodPost, "/ts/write", strings.NewReader("bad"))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleTSWrite_ServiceError(t *testing.T) {
	tsSvc := &mockTimeSeriesService{
		writeFn: func(_ context.Context, _ string, _ float64, _ time.Time, _ map[string]string) error {
			return &service.TimeSeriesError{Op: "write", Err: errors.New("fail")}
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTimeSeries(tsSvc))

	body := `{"metric":"cpu","value":95.5,"timestamp":1000}`
	req := httptest.NewRequest(http.MethodPost, "/ts/write", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusInternalServerError)
}

func TestHandleTSWriteBatch_Success(t *testing.T) {
	tsSvc := &mockTimeSeriesService{
		writeBatchFn: func(_ context.Context, points []timeseries.DataPoint) error {
			if len(points) != 2 {
				t.Fatalf("points count = %d, want 2", len(points))
			}
			return nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTimeSeries(tsSvc))

	body := `{"points":[{"metric":"cpu","value":1.0,"timestamp":1000},{"metric":"mem","value":2.0,"timestamp":2000}]}`
	req := httptest.NewRequest(http.MethodPost, "/ts/write-batch", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)
}

func TestHandleTSWriteBatch_NilService(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	req := httptest.NewRequest(http.MethodPost, "/ts/write-batch", strings.NewReader(`{}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleTSWriteBatch_BadBody(t *testing.T) {
	tsSvc := &mockTimeSeriesService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTimeSeries(tsSvc))

	req := httptest.NewRequest(http.MethodPost, "/ts/write-batch", strings.NewReader("bad"))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleTSWriteBatch_ServiceError(t *testing.T) {
	tsSvc := &mockTimeSeriesService{
		writeBatchFn: func(_ context.Context, _ []timeseries.DataPoint) error {
			return &service.TimeSeriesError{Op: "write_batch", Err: errors.New("fail")}
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTimeSeries(tsSvc))

	body := `{"points":[{"metric":"cpu","value":1.0,"timestamp":1000}]}`
	req := httptest.NewRequest(http.MethodPost, "/ts/write-batch", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusInternalServerError)
}

func TestHandleTSQuery_Success(t *testing.T) {
	tsSvc := &mockTimeSeriesService{
		queryFn: func(_ context.Context, _ string, _, _ time.Time, _ ...timeseries.TSQueryOption) ([]timeseries.DataPoint, error) {
			return []timeseries.DataPoint{
				{Metric: "cpu", Value: 95.5, Timestamp: time.Unix(0, 1000), Tags: map[string]string{"host": "a"}},
			}, nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTimeSeries(tsSvc))

	req := httptest.NewRequest(http.MethodGet, "/ts/query?metric=cpu&start_ns=0&end_ns=2000", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)
	var resp tsQueryResponse
	decodeJSON(t, rec, &resp)
	if len(resp.Points) != 1 {
		t.Fatalf("points count = %d, want 1", len(resp.Points))
	}
	if resp.Points[0].Metric != "cpu" {
		t.Fatalf("metric = %q, want cpu", resp.Points[0].Metric)
	}
}

func TestHandleTSQuery_NilService(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	req := httptest.NewRequest(http.MethodGet, "/ts/query?metric=cpu&start_ns=0&end_ns=2000", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleTSQuery_MissingMetric(t *testing.T) {
	tsSvc := &mockTimeSeriesService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTimeSeries(tsSvc))

	req := httptest.NewRequest(http.MethodGet, "/ts/query?start_ns=0&end_ns=2000", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleTSQuery_InvalidStartNs(t *testing.T) {
	tsSvc := &mockTimeSeriesService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTimeSeries(tsSvc))

	req := httptest.NewRequest(http.MethodGet, "/ts/query?metric=cpu&start_ns=abc&end_ns=2000", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleTSQuery_InvalidEndNs(t *testing.T) {
	tsSvc := &mockTimeSeriesService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTimeSeries(tsSvc))

	req := httptest.NewRequest(http.MethodGet, "/ts/query?metric=cpu&start_ns=0&end_ns=abc", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleTSQuery_InvalidLimit(t *testing.T) {
	tsSvc := &mockTimeSeriesService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTimeSeries(tsSvc))

	req := httptest.NewRequest(http.MethodGet, "/ts/query?metric=cpu&start_ns=0&end_ns=2000&limit=abc", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleTSQuery_WithAllOptions(t *testing.T) {
	tsSvc := &mockTimeSeriesService{
		queryFn: func(_ context.Context, _ string, _, _ time.Time, _ ...timeseries.TSQueryOption) ([]timeseries.DataPoint, error) {
			return []timeseries.DataPoint{}, nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTimeSeries(tsSvc))

	req := httptest.NewRequest(http.MethodGet, "/ts/query?metric=cpu&start_ns=0&end_ns=2000&tags=region%3Dus-east%2Cenv%3Dprod&limit=10&descending=true", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)
}

func TestHandleTSQuery_ServiceError(t *testing.T) {
	tsSvc := &mockTimeSeriesService{
		queryFn: func(_ context.Context, _ string, _, _ time.Time, _ ...timeseries.TSQueryOption) ([]timeseries.DataPoint, error) {
			return nil, &service.TimeSeriesError{Op: "query", Err: errors.New("fail")}
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTimeSeries(tsSvc))

	req := httptest.NewRequest(http.MethodGet, "/ts/query?metric=cpu&start_ns=0&end_ns=2000", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusInternalServerError)
}

func TestHandleTSAggregate_Success(t *testing.T) {
	tsSvc := &mockTimeSeriesService{
		aggregateFn: func(_ context.Context, _ string, _, _ time.Time, _ timeseries.AggFunc, _ time.Duration) ([]timeseries.AggResult, error) {
			return []timeseries.AggResult{
				{Timestamp: time.Unix(0, 1000), Value: 42.0, Count: 10},
			}, nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTimeSeries(tsSvc))

	req := httptest.NewRequest(http.MethodGet, "/ts/aggregate?metric=cpu&start_ns=0&end_ns=2000&function=avg&interval_ns=1000", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)
	var resp tsAggregateResponse
	decodeJSON(t, rec, &resp)
	if len(resp.Results) != 1 {
		t.Fatalf("results count = %d, want 1", len(resp.Results))
	}
	if resp.Results[0].Value != 42.0 {
		t.Fatalf("value = %f, want 42.0", resp.Results[0].Value)
	}
}

func TestHandleTSAggregate_NilService(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	req := httptest.NewRequest(http.MethodGet, "/ts/aggregate?metric=cpu&start_ns=0&end_ns=2000&function=avg&interval_ns=1000", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleTSAggregate_MissingMetric(t *testing.T) {
	tsSvc := &mockTimeSeriesService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTimeSeries(tsSvc))

	req := httptest.NewRequest(http.MethodGet, "/ts/aggregate?start_ns=0&end_ns=2000&function=avg&interval_ns=1000", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleTSAggregate_InvalidStartNs(t *testing.T) {
	tsSvc := &mockTimeSeriesService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTimeSeries(tsSvc))

	req := httptest.NewRequest(http.MethodGet, "/ts/aggregate?metric=cpu&start_ns=abc&end_ns=2000&function=avg&interval_ns=1000", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleTSAggregate_InvalidEndNs(t *testing.T) {
	tsSvc := &mockTimeSeriesService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTimeSeries(tsSvc))

	req := httptest.NewRequest(http.MethodGet, "/ts/aggregate?metric=cpu&start_ns=0&end_ns=abc&function=avg&interval_ns=1000", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleTSAggregate_MissingFunction(t *testing.T) {
	tsSvc := &mockTimeSeriesService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTimeSeries(tsSvc))

	req := httptest.NewRequest(http.MethodGet, "/ts/aggregate?metric=cpu&start_ns=0&end_ns=2000&interval_ns=1000", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleTSAggregate_InvalidFunction(t *testing.T) {
	tsSvc := &mockTimeSeriesService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTimeSeries(tsSvc))

	req := httptest.NewRequest(http.MethodGet, "/ts/aggregate?metric=cpu&start_ns=0&end_ns=2000&function=badname&interval_ns=1000", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleTSAggregate_InvalidIntervalNs(t *testing.T) {
	tsSvc := &mockTimeSeriesService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTimeSeries(tsSvc))

	req := httptest.NewRequest(http.MethodGet, "/ts/aggregate?metric=cpu&start_ns=0&end_ns=2000&function=avg&interval_ns=abc", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleTSAggregate_ServiceError(t *testing.T) {
	tsSvc := &mockTimeSeriesService{
		aggregateFn: func(_ context.Context, _ string, _, _ time.Time, _ timeseries.AggFunc, _ time.Duration) ([]timeseries.AggResult, error) {
			return nil, &service.TimeSeriesError{Op: "aggregate", Err: errors.New("fail")}
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTimeSeries(tsSvc))

	req := httptest.NewRequest(http.MethodGet, "/ts/aggregate?metric=cpu&start_ns=0&end_ns=2000&function=sum&interval_ns=1000", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusInternalServerError)
}

func TestHandleTSAggregate_AllFunctions(t *testing.T) {
	tsSvc := &mockTimeSeriesService{
		aggregateFn: func(_ context.Context, _ string, _, _ time.Time, _ timeseries.AggFunc, _ time.Duration) ([]timeseries.AggResult, error) {
			return []timeseries.AggResult{}, nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTimeSeries(tsSvc))

	functions := []string{"avg", "sum", "min", "max", "count", "percentile"}
	for _, fn := range functions {
		req := httptest.NewRequest(http.MethodGet, "/ts/aggregate?metric=cpu&start_ns=0&end_ns=2000&function="+fn+"&interval_ns=1000", nil)
		rec := httptest.NewRecorder()
		srv.dispatch(rec, req)
		assertStatus(t, rec, http.StatusOK)
	}
}

// ---------------------------------------------------------------------------
// parseTags helper
// ---------------------------------------------------------------------------

func TestParseTags(t *testing.T) {
	tests := []struct {
		input string
		want  map[string]string
	}{
		{"region=us-east,env=prod", map[string]string{"region": "us-east", "env": "prod"}},
		{"single=val", map[string]string{"single": "val"}},
		{"", map[string]string{}},
		{" key = val ", map[string]string{"key": "val"}},
		{"key=a=b,", map[string]string{"key": "a=b"}},
	}
	for _, tt := range tests {
		got, err := parseTags(tt.input)
		if err != nil {
			t.Fatalf("parseTags(%q) = %v", tt.input, err)
		}
		if len(got) != len(tt.want) {
			t.Fatalf("parseTags(%q) len = %d, want %d", tt.input, len(got), len(tt.want))
		}
		for k, v := range tt.want {
			if got[k] != v {
				t.Fatalf("parseTags(%q)[%q] = %q, want %q", tt.input, k, got[k], v)
			}
		}
	}
	for _, input := range []string{"no-equals-sign", "a=1,b", "=v", "a=1,a=2"} {
		_, err := parseTags(input)
		if malformed, ok := errors.AsType[*malformedTagError](err); !ok || malformed.Error() == "" {
			t.Errorf("parseTags(%q) = %v, want a malformed tag error", input, err)
		}
	}
}

// ---------------------------------------------------------------------------
// kvToResponse / kvsToResponse helpers
// ---------------------------------------------------------------------------

func TestKvToResponse_Nil(t *testing.T) {
	if got := kvToResponse(nil); got != nil {
		t.Fatal("kvToResponse(nil) should return nil")
	}
}

func TestKvToResponse_NonNil(t *testing.T) {
	kv := &kv.KeyValue{Key: []byte("k"), Value: []byte("v"), CreateRevision: 1, ModRevision: 2, Version: 3, LeaseID: 4}
	got := kvToResponse(kv)
	if !bytes.Equal(got.Key, []byte("k")) || !bytes.Equal(got.Value, []byte("v")) ||
		got.CreateRevision != 1 || got.ModRevision != 2 || got.Version != 3 || got.LeaseID != 4 {
		t.Fatalf("unexpected kvResponse: %+v", got)
	}
}

func TestKvsToResponse(t *testing.T) {
	kvs := []*kv.KeyValue{
		{Key: []byte("a"), Value: []byte("1")},
		{Key: []byte("b"), Value: []byte("2")},
	}
	got := kvsToResponse(kvs)
	if len(got) != 2 {
		t.Fatalf("len = %d, want 2", len(got))
	}
	if !bytes.Equal(got[0].Key, []byte("a")) || !bytes.Equal(got[1].Key, []byte("b")) {
		t.Fatalf("unexpected keys: %s, %s", got[0].Key, got[1].Key)
	}
}

// TestKvToResponse_NonUTF8RoundTrip verifies that a KV value containing
// invalid UTF-8 bytes round-trips byte-identical through kvToResponse and
// JSON marshal/unmarshal. kvResponse fields are []byte so encoding/json
// base64-encodes them (RFC 4648) rather than mangling invalid UTF-8
// sequences into U+FFFD, as a string field would.
func TestKvToResponse_NonUTF8RoundTrip(t *testing.T) {
	rawKey := []byte{0xff, 0xfe, 0x00, 'k'}
	rawValue := []byte{0xff, 0xfe, 0x00, 'v', 0x80, 0x81}

	kv := &kv.KeyValue{Key: rawKey, Value: rawValue, CreateRevision: 1, ModRevision: 2, Version: 3}
	got := kvToResponse(kv)

	body, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}

	var decoded kvResponse
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}

	if !bytes.Equal(decoded.Key, rawKey) {
		t.Fatalf("key round-trip mismatch: got %v, want %v", decoded.Key, rawKey)
	}
	if !bytes.Equal(decoded.Value, rawValue) {
		t.Fatalf("value round-trip mismatch: got %v, want %v", decoded.Value, rawValue)
	}
}

// ---------------------------------------------------------------------------
// errors.go: new error types
// ---------------------------------------------------------------------------

func TestServiceNotImplementedError(t *testing.T) {
	err := &ServiceNotImplementedError{Service: "mvcc"}
	want := "rest: service not implemented: mvcc"
	if err.Error() != want {
		t.Fatalf("Error() = %q, want %q", err.Error(), want)
	}
}

func TestMissingParameterError(t *testing.T) {
	err := &MissingParameterError{Param: "key"}
	want := "rest: missing required parameter: key"
	if err.Error() != want {
		t.Fatalf("Error() = %q, want %q", err.Error(), want)
	}
}

func TestInvalidParameterError(t *testing.T) {
	inner := errors.New("parse error")
	err := &InvalidParameterError{Param: "revision", Err: inner}
	want := "rest: invalid parameter revision: parse error"
	if err.Error() != want {
		t.Fatalf("Error() = %q, want %q", err.Error(), want)
	}
	if err.Unwrap() != inner {
		t.Fatal("Unwrap() did not return inner error")
	}
}

func TestSSENotSupportedError(t *testing.T) {
	err := &SSENotSupportedError{}
	want := "rest: server-sent events not supported by response writer"
	if err.Error() != want {
		t.Fatalf("Error() = %q, want %q", err.Error(), want)
	}
}

func TestInvalidAggFuncError(t *testing.T) {
	err := &InvalidAggFuncError{Func: "median"}
	want := "rest: invalid aggregation function: median"
	if err.Error() != want {
		t.Fatalf("Error() = %q, want %q", err.Error(), want)
	}
}

// ---------------------------------------------------------------------------
// mapHTTPError
// ---------------------------------------------------------------------------

func TestMapHTTPError_AllTypes(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want int
	}{
		{"KeyNotFound", &service.KeyNotFoundError{Key: "k"}, http.StatusNotFound},
		{"RevisionCompacted", &service.RevisionCompactedError{Requested: 1, Compacted: 5}, http.StatusRequestedRangeNotSatisfiable},
		{"RevisionNotFound", &service.RevisionNotFoundError{Revision: 10}, http.StatusNotFound},
		{"TransactionConflict", &service.TransactionConflictError{Key: "k"}, http.StatusConflict},
		{"WatchCanceled", &service.WatchCanceledError{Reason: "compact"}, http.StatusInternalServerError},
		{"LeaseNotFound", &service.LeaseNotFoundError{LeaseID: 1}, http.StatusNotFound},
		// The shape a pre-fix LeaseService.TimeToLive actually produced --
		// LeaseNotFoundError wrapped in ReadError -- not the bare sentinel
		// above (go-qrdb#387).
		{"LeaseNotFound under a read", &service.ReadError{Err: &service.LeaseNotFoundError{LeaseID: 1}}, http.StatusNotFound},
		{"LeaseExpired", &service.LeaseExpiredError{LeaseID: 1}, http.StatusNotFound},
		{"LeaseExists", &service.LeaseExistsError{LeaseID: 1}, http.StatusConflict},
		{"BatchError", &service.BatchError{Index: 0, Err: errors.New("fail")}, http.StatusInternalServerError},
		{"IndexNotFound", &service.IndexNotFoundError{Name: "idx"}, http.StatusNotFound},
		{"IndexExists", &service.IndexExistsError{Name: "idx"}, http.StatusConflict},
		{"IndexLimit", &service.IndexLimitError{Max: 2}, http.StatusTooManyRequests},
		{"MetricLimit", &service.MetricLimitError{Max: 2}, http.StatusTooManyRequests},
		{"TimeSeriesError", &service.TimeSeriesError{Op: "w", Err: errors.New("f")}, http.StatusInternalServerError},
		{"ConsistencyError", &service.ConsistencyError{Level: "strong", Reason: "stale"}, http.StatusPreconditionFailed},
		{"NotLeader", &service.NotLeaderError{ShardID: 1, LeaderID: 2}, http.StatusServiceUnavailable},
		{"ImportInvalidFormat", &service.ImportInvalidFormatError{Format: "xml"}, http.StatusBadRequest},
		{"ImportInvalidValueMode", &service.ImportInvalidValueModeError{Mode: "bad"}, http.StatusBadRequest},
		{"ImportMissingKeyField", &service.ImportMissingKeyFieldError{}, http.StatusBadRequest},
		{"ImportMissingValueField", &service.ImportMissingValueFieldError{}, http.StatusBadRequest},
		{"ImportParseError", &service.ImportParseError{Err: errors.New("parse")}, http.StatusBadRequest},
		{"ImportArchiveError", &service.ImportArchiveError{Err: errors.New("archive")}, http.StatusBadRequest},
		{"ImportTransactionAborted", &service.ImportTransactionAbortedError{Row: 1, Key: "k", Message: "fail"}, http.StatusConflict},
		{"DatabaseDropping", &database.DroppingError{Name: "reports"}, http.StatusConflict},
		{"DatabaseDropInProgress", &database.DropInProgressError{Name: "reports"}, http.StatusConflict},
		{"DefaultDatabaseDrop", &database.DefaultDatabaseDropError{Name: "system"}, http.StatusBadRequest},
		{"Unknown", errors.New("generic"), http.StatusInternalServerError},
	}
	for _, tt := range tests {
		got := mapHTTPError(tt.err)
		if got != tt.want {
			t.Fatalf("mapHTTPError(%s) = %d, want %d", tt.name, got, tt.want)
		}
	}
}

// ---------------------------------------------------------------------------
// Eventual-consistency read tests -- exercises ?consistency=eventual, which
// routes to the service's *Stale methods
// ---------------------------------------------------------------------------

func TestHandleKVGet_EventualConsistency_Success(t *testing.T) {
	kvSvc := &mockKVService{
		getFn: func(_ context.Context, key string) ([]byte, error) {
			if key != "test-key" {
				t.Fatalf("unexpected key: %s", key)
			}
			return []byte("stale-value"), nil
		},
	}
	srv := NewServer(kvSvc, newDefaultAdminSvc(), "127.0.0.1:0")

	req := httptest.NewRequest(http.MethodGet, "/kv/test-key?consistency=eventual", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)
	if got := rec.Body.String(); got != "stale-value" {
		t.Fatalf("body = %q, want %q", got, "stale-value")
	}
}

func TestHandleKVGet_EventualConsistency_NotFound(t *testing.T) {
	kvSvc := &mockKVService{
		getFn: func(_ context.Context, _ string) ([]byte, error) {
			return nil, &service.KeyNotFoundError{Key: "missing"}
		},
	}
	srv := NewServer(kvSvc, newDefaultAdminSvc(), "127.0.0.1:0")

	req := httptest.NewRequest(http.MethodGet, "/kv/missing?consistency=eventual", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusNotFound)
}

func TestHandleKVList_EventualConsistency_Success(t *testing.T) {
	kvSvc := &mockKVService{
		listFn: func(_ context.Context, prefix string) ([]string, error) {
			if prefix != "app/" {
				t.Fatalf("unexpected prefix: %s", prefix)
			}
			return []string{"app/key1", "app/key2"}, nil
		},
	}
	srv := NewServer(kvSvc, newDefaultAdminSvc(), "127.0.0.1:0")

	req := httptest.NewRequest(http.MethodGet, "/kv?prefix=app/&consistency=eventual", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusOK)

	var resp kvListResponse
	decodeJSON(t, rec, &resp)
	if len(resp.Keys) != 2 {
		t.Fatalf("keys count = %d, want 2", len(resp.Keys))
	}
}

func TestHandleKVList_EventualConsistency_ServiceError(t *testing.T) {
	kvSvc := &mockKVService{
		listFn: func(_ context.Context, _ string) ([]string, error) {
			return nil, errors.New("storage failure")
		},
	}
	srv := NewServer(kvSvc, newDefaultAdminSvc(), "127.0.0.1:0")

	req := httptest.NewRequest(http.MethodGet, "/kv?prefix=app/&consistency=eventual", nil)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusInternalServerError)
}

// ---------------------------------------------------------------------------
// KV Put body read error
// ---------------------------------------------------------------------------

// errorReader is an io.ReadCloser that always returns an error.
type errorReader struct{}

func (errorReader) Read([]byte) (int, error) { return 0, errors.New("read failure") }
func (errorReader) Close() error             { return nil }

func TestHandleKVPut_BodyReadError(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	req := httptest.NewRequest(http.MethodPut, "/kv/test-key", errorReader{})
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

// ---------------------------------------------------------------------------
// Direct handler calls with nil services (defensive guard coverage)
// ---------------------------------------------------------------------------
// These test the nil-service checks inside handlers that are normally
// unreachable through dispatch because routes are conditionally registered.
// Calling the handler directly on a server without the service exercises
// the defensive guard.

func TestHandleCreateUser_NilService_Direct(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	body := `{"username":"alice","password":"pass"}`
	req := httptest.NewRequest(http.MethodPost, "/users", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.handleCreateUser(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleListUsers_NilService_Direct(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	req := httptest.NewRequest(http.MethodGet, "/users/list", nil)
	rec := httptest.NewRecorder()
	srv.handleListUsers(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleUser_NilService_Direct(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	req := httptest.NewRequest(http.MethodGet, "/users/9001", nil)
	rec := httptest.NewRecorder()
	srv.handleUser(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleCreateRole_NilService_Direct(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	body := `{"name":"admin","permissions":["kv:put"]}`
	req := httptest.NewRequest(http.MethodPost, "/roles", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.handleCreateRole(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleListRoles_NilService_Direct(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	req := httptest.NewRequest(http.MethodGet, "/roles/list", nil)
	rec := httptest.NewRecorder()
	srv.handleListRoles(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleRole_NilService_Direct(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	req := httptest.NewRequest(http.MethodGet, "/roles/role-001", nil)
	rec := httptest.NewRecorder()
	srv.handleRole(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleAssignRole_NilService_Direct(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	body := `{"user_id":"1","role_id":"r1"}`
	req := httptest.NewRequest(http.MethodPost, "/roles/assign", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.handleAssignRole(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleUnassignRole_NilService_Direct(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	body := `{"user_id":"1","role_id":"r1"}`
	req := httptest.NewRequest(http.MethodPost, "/roles/unassign", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.handleUnassignRole(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleIssueCert_NilService_Direct(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	body := `{"username":"alice","csrPEM":"csr-pem"}`
	req := httptest.NewRequest(http.MethodPost, "/certs/issue", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.handleIssueCert(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleEnrollCert_NilService_Direct(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	body := `{"username":"alice","certPEM":"leaf-pem"}`
	req := httptest.NewRequest(http.MethodPost, "/certs/enroll", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.handleEnrollCert(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleRevokeCert_NilService_Direct(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	body := `{"serial":"abc123"}`
	req := httptest.NewRequest(http.MethodPost, "/certs/revoke", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.handleRevokeCert(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleListCerts_NilService_Direct(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	req := httptest.NewRequest(http.MethodGet, "/certs/list?tenantID=t1", nil)
	rec := httptest.NewRecorder()
	srv.handleListCerts(rec, req)

	assertStatus(t, rec, http.StatusNotImplemented)
}

// ---------------------------------------------------------------------------
// handleTSSeries empty metric via direct handler call
// ---------------------------------------------------------------------------

func TestHandleTSSeries_EmptyMetric_Direct(t *testing.T) {
	tsSvc := &mockTimeSeriesService{}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTimeSeries(tsSvc))

	// Path is exactly "/ts/series/" so after TrimPrefix the rest is "".
	req := httptest.NewRequest(http.MethodDelete, "/ts/series/", nil)
	rec := httptest.NewRecorder()
	srv.handleTSSeries(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

// ---------------------------------------------------------------------------
// handleCABootstrap empty cert bytes via direct handler call
// ---------------------------------------------------------------------------

func TestHandleCABootstrap_EmptyCert_Direct(t *testing.T) {
	// Construct a server with empty caBootstrapCert by calling the handler
	// directly (the route won't be registered because len(cert)==0).
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")

	req := httptest.NewRequest(http.MethodGet, "/v1/ca/bootstrap", nil)
	rec := httptest.NewRecorder()
	srv.handleCABootstrap(rec, req)

	assertStatus(t, rec, http.StatusServiceUnavailable)
}

// ---------------------------------------------------------------------------
// handleUser empty ID via direct handler call (defensive guard coverage)
// ---------------------------------------------------------------------------

func TestHandleUser_EmptyID_Direct(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
		WithUserService(&mockUserService{}))

	// Path "/users/" yields empty string after TrimPrefix.
	req := httptest.NewRequest(http.MethodGet, "/users/", nil)
	rec := httptest.NewRecorder()
	srv.handleUser(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

// ---------------------------------------------------------------------------
// handleRole empty ID via direct handler call (defensive guard coverage)
// ---------------------------------------------------------------------------

func TestHandleRole_EmptyID_Direct(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
		WithRoleService(&mockRoleService{}))

	// Path "/roles/" yields empty string after TrimPrefix.
	req := httptest.NewRequest(http.MethodGet, "/roles/", nil)
	rec := httptest.NewRecorder()
	srv.handleRole(rec, req)

	assertStatus(t, rec, http.StatusBadRequest)
}

// ---------------------------------------------------------------------------
// PutWithLease forward success via tryForwardWrite
// ---------------------------------------------------------------------------

func TestHandleKVPut_WithLeaseID_ForwardSuccess(t *testing.T) {
	// Set up a fake leader HTTP server that returns 200 with a response body.
	leaderSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	defer leaderSrv.Close()

	// Create a mock MVCC service that returns a NotLeader error with the
	// Raft address that resolves to our fake leader.
	mvccSvc := &mockMVCCService{
		putWithLeaseFn: func(_ context.Context, _ string, _ []byte, _ int64) (*kv.KeyValue, error) {
			return nil, &service.NotLeaderError{ShardID: 1, LeaderID: 2, LeaderAddress: "127.0.0.1:9001"}
		},
	}

	// Create a mock resolver that maps the Raft address to our fake leader.
	registry := NewPeerAdminRegistry("")
	registry.Register("127.0.0.1:9001", leaderSrv.URL)

	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
		WithMVCC(mvccSvc),
		WithLeaderForwarding(registry),
	)

	req := httptest.NewRequest(http.MethodPut, "/kv/test-key?lease-id=42",
		strings.NewReader("value-data"))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)

	// The server should forward to the leader and return the leader's response.
	assertStatus(t, rec, http.StatusOK)
}

// RestoreToRevision satisfies service.MVCCKVServicer.
func (m *mockMVCCService) RestoreToRevision(ctx context.Context, req *service.RestoreRevisionRequest) (*service.RestoreRevisionResult, error) {
	if m.restoreFn != nil {
		return m.restoreFn(ctx, req)
	}
	return nil, nil
}

// TestRESTServiceNotImplementedErrorHint verifies the optional Hint is appended to the message
// so refusals can name the remedy (e.g. "requires mode: raft").
func TestRESTServiceNotImplementedErrorHint(t *testing.T) {
	err := &ServiceNotImplementedError{Service: "watch", Hint: "requires mode: raft"}
	if got := err.Error(); !strings.Contains(got, "watch") || !strings.Contains(got, "requires mode: raft") {
		t.Fatalf("Error() = %q, want the service name and the hint", got)
	}
	bare := &ServiceNotImplementedError{Service: "watch"}
	if strings.Contains(bare.Error(), ":  ") || strings.HasSuffix(bare.Error(), ": ") {
		t.Fatalf("Error() without hint = %q, must not carry a dangling separator", bare.Error())
	}
}
