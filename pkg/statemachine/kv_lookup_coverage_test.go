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

//go:build codec_json && raft

package statemachine

import (
	"errors"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
)

// lookupMVCCCall is the Range call a lookup made on lookupEchoMVCCStore.
type lookupMVCCCall struct {
	start, end          string
	revision, limit     int64
	countOnly, keysOnly bool
}

// lookupEchoMVCCStore returns the arguments of each Range call as its result,
// and 42 as the store's revision.
type lookupEchoMVCCStore struct{ kvMockMVCCStore }

func (m *lookupEchoMVCCStore) Range(start, end []byte, revision, limit int64, countOnly, keysOnly bool) (interface{}, int64, error) {
	return lookupMVCCCall{string(start), string(end), revision, limit, countOnly, keysOnly}, 42, nil
}

// lookupEchoIndexManager returns the arguments of each call as its result.
type lookupEchoIndexManager struct{ kvMockIndexManager }

func (m *lookupEchoIndexManager) Query(indexName string, value []byte) ([][]byte, error) {
	return [][]byte{[]byte(indexName), value}, nil
}

func (m *lookupEchoIndexManager) Scan(indexName string, start, end []byte) (map[string][][]byte, error) {
	return map[string][][]byte{indexName: {start, end}}, nil
}

func (m *lookupEchoIndexManager) List() ([]interface{}, error) {
	return []interface{}{"idx"}, nil
}

// lookupTSCall is the call a lookup made on lookupEchoTimeSeriesStore.
type lookupTSCall struct {
	method, metric string
	startNs, endNs int64
	fn             byte
	intervalNs     int64
	request        interface{}
}

// lookupEchoTimeSeriesStore returns the method and arguments of each call as
// its result.
type lookupEchoTimeSeriesStore struct{ kvMockTimeSeriesStore }

func (m *lookupEchoTimeSeriesStore) QueryRange(metric string, startNs, endNs int64) (interface{}, error) {
	return lookupTSCall{method: "range", metric: metric, startNs: startNs, endNs: endNs}, nil
}

func (m *lookupEchoTimeSeriesStore) QueryAggregate(metric string, startNs, endNs int64, fn byte, intervalNs int64) (interface{}, error) {
	return lookupTSCall{method: "aggregate", metric: metric, startNs: startNs, endNs: endNs, fn: fn, intervalNs: intervalNs}, nil
}

func (m *lookupEchoTimeSeriesStore) QueryRich(request interface{}) (interface{}, error) {
	return lookupTSCall{method: "rich", request: request}, nil
}

func (m *lookupEchoTimeSeriesStore) GetRetentionPolicy(metric string) (interface{}, error) {
	return lookupTSCall{method: "retention", metric: metric}, nil
}

func (m *lookupEchoTimeSeriesStore) ListMetrics(prefix string, limit int) ([]string, error) {
	return []string{prefix, strconv.Itoa(limit)}, nil
}

// requireLookupResult fails the test unless the lookup returned what the store
// was asked for.
func requireLookupResult(t *testing.T, got, want interface{}) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("lookup returned %#v, want %#v", got, want)
	}
}

// ---------------------------------------------------------------------------
// lookupIndex: nil-guard branches for pointer and value variants
// ---------------------------------------------------------------------------

func TestKVLookup_IndexQuery_NotConfigured(t *testing.T) {
	k := newTestKVSM()
	_, err := k.Lookup(index.IndexQueryRequest{IndexName: "idx", Value: []byte("v")})
	var sncErr *ServiceNotConfiguredError
	if !errors.As(err, &sncErr) {
		t.Fatalf("expected ServiceNotConfiguredError, got %T: %v", err, err)
	}
	if sncErr.Service != "index" {
		t.Fatalf("expected service 'index', got %q", sncErr.Service)
	}
}

func TestKVLookup_IndexScan_NotConfigured(t *testing.T) {
	k := newTestKVSM()
	_, err := k.Lookup(index.IndexScanRequest{IndexName: "idx", Start: []byte("a"), End: []byte("z")})
	var sncErr *ServiceNotConfiguredError
	if !errors.As(err, &sncErr) {
		t.Fatalf("expected ServiceNotConfiguredError, got %T: %v", err, err)
	}
}

func TestKVLookup_IndexList_NotConfigured(t *testing.T) {
	k := newTestKVSM()
	_, err := k.Lookup(index.IndexListRequest{})
	var sncErr *ServiceNotConfiguredError
	if !errors.As(err, &sncErr) {
		t.Fatalf("expected ServiceNotConfiguredError, got %T: %v", err, err)
	}
}

func TestKVLookup_IndexQuery_WithManager(t *testing.T) {
	idx := &lookupEchoIndexManager{}
	k := newTestKVSM(WithKVIndexManager(idx))
	got, err := k.Lookup(index.IndexQueryRequest{IndexName: "idx", Value: []byte("v")})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	requireLookupResult(t, got, [][]byte{[]byte("idx"), []byte("v")})
}

func TestKVLookup_IndexScan_WithManager(t *testing.T) {
	idx := &lookupEchoIndexManager{}
	k := newTestKVSM(WithKVIndexManager(idx))
	got, err := k.Lookup(index.IndexScanRequest{IndexName: "idx", Start: []byte("a"), End: []byte("z")})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	requireLookupResult(t, got, map[string][][]byte{"idx": {[]byte("a"), []byte("z")}})
}

func TestKVLookup_IndexList_WithManager(t *testing.T) {
	idx := &lookupEchoIndexManager{}
	k := newTestKVSM(WithKVIndexManager(idx))
	got, err := k.Lookup(index.IndexListRequest{})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	requireLookupResult(t, got, []interface{}{"idx"})
}

// ---------------------------------------------------------------------------
// lookupLease: nil-guard branches for pointer and value variants
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// lookupMVCC: nil-guard branches for pointer and value variants
// ---------------------------------------------------------------------------

func TestKVLookup_MVCCGet_Pointer_NotConfigured(t *testing.T) {
	k := newTestKVSM()
	_, err := k.Lookup(&MVCCGetQuery{Key: []byte("k")})
	var sncErr *ServiceNotConfiguredError
	if !errors.As(err, &sncErr) {
		t.Fatalf("expected ServiceNotConfiguredError, got %T: %v", err, err)
	}
	if sncErr.Service != "mvcc" {
		t.Fatalf("expected service 'mvcc', got %q", sncErr.Service)
	}
}

func TestKVLookup_MVCCGetAtRevision_Value_NotConfigured(t *testing.T) {
	k := newTestKVSM()
	_, err := k.Lookup(MVCCGetAtRevisionQuery{Key: []byte("k"), Revision: 1})
	var sncErr *ServiceNotConfiguredError
	if !errors.As(err, &sncErr) {
		t.Fatalf("expected ServiceNotConfiguredError, got %T: %v", err, err)
	}
}

func TestKVLookup_MVCCGetAtRevision_Pointer_NotConfigured(t *testing.T) {
	k := newTestKVSM()
	_, err := k.Lookup(&MVCCGetAtRevisionQuery{Key: []byte("k"), Revision: 1})
	var sncErr *ServiceNotConfiguredError
	if !errors.As(err, &sncErr) {
		t.Fatalf("expected ServiceNotConfiguredError, got %T: %v", err, err)
	}
}

func TestKVLookup_MVCCRange_Value_NotConfigured(t *testing.T) {
	k := newTestKVSM()
	_, err := k.Lookup(MVCCRangeQuery{Start: []byte("a"), End: []byte("z")})
	var sncErr *ServiceNotConfiguredError
	if !errors.As(err, &sncErr) {
		t.Fatalf("expected ServiceNotConfiguredError, got %T: %v", err, err)
	}
}

func TestKVLookup_MVCCRange_Pointer_NotConfigured(t *testing.T) {
	k := newTestKVSM()
	_, err := k.Lookup(&MVCCRangeQuery{Start: []byte("a"), End: []byte("z")})
	var sncErr *ServiceNotConfiguredError
	if !errors.As(err, &sncErr) {
		t.Fatalf("expected ServiceNotConfiguredError, got %T: %v", err, err)
	}
}

func TestKVLookup_MVCCRevision_Value_NotConfigured(t *testing.T) {
	k := newTestKVSM()
	_, err := k.Lookup(MVCCRevisionQuery{})
	var sncErr *ServiceNotConfiguredError
	if !errors.As(err, &sncErr) {
		t.Fatalf("expected ServiceNotConfiguredError, got %T: %v", err, err)
	}
}

func TestKVLookup_MVCCRevision_Pointer_NotConfigured(t *testing.T) {
	k := newTestKVSM()
	_, err := k.Lookup(&MVCCRevisionQuery{})
	var sncErr *ServiceNotConfiguredError
	if !errors.As(err, &sncErr) {
		t.Fatalf("expected ServiceNotConfiguredError, got %T: %v", err, err)
	}
}

func TestKVLookup_MVCCGet_Pointer_WithStore(t *testing.T) {
	mvcc := &lookupEchoMVCCStore{}
	k := newTestKVSM(WithKVMVCCStore(mvcc))
	got, err := k.Lookup(&MVCCGetQuery{Key: []byte("k")})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	requireLookupResult(t, got, lookupMVCCCall{start: "k", limit: 1})
}

func TestKVLookup_MVCCGetAtRevision_Pointer_WithStore(t *testing.T) {
	mvcc := &lookupEchoMVCCStore{}
	k := newTestKVSM(WithKVMVCCStore(mvcc))
	got, err := k.Lookup(&MVCCGetAtRevisionQuery{Key: []byte("k"), Revision: 5})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	requireLookupResult(t, got, lookupMVCCCall{start: "k", revision: 5, limit: 1})
}

func TestKVLookup_MVCCRange_Pointer_WithStore(t *testing.T) {
	mvcc := &lookupEchoMVCCStore{}
	k := newTestKVSM(WithKVMVCCStore(mvcc))
	got, err := k.Lookup(&MVCCRangeQuery{Start: []byte("a"), End: []byte("z"), Limit: 10})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	requireLookupResult(t, got, lookupMVCCCall{start: "a", end: "z", limit: 10})
}

func TestKVLookup_MVCCRevision_Value_WithStore(t *testing.T) {
	mvcc := &lookupEchoMVCCStore{}
	k := newTestKVSM(WithKVMVCCStore(mvcc))
	got, err := k.Lookup(MVCCRevisionQuery{})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	requireLookupResult(t, got, int64(42))
}

func TestKVLookup_MVCCRevision_Pointer_WithStore(t *testing.T) {
	mvcc := &lookupEchoMVCCStore{}
	k := newTestKVSM(WithKVMVCCStore(mvcc))
	got, err := k.Lookup(&MVCCRevisionQuery{})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	requireLookupResult(t, got, int64(42))
}

// ---------------------------------------------------------------------------
// lookupTimeSeries: nil-guard branches for all query type variants
// ---------------------------------------------------------------------------

var (
	tsStart = time.Now().Add(-time.Hour)
	tsEnd   = time.Now()
)

func TestKVLookup_TSQueryRequest_Value_NotConfigured(t *testing.T) {
	k := newTestKVSM()
	_, err := k.Lookup(timeseries.TSQueryRequest{Metric: "cpu", Start: tsStart, End: tsEnd})
	var sncErr *ServiceNotConfiguredError
	if !errors.As(err, &sncErr) {
		t.Fatalf("expected ServiceNotConfiguredError, got %T: %v", err, err)
	}
	if sncErr.Service != "timeseries" {
		t.Fatalf("expected service 'timeseries', got %q", sncErr.Service)
	}
}

func TestKVLookup_TSQueryRequest_Pointer_NotConfigured(t *testing.T) {
	k := newTestKVSM()
	_, err := k.Lookup(&timeseries.TSQueryRequest{Metric: "cpu", Start: tsStart, End: tsEnd})
	var sncErr *ServiceNotConfiguredError
	if !errors.As(err, &sncErr) {
		t.Fatalf("expected ServiceNotConfiguredError, got %T: %v", err, err)
	}
}

func TestKVLookup_TSAggregateRequest_Value_NotConfigured(t *testing.T) {
	k := newTestKVSM()
	_, err := k.Lookup(timeseries.TSAggregateRequest{Metric: "cpu", Start: tsStart, End: tsEnd})
	var sncErr *ServiceNotConfiguredError
	if !errors.As(err, &sncErr) {
		t.Fatalf("expected ServiceNotConfiguredError, got %T: %v", err, err)
	}
}

func TestKVLookup_TSAggregateRequest_Pointer_NotConfigured(t *testing.T) {
	k := newTestKVSM()
	_, err := k.Lookup(&timeseries.TSAggregateRequest{Metric: "cpu", Start: tsStart, End: tsEnd})
	var sncErr *ServiceNotConfiguredError
	if !errors.As(err, &sncErr) {
		t.Fatalf("expected ServiceNotConfiguredError, got %T: %v", err, err)
	}
}

func TestKVLookup_TSRichQueryRequest_Value_NotConfigured(t *testing.T) {
	k := newTestKVSM()
	_, err := k.Lookup(timeseries.TSRichQueryRequest{})
	var sncErr *ServiceNotConfiguredError
	if !errors.As(err, &sncErr) {
		t.Fatalf("expected ServiceNotConfiguredError, got %T: %v", err, err)
	}
}

func TestKVLookup_TSRichQueryRequest_Pointer_NotConfigured(t *testing.T) {
	k := newTestKVSM()
	_, err := k.Lookup(&timeseries.TSRichQueryRequest{})
	var sncErr *ServiceNotConfiguredError
	if !errors.As(err, &sncErr) {
		t.Fatalf("expected ServiceNotConfiguredError, got %T: %v", err, err)
	}
}

func TestKVLookup_TSGetRetentionRequest_Value_NotConfigured(t *testing.T) {
	k := newTestKVSM()
	_, err := k.Lookup(timeseries.TSGetRetentionRequest{Metric: "cpu"})
	var sncErr *ServiceNotConfiguredError
	if !errors.As(err, &sncErr) {
		t.Fatalf("expected ServiceNotConfiguredError, got %T: %v", err, err)
	}
}

func TestKVLookup_TSGetRetentionRequest_Pointer_NotConfigured(t *testing.T) {
	k := newTestKVSM()
	_, err := k.Lookup(&timeseries.TSGetRetentionRequest{Metric: "cpu"})
	var sncErr *ServiceNotConfiguredError
	if !errors.As(err, &sncErr) {
		t.Fatalf("expected ServiceNotConfiguredError, got %T: %v", err, err)
	}
}

func TestKVLookup_TSListMetricsRequest_Value_NotConfigured(t *testing.T) {
	k := newTestKVSM()
	_, err := k.Lookup(timeseries.TSListMetricsRequest{Prefix: "cpu", Limit: 10})
	var sncErr *ServiceNotConfiguredError
	if !errors.As(err, &sncErr) {
		t.Fatalf("expected ServiceNotConfiguredError, got %T: %v", err, err)
	}
}

func TestKVLookup_TSListMetricsRequest_Pointer_NotConfigured(t *testing.T) {
	k := newTestKVSM()
	_, err := k.Lookup(&timeseries.TSListMetricsRequest{Prefix: "cpu", Limit: 10})
	var sncErr *ServiceNotConfiguredError
	if !errors.As(err, &sncErr) {
		t.Fatalf("expected ServiceNotConfiguredError, got %T: %v", err, err)
	}
}

func TestKVLookup_TSQueryRequest_Value_WithStore(t *testing.T) {
	ts := &lookupEchoTimeSeriesStore{}
	k := newTestKVSM(WithKVTimeSeriesStore(ts))
	got, err := k.Lookup(timeseries.TSQueryRequest{Metric: "cpu", Start: tsStart, End: tsEnd})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	requireLookupResult(t, got, lookupTSCall{method: "range", metric: "cpu", startNs: tsStart.UnixNano(), endNs: tsEnd.UnixNano()})
}

func TestKVLookup_TSQueryRequest_Pointer_WithStore(t *testing.T) {
	ts := &lookupEchoTimeSeriesStore{}
	k := newTestKVSM(WithKVTimeSeriesStore(ts))
	got, err := k.Lookup(&timeseries.TSQueryRequest{Metric: "cpu", Start: tsStart, End: tsEnd})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	requireLookupResult(t, got, lookupTSCall{method: "range", metric: "cpu", startNs: tsStart.UnixNano(), endNs: tsEnd.UnixNano()})
}

func TestKVLookup_TSAggregateRequest_Value_WithStore(t *testing.T) {
	ts := &lookupEchoTimeSeriesStore{}
	k := newTestKVSM(WithKVTimeSeriesStore(ts))
	got, err := k.Lookup(timeseries.TSAggregateRequest{Metric: "cpu", Start: tsStart, End: tsEnd})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	requireLookupResult(t, got, lookupTSCall{method: "aggregate", metric: "cpu", startNs: tsStart.UnixNano(), endNs: tsEnd.UnixNano()})
}

func TestKVLookup_TSAggregateRequest_Pointer_WithStore(t *testing.T) {
	ts := &lookupEchoTimeSeriesStore{}
	k := newTestKVSM(WithKVTimeSeriesStore(ts))
	got, err := k.Lookup(&timeseries.TSAggregateRequest{Metric: "cpu", Start: tsStart, End: tsEnd})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	requireLookupResult(t, got, lookupTSCall{method: "aggregate", metric: "cpu", startNs: tsStart.UnixNano(), endNs: tsEnd.UnixNano()})
}

func TestKVLookup_TSRichQueryRequest_Value_WithStore(t *testing.T) {
	ts := &lookupEchoTimeSeriesStore{}
	k := newTestKVSM(WithKVTimeSeriesStore(ts))
	request := &timeseries.QueryRequest{}
	got, err := k.Lookup(timeseries.TSRichQueryRequest{Request: request})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	requireLookupResult(t, got, lookupTSCall{method: "rich", request: request})
}

func TestKVLookup_TSRichQueryRequest_Pointer_WithStore(t *testing.T) {
	ts := &lookupEchoTimeSeriesStore{}
	k := newTestKVSM(WithKVTimeSeriesStore(ts))
	request := &timeseries.QueryRequest{}
	got, err := k.Lookup(&timeseries.TSRichQueryRequest{Request: request})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	requireLookupResult(t, got, lookupTSCall{method: "rich", request: request})
}

func TestKVLookup_TSGetRetentionRequest_Value_WithStore(t *testing.T) {
	ts := &lookupEchoTimeSeriesStore{}
	k := newTestKVSM(WithKVTimeSeriesStore(ts))
	got, err := k.Lookup(timeseries.TSGetRetentionRequest{Metric: "cpu"})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	requireLookupResult(t, got, lookupTSCall{method: "retention", metric: "cpu"})
}

func TestKVLookup_TSGetRetentionRequest_Pointer_WithStore(t *testing.T) {
	ts := &lookupEchoTimeSeriesStore{}
	k := newTestKVSM(WithKVTimeSeriesStore(ts))
	got, err := k.Lookup(&timeseries.TSGetRetentionRequest{Metric: "cpu"})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	requireLookupResult(t, got, lookupTSCall{method: "retention", metric: "cpu"})
}

func TestKVLookup_TSListMetricsRequest_Value_WithStore(t *testing.T) {
	ts := &lookupEchoTimeSeriesStore{}
	k := newTestKVSM(WithKVTimeSeriesStore(ts))
	got, err := k.Lookup(timeseries.TSListMetricsRequest{Prefix: "cpu", Limit: 5})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	requireLookupResult(t, got, []string{"cpu", "5"})
}

func TestKVLookup_TSListMetricsRequest_Pointer_WithStore(t *testing.T) {
	ts := &lookupEchoTimeSeriesStore{}
	k := newTestKVSM(WithKVTimeSeriesStore(ts))
	got, err := k.Lookup(&timeseries.TSListMetricsRequest{Prefix: "cpu", Limit: 5})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	requireLookupResult(t, got, []string{"cpu", "5"})
}
