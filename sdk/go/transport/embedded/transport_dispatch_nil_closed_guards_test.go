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

package embedded

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ===========================================================================
// Vector methods — nil service + closed paths
//
// The full VectorServicer interface is very large and the embedded transport
// merely delegates to it. These tests hold the guard clauses (closed + nil
// service) of every method: each refuses with a typed error.
// ===========================================================================

func TestEmbeddedVector_AllMethods_NilService(t *testing.T) {
	tr := newExtTransport(t)
	ctx := context.Background()
	var ne *NilServiceError

	cases := []struct {
		name string
		call func() error
	}{
		{"CreateNamespace", func() error { _, e := tr.CreateNamespace(ctx, &transport.CreateNamespaceRequest{}); return e }},
		{"DeleteNamespace", func() error { _, e := tr.DeleteNamespace(ctx, &transport.DeleteNamespaceRequest{}); return e }},
		{"ListNamespaces", func() error { _, e := tr.ListNamespaces(ctx, &transport.ListNamespacesRequest{}); return e }},
		{"GetNamespaceInfo", func() error { _, e := tr.GetNamespaceInfo(ctx, &transport.GetNamespaceInfoRequest{}); return e }},
		{"UpsertVector", func() error { _, e := tr.UpsertVector(ctx, &transport.UpsertVectorRequest{}); return e }},
		{"GetVector", func() error { _, e := tr.GetVector(ctx, &transport.GetVectorRequest{}); return e }},
		{"DeleteVector", func() error { _, e := tr.DeleteVector(ctx, &transport.DeleteVectorRequest{}); return e }},
		{"BatchUpsert", func() error { _, e := tr.BatchUpsert(ctx, &transport.BatchUpsertRequest{}); return e }},
		{"BatchDeleteVectors", func() error {
			_, e := tr.BatchDeleteVectors(ctx, &transport.BatchDeleteVectorsRequest{})
			return e
		}},
		{"ListVectors", func() error { _, e := tr.ListVectors(ctx, &transport.ListVectorsRequest{}); return e }},
		{"UpdateMetadata", func() error {
			_, e := tr.UpdateMetadata(ctx, &transport.UpdateVectorMetadataRequest{})
			return e
		}},
		{"SearchSimilar", func() error { _, e := tr.SearchSimilar(ctx, &transport.SearchSimilarRequest{}); return e }},
		{"SearchByMetadata", func() error { _, e := tr.SearchByMetadata(ctx, &transport.SearchByMetadataRequest{}); return e }},
		{"HybridSearch", func() error { _, e := tr.HybridSearch(ctx, &transport.HybridSearchRequest{}); return e }},
		{"SearchByID", func() error { _, e := tr.SearchByID(ctx, &transport.SearchByIDRequest{}); return e }},
		{"RebuildIndex", func() error { _, e := tr.RebuildIndex(ctx, &transport.RebuildIndexRequest{}); return e }},
		{"GetRebuildProgress", func() error {
			_, e := tr.GetRebuildProgress(ctx, &transport.GetRebuildProgressRequest{})
			return e
		}},
		{"GetIndexStats", func() error { _, e := tr.GetIndexStats(ctx, &transport.GetIndexStatsRequest{}); return e }},
		{"CompactNamespace", func() error {
			_, e := tr.CompactNamespace(ctx, &transport.CompactNamespaceRequest{})
			return e
		}},
		{"GetCompactionProgress", func() error {
			_, e := tr.GetCompactionProgress(ctx, &transport.GetCompactionProgressRequest{})
			return e
		}},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := c.call()
			if !errors.As(err, &ne) {
				t.Fatalf("expected NilServiceError, got %T: %v", err, err)
			}
		})
	}
}

func TestEmbeddedVector_AllMethods_Closed(t *testing.T) {
	tr := closedExtTransport(t)
	ctx := context.Background()
	var ce *transport.ClosedError

	cases := []struct {
		name string
		call func() error
	}{
		{"CreateNamespace", func() error { _, e := tr.CreateNamespace(ctx, &transport.CreateNamespaceRequest{}); return e }},
		{"DeleteNamespace", func() error { _, e := tr.DeleteNamespace(ctx, &transport.DeleteNamespaceRequest{}); return e }},
		{"ListNamespaces", func() error { _, e := tr.ListNamespaces(ctx, &transport.ListNamespacesRequest{}); return e }},
		{"GetNamespaceInfo", func() error { _, e := tr.GetNamespaceInfo(ctx, &transport.GetNamespaceInfoRequest{}); return e }},
		{"UpsertVector", func() error { _, e := tr.UpsertVector(ctx, &transport.UpsertVectorRequest{}); return e }},
		{"GetVector", func() error { _, e := tr.GetVector(ctx, &transport.GetVectorRequest{}); return e }},
		{"DeleteVector", func() error { _, e := tr.DeleteVector(ctx, &transport.DeleteVectorRequest{}); return e }},
		{"BatchUpsert", func() error { _, e := tr.BatchUpsert(ctx, &transport.BatchUpsertRequest{}); return e }},
		{"BatchDeleteVectors", func() error {
			_, e := tr.BatchDeleteVectors(ctx, &transport.BatchDeleteVectorsRequest{})
			return e
		}},
		{"ListVectors", func() error { _, e := tr.ListVectors(ctx, &transport.ListVectorsRequest{}); return e }},
		{"UpdateMetadata", func() error {
			_, e := tr.UpdateMetadata(ctx, &transport.UpdateVectorMetadataRequest{})
			return e
		}},
		{"SearchSimilar", func() error { _, e := tr.SearchSimilar(ctx, &transport.SearchSimilarRequest{}); return e }},
		{"SearchByMetadata", func() error { _, e := tr.SearchByMetadata(ctx, &transport.SearchByMetadataRequest{}); return e }},
		{"HybridSearch", func() error { _, e := tr.HybridSearch(ctx, &transport.HybridSearchRequest{}); return e }},
		{"SearchByID", func() error { _, e := tr.SearchByID(ctx, &transport.SearchByIDRequest{}); return e }},
		{"RebuildIndex", func() error { _, e := tr.RebuildIndex(ctx, &transport.RebuildIndexRequest{}); return e }},
		{"GetRebuildProgress", func() error {
			_, e := tr.GetRebuildProgress(ctx, &transport.GetRebuildProgressRequest{})
			return e
		}},
		{"GetIndexStats", func() error { _, e := tr.GetIndexStats(ctx, &transport.GetIndexStatsRequest{}); return e }},
		{"CompactNamespace", func() error {
			_, e := tr.CompactNamespace(ctx, &transport.CompactNamespaceRequest{})
			return e
		}},
		{"GetCompactionProgress", func() error {
			_, e := tr.GetCompactionProgress(ctx, &transport.GetCompactionProgressRequest{})
			return e
		}},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := c.call()
			if !errors.As(err, &ce) {
				t.Fatalf("expected ClosedError, got %T: %v", err, err)
			}
		})
	}
}

// ===========================================================================
// Dispatch handlers — each method name reaches its handle* through Request
// ===========================================================================

func TestEmbeddedDispatch_HandlersBadRequest(t *testing.T) {
	tr := newExtTransport(t,
		WithLeaseService(&mockLeaseService{}),
		WithTimeSeriesService(&mockTSService{}),
		WithWatchService(&mockWatchService{}),
		WithCeremonyService(&mockCeremonyService{}),
		WithCeremonyCA(&mockCeremonyCA{}),
	)

	ctx := context.Background()

	// Every dispatch handler with a typed request returns InvalidRequestError
	// when the request type does not match.
	bad := "not-the-right-type"
	cases := []string{
		"PutWithLease", "GetRevision", "GetAtRevision", "Range", "Compact",
		"ExecuteTransaction", "ExecuteBatch", "Watch", "WatchPrefix",
		"LeaseGrant", "LeaseRevoke", "LeaseKeepAlive", "LeaseTimeToLive",
		"TSWrite", "TSWriteBatch", "TSQuery", "TSAggregate", "TSWritePoint",
		"TSRichQuery", "TSDeleteSeries", "TSGetRetention", "TSSetRetention",
		"TSListMetrics",
		"CreateNamespace", "DeleteNamespace", "ListNamespaces", "GetNamespaceInfo",
		"UpsertVector", "GetVector", "DeleteVector", "BatchUpsert", "BatchDeleteVectors",
		"ListVectors", "UpdateMetadata", "SearchSimilar", "SearchByMetadata",
		"HybridSearch", "SearchByID", "RebuildIndex", "GetRebuildProgress",
		"GetIndexStats", "CompactNamespace", "GetCompactionProgress",
		"RetireJoinIdentity",
	}
	for _, m := range cases {
		t.Run(m, func(t *testing.T) {
			err := tr.Request(ctx, m, bad, nil)
			var ie *InvalidRequestError
			if !errors.As(err, &ie) {
				t.Fatalf("expected InvalidRequestError, got %T: %v", err, err)
			}
		})
	}
}

func TestEmbeddedDispatch_TSHandlers_Success(t *testing.T) {
	// calls records what each write handler passed to the service.
	var calls []string
	tr := newExtTransport(t, WithTimeSeriesService(&mockTSService{
		writeFn: func(_ context.Context, metric string, _ float64, _ time.Time, _ map[string]string) error {
			calls = append(calls, "Write "+metric)
			return nil
		},
		writeBatchFn: func(_ context.Context, points []timeseries.DataPoint) error {
			for i := range points {
				calls = append(calls, "WriteBatch "+points[i].Metric)
			}
			return nil
		},
		writePointFn: func(_ context.Context, point *timeseries.DataPoint) error {
			calls = append(calls, "WritePoint "+point.Metric)
			return nil
		},
		deleteFn: func(_ context.Context, req *timeseries.DeleteRequest) error {
			calls = append(calls, "DeleteSeries "+req.Metric)
			return nil
		},
		setRetFn: func(metric string, policy *timeseries.RetentionPolicy) error {
			calls = append(calls, "SetRetentionPolicy "+metric+" "+policy.Duration.String())
			return nil
		},
	}))
	ctx := context.Background()
	wantCall := func(t *testing.T, want string) {
		t.Helper()
		if len(calls) != 1 || calls[0] != want {
			t.Fatalf("service calls = %q, want exactly %q", calls, want)
		}
	}

	t.Run("TSWrite", func(t *testing.T) {
		calls = nil
		if err := tr.Request(ctx, "TSWrite", &transport.TSDataPoint{Metric: "m", TimestampNs: 1}, nil); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
		wantCall(t, "Write m")
	})
	t.Run("TSWriteBatch", func(t *testing.T) {
		calls = nil
		if err := tr.Request(ctx, "TSWriteBatch", &tsWriteBatchRequest{Points: []transport.TSDataPoint{{Metric: "m", TimestampNs: 1}}}, nil); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
		wantCall(t, "WriteBatch m")
	})
	t.Run("TSQuery", func(t *testing.T) {
		var resp *transport.TSQueryResponse
		if err := tr.Request(ctx, "TSQuery", &transport.TSQueryRequest{Metric: "m"}, &resp); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
		if resp == nil || len(resp.Points) != 1 || resp.Points[0].Metric != "m" || resp.Points[0].Value != 1 {
			t.Fatalf("response = %+v, want the service's one point of metric m", resp)
		}
	})
	t.Run("TSAggregate", func(t *testing.T) {
		var resp *transport.TSAggregateResponse
		if err := tr.Request(ctx, "TSAggregate", &transport.TSAggregateRequest{Metric: "m"}, &resp); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
		if resp == nil || len(resp.Results) != 1 || resp.Results[0].Value != 100 || resp.Results[0].Count != 1 {
			t.Fatalf("response = %+v, want the service's one bucket", resp)
		}
	})
	t.Run("TSWritePoint", func(t *testing.T) {
		calls = nil
		if err := tr.Request(ctx, "TSWritePoint", &transport.TSDataPoint{Metric: "m", TimestampNs: 1}, nil); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
		wantCall(t, "WritePoint m")
	})
	t.Run("TSRichQuery", func(t *testing.T) {
		var resp *transport.TSRichQueryResponse
		if err := tr.Request(ctx, "TSRichQuery", &transport.TSRichQueryRequest{Metric: "m"}, &resp); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
		if resp == nil || resp.Metric != "m" || len(resp.Points) != 1 {
			t.Fatalf("response = %+v, want the service's one point of metric m", resp)
		}
	})
	t.Run("TSDeleteSeries", func(t *testing.T) {
		calls = nil
		var resp *transport.TSDeleteResponse
		if err := tr.Request(ctx, "TSDeleteSeries", &transport.TSDeleteRequest{Metric: "m"}, &resp); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
		if resp == nil {
			t.Fatal("the handler left the response unset")
		}
		wantCall(t, "DeleteSeries m")
	})
	t.Run("TSGetRetention", func(t *testing.T) {
		var resp *transport.TSGetRetentionResponse
		if err := tr.Request(ctx, "TSGetRetention", &transport.TSGetRetentionRequest{Metric: "m"}, &resp); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
		if resp == nil || resp.Policy == nil || resp.Policy.DurationNs != int64(24*time.Hour) {
			t.Fatalf("response = %+v, want the service's 24 h policy", resp)
		}
	})
	t.Run("TSSetRetention", func(t *testing.T) {
		calls = nil
		req := &transport.TSSetRetentionRequest{Metric: "m", Policy: &transport.TSRetentionPolicy{DurationNs: int64(time.Hour)}}
		if err := tr.Request(ctx, "TSSetRetention", req, nil); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
		wantCall(t, "SetRetentionPolicy m 1h0m0s")
	})
	t.Run("TSListMetrics", func(t *testing.T) {
		var resp *transport.TSListMetricsResponse
		if err := tr.Request(ctx, "TSListMetrics", &transport.TSListMetricsRequest{}, &resp); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
		if resp == nil || len(resp.Metrics) != 2 || resp.Metrics[0] != "cpu.usage" || resp.Metrics[1] != "mem.free" {
			t.Fatalf("response = %+v, want the service's two metrics", resp)
		}
	})
}

func TestEmbeddedDispatch_WatchHandlers_Success(t *testing.T) {
	tr := newExtTransport(t, WithWatchService(&mockWatchService{}))
	ctx := context.Background()

	t.Run("Watch", func(t *testing.T) {
		var resp <-chan transport.WatchResponse
		if err := tr.Request(ctx, "Watch", &watchRequest{Key: "k"}, &resp); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
		for range resp {
		}
	})
	t.Run("WatchPrefix", func(t *testing.T) {
		var resp <-chan transport.WatchResponse
		if err := tr.Request(ctx, "WatchPrefix", &watchPrefixRequest{Prefix: "p"}, &resp); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
		for range resp {
		}
	})
}

// ===========================================================================
// Typed error messages (errors.go)
// ===========================================================================

func TestEmbeddedErrors_OperationError(t *testing.T) {
	// InvalidRequestError and UnknownMethodError name the method that was
	// refused.
	t.Run("InvalidRequest", func(t *testing.T) {
		e := &InvalidRequestError{Method: "Foo"}
		if !strings.Contains(e.Error(), "Foo") {
			t.Fatalf("Error() = %q", e.Error())
		}
	})
	t.Run("UnknownMethod", func(t *testing.T) {
		e := &UnknownMethodError{Method: "Foo"}
		if !strings.Contains(e.Error(), "Foo") {
			t.Fatalf("Error() = %q", e.Error())
		}
	})
}

// ===========================================================================
// MVCC/Transaction/Batch nil + closed paths
// ===========================================================================

func TestEmbeddedMVCC_AllMethods_NilService(t *testing.T) {
	tr := newExtTransport(t)
	ctx := context.Background()
	var ne *NilServiceError

	t.Run("PutWithLease", func(t *testing.T) {
		_, err := tr.PutWithLease(ctx, "k", []byte("v"), 1)
		if !errors.As(err, &ne) {
			t.Fatalf("expected NilServiceError, got %T", err)
		}
	})
	t.Run("GetRevision", func(t *testing.T) {
		_, err := tr.GetRevision(ctx, "k")
		if !errors.As(err, &ne) {
			t.Fatalf("expected NilServiceError, got %T", err)
		}
	})
	t.Run("GetAtRevision", func(t *testing.T) {
		_, err := tr.GetAtRevision(ctx, "k", 1)
		if !errors.As(err, &ne) {
			t.Fatalf("expected NilServiceError, got %T", err)
		}
	})
	t.Run("Range", func(t *testing.T) {
		_, err := tr.Range(ctx, []byte("a"), []byte("z"), transport.RangeOptions{})
		if !errors.As(err, &ne) {
			t.Fatalf("expected NilServiceError, got %T", err)
		}
	})
	t.Run("Compact", func(t *testing.T) {
		err := tr.Compact(ctx, 1)
		if !errors.As(err, &ne) {
			t.Fatalf("expected NilServiceError, got %T", err)
		}
	})
	t.Run("CurrentRevision", func(t *testing.T) {
		_, err := tr.CurrentRevision(ctx)
		if !errors.As(err, &ne) {
			t.Fatalf("expected NilServiceError, got %T", err)
		}
	})
}

func TestEmbeddedMVCC_AllMethods_Closed(t *testing.T) {
	tr := closedExtTransport(t)
	ctx := context.Background()
	var ce *transport.ClosedError

	t.Run("PutWithLease", func(t *testing.T) {
		_, err := tr.PutWithLease(ctx, "k", []byte("v"), 1)
		if !errors.As(err, &ce) {
			t.Fatalf("expected ClosedError, got %T", err)
		}
	})
	t.Run("GetRevision", func(t *testing.T) {
		_, err := tr.GetRevision(ctx, "k")
		if !errors.As(err, &ce) {
			t.Fatalf("expected ClosedError, got %T", err)
		}
	})
	t.Run("GetAtRevision", func(t *testing.T) {
		_, err := tr.GetAtRevision(ctx, "k", 1)
		if !errors.As(err, &ce) {
			t.Fatalf("expected ClosedError, got %T", err)
		}
	})
	t.Run("Range", func(t *testing.T) {
		_, err := tr.Range(ctx, []byte("a"), []byte("z"), transport.RangeOptions{})
		if !errors.As(err, &ce) {
			t.Fatalf("expected ClosedError, got %T", err)
		}
	})
	t.Run("Compact", func(t *testing.T) {
		err := tr.Compact(ctx, 1)
		if !errors.As(err, &ce) {
			t.Fatalf("expected ClosedError, got %T", err)
		}
	})
	t.Run("CurrentRevision", func(t *testing.T) {
		_, err := tr.CurrentRevision(ctx)
		if !errors.As(err, &ce) {
			t.Fatalf("expected ClosedError, got %T", err)
		}
	})
}

func TestEmbeddedTransaction_NilService(t *testing.T) {
	tr := newExtTransport(t)
	_, err := tr.ExecuteTransaction(context.Background(), &transport.TransactionRequest{})
	var ne *NilServiceError
	if !errors.As(err, &ne) {
		t.Fatalf("expected NilServiceError, got %T", err)
	}
}

// TestEmbeddedTransaction_HasTransactionService pins that the transport
// reports the transaction service it was built with, not the method set:
// ExecuteTransaction exists either way, but only a transport built with
// WithTransactionService can apply a transaction.
func TestEmbeddedTransaction_HasTransactionService(t *testing.T) {
	if newExtTransport(t).HasTransactionService() {
		t.Error("HasTransactionService = true without WithTransactionService, want false")
	}
	if !newExtTransport(t, WithTransactionService(&mockTxService{})).HasTransactionService() {
		t.Error("HasTransactionService = false with WithTransactionService, want true")
	}
}

func TestEmbeddedTransaction_Closed(t *testing.T) {
	tr := closedExtTransport(t)
	_, err := tr.ExecuteTransaction(context.Background(), &transport.TransactionRequest{})
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestEmbeddedBatch_NilService(t *testing.T) {
	tr := newExtTransport(t)
	_, err := tr.ExecuteBatch(context.Background(), nil)
	var ne *NilServiceError
	if !errors.As(err, &ne) {
		t.Fatalf("expected NilServiceError, got %T", err)
	}
}

func TestEmbeddedBatch_Closed(t *testing.T) {
	tr := closedExtTransport(t)
	_, err := tr.ExecuteBatch(context.Background(), nil)
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

// ===========================================================================
// WatchResponse conversion (toTransportWatchResponse)
// ===========================================================================

func TestEmbeddedWatch_WatchResponse_Delivery(t *testing.T) {
	w := newStubWatcher()
	// One response carries a put and a delete event, the next one a cancel;
	// both must reach the caller with every field.
	w.ch <- watch.WatchResponse{
		WatchID:  1,
		Revision: 5,
		Events: []*watch.Event{
			{Type: watch.EventPut, Kv: &kv.KeyValue{Key: []byte("k"), Value: []byte("v"), ModRevision: 5}},
			{Type: watch.EventDelete, Kv: &kv.KeyValue{Key: []byte("d")}},
		},
	}
	w.ch <- watch.WatchResponse{
		Canceled:     true,
		CancelReason: "test cancel",
	}
	close(w.ch)

	tr := newExtTransport(t, WithWatchService(&mockWatchService{
		watchFn: func(_ context.Context, _ string, _ ...watch.WatchOption) (watch.Watcher, error) {
			return w, nil
		},
	}))
	ch, err := tr.Watch(context.Background(), "k", transport.WatchOptions{})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	var got []transport.WatchResponse
	for resp := range ch {
		got = append(got, resp)
	}
	if len(got) != 2 {
		t.Fatalf("got %d responses, want 2", len(got))
	}
	if got[0].WatchID != 1 || got[0].Revision != 5 || got[0].Canceled || len(got[0].Events) != 2 {
		t.Fatalf("first response = %+v, want watch 1 at revision 5 with 2 events", got[0])
	}
	put, del := got[0].Events[0], got[0].Events[1]
	if put.Type != transport.EventPut || string(put.Kv.Key) != "k" || string(put.Kv.Value) != "v" || put.Kv.ModRevision != 5 {
		t.Errorf("first event = %+v (kv %+v), want the put of k", put, put.Kv)
	}
	if del.Type != transport.EventDelete || string(del.Kv.Key) != "d" {
		t.Errorf("second event = %+v (kv %+v), want the delete of d", del, del.Kv)
	}
	if !got[1].Canceled || got[1].CancelReason != "test cancel" {
		t.Errorf("second response = %+v, want the cancel with its reason", got[1])
	}
}
