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
// Vector and time-series calls of the MCP transport on a server that has
// neither service, and the tag encoding.

package mcp

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/mark3labs/mcp-go/mcp"

	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// requireToolNotRegistered fails the test unless err is the refusal a server
// gives for a tool it does not serve: a *transport.RequestError around the
// *toolCallError of that tool.
func requireToolNotRegistered(t *testing.T, err error, tool string) {
	t.Helper()
	var re *transport.RequestError
	if !errors.As(err, &re) {
		t.Fatalf("%s: err = %T %v, want *transport.RequestError", tool, err, err)
	}
	var ce *toolCallError
	if !errors.As(err, &ce) {
		t.Fatalf("%s: err = %T %v, want a *toolCallError inside", tool, err, err)
	}
	if ce.Tool != tool {
		t.Fatalf("toolCallError.Tool = %q, want %q", ce.Tool, tool)
	}
	if !errors.Is(err, mcp.ErrInvalidParams) {
		t.Fatalf("%s: err = %v, want mcp.ErrInvalidParams inside", tool, err)
	}
}

func TestMCP_TS_RichQuery_NoTimeSeriesService(t *testing.T) {
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	_, err := tr.TSRichQuery(context.Background(), &transport.TSRichQueryRequest{
		Metric:  "cpu",
		StartNs: 0,
		EndNs:   1_700_000_000_000_000,
	})
	requireToolNotRegistered(t, err, "qrdb_ts_rich_query")
}

func TestMCP_TS_TagsMapToJSON_Nil(t *testing.T) {
	result, err := tagsMapToJSON(nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result != "" {
		t.Fatalf("expected empty string for nil map, got %q", result)
	}
}

func TestMCP_TS_TagsMapToJSON_NonEmpty(t *testing.T) {
	result, err := tagsMapToJSON(map[string]string{"host": "server1", "env": "prod"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result == "" {
		t.Fatal("expected non-empty JSON for non-nil map")
	}
}

func TestMCP_TS_SetRetention_NoTimeSeriesService(t *testing.T) {
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	err := tr.TSSetRetention(context.Background(), &transport.TSSetRetentionRequest{
		Metric: "cpu",
		Policy: &transport.TSRetentionPolicy{DurationNs: 86400 * 1_000_000_000},
	})
	requireToolNotRegistered(t, err, "qrdb_ts_set_retention_policy")
}

func TestMCP_TS_Query_NoTimeSeriesService(t *testing.T) {
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	_, err := tr.TSQuery(context.Background(), &transport.TSQueryRequest{
		Metric:  "cpu",
		StartNs: 0,
		EndNs:   1_700_000_000_000_000,
		Tags:    []transport.TSTag{{Key: "host", Value: "server1"}},
	})
	requireToolNotRegistered(t, err, "qrdb_ts_query")
}

func TestMCP_Vector_AllMethods_NoVectorService(t *testing.T) {
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()
	ctx := context.Background()

	// The server has no vector service: each method returns the refusal of its
	// own tool.
	_, err := tr.CreateNamespace(ctx, &transport.CreateNamespaceRequest{Namespace: "ns1", Dimension: 128})
	requireToolNotRegistered(t, err, "qrdb_vector_create_namespace")
	_, err = tr.DeleteNamespace(ctx, &transport.DeleteNamespaceRequest{Namespace: "ns1"})
	requireToolNotRegistered(t, err, "qrdb_vector_delete_namespace")
	_, err = tr.ListNamespaces(ctx, &transport.ListNamespacesRequest{})
	requireToolNotRegistered(t, err, "qrdb_vector_list_namespaces")
	_, err = tr.GetNamespaceInfo(ctx, &transport.GetNamespaceInfoRequest{Namespace: "ns1"})
	requireToolNotRegistered(t, err, "qrdb_vector_get_namespace_info")
	_, err = tr.UpsertVector(ctx, &transport.UpsertVectorRequest{Namespace: "ns1", ID: 1})
	requireToolNotRegistered(t, err, "qrdb_vector_upsert")
	_, err = tr.GetVector(ctx, &transport.GetVectorRequest{Namespace: "ns1", ID: 1})
	requireToolNotRegistered(t, err, "qrdb_vector_get")
	_, err = tr.DeleteVector(ctx, &transport.DeleteVectorRequest{Namespace: "ns1", ID: 1})
	requireToolNotRegistered(t, err, "qrdb_vector_delete")
	_, err = tr.BatchUpsert(ctx, &transport.BatchUpsertRequest{Namespace: "ns1"})
	requireToolNotRegistered(t, err, "qrdb_vector_batch_upsert")
	_, err = tr.BatchDeleteVectors(ctx, &transport.BatchDeleteVectorsRequest{Namespace: "ns1"})
	requireToolNotRegistered(t, err, "qrdb_vector_batch_delete")
	_, err = tr.ListVectors(ctx, &transport.ListVectorsRequest{Namespace: "ns1"})
	requireToolNotRegistered(t, err, "qrdb_vector_list")
	_, err = tr.UpdateMetadata(ctx, &transport.UpdateVectorMetadataRequest{Namespace: "ns1", ID: 1})
	requireToolNotRegistered(t, err, "qrdb_vector_update_metadata")
	_, err = tr.SearchSimilar(ctx, &transport.SearchSimilarRequest{Namespace: "ns1"})
	requireToolNotRegistered(t, err, "qrdb_vector_search_similar")
	_, err = tr.SearchByMetadata(ctx, &transport.SearchByMetadataRequest{Namespace: "ns1"})
	requireToolNotRegistered(t, err, "qrdb_vector_search_by_metadata")
	_, err = tr.HybridSearch(ctx, &transport.HybridSearchRequest{Namespace: "ns1"})
	requireToolNotRegistered(t, err, "qrdb_vector_hybrid_search")
	_, err = tr.SearchByID(ctx, &transport.SearchByIDRequest{Namespace: "ns1", ID: 1})
	requireToolNotRegistered(t, err, "qrdb_vector_search_by_id")
	_, err = tr.RebuildIndex(ctx, &transport.RebuildIndexRequest{Namespace: "ns1"})
	requireToolNotRegistered(t, err, "qrdb_vector_rebuild_index")
	_, err = tr.GetRebuildProgress(ctx, &transport.GetRebuildProgressRequest{Namespace: "ns1"})
	requireToolNotRegistered(t, err, "qrdb_vector_get_rebuild_progress")
	_, err = tr.GetIndexStats(ctx, &transport.GetIndexStatsRequest{Namespace: "ns1"})
	requireToolNotRegistered(t, err, "qrdb_vector_get_index_stats")
	_, err = tr.CompactNamespace(ctx, &transport.CompactNamespaceRequest{Namespace: "ns1"})
	requireToolNotRegistered(t, err, "qrdb_vector_compact_namespace")
	_, err = tr.GetCompactionProgress(ctx, &transport.GetCompactionProgressRequest{Namespace: "ns1"})
	requireToolNotRegistered(t, err, "qrdb_vector_get_compaction_progress")
}

// pointRecordingSvc keeps the data point the server was asked to write.
type pointRecordingSvc struct {
	*mockTSSvc
	got *timeseries.DataPoint
}

func (s *pointRecordingSvc) WritePoint(_ context.Context, p *timeseries.DataPoint) error {
	s.got = p
	return nil
}

func TestMCP_TS_WritePoint_NoTimestamp(t *testing.T) {
	svc := &pointRecordingSvc{mockTSSvc: newMockTSSvc()}
	tr, cleanup := connectTSInProcess(t, svc)
	defer cleanup()

	err := tr.TSWritePoint(context.Background(), &transport.TSDataPoint{
		Metric: "cpu",
		Value:  0.85,
		Tags:   []transport.TSTag{{Key: "host", Value: "server1"}},
	})
	requireRequestError(t, err, "qrdb_ts_write_point")
	var re *toolResultError
	if !errors.As(err, &re) {
		t.Fatalf("err = %T %v, want a *toolResultError inside", err, err)
	}
	if re.Message != "timestamp is required" {
		t.Fatalf("toolResultError.Message = %q, want %q", re.Message, "timestamp is required")
	}
	if svc.got != nil {
		t.Fatalf("the service was asked to write %+v, want no write", svc.got)
	}
}

func TestMCP_TS_Aggregate_NoTimeSeriesService(t *testing.T) {
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	_, err := tr.TSAggregate(context.Background(), &transport.TSAggregateRequest{
		Metric:   "cpu",
		StartNs:  0,
		EndNs:    1_700_000_000_000_000,
		Function: transport.AggAvg,
	})
	requireToolNotRegistered(t, err, "qrdb_ts_aggregate")
}

func TestMCP_TS_GetRetention_NoTimeSeriesService(t *testing.T) {
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	_, err := tr.TSGetRetention(context.Background(), &transport.TSGetRetentionRequest{
		Metric: "cpu",
	})
	requireToolNotRegistered(t, err, "qrdb_ts_get_retention_policy")
}

func TestMCP_TS_ListMetrics_NoTimeSeriesService(t *testing.T) {
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	_, err := tr.TSListMetrics(context.Background(), &transport.TSListMetricsRequest{
		Prefix: "cpu",
	})
	requireToolNotRegistered(t, err, "qrdb_ts_list_metrics")
}

func TestMCP_TS_DeleteSeries_NoTimeSeriesService(t *testing.T) {
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	_, err := tr.TSDeleteSeries(context.Background(), &transport.TSDeleteRequest{
		Metric: "cpu",
	})
	requireToolNotRegistered(t, err, "qrdb_ts_delete_series")
}

func TestMCP_TS_WritePoint_WithTags(t *testing.T) {
	svc := &pointRecordingSvc{mockTSSvc: newMockTSSvc()}
	tr, cleanup := connectTSInProcess(t, svc)
	defer cleanup()

	err := tr.TSWritePoint(context.Background(), &transport.TSDataPoint{
		Metric:      "cpu",
		Value:       0.75,
		Tags:        []transport.TSTag{{Key: "host", Value: "server1"}, {Key: "dc", Value: "us-east-1"}},
		TimestampNs: 1_700_000_000_000_000,
	})
	if err != nil {
		t.Fatalf("TSWritePoint: %v", err)
	}
	want := &timeseries.DataPoint{
		Metric:    "cpu",
		Value:     0.75,
		Timestamp: time.Unix(0, 1_700_000_000_000_000),
		Tags:      map[string]string{"host": "server1", "dc": "us-east-1"},
	}
	if !reflect.DeepEqual(svc.got, want) {
		t.Fatalf("the service was asked to write %+v, want %+v", svc.got, want)
	}
}
