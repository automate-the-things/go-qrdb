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
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestMCP_TS_RichQuery_NoTimeSeriesService(t *testing.T) {
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	_, err := tr.TSRichQuery(context.Background(), &transport.TSRichQueryRequest{
		Metric:  "cpu",
		StartNs: 0,
		EndNs:   1_700_000_000_000_000,
	})
	_ = err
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
	_ = err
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
	_ = err
}

func TestMCP_Vector_AllMethods_NoVectorService(t *testing.T) {
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()
	ctx := context.Background()

	// The server has no vector service: each method must return, not panic.
	_, _ = tr.CreateNamespace(ctx, &transport.CreateNamespaceRequest{Namespace: "ns1", Dimension: 128})
	_, _ = tr.DeleteNamespace(ctx, &transport.DeleteNamespaceRequest{Namespace: "ns1"})
	_, _ = tr.ListNamespaces(ctx, &transport.ListNamespacesRequest{})
	_, _ = tr.GetNamespaceInfo(ctx, &transport.GetNamespaceInfoRequest{Namespace: "ns1"})
	_, _ = tr.UpsertVector(ctx, &transport.UpsertVectorRequest{Namespace: "ns1", ID: 1})
	_, _ = tr.GetVector(ctx, &transport.GetVectorRequest{Namespace: "ns1", ID: 1})
	_, _ = tr.DeleteVector(ctx, &transport.DeleteVectorRequest{Namespace: "ns1", ID: 1})
	_, _ = tr.BatchUpsert(ctx, &transport.BatchUpsertRequest{Namespace: "ns1"})
	_, _ = tr.BatchDeleteVectors(ctx, &transport.BatchDeleteVectorsRequest{Namespace: "ns1"})
	_, _ = tr.ListVectors(ctx, &transport.ListVectorsRequest{Namespace: "ns1"})
	_, _ = tr.UpdateMetadata(ctx, &transport.UpdateVectorMetadataRequest{Namespace: "ns1", ID: 1})
	_, _ = tr.SearchSimilar(ctx, &transport.SearchSimilarRequest{Namespace: "ns1"})
	_, _ = tr.SearchByMetadata(ctx, &transport.SearchByMetadataRequest{Namespace: "ns1"})
	_, _ = tr.HybridSearch(ctx, &transport.HybridSearchRequest{Namespace: "ns1"})
	_, _ = tr.SearchByID(ctx, &transport.SearchByIDRequest{Namespace: "ns1", ID: 1})
	_, _ = tr.RebuildIndex(ctx, &transport.RebuildIndexRequest{Namespace: "ns1"})
	_, _ = tr.GetRebuildProgress(ctx, &transport.GetRebuildProgressRequest{Namespace: "ns1"})
	_, _ = tr.GetIndexStats(ctx, &transport.GetIndexStatsRequest{Namespace: "ns1"})
	_, _ = tr.CompactNamespace(ctx, &transport.CompactNamespaceRequest{Namespace: "ns1"})
	_, _ = tr.GetCompactionProgress(ctx, &transport.GetCompactionProgressRequest{Namespace: "ns1"})
}

func TestMCP_TS_WritePoint_NoTimestamp(t *testing.T) {
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	err := tr.TSWritePoint(context.Background(), &transport.TSDataPoint{
		Metric: "cpu",
		Value:  0.85,
		Tags:   []transport.TSTag{{Key: "host", Value: "server1"}},
	})
	_ = err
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
	_ = err
}

func TestMCP_TS_GetRetention_NoTimeSeriesService(t *testing.T) {
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	_, err := tr.TSGetRetention(context.Background(), &transport.TSGetRetentionRequest{
		Metric: "cpu",
	})
	_ = err
}

func TestMCP_TS_ListMetrics_NoTimeSeriesService(t *testing.T) {
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	_, err := tr.TSListMetrics(context.Background(), &transport.TSListMetricsRequest{
		Prefix: "cpu",
	})
	_ = err
}

func TestMCP_TS_DeleteSeries_NoTimeSeriesService(t *testing.T) {
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	_, err := tr.TSDeleteSeries(context.Background(), &transport.TSDeleteRequest{
		Metric: "cpu",
	})
	_ = err
}

func TestMCP_TS_WritePoint_WithTags(t *testing.T) {
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	err := tr.TSWritePoint(context.Background(), &transport.TSDataPoint{
		Metric:      "cpu",
		Value:       0.75,
		Tags:        []transport.TSTag{{Key: "host", Value: "server1"}, {Key: "dc", Value: "us-east-1"}},
		TimestampNs: 1_700_000_000_000_000,
	})
	_ = err
}
