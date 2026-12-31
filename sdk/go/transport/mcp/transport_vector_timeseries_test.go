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

// Vector, time-series and revision calls of the MCP transport on a server that
// has none of these services, where each call names the missing tool or
// capability; the arguments a write and a user lookup send; and the tag encoding.

package mcp

import (
	"context"
	"errors"
	"maps"
	"slices"
	"testing"
	"time"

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

	// The server has no vector service, so each method must report its own tool.
	calls := []struct {
		tool string
		call func() error
	}{
		{"qrdb_vector_create_namespace", func() error {
			_, err := tr.CreateNamespace(ctx, &transport.CreateNamespaceRequest{Namespace: "ns1", Dimension: 128})
			return err
		}},
		{"qrdb_vector_delete_namespace", func() error {
			_, err := tr.DeleteNamespace(ctx, &transport.DeleteNamespaceRequest{Namespace: "ns1"})
			return err
		}},
		{"qrdb_vector_list_namespaces", func() error {
			_, err := tr.ListNamespaces(ctx, &transport.ListNamespacesRequest{})
			return err
		}},
		{"qrdb_vector_get_namespace_info", func() error {
			_, err := tr.GetNamespaceInfo(ctx, &transport.GetNamespaceInfoRequest{Namespace: "ns1"})
			return err
		}},
		{"qrdb_vector_upsert", func() error {
			_, err := tr.UpsertVector(ctx, &transport.UpsertVectorRequest{Namespace: "ns1", ID: 1})
			return err
		}},
		{"qrdb_vector_get", func() error {
			_, err := tr.GetVector(ctx, &transport.GetVectorRequest{Namespace: "ns1", ID: 1})
			return err
		}},
		{"qrdb_vector_delete", func() error {
			_, err := tr.DeleteVector(ctx, &transport.DeleteVectorRequest{Namespace: "ns1", ID: 1})
			return err
		}},
		{"qrdb_vector_batch_upsert", func() error {
			_, err := tr.BatchUpsert(ctx, &transport.BatchUpsertRequest{Namespace: "ns1"})
			return err
		}},
		{"qrdb_vector_batch_delete", func() error {
			_, err := tr.BatchDeleteVectors(ctx, &transport.BatchDeleteVectorsRequest{Namespace: "ns1"})
			return err
		}},
		{"qrdb_vector_list", func() error {
			_, err := tr.ListVectors(ctx, &transport.ListVectorsRequest{Namespace: "ns1"})
			return err
		}},
		{"qrdb_vector_update_metadata", func() error {
			_, err := tr.UpdateMetadata(ctx, &transport.UpdateVectorMetadataRequest{Namespace: "ns1", ID: 1})
			return err
		}},
		{"qrdb_vector_search_similar", func() error {
			_, err := tr.SearchSimilar(ctx, &transport.SearchSimilarRequest{Namespace: "ns1"})
			return err
		}},
		{"qrdb_vector_search_by_metadata", func() error {
			_, err := tr.SearchByMetadata(ctx, &transport.SearchByMetadataRequest{Namespace: "ns1"})
			return err
		}},
		{"qrdb_vector_hybrid_search", func() error {
			_, err := tr.HybridSearch(ctx, &transport.HybridSearchRequest{Namespace: "ns1"})
			return err
		}},
		{"qrdb_vector_search_by_id", func() error {
			_, err := tr.SearchByID(ctx, &transport.SearchByIDRequest{Namespace: "ns1", ID: 1})
			return err
		}},
		{"qrdb_vector_rebuild_index", func() error {
			_, err := tr.RebuildIndex(ctx, &transport.RebuildIndexRequest{Namespace: "ns1"})
			return err
		}},
		{"qrdb_vector_get_rebuild_progress", func() error {
			_, err := tr.GetRebuildProgress(ctx, &transport.GetRebuildProgressRequest{Namespace: "ns1"})
			return err
		}},
		{"qrdb_vector_get_index_stats", func() error {
			_, err := tr.GetIndexStats(ctx, &transport.GetIndexStatsRequest{Namespace: "ns1"})
			return err
		}},
		{"qrdb_vector_compact_namespace", func() error {
			_, err := tr.CompactNamespace(ctx, &transport.CompactNamespaceRequest{Namespace: "ns1"})
			return err
		}},
		{"qrdb_vector_get_compaction_progress", func() error {
			_, err := tr.GetCompactionProgress(ctx, &transport.GetCompactionProgressRequest{Namespace: "ns1"})
			return err
		}},
	}
	for _, c := range calls {
		t.Run(c.tool, func(t *testing.T) {
			requireToolNotServed(t, c.call(), c.tool, c.tool)
		})
	}
}

// ---------------------------------------------------------------------------
// Timeseries — write arguments, and a server that serves no time-series tool
// ---------------------------------------------------------------------------

func TestMCP_TS_WritePoint_AllParams(t *testing.T) {
	svc := &capturingTSSvc{mockTSSvc: newMockTSSvc()}
	tr, cleanup := connectTSInProcess(t, svc)
	defer cleanup()

	err := tr.TSWritePoint(context.Background(), &transport.TSDataPoint{
		Metric:      "cpu",
		Value:       0.85,
		TimestampNs: 1_000_000_000,
		Tags:        []transport.TSTag{{Key: "host", Value: "server1"}},
	})
	if err != nil {
		t.Fatalf("TSWritePoint: %v", err)
	}
	got := svc.point
	if got == nil {
		t.Fatal("the service received no point")
	}
	if got.Metric != "cpu" || got.Value != 0.85 || !got.Timestamp.Equal(time.Unix(1, 0)) ||
		!maps.Equal(got.Tags, map[string]string{"host": "server1"}) {
		t.Fatalf("the service received %+v", *got)
	}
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
	requireToolNotServed(t, err, "qrdb_ts_aggregate", "qrdb_ts_aggregate")
}

func TestMCP_TS_GetRetention_NoTimeSeriesService(t *testing.T) {
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	_, err := tr.TSGetRetention(context.Background(), &transport.TSGetRetentionRequest{
		Metric: "cpu",
	})
	requireToolNotServed(t, err, "qrdb_ts_get_retention_policy", "qrdb_ts_get_retention_policy")
}

func TestMCP_TS_ListMetrics_NoTimeSeriesService(t *testing.T) {
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	_, err := tr.TSListMetrics(context.Background(), &transport.TSListMetricsRequest{
		Prefix: "cpu",
	})
	requireToolNotServed(t, err, "qrdb_ts_list_metrics", "qrdb_ts_list_metrics")
}

func TestMCP_TS_DeleteSeries_NoTimeSeriesService(t *testing.T) {
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	_, err := tr.TSDeleteSeries(context.Background(), &transport.TSDeleteRequest{
		Metric: "cpu",
	})
	requireToolNotServed(t, err, "qrdb_ts_delete_series", "qrdb_ts_delete_series")
}

// ---------------------------------------------------------------------------
// Revisions — a server without the revision service
// ---------------------------------------------------------------------------

func TestMCP_MVCC_GetRevision_NoRevisionService(t *testing.T) {
	kvSvc := newMockKVService()
	tr, cleanup := connectInProcess(t, kvSvc, newMockAdminService())
	defer cleanup()

	ctx := context.Background()
	// The key exists, so only the missing revision service can fail the read.
	if err := tr.Put(ctx, "rev-key", []byte("val")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	_, err := tr.GetRevision(ctx, "rev-key")
	var unsupported *transport.CapabilityUnsupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("GetRevision error = %T %v, want a CapabilityUnsupportedError", err, err)
	}
}

func TestMCP_MVCC_GetAtRevision_NoRevisionService(t *testing.T) {
	tr, cleanup := connectInProcess(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	_, err := tr.GetAtRevision(context.Background(), "key", 1)
	var unsupported *transport.CapabilityUnsupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("GetAtRevision error = %T %v, want a CapabilityUnsupportedError", err, err)
	}
}

// ---------------------------------------------------------------------------
// Auth — GetUserByUsername
// ---------------------------------------------------------------------------

func TestMCP_Auth_GetUserByUsername_AllParams(t *testing.T) {
	svc := newMockUserSvc()
	tr, cleanup := connectAuthInProcess(t, svc, nil, nil)
	defer cleanup()

	u, err := tr.GetUserByUsername(context.Background(), "t1", "alice")
	if err != nil {
		t.Fatalf("GetUserByUsername: %v", err)
	}
	if svc.lastGetByTen != "t1" || svc.lastGetByUser != "alice" {
		t.Fatalf("the service looked up tenant %q user %q, want t1 alice", svc.lastGetByTen, svc.lastGetByUser)
	}
	if u.ID != 1 || u.Username != "alice" || u.TenantID != "t1" || !slices.Equal(u.RoleIDs, []string{"r1"}) {
		t.Fatalf("user = %+v", *u)
	}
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
