//go:build qrdb_vector && !integration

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

package mcp

import (
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/logger"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
)

// pendingIVFPQService returns the real vector service with an ivf_pq namespace
// "pq" that holds eight vectors, fewer than its index trains on.
func pendingIVFPQService(t *testing.T) service.VectorServicer {
	t.Helper()
	log, err := logger.NewWithHandler(slog.DiscardHandler, logger.LogConfig{})
	if err != nil {
		t.Fatalf("logger: %v", err)
	}
	svc, err := service.NewVectorService(vector.NewMemoryVectorStorage(), logger.NewAdapter(log))
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	ctx := context.Background()
	if _, err := svc.CreateNamespace(ctx, &service.CreateNamespaceRequest{
		Namespace: "pq", Dimension: 4, DistanceMetric: "L2", IndexType: "ivf_pq",
		IndexConfig: map[string]string{"num_subvectors": "2"},
	}); err != nil {
		t.Fatalf("CreateNamespace: %v", err)
	}
	for id := uint64(1); id <= 8; id++ {
		if _, err := svc.UpsertVector(ctx, &service.UpsertVectorRequest{
			Namespace: "pq", ID: id, Vector: []float32{float32(id), 1, float32(id % 3), 2},
		}); err != nil {
			t.Fatalf("UpsertVector: %v", err)
		}
	}
	return svc
}

// TestHandleVectorRebuildIndex_UsesIndexConfig proves a rebuild uses the index
// parameters of its request, refuses a value out of range by name, and refuses
// parameters that are not JSON.
func TestHandleVectorRebuildIndex_UsesIndexConfig(t *testing.T) {
	ctx := context.Background()
	svc := pendingIVFPQService(t)
	rebuild := findVectorHandler(t, svc, "qrdb_vector_rebuild_index")

	_, err := rebuild(ctx, makeReq(map[string]any{"namespace": "pq", "index_config": `{"num_subvectors":"2","num_bits":"9"}`}))
	if err == nil || !strings.Contains(err.Error(), "num_bits") {
		t.Errorf("rebuild with num_bits 9: error = %v, want one naming num_bits", err)
	}
	malformed, err := rebuild(ctx, makeReq(map[string]any{"namespace": "pq", "index_config": "{"}))
	if err != nil || !malformed.IsError {
		t.Errorf("rebuild with malformed index_config = %+v, %v; want an error result", malformed, err)
	}
	done, err := rebuild(ctx, makeReq(map[string]any{"namespace": "pq", "index_config": `{"num_centroids":"1","num_subvectors":"2","num_bits":"1"}`}))
	if err != nil || done.IsError {
		t.Fatalf("rebuild = %+v, %v", done, err)
	}
	found, err := svc.SearchSimilar(ctx, &service.SearchSimilarRequest{Namespace: "pq", QueryVector: []float32{3, 1, 0, 2}, K: 1})
	if err != nil {
		t.Fatalf("search after the rebuild: %v", err)
	}
	if len(found.Results) != 1 || found.Results[0].ID != 3 {
		t.Errorf("search after the rebuild = %+v, want vector 3", found.Results)
	}
}
