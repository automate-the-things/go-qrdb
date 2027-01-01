//go:build qrdb_vector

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
	"log/slog"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/logger"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestEmbeddedVector_IVFPQNamespace creates, fills, searches and rebuilds a
// namespace of index type ivf_pq through the real vector service, then opens
// the service again over the same storage.
func TestEmbeddedVector_IVFPQNamespace(t *testing.T) {
	ctx := context.Background()
	storage := vector.NewMemoryVectorStorage()
	open := func() *Transport {
		t.Helper()
		log, err := logger.NewWithHandler(slog.DiscardHandler, logger.LogConfig{})
		if err != nil {
			t.Fatalf("logger: %v", err)
		}
		svc, err := service.NewVectorService(storage, logger.NewAdapter(log))
		if err != nil {
			t.Fatalf("NewVectorService: %v", err)
		}
		return newExtTransport(t, WithVectorService(svc))
	}
	tr := open()

	const count = 300 // more than the 256 vectors the index trains on by default
	vectors := make([]*transport.VectorData, count)
	for i := range vectors {
		vec := make([]float32, 8)
		vec[0], vec[1] = float32(i%20), float32(i/20)
		for j := 2; j < len(vec); j++ {
			vec[j] = float32(i * (2*j + 1) % 17)
		}
		vectors[i] = &transport.VectorData{ID: uint64(i + 1), Vector: vec}
	}
	target := vectors[122]

	created, err := tr.CreateNamespace(ctx, &transport.CreateNamespaceRequest{
		Namespace: "pq", Dimension: 8, DistanceMetric: transport.DistanceEuclidean, IndexType: transport.IndexIVFPQ,
	})
	if err != nil {
		t.Fatalf("CreateNamespace: %v", err)
	}
	if created.IndexType != transport.IndexIVFPQ {
		t.Errorf("CreateNamespace index type = %q, want %q", created.IndexType, transport.IndexIVFPQ)
	}
	if _, err := tr.BatchUpsert(ctx, &transport.BatchUpsertRequest{Namespace: "pq", Vectors: vectors}); err != nil {
		t.Fatalf("BatchUpsert: %v", err)
	}

	check := func(tr *Transport, stage string) {
		t.Helper()
		found, err := tr.SearchSimilar(ctx, &transport.SearchSimilarRequest{Namespace: "pq", QueryVector: target.Vector, K: 3})
		if err != nil {
			t.Fatalf("%s: SearchSimilar: %v", stage, err)
		}
		if len(found.Results) != 3 || found.Results[0].ID != target.ID || found.Results[0].Distance != 0 {
			t.Fatalf("%s: SearchSimilar = %+v, want three results with %d first at distance 0", stage, found.Results, target.ID)
		}
		byID, err := tr.SearchByID(ctx, &transport.SearchByIDRequest{Namespace: "pq", ID: target.ID, K: 3})
		if err != nil {
			t.Fatalf("%s: SearchByID: %v", stage, err)
		}
		hybrid, err := tr.HybridSearch(ctx, &transport.HybridSearchRequest{Namespace: "pq", QueryVector: target.Vector, K: 3})
		if err != nil {
			t.Fatalf("%s: HybridSearch: %v", stage, err)
		}
		for _, got := range []string{found.IndexType, byID.IndexType, hybrid.IndexType} {
			if got != transport.IndexIVFPQ {
				t.Errorf("%s: a search reports index type %q, want %q", stage, got, transport.IndexIVFPQ)
			}
		}
		got, err := tr.GetVector(ctx, &transport.GetVectorRequest{Namespace: "pq", ID: target.ID, IncludeVector: true})
		if err != nil {
			t.Fatalf("%s: GetVector: %v", stage, err)
		}
		if !slices.Equal(got.Vector, target.Vector) {
			t.Errorf("%s: GetVector = %v, want the vector as written %v", stage, got.Vector, target.Vector)
		}
		info, err := tr.GetNamespaceInfo(ctx, &transport.GetNamespaceInfoRequest{Namespace: "pq"})
		if err != nil {
			t.Fatalf("%s: GetNamespaceInfo: %v", stage, err)
		}
		if info.IndexType != transport.IndexIVFPQ {
			t.Errorf("%s: GetNamespaceInfo index type = %q, want %q", stage, info.IndexType, transport.IndexIVFPQ)
		}
		stats, err := tr.GetIndexStats(ctx, &transport.GetIndexStatsRequest{Namespace: "pq"})
		if err != nil {
			t.Fatalf("%s: GetIndexStats: %v", stage, err)
		}
		if stats.IndexType != transport.IndexIVFPQ || stats.VectorCount != count {
			t.Errorf("%s: GetIndexStats = type %q of %d vectors, want %q of %d",
				stage, stats.IndexType, stats.VectorCount, transport.IndexIVFPQ, count)
		}
	}
	check(tr, "filled")

	rebuilt, err := tr.RebuildIndex(ctx, &transport.RebuildIndexRequest{Namespace: "pq"})
	if err != nil {
		t.Fatalf("RebuildIndex: %v", err)
	}
	if rebuilt.VectorsProcessed != count || rebuilt.IndexType != transport.IndexIVFPQ {
		t.Errorf("RebuildIndex = %d vectors, index type %q; want %d and %q", rebuilt.VectorsProcessed, rebuilt.IndexType, count, transport.IndexIVFPQ)
	}
	check(tr, "rebuilt")
	check(open(), "opened again")
}
