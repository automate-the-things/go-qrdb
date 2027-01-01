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

package grpc

import (
	"context"
	"log/slog"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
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

// TestGRPC_VectorRebuildIndex_UsesIndexParams proves a rebuild uses the index
// parameters of its request, refuses a value out of range by name, and refuses
// parameters that are not JSON.
func TestGRPC_VectorRebuildIndex_UsesIndexParams(t *testing.T) {
	ctx := context.Background()
	client, cleanup := startTestServerFull(t, WithVector(pendingIVFPQService(t)))
	defer cleanup()
	search := &pb.VectorSearchSimilarRequest{Namespace: "pq", Vector: []float32{3, 1, 0, 2}, K: 1}

	if _, err := client.VectorSearchSimilar(ctx, search); err == nil {
		t.Fatal("search of an untrained index succeeded")
	}
	for params, want := range map[string]string{`{"num_subvectors":"2","num_bits":"9"}`: "num_bits", "{": ""} {
		_, err := client.VectorRebuildIndex(ctx, &pb.VectorRebuildIndexRequest{Namespace: "pq", IndexParamsJson: params})
		if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), want) {
			t.Errorf("rebuild with %s: error = %v, want InvalidArgument naming %q", params, err, want)
		}
	}
	if _, err := client.VectorRebuildIndex(ctx, &pb.VectorRebuildIndexRequest{
		Namespace: "pq", IndexParamsJson: `{"num_centroids":"1","num_subvectors":"2","num_bits":"1"}`,
	}); err != nil {
		t.Fatalf("VectorRebuildIndex: %v", err)
	}
	found, err := client.VectorSearchSimilar(ctx, search)
	if err != nil {
		t.Fatalf("search after the rebuild: %v", err)
	}
	if got := found.GetResults(); len(got) != 1 || got[0].GetId() != "3" {
		t.Errorf("search after the rebuild = %v, want vector 3", got)
	}
}

// TestGRPC_VectorOperations_ReportIndexType proves create, rebuild and each
// search answer with the namespace's index type.
func TestGRPC_VectorOperations_ReportIndexType(t *testing.T) {
	ctx := context.Background()
	client, cleanup := startTestServerFull(t, WithVector(pendingIVFPQService(t)))
	defer cleanup()
	const params = `{"num_centroids":"1","num_subvectors":"2","num_bits":"1"}`
	query := []float32{3, 1, 0, 2}
	check := func(operation string, got *pb.VectorIndexType, err error) {
		t.Helper()
		if err != nil || got == nil || *got != pb.VectorIndexType_INDEX_IVF_PQ {
			t.Errorf("%s reports index type %v, error %v; want INDEX_IVF_PQ", operation, got, err)
		}
	}

	created, err := client.VectorCreateNamespace(ctx, &pb.VectorCreateNamespaceRequest{
		Namespace: "new", Dimension: 4, IndexType: pb.VectorIndexType_INDEX_IVF_PQ, IndexParamsJson: params,
	})
	check("create", created.IndexType, err)
	rebuilt, err := client.VectorRebuildIndex(ctx, &pb.VectorRebuildIndexRequest{Namespace: "pq", IndexParamsJson: params})
	check("rebuild", rebuilt.IndexType, err)
	similar, err := client.VectorSearchSimilar(ctx, &pb.VectorSearchSimilarRequest{Namespace: "pq", Vector: query, K: 1})
	check("similarity search", similar.IndexType, err)
	hybrid, err := client.VectorHybridSearch(ctx, &pb.VectorHybridSearchRequest{Namespace: "pq", Vector: query, K: 1})
	check("hybrid search", hybrid.IndexType, err)
	byID, err := client.VectorSearchByID(ctx, &pb.VectorSearchByIDRequest{Namespace: "pq", Id: "3", K: 1})
	check("search by ID", byID.IndexType, err)
}

// TestGRPC_VectorCreateNamespace_UnknownIndexTypeRefused proves an index type
// value this server has no name for is refused and creates nothing.
func TestGRPC_VectorCreateNamespace_UnknownIndexTypeRefused(t *testing.T) {
	ctx := context.Background()
	client, cleanup := startTestServerFull(t, WithVector(pendingIVFPQService(t)))
	defer cleanup()
	_, err := client.VectorCreateNamespace(ctx, &pb.VectorCreateNamespaceRequest{Namespace: "later", Dimension: 4, IndexType: 99})
	if code := status.Code(err); code != codes.InvalidArgument {
		t.Errorf("create with index type 99 = %v, want InvalidArgument", err)
	}
	if _, err := client.VectorGetNamespaceInfo(ctx, &pb.VectorGetNamespaceInfoRequest{Namespace: "later"}); status.Code(err) != codes.NotFound {
		t.Errorf("the refused namespace answers %v, want NotFound", err)
	}
}
