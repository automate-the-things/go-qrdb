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

package quic

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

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

// TestHandleVectorRebuildIndex_UsesIndexParams proves a rebuild uses the index
// parameters of its request, refuses a value out of range by name, and refuses
// parameters that are not JSON.
func TestHandleVectorRebuildIndex_UsesIndexParams(t *testing.T) {
	ctx := context.Background()
	srv := newVectorServer(pendingIVFPQService(t))
	search := func() (*pb.VectorSearchSimilarResponse, error) {
		payload, err := proto.Marshal(&pb.VectorSearchSimilarRequest{Namespace: "pq", Vector: []float32{3, 1, 0, 2}, K: 1})
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		out, err := srv.handleVectorSearchSimilar(ctx, payload)
		if err != nil {
			return nil, err
		}
		resp := &pb.VectorSearchSimilarResponse{}
		return resp, proto.Unmarshal(out, resp)
	}
	rebuild := func(params string) error {
		payload, err := proto.Marshal(&pb.VectorRebuildIndexRequest{Namespace: "pq", IndexParamsJson: params})
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		_, err = srv.handleVectorRebuildIndex(ctx, payload)
		return err
	}

	if _, err := search(); err == nil {
		t.Fatal("search of an untrained index succeeded")
	}
	for params, want := range map[string]string{`{"num_subvectors":"2","num_bits":"9"}`: "num_bits", "{": ""} {
		if err := rebuild(params); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("rebuild with %s: error = %v, want one naming %q", params, err, want)
		}
	}
	if err := rebuild(`{"num_centroids":"1","num_subvectors":"2","num_bits":"1"}`); err != nil {
		t.Fatalf("rebuild: %v", err)
	}
	found, err := search()
	if err != nil {
		t.Fatalf("search after the rebuild: %v", err)
	}
	if got := found.GetResults(); len(got) != 1 || got[0].GetId() != "3" {
		t.Errorf("search after the rebuild = %v, want vector 3", got)
	}
}

// TestHandleVectorOperations_ReportIndexType proves create, rebuild and each
// search answer with the namespace's index type.
func TestHandleVectorOperations_ReportIndexType(t *testing.T) {
	ctx := context.Background()
	srv := newVectorServer(pendingIVFPQService(t))
	const params = `{"num_centroids":"1","num_subvectors":"2","num_bits":"1"}`
	query := []float32{3, 1, 0, 2}
	call := func(operation string, handle func(context.Context, []byte) ([]byte, error), req, resp proto.Message) {
		t.Helper()
		payload, err := proto.Marshal(req)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		out, err := handle(ctx, payload)
		if err != nil {
			t.Fatalf("%s: %v", operation, err)
		}
		if err := proto.Unmarshal(out, resp); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		typed, ok := resp.(interface{ GetIndexType() pb.VectorIndexType })
		if !ok || typed.GetIndexType() != pb.VectorIndexType_INDEX_IVF_PQ {
			t.Errorf("%s answered %v, want index type INDEX_IVF_PQ", operation, resp)
		}
	}

	call("create", srv.handleVectorCreateNamespace, &pb.VectorCreateNamespaceRequest{
		Namespace: "new", Dimension: 4, IndexType: pb.VectorIndexType_INDEX_IVF_PQ, IndexParamsJson: params,
	}, &pb.VectorCreateNamespaceResponse{})
	call("rebuild", srv.handleVectorRebuildIndex, &pb.VectorRebuildIndexRequest{Namespace: "pq", IndexParamsJson: params}, &pb.VectorRebuildIndexResponse{})
	call("similarity search", srv.handleVectorSearchSimilar, &pb.VectorSearchSimilarRequest{Namespace: "pq", Vector: query, K: 1}, &pb.VectorSearchSimilarResponse{})
	call("hybrid search", srv.handleVectorHybridSearch, &pb.VectorHybridSearchRequest{Namespace: "pq", Vector: query, K: 1}, &pb.VectorHybridSearchResponse{})
	call("search by ID", srv.handleVectorSearchByID, &pb.VectorSearchByIDRequest{Namespace: "pq", Id: "3", K: 1}, &pb.VectorSearchSimilarResponse{})
}

// TestHandleVectorCreateNamespace_UnknownIndexTypeRefused proves an index type
// value this server has no name for is refused and creates nothing.
func TestHandleVectorCreateNamespace_UnknownIndexTypeRefused(t *testing.T) {
	ctx := context.Background()
	srv := newVectorServer(pendingIVFPQService(t))
	payload, err := proto.Marshal(&pb.VectorCreateNamespaceRequest{Namespace: "later", Dimension: 4, IndexType: 99})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	_, err = srv.handleVectorCreateNamespace(ctx, payload)
	var unknown *service.UnknownIndexTypeError
	if !errors.As(err, &unknown) || unknown.IndexType != "99" {
		t.Errorf("create with index type 99 = %v, want *service.UnknownIndexTypeError for 99", err)
	}
}
