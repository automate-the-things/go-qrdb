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
