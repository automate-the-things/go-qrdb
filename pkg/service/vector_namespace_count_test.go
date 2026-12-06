// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package service_test

import (
	"context"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	vectorstorage "github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
)

// namespaceReadHost records the engine's answers to VectorNamespaceQuery:
// how many it served, and how many of those scanned the namespace's
// vectors for a count.
type namespaceReadHost struct {
	service.Host
	mu      sync.Mutex
	lookups int
	counted int
}

func (h *namespaceReadHost) SyncRead(ctx context.Context, shardID uint64, query interface{}) (interface{}, error) {
	got, err := h.Host.SyncRead(ctx, shardID, query)
	if _, ok := query.(service.VectorNamespaceQuery); ok && err == nil {
		h.mu.Lock()
		h.lookups++
		if a, ok := got.(*service.VectorNamespaceAnswer); ok && a != nil && a.Count > 0 {
			h.counted++
		}
		h.mu.Unlock()
	}
	return got, err
}

func (h *namespaceReadHost) reset() {
	h.mu.Lock()
	h.lookups, h.counted = 0, 0
	h.mu.Unlock()
}

func (h *namespaceReadHost) snapshot() (lookups, counted int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.lookups, h.counted
}

// TestVectorNamespaceCount_OnlyReportingReadsCount checks the upsert and
// search paths read the namespace record without scanning its vectors,
// while GetNamespaceInfo and GetStats still report the count.
func TestVectorNamespaceCount_OnlyReportingReadsCount(t *testing.T) {
	ctx := context.Background()
	eng, err := engine.NewMVCCEngine(memory.NewStorage(), engine.WithMVCCVectorIndex("", nil))
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	if err := eng.WarmVectorIndex(); err != nil {
		t.Fatalf("WarmVectorIndex: %v", err)
	}
	host := &namespaceReadHost{Host: backend.NewLocalBackend(eng)}
	svc, err := service.NewVectorService(nil, hostVecLogger(t), service.WithVectorApplyHost(host, shard.ShardKV))
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	t.Cleanup(func() { closeVectorService(svc) })

	if _, err := svc.CreateNamespace(ctx, &service.CreateNamespaceRequest{
		Namespace: "ns", Dimension: 2, DistanceMetric: "COSINE",
	}); err != nil {
		t.Fatalf("CreateNamespace: %v", err)
	}
	for id, v := range map[uint64][]float32{1: {1, 0}, 2: {0, 1}} {
		if _, err := svc.UpsertVector(ctx, &service.UpsertVectorRequest{Namespace: "ns", ID: id, Vector: v}); err != nil {
			t.Fatalf("UpsertVector(%d): %v", id, err)
		}
	}

	// With vectors stored, a counting lookup would answer a non-zero count.
	host.reset()
	if _, err := svc.UpsertVector(ctx, &service.UpsertVectorRequest{Namespace: "ns", ID: 3, Vector: []float32{1, 1}}); err != nil {
		t.Fatalf("UpsertVector(3): %v", err)
	}
	if _, err := svc.BatchUpsert(ctx, &service.BatchUpsertRequest{Namespace: "ns", Vectors: []*service.VectorData{
		{ID: 4, Vector: []float32{0.5, 1}},
	}}); err != nil {
		t.Fatalf("BatchUpsert: %v", err)
	}
	sim, err := svc.SearchSimilar(ctx, &service.SearchSimilarRequest{Namespace: "ns", QueryVector: []float32{1, 0}, K: 1})
	if err != nil {
		t.Fatalf("SearchSimilar: %v", err)
	}
	if len(sim.Results) != 1 || sim.Results[0].ID != 1 {
		t.Fatalf("SearchSimilar = %+v, want id 1", sim.Results)
	}
	lookups, counted := host.snapshot()
	if lookups == 0 {
		t.Fatal("upsert and search read no namespace record through the host")
	}
	if counted != 0 {
		t.Fatalf("upsert and search counted the namespace's vectors on %d of %d namespace reads", counted, lookups)
	}

	host.reset()
	info, err := svc.GetNamespaceInfo(ctx, &service.GetNamespaceInfoRequest{Namespace: "ns"})
	if err != nil {
		t.Fatalf("GetNamespaceInfo: %v", err)
	}
	if info.VectorCount != 4 {
		t.Fatalf("GetNamespaceInfo VectorCount = %d, want 4", info.VectorCount)
	}
	if _, counted := host.snapshot(); counted == 0 {
		t.Fatal("GetNamespaceInfo did not ask the engine for the count")
	}

	// GetStats reads through the storage, under the storage's own name.
	stg := service.NewHostVectorStorage(host, shard.ShardKV)
	if err := stg.CreateNamespace(ctx, &vectorstorage.NamespaceInfo{Name: "raw", Dimension: 2}); err != nil {
		t.Fatalf("storage CreateNamespace: %v", err)
	}
	if err := stg.UpsertVector(ctx, "raw", &vectorstorage.VectorValue{ID: 1, Embedding: []float32{1, 2}}); err != nil {
		t.Fatalf("storage UpsertVector: %v", err)
	}
	stats, err := stg.GetStats(ctx, "raw")
	if err != nil {
		t.Fatalf("GetStats: %v", err)
	}
	if stats.Count != 1 {
		t.Fatalf("GetStats Count = %d, want 1", stats.Count)
	}
}
