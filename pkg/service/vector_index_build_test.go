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

//go:build qrdb_vector

package service

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/logger"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// errBuildStorage is the storage failure the index build tests inject.
var errBuildStorage = errors.New("injected storage failure")

// buildStorage is an in-memory vector storage whose first scan can be stopped
// after it read its page, and whose reads can be made to fail.
type buildStorage struct {
	*vector.MemoryVectorStorage
	pause     atomic.Bool // stop the next scan
	read      chan struct{}
	resume    chan struct{}
	failScans atomic.Bool
	failInfo  atomic.Bool
}

func (s *buildStorage) ScanNamespace(ctx context.Context, namespace string, opts *vector.ScanOptions) ([]*vector.VectorValue, error) {
	if s.failScans.Load() {
		return nil, errBuildStorage
	}
	vecs, err := s.MemoryVectorStorage.ScanNamespace(ctx, namespace, opts)
	if s.pause.CompareAndSwap(true, false) {
		close(s.read)
		<-s.resume
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return vecs, err
}

func (s *buildStorage) GetNamespaceInfo(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
	if s.failInfo.Load() {
		return nil, errBuildStorage
	}
	return s.MemoryVectorStorage.GetNamespaceInfo(ctx, namespace)
}

func buildVector(id uint64) []float32 { return []float32{float32(id), 1} }

// newBuildService returns a service over a namespace "docs" that holds the
// even IDs 2 to 2*count and has no live index yet.
func newBuildService(t *testing.T, indexType string, count uint64) (*vectorService, *buildStorage, string) {
	t.Helper()
	ctx := context.Background()
	storage := &buildStorage{
		MemoryVectorStorage: vector.NewMemoryVectorStorage(),
		read:                make(chan struct{}),
		resume:              make(chan struct{}),
	}
	svc, err := NewVectorService(storage, newVecTestLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = svc.(*vectorService).Close() })

	scoped := scopedNamespace(tenantid.System, "docs")
	require.NoError(t, storage.CreateNamespace(ctx, &vector.NamespaceInfo{
		Name: scoped, Dimension: 2, DistanceMetric: "L2", IndexType: indexType,
	}))
	for id := uint64(2); id <= 2*count; id += 2 {
		require.NoError(t, storage.UpsertVector(ctx, scoped, &vector.VectorValue{ID: id, Embedding: buildVector(id)}))
	}
	return svc.(*vectorService), storage, scoped
}

// applyingRaftNode returns a Raft node that applies each proposal to storage
// before it answers, as a committed entry is.
func applyingRaftNode(t *testing.T, storage *buildStorage) *mockRaftNode {
	t.Helper()
	log, err := logger.New(logger.Default())
	require.NoError(t, err)
	fsm := statemachine.NewVectorConsensusFSMWithStorage(VectorShardID, 1, storage.MemoryVectorStorage, log)
	t.Cleanup(func() { _ = fsm.Close(context.Background()) })
	var index uint64 // guarded by the service's writeMu
	return &mockRaftNode{syncProposeFn: func(ctx context.Context, _ uint64, data []byte) error {
		index++
		return fsm.Update(ctx, []sm.Entry{{Index: index, Cmd: data}}, make([]sm.Result, 1))
	}}
}

func searchDocs(ctx context.Context, svc *vectorService, query []float32, k int) (*SearchSimilarResponse, error) {
	return svc.SearchSimilar(ctx, &SearchSimilarRequest{Namespace: "docs", QueryVector: query, K: k})
}

func hasLiveIndex(svc *vectorService, scoped string) bool {
	svc.indexMu.RLock()
	defer svc.indexMu.RUnlock()
	_, ok := svc.hnswIndexes[scoped]
	return ok
}

// waitRebuild polls the job until it ends.
func waitRebuild(t *testing.T, svc *vectorService, jobID string) *GetRebuildProgressResponse {
	t.Helper()
	var progress *GetRebuildProgressResponse
	require.Eventually(t, func() bool {
		var err error
		progress, err = svc.GetRebuildProgress(context.Background(), &GetRebuildProgressRequest{Namespace: "docs", JobID: jobID})
		return err == nil && progress.CompletedAt != 0
	}, time.Minute, 5*time.Millisecond)
	return progress
}

// startPausedBuild starts a build, by a rebuild or by a search, and returns
// once its first page is read. finish lets it end and returns its error.
func startPausedBuild(t *testing.T, svc *vectorService, storage *buildStorage, bySearch bool) (finish func() error) {
	t.Helper()
	storage.pause.Store(true)
	done := make(chan error, 1)
	go func() {
		var err error
		if bySearch {
			_, err = searchDocs(context.Background(), svc, buildVector(2), 1)
		} else {
			_, err = svc.RebuildIndex(context.Background(), &RebuildIndexRequest{Namespace: "docs"})
		}
		done <- err
	}()
	<-storage.read
	return func() error {
		close(storage.resume)
		return <-done
	}
}

func TestVectorIndexBuild_HoldsWritesMadeDuringTheScan(t *testing.T) {
	const seeded = 1001 // two pages of 1000
	for _, mode := range []string{"HNSW", "flat", "raft"} {
		for _, bySearch := range []bool{false, true} {
			name := mode + "/rebuild"
			if bySearch {
				name = mode + "/search"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				ctx := context.Background()
				indexType := mode
				if mode == "raft" {
					indexType = "flat"
				}
				svc, storage, scoped := newBuildService(t, indexType, seeded)
				if mode == "raft" {
					svc.raftNode = applyingRaftNode(t, storage)
				}
				finish := startPausedBuild(t, svc, storage, bySearch)

				// All behind the scan: single and batch inserts, more than a
				// build applies in one step, an overwrite and both deletes.
				_, err := svc.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "docs", ID: 1, Vector: buildVector(1)})
				require.NoError(t, err)
				batch := &BatchUpsertRequest{Namespace: "docs"}
				for id := uint64(3); id <= 401; id += 2 {
					batch.Vectors = append(batch.Vectors, &VectorData{ID: id, Vector: buildVector(id)})
				}
				_, err = svc.BatchUpsert(ctx, batch)
				require.NoError(t, err)
				moved := []float32{-500, -500}
				_, err = svc.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "docs", ID: 4, Vector: moved})
				require.NoError(t, err)
				_, err = svc.DeleteVector(ctx, &DeleteVectorRequest{Namespace: "docs", ID: 6})
				require.NoError(t, err)
				_, err = svc.BatchDeleteVectors(ctx, &BatchDeleteVectorsRequest{Namespace: "docs", IDs: []uint64{8, 10}})
				require.NoError(t, err)

				require.NoError(t, finish())

				stored, err := storage.MemoryVectorStorage.ScanNamespace(ctx, scoped, nil)
				require.NoError(t, err)
				svc.indexMu.RLock()
				index := svc.hnswIndexes[scoped]
				svc.indexMu.RUnlock()
				require.NotNil(t, index)
				assert.Equal(t, int64(len(stored)), index.Count())

				// HNSW ranks approximately, so its search is as wide as the
				// index: every vector must be in the answer. The flat index
				// must answer the exact nearest vector.
				k := 1
				if mode == "HNSW" {
					k = len(stored)
				}
				search := func(query []float32) map[uint64]float32 {
					resp, err := searchDocs(ctx, svc, query, k)
					require.NoError(t, err)
					require.Equal(t, k, len(resp.Results), "the number of vectors found")
					distances := make(map[uint64]float32, len(resp.Results))
					for _, r := range resp.Results {
						distances[r.ID] = r.Distance
					}
					return distances
				}
				assertHeld := func(id uint64, value []float32) {
					distance, found := search(value)[id]
					assert.True(t, found, "vector %d is not found", id)
					assert.Zero(t, distance, "vector %d is not searched at its written value", id)
				}
				assertHeld(4, moved)
				for _, id := range []uint64{1, 3, 401} {
					assertHeld(id, buildVector(id))
				}
				for _, id := range []uint64{6, 8, 10} {
					assert.NotContains(t, search(buildVector(id)), id, "a deleted vector is not found")
				}
			})
		}
	}
}

func TestVectorIndexBuild_NamespaceDeletedDuringRebuildHasNoIndex(t *testing.T) {
	ctx := context.Background()
	svc, storage, scoped := newBuildService(t, "flat", 3)
	finish := startPausedBuild(t, svc, storage, false)
	_, err := svc.DeleteNamespace(ctx, &DeleteNamespaceRequest{Namespace: "docs"})
	require.NoError(t, err)

	requireErrorAs[*NamespaceNotFoundError](t, finish())
	assert.False(t, hasLiveIndex(svc, scoped))
}

func TestVectorIndexBuild_NamespaceCreatedAgainKeepsItsOwnIndex(t *testing.T) {
	ctx := context.Background()
	svc, storage, _ := newBuildService(t, "flat", 3)
	finish := startPausedBuild(t, svc, storage, false)
	_, err := svc.DeleteNamespace(ctx, &DeleteNamespaceRequest{Namespace: "docs"})
	require.NoError(t, err)
	_, err = svc.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "docs", Dimension: 2, DistanceMetric: "L2", IndexType: "flat"})
	require.NoError(t, err)

	requireErrorAs[*NamespaceNotFoundError](t, finish())
	resp, err := searchDocs(ctx, svc, buildVector(2), 3)
	require.NoError(t, err)
	assert.Empty(t, resp.Results)
}

// A delete another node proposed reaches storage only.
func TestVectorIndexBuild_NamespaceGoneFromStorageDuringFirstSearch(t *testing.T) {
	svc, storage, scoped := newBuildService(t, "flat", 3)
	finish := startPausedBuild(t, svc, storage, true)
	require.NoError(t, storage.DeleteNamespace(context.Background(), scoped))

	requireErrorAs[*NamespaceNotFoundError](t, finish())
	assert.False(t, hasLiveIndex(svc, scoped))
}

func TestVectorIndexBuild_FailedScanLeavesNoIndex(t *testing.T) {
	svc, storage, scoped := newBuildService(t, "flat", 3)
	storage.failScans.Store(true)
	_, err := searchDocs(context.Background(), svc, buildVector(4), 1)
	assert.ErrorIs(t, requireErrorAs[*VectorOperationError](t, err), errBuildStorage)
	assert.False(t, hasLiveIndex(svc, scoped))

	storage.failScans.Store(false)
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = searchDocs(cancelled, svc, buildVector(4), 1)
	assert.ErrorIs(t, requireErrorAs[*VectorOperationError](t, err), context.Canceled)
	assert.False(t, hasLiveIndex(svc, scoped))

	resp, err := searchDocs(context.Background(), svc, buildVector(4), 1)
	require.NoError(t, err)
	require.Len(t, resp.Results, 1)
	assert.Equal(t, uint64(4), resp.Results[0].ID)
}

func TestVectorIndexBuild_RebuildFailsOnAVectorItCannotInsert(t *testing.T) {
	ctx := context.Background()
	for _, during := range []bool{false, true} {
		svc, storage, scoped := newBuildService(t, "HNSW", 3)
		_, err := searchDocs(ctx, svc, buildVector(2), 1) // the live index
		require.NoError(t, err)
		svc.indexMu.RLock()
		live := svc.hnswIndexes[scoped]
		svc.indexMu.RUnlock()

		wrongLength := &vector.VectorValue{ID: 7, Embedding: []float32{1, 2, 3}}
		if !during {
			require.NoError(t, storage.UpsertVector(ctx, scoped, wrongLength))
		}
		storage.pause.Store(true)
		resp, err := svc.RebuildIndex(ctx, &RebuildIndexRequest{Namespace: "docs", Async: true})
		require.NoError(t, err)
		<-storage.read
		if during {
			_, err = svc.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "docs", ID: 7, Vector: buildVector(7)})
			require.NoError(t, err)
			require.NoError(t, storage.UpsertVector(ctx, scoped, wrongLength))
		}
		close(storage.resume)

		progress := waitRebuild(t, svc, resp.JobID)
		assert.Equal(t, "failed", progress.Status)
		assert.Contains(t, progress.Error, "insert vector 7")
		assert.Equal(t, uint64(3), progress.VectorsProcessed, "only inserted vectors count")
		svc.indexMu.RLock()
		assert.Same(t, live, svc.hnswIndexes[scoped], "the old index stays live")
		svc.indexMu.RUnlock()
	}
}

func TestVectorSearch_UnreachableNamespaceIsAnError(t *testing.T) {
	ctx := context.Background()
	svc, storage, _ := newBuildService(t, "flat", 0)
	searches := map[string]func(ctx context.Context, namespace string) (int, error){
		"similar": func(ctx context.Context, namespace string) (int, error) {
			resp, err := svc.SearchSimilar(ctx, &SearchSimilarRequest{Namespace: namespace, QueryVector: buildVector(1), K: 1})
			if err != nil {
				return 0, err
			}
			return len(resp.Results), nil
		},
		"hybrid": func(ctx context.Context, namespace string) (int, error) {
			resp, err := svc.HybridSearch(ctx, &HybridSearchRequest{Namespace: namespace, QueryVector: buildVector(1), K: 1})
			if err != nil {
				return 0, err
			}
			return len(resp.Results), nil
		},
	}
	for name, search := range searches {
		storage.failInfo.Store(true)
		_, err := search(ctx, "docs")
		assert.ErrorIs(t, requireErrorAs[*VectorOperationError](t, err), errBuildStorage, name)
		storage.failInfo.Store(false)

		_, absent := search(ctx, "missing")
		assert.Equal(t, &NamespaceNotFoundError{Namespace: "missing"}, absent, name)
		_, foreign := search(tenant.WithTenantID(ctx, "other"), "docs")
		assert.Equal(t, &NamespaceNotFoundError{Namespace: "docs"}, foreign, name)
	}
	for name, search := range searches {
		n, err := search(ctx, "docs")
		require.NoError(t, err, name)
		assert.Zero(t, n, name)
	}
}
