//go:build raft

// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package service

import (
	"context"
	"errors"
	"math"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/interfaces"
	"github.com/jeremyhahn/go-qrdb/pkg/logger"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/vector/hnsw"
)

// =============================================================================
// vectorService.proposeToRaft Tests
// =============================================================================

func TestVectorService_ProposeToRaft_NilRaftNode(t *testing.T) {
	vs := &vectorService{
		raftNode: nil,
		shardID:  VectorShardID,
	}

	cmd := &statemachine.VectorCommand{
		Op:        statemachine.OpUpsertVector,
		Namespace: "test-ns",
		ID:        1,
		Vector:    []float32{1.0, 2.0, 3.0},
	}

	err := vs.proposeToRaft(context.Background(), cmd)
	// Nil raft node means local-only mode, should return nil
	require.NoError(t, err)
}

func TestVectorService_ProposeToRaft_Success(t *testing.T) {
	mockRaft := &mockRaftNode{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) error {
			return nil
		},
	}
	vs := &vectorService{
		raftNode: mockRaft,
		shardID:  VectorShardID,
	}

	cmd := &statemachine.VectorCommand{
		Op:        statemachine.OpUpsertVector,
		Namespace: "test-ns",
		ID:        1,
		Vector:    []float32{1.0, 2.0, 3.0},
	}

	err := vs.proposeToRaft(context.Background(), cmd)
	require.NoError(t, err)
}

func TestVectorService_ProposeToRaft_RaftError(t *testing.T) {
	mockRaft := &mockRaftNode{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) error {
			return &vectorTestError{msg: "raft proposal failed"}
		},
	}
	vs := &vectorService{
		raftNode: mockRaft,
		shardID:  VectorShardID,
	}

	cmd := &statemachine.VectorCommand{
		Op:        statemachine.OpUpsertVector,
		Namespace: "test-ns",
		ID:        1,
		Vector:    []float32{1.0, 2.0, 3.0},
	}

	err := vs.proposeToRaft(context.Background(), cmd)
	require.Error(t, err)

	requireErrorAs[*ProposeError](t, err)
}

// =============================================================================
// Batch writes on a Raft-configured service
// =============================================================================

// countingVectorStorage is the service's view of the vector store; it counts
// the batch deletes the service issues against storage directly, which a
// Raft-configured service must never do.
type countingVectorStorage struct {
	*vector.MemoryVectorStorage
	directBatchDeletes int
}

func (s *countingVectorStorage) BatchDeleteVectors(ctx context.Context, namespace string, ids []uint64) error {
	s.directBatchDeletes++
	return s.MemoryVectorStorage.BatchDeleteVectors(ctx, namespace, ids)
}

// raftAppliedVectorService builds a Raft-configured vector service whose
// Raft node applies every proposal into a vector consensus FSM over the
// same store, as a committed entry is applied on each replica. proposeErr,
// when set, fails every proposal before it is applied. It returns the
// service, its storage view and the commands the node was asked to apply.
func raftAppliedVectorService(t *testing.T, proposeErr error) (VectorService, *countingVectorStorage, *[]*statemachine.VectorCommand) {
	t.Helper()
	ctx := context.Background()
	mem := vector.NewMemoryVectorStorage()
	scoped := scopedFromContext(ctx, "docs")
	require.NoError(t, mem.CreateNamespace(ctx, &vector.NamespaceInfo{Name: scoped, Dimension: 2}))

	log, err := logger.New(logger.Default())
	require.NoError(t, err)
	fsm := statemachine.NewVectorConsensusFSMWithStorage(VectorShardID, 1, mem, log)
	t.Cleanup(func() { _ = fsm.Close(context.Background()) })

	var applied []*statemachine.VectorCommand
	var index uint64
	node := &mockRaftNode{
		syncProposeFn: func(ctx context.Context, _ uint64, data []byte) error {
			if proposeErr != nil {
				return proposeErr
			}
			cmd, err := statemachine.DecodeVectorCommand(data)
			if err != nil {
				return err
			}
			applied = append(applied, cmd)
			index++
			results := make([]sm.Result, 1)
			return fsm.Update(ctx, []sm.Entry{{Index: index, Cmd: data}}, results)
		},
	}
	store := &countingVectorStorage{MemoryVectorStorage: mem}
	svc, err := NewVectorService(store, newVecTestLogger(), WithRaftNode(node), WithNodeID("node-1"))
	require.NoError(t, err)
	return svc, store, &applied
}

// TestVectorService_RaftBatchDeleteGoesThroughConsensus checks that a batch
// delete on a Raft-configured service is one proposed delete command
// carrying every ID, that applying it removes the vectors, and that the
// service never deletes from storage itself.
func TestVectorService_RaftBatchDeleteGoesThroughConsensus(t *testing.T) {
	svc, store, applied := raftAppliedVectorService(t, nil)
	ctx := context.Background()

	_, err := svc.BatchUpsert(ctx, &BatchUpsertRequest{Namespace: "docs", Vectors: []*VectorData{
		{ID: 1, Vector: []float32{1, 0}},
		{ID: 2, Vector: []float32{0, 1}},
	}})
	require.NoError(t, err)

	resp, err := svc.BatchDeleteVectors(ctx, &BatchDeleteVectorsRequest{Namespace: "docs", IDs: []uint64{1, 2}})
	require.NoError(t, err)
	require.True(t, resp.Success)
	require.Equal(t, 2, resp.DeletedCount)

	require.Len(t, *applied, 2)
	del := (*applied)[1]
	require.Equal(t, statemachine.OpDeleteVector, del.Op)
	require.Equal(t, []uint64{1, 2}, del.IDs)
	require.Zero(t, store.directBatchDeletes, "a Raft-configured service deleted from storage directly")

	for _, id := range []uint64{1, 2} {
		_, err := svc.GetVector(ctx, &GetVectorRequest{Namespace: "docs", ID: id})
		require.Error(t, err, "vector %d survived the batch delete", id)
	}
}

// TestVectorService_BatchDeleteZeroIDIsRefused checks that a batch delete
// holding a zero ID is refused before any delete, standalone and over Raft.
func TestVectorService_BatchDeleteZeroIDIsRefused(t *testing.T) {
	ctx := context.Background()

	t.Run("standalone", func(t *testing.T) {
		store := &countingVectorStorage{MemoryVectorStorage: vector.NewMemoryVectorStorage()}
		svc, err := NewVectorService(store, newVecTestLogger())
		require.NoError(t, err)
		_, err = svc.CreateNamespace(ctx, &CreateNamespaceRequest{
			Namespace: "docs", Dimension: 2, DistanceMetric: "COSINE", IndexType: "HNSW",
		})
		require.NoError(t, err)
		_, err = svc.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "docs", ID: 1, Vector: []float32{1, 0}})
		require.NoError(t, err)

		resp, err := svc.BatchDeleteVectors(ctx, &BatchDeleteVectorsRequest{Namespace: "docs", IDs: []uint64{1, 0}})
		requireErrorAs[*InvalidVectorError](t, err)
		require.Nil(t, resp)
		require.Zero(t, store.directBatchDeletes)

		_, err = svc.GetVector(ctx, &GetVectorRequest{Namespace: "docs", ID: 1})
		require.NoError(t, err)
	})

	t.Run("raft", func(t *testing.T) {
		svc, store, applied := raftAppliedVectorService(t, nil)
		_, err := svc.BatchUpsert(ctx, &BatchUpsertRequest{Namespace: "docs", Vectors: []*VectorData{
			{ID: 1, Vector: []float32{1, 0}},
		}})
		require.NoError(t, err)

		resp, err := svc.BatchDeleteVectors(ctx, &BatchDeleteVectorsRequest{Namespace: "docs", IDs: []uint64{1, 0}})
		requireErrorAs[*InvalidVectorError](t, err)
		require.Nil(t, resp)
		require.Zero(t, store.directBatchDeletes)
		require.Len(t, *applied, 1, "a refused batch delete was proposed")

		_, err = svc.GetVector(ctx, &GetVectorRequest{Namespace: "docs", ID: 1})
		require.NoError(t, err)
	})
}

// TestVectorService_RaftBatchDeleteProposalErrorDeletesNothing checks that a
// failed proposal is the caller's answer and no vector is deleted, neither
// through consensus nor node-locally.
func TestVectorService_RaftBatchDeleteProposalErrorDeletesNothing(t *testing.T) {
	proposeErr := &vectorTestError{msg: "raft proposal failed"}
	svc, store, _ := raftAppliedVectorService(t, proposeErr)
	ctx := context.Background()
	scoped := scopedFromContext(ctx, "docs")
	require.NoError(t, store.MemoryVectorStorage.UpsertVector(ctx, scoped, &vector.VectorValue{ID: 7, Embedding: []float32{1, 0}}))

	resp, err := svc.BatchDeleteVectors(ctx, &BatchDeleteVectorsRequest{Namespace: "docs", IDs: []uint64{7}})
	require.Error(t, err)
	require.Nil(t, resp)
	requireErrorAs[*ProposeError](t, err)
	require.Zero(t, store.directBatchDeletes)

	got, err := store.MemoryVectorStorage.GetVector(ctx, scoped, 7)
	require.NoError(t, err)
	require.NotNil(t, got)
}

// failingBatchDeleteStorage is the state machine's storage with a batch
// delete that fails, as a full or failing disk would.
type failingBatchDeleteStorage struct {
	*vector.MemoryVectorStorage
	err error
}

func (s *failingBatchDeleteStorage) BatchDeleteVectors(context.Context, string, []uint64) error {
	return s.err
}

// TestVectorService_RaftBatchDeleteStorageErrorKeepsTheIndex checks that a
// committed batch delete whose durable delete fails on apply is the caller's
// error: the records survive, so the live index keeps serving them and no ID
// is reported deleted.
func TestVectorService_RaftBatchDeleteStorageErrorKeepsTheIndex(t *testing.T) {
	ctx := context.Background()
	mem := vector.NewMemoryVectorStorage()
	scoped := scopedFromContext(ctx, "docs")
	require.NoError(t, mem.CreateNamespace(ctx, &vector.NamespaceInfo{Name: scoped, Dimension: 2}))

	log, err := logger.New(logger.Default())
	require.NoError(t, err)
	storageErr := &vectorTestError{msg: "batch delete failed on disk"}
	fsm := statemachine.NewVectorConsensusFSMWithStorage(VectorShardID, 1,
		&failingBatchDeleteStorage{MemoryVectorStorage: mem, err: storageErr}, log)
	t.Cleanup(func() { _ = fsm.Close(context.Background()) })

	var index uint64
	node := &mockRaftNode{
		syncProposeFn: func(ctx context.Context, _ uint64, data []byte) error {
			index++
			return fsm.Update(ctx, []sm.Entry{{Index: index, Cmd: data}}, make([]sm.Result, 1))
		},
	}
	store := &countingVectorStorage{MemoryVectorStorage: mem}
	svc, err := NewVectorService(store, newVecTestLogger(), WithRaftNode(node), WithNodeID("node-1"))
	require.NoError(t, err)

	_, err = svc.BatchUpsert(ctx, &BatchUpsertRequest{Namespace: "docs", Vectors: []*VectorData{
		{ID: 1, Vector: []float32{1, 0}},
		{ID: 2, Vector: []float32{0, 1}},
	}})
	require.NoError(t, err)
	vs, ok := svc.(*vectorService)
	require.True(t, ok)
	liveIndex := vs.hnswIndexes[scoped]
	require.NotNil(t, liveIndex)
	require.EqualValues(t, 2, liveIndex.Count())

	resp, err := svc.BatchDeleteVectors(ctx, &BatchDeleteVectorsRequest{Namespace: "docs", IDs: []uint64{1, 2}})
	require.Error(t, err)
	require.Nil(t, resp)
	require.EqualValues(t, 2, liveIndex.Count(), "the live index dropped vectors storage still holds")
	for _, id := range []uint64{1, 2} {
		got, err := mem.GetVector(ctx, scoped, id)
		require.NoError(t, err)
		require.NotNil(t, got)
	}
}

// vectorTestError is a test error type for vector tests.
type vectorTestError struct {
	msg string
}

func (e *vectorTestError) Error() string {
	return e.msg
}

// Copyright (c) 2026 Jeremy Hahn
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

func newUpsertTestService(t *testing.T) VectorService {
	t.Helper()
	svc, err := NewVectorService(vector.NewMemoryVectorStorage(), newVecTestLogger())
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	if _, err := svc.CreateNamespace(context.Background(), &CreateNamespaceRequest{
		Namespace: "typed", Dimension: 2, DistanceMetric: "COSINE", IndexType: "HNSW",
	}); err != nil {
		t.Fatalf("CreateNamespace: %v", err)
	}
	return svc
}

// TestSearchByMetadata_RefusesNegativeOffset proves a negative offset is an
// invalid argument, refused before the scan.
func TestSearchByMetadata_RefusesNegativeOffset(t *testing.T) {
	store := vector.NewMemoryVectorStorage()
	svc, err := NewVectorService(store, newVecTestLogger())
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	ctx := context.Background()
	if _, err := svc.CreateNamespace(ctx, &CreateNamespaceRequest{
		Namespace: "typed", Dimension: 2, DistanceMetric: "COSINE", IndexType: "HNSW",
	}); err != nil {
		t.Fatalf("CreateNamespace: %v", err)
	}
	if err := store.UpsertVector(ctx, scopedFromContext(ctx, "typed"), &vector.VectorValue{
		ID: 1, Embedding: []float32{1, 0}, Metadata: map[string]string{"topic": "news"},
	}); err != nil {
		t.Fatalf("legacy UpsertVector: %v", err)
	}
	if _, err := svc.UpsertVector(ctx, &UpsertVectorRequest{
		Namespace: "typed", ID: 2, Vector: []float32{0, 1}, Metadata: map[string]interface{}{"topic": "news"},
	}); err != nil {
		t.Fatalf("UpsertVector: %v", err)
	}
	resp, err := svc.SearchByMetadata(ctx, &SearchByMetadataRequest{
		Namespace: "typed", Filters: map[string]interface{}{"topic": "news"}, Offset: -1,
	})
	var invalid *InvalidVectorError
	if !errors.As(err, &invalid) {
		t.Fatalf("SearchByMetadata(offset -1) = %v, %v; want InvalidVectorError", resp, err)
	}
}

// TestUpsertVector_ReportsCreated proves the first upsert of an ID reports
// created and a second upsert of the same ID does not.
func TestUpsertVector_ReportsCreated(t *testing.T) {
	svc := newUpsertTestService(t)
	ctx := context.Background()
	req := &UpsertVectorRequest{Namespace: "typed", ID: 7, Vector: []float32{0, 1}}
	first, err := svc.UpsertVector(ctx, req)
	if err != nil {
		t.Fatalf("first UpsertVector: %v", err)
	}
	if !first.Created {
		t.Fatal("first upsert: created = false, want true")
	}
	second, err := svc.UpsertVector(ctx, req)
	if err != nil {
		t.Fatalf("second UpsertVector: %v", err)
	}
	if second.Created {
		t.Fatal("second upsert: created = true, want false")
	}
}

// TestUpsertVector_ConcurrentCreateReportsOnce proves concurrent upserts of
// one missing ID report created exactly once.
func TestUpsertVector_ConcurrentCreateReportsOnce(t *testing.T) {
	svc := newUpsertTestService(t)
	ctx := context.Background()
	const writers = 16
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		created int
		errs    []error
	)
	start := make(chan struct{})
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			resp, err := svc.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "typed", ID: 9, Vector: []float32{0, 1}})
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs = append(errs, err)
				return
			}
			if resp.Created {
				created++
			}
		}()
	}
	close(start)
	wg.Wait()
	if len(errs) != 0 {
		t.Fatalf("UpsertVector errors: %v", errs)
	}
	if created != 1 {
		t.Fatalf("created reported %d times, want exactly 1", created)
	}
}

// TestUpsertVector_RaceWithDeleteReportsStoredState proves an upsert racing a
// delete reports created consistently with the order the two writes took:
// the upsert created the vector exactly when it ran after the delete.
func TestUpsertVector_RaceWithDeleteReportsStoredState(t *testing.T) {
	svc := newUpsertTestService(t)
	ctx := context.Background()
	for round := 0; round < 32; round++ {
		if _, err := svc.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "typed", ID: 11, Vector: []float32{0, 1}}); err != nil {
			t.Fatalf("round %d seed UpsertVector: %v", round, err)
		}
		var (
			wg        sync.WaitGroup
			resp      *UpsertVectorResponse
			upErr     error
			deleteErr error
		)
		start := make(chan struct{})
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			resp, upErr = svc.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "typed", ID: 11, Vector: []float32{1, 0}})
		}()
		go func() {
			defer wg.Done()
			<-start
			_, deleteErr = svc.DeleteVector(ctx, &DeleteVectorRequest{Namespace: "typed", ID: 11})
		}()
		close(start)
		wg.Wait()
		if upErr != nil {
			t.Fatalf("round %d UpsertVector: %v", round, upErr)
		}
		if deleteErr != nil {
			t.Fatalf("round %d DeleteVector: %v", round, deleteErr)
		}
		_, getErr := svc.GetVector(ctx, &GetVectorRequest{Namespace: "typed", ID: 11})
		stored := getErr == nil
		// Upsert last: the vector is stored and the upsert created it after
		// the delete. Delete last: the vector is gone and the upsert replaced
		// the seeded one.
		if resp.Created != stored {
			t.Fatalf("round %d: created = %v, stored after both writes = %v (get err %v)",
				round, resp.Created, stored, getErr)
		}
	}
}

// TestHybridSearch_NumericFilterMatchesStringMetadata proves a numeric filter
// value matches a record that stores the same value as a string.
func TestHybridSearch_NumericFilterMatchesStringMetadata(t *testing.T) {
	svc := newUpsertTestService(t)
	ctx := context.Background()
	if _, err := svc.UpsertVector(ctx, &UpsertVectorRequest{
		Namespace: "typed", ID: 1, Vector: []float32{1, 0}, Metadata: map[string]interface{}{"price": "5"},
	}); err != nil {
		t.Fatalf("UpsertVector: %v", err)
	}
	resp, err := svc.HybridSearch(ctx, &HybridSearchRequest{
		Namespace: "typed", QueryVector: []float32{1, 0}, K: 5,
		MetadataFilter: map[string]interface{}{"price": 5}, IncludeMetadata: true,
	})
	if err != nil {
		t.Fatalf("HybridSearch: %v", err)
	}
	if len(resp.Results) != 1 || resp.Results[0].ID != 1 {
		t.Fatalf("HybridSearch(price = 5) = %+v; want ID 1", resp.Results)
	}
}

// gatedRaftNode is a RaftNode whose groups gate features: FeatureEnabled
// answers from enabled and records every shard it was asked about.
type gatedRaftNode struct {
	mockRaftNode
	enabled map[feature.Feature]bool
	asked   []uint64
}

var (
	_ interfaces.RaftNode = (*gatedRaftNode)(nil)
	_ FeatureGatedHost    = (*gatedRaftNode)(nil)
)

func (g *gatedRaftNode) FeatureEnabled(shardID uint64, feature feature.Feature) bool {
	g.asked = append(g.asked, shardID)
	return g.enabled[feature]
}

func TestCheckGeometryFeature_RefusesManhattanOnEveryTypeUntilActive(t *testing.T) {
	for _, indexType := range []string{"FLAT", "IVF", "HNSW"} {
		node := &gatedRaftNode{}
		vs := &vectorService{raftNode: node, shardID: 9}
		err := vs.checkGeometryFeature(hnsw.ManhattanDistance, indexType)
		notActive := requireErrorAs[*VectorMetricNotActiveError](t, err)
		assert.Equal(t, indexType, notActive.IndexType)
		assert.Equal(t, featuregate.VectorManhattan, notActive.Feature)
		assert.Equal(t, uint64(9), notActive.ShardID)
		assert.Equal(t, []uint64{9}, node.asked)

		node.enabled = map[feature.Feature]bool{featuregate.VectorManhattan: true}
		assert.NoError(t, vs.checkGeometryFeature(hnsw.ManhattanDistance, indexType), "%s once the gate is active", indexType)
	}
}

func TestCheckGeometryFeature_AdmitsWhatNeedsNoGate(t *testing.T) {
	node := &gatedRaftNode{}
	vs := &vectorService{raftNode: node}
	// Every vector-engine binary applies the original three metrics.
	for _, metric := range []hnsw.DistanceMetric{hnsw.L2Distance, hnsw.CosineDistance, hnsw.DotProductDistance} {
		for _, indexType := range []string{"FLAT", "IVF", "HNSW"} {
			assert.NoError(t, vs.checkGeometryFeature(metric, indexType))
		}
	}
	assert.Empty(t, node.asked, "no gate is consulted when nothing needs one")
}

func TestCheckGeometryFeature_NoGatedHostRefusesNothing(t *testing.T) {
	for _, vs := range []*vectorService{{}, {raftNode: &mockRaftNode{}}} {
		assert.NoError(t, vs.checkGeometryFeature(hnsw.ManhattanDistance, "IVF"))
	}
}

func TestWithFeatureGates_GatesAServiceWithoutARaftNode(t *testing.T) {
	gates := &gatedRaftNode{}
	vs := &vectorService{shardID: 4}
	WithFeatureGates(gates)(vs)

	notActive := requireErrorAs[*VectorMetricNotActiveError](t, vs.checkGeometryFeature(hnsw.ManhattanDistance, "FLAT"))
	assert.Equal(t, featuregate.VectorManhattan, notActive.Feature)
	assert.Equal(t, []uint64{4}, gates.asked)

	gates.enabled = map[feature.Feature]bool{featuregate.VectorManhattan: true}
	assert.NoError(t, vs.checkGeometryFeature(hnsw.ManhattanDistance, "FLAT"))
}

func TestWithFeatureGates_TakesPrecedenceOverTheRaftNode(t *testing.T) {
	node := &gatedRaftNode{enabled: map[feature.Feature]bool{featuregate.VectorManhattan: true}}
	gates := &gatedRaftNode{}
	vs := &vectorService{raftNode: node}
	WithFeatureGates(gates)(vs)

	requireErrorAs[*VectorMetricNotActiveError](t, vs.checkGeometryFeature(hnsw.ManhattanDistance, "IVF"))
	assert.Empty(t, node.asked, "the raft node is not asked when gates were set")
}

func TestNewVectorService_WithFeatureGatesRefusesManhattanFlat(t *testing.T) {
	svc, err := NewVectorService(newVecMockStorage(), newVecTestLogger(), WithFeatureGates(&gatedRaftNode{}))
	require.NoError(t, err)

	_, err = svc.CreateNamespace(context.Background(), &CreateNamespaceRequest{
		Namespace: "ns", Dimension: 2, DistanceMetric: "manhattan", IndexType: "flat",
	})
	requireErrorAs[*VectorMetricNotActiveError](t, err)
}

func TestValidateCreateNamespaceRequest_GatesManhattanOnEveryType(t *testing.T) {
	for _, indexType := range []string{"flat", "ivf", "hnsw"} {
		vs := &vectorService{raftNode: &gatedRaftNode{}}
		err := vs.validateCreateNamespaceRequest(&CreateNamespaceRequest{
			Namespace: "ns", Dimension: 2, DistanceMetric: "manhattan", IndexType: indexType,
		})
		requireErrorAs[*VectorMetricNotActiveError](t, err)
	}
}

// TestCreateNamespace_ManhattanHNSWWaitsForEveryReplica models a mixed-version
// rollout: while one replica's binary predates VectorManhattan the group's gate
// is inactive, and an HNSW create with that metric is refused before anything
// is built or proposed, since the older replica would read the metric as L2.
// Once every replica runs a binary that knows it, the same create succeeds.
func TestCreateNamespace_ManhattanHNSWWaitsForEveryReplica(t *testing.T) {
	svc, _ := newBasicVecSvc(t)
	vs := svc.(*vectorService)
	node := &gatedRaftNode{}
	vs.raftNode = node
	req := &CreateNamespaceRequest{Namespace: "ns", Dimension: 2, DistanceMetric: "manhattan", IndexType: "hnsw"}

	_, err := svc.CreateNamespace(context.Background(), req)
	notActive := requireErrorAs[*VectorMetricNotActiveError](t, err)
	assert.Equal(t, "HNSW", notActive.IndexType)
	assert.Equal(t, featuregate.VectorManhattan, notActive.Feature)
	vs.indexMu.RLock()
	assert.Empty(t, vs.hnswIndexes, "a refused create builds no index")
	vs.indexMu.RUnlock()

	node.enabled = map[feature.Feature]bool{featuregate.VectorManhattan: true}
	_, err = svc.CreateNamespace(context.Background(), req)
	require.NoError(t, err)
}

func TestCreateNamespace_ManhattanIVFWaitsForTheGate(t *testing.T) {
	svc, _ := newBasicVecSvc(t)
	vs := svc.(*vectorService)
	node := &gatedRaftNode{}
	vs.raftNode = node
	req := &CreateNamespaceRequest{Namespace: "ns", Dimension: 2, DistanceMetric: "MANHATTAN", IndexType: "IVF"}

	_, err := svc.CreateNamespace(context.Background(), req)
	requireErrorAs[*VectorMetricNotActiveError](t, err)
	vs.indexMu.RLock()
	assert.Empty(t, vs.hnswIndexes, "a refused create builds no index")
	vs.indexMu.RUnlock()

	node.enabled = map[feature.Feature]bool{featuregate.VectorManhattan: true}
	_, err = svc.CreateNamespace(context.Background(), req)
	require.NoError(t, err)
}

func TestVectorMetricNotActiveError_NamesTheFeatureAndShard(t *testing.T) {
	msg := (&VectorMetricNotActiveError{IndexType: "FLAT", Feature: featuregate.VectorManhattan, ShardID: 3}).Error()
	for _, want := range []string{"FLAT", `"vector-manhattan"`, "shard 3"} {
		assert.True(t, strings.Contains(msg, want), "Error() = %q, missing %q", msg, want)
	}
}

// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// proposeToRaft used to discard its Result. That was harmless while a state
// machine reported an unimplemented operation by returning an Apply error —
// SyncPropose surfaced it, and the write plainly failed. go-qrdb#129 changed
// that: returning it tripped the shard's circuit breaker and cost the cluster
// the shard, so a refusal now travels in Result.Data instead.
//
// Which turns a discarded Result into a fail-open. The refusal arrives with a
// nil error, and a caller that never looks at Data is told its vector was
// stored when the state machine refused to store it. These tests cover both
// halves of reading it: the refusal that must be surfaced, and the result this
// code cannot read, which must not be mistaken for success.

// newRaftVectorServiceForResult builds a Raft-mode vector service whose
// SyncPropose returns exactly the given result with a nil error, so the test
// controls the one thing under test — what proposeToRaft does with the value
// it gets back.
func newRaftVectorServiceForResult(t *testing.T, result interface{}) VectorService {
	t.Helper()
	store := newVecMockStorage()
	store.listNamespacesFn = func(_ context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{}, nil
	}
	store.getNamespaceInfoFn = func(_ context.Context, _ string) (*vector.NamespaceInfo, error) {
		return nil, &KeyNotFoundError{Key: "namespace"}
	}
	store.createNamespaceFn = func(_ context.Context, _ *vector.NamespaceInfo) error { return nil }

	svc, err := NewVectorService(store, newVecTestLogger(),
		WithRaftNode(&mockRaftNode{result: result, resultSet: true}),
		WithNodeID("node-1"),
	)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	return svc
}

func createNamespaceThroughRaft(t *testing.T, svc VectorService) error {
	t.Helper()
	_, err := svc.CreateNamespace(context.Background(), &CreateNamespaceRequest{
		Namespace: "ns",
		Dimension: 8,
	})
	return err
}

// A state machine that refuses the command encodes the reason into
// Result.Data. The caller must be told, not congratulated.
func TestVectorProposeToRaft_SurfacesAnEncodedRefusal(t *testing.T) {
	refusal := (&statemachine.InvalidOpcodeError{Op: 0xFE}).Error()
	svc := newRaftVectorServiceForResult(t, sm.Result{Data: protocol.EncodeCapabilityError(refusal)})

	err := createNamespaceThroughRaft(t, svc)
	if err == nil {
		t.Fatal("the state machine REFUSED the command and the caller was told the vector namespace " +
			"was created; a refusal in Result.Data must not read as success (go-qrdb#129)")
	}
	if !strings.Contains(err.Error(), "254") {
		t.Errorf("error = %v; want it to carry the state machine's reason (opcode 254)", err)
	}
}

// The control. An ordinary applied result carries no encoded error, and must
// not be turned into a failure — otherwise the check above would "pass" by
// rejecting everything, and every Raft-mode vector write would break.
func TestVectorProposeToRaft_AcceptsAnAppliedResult(t *testing.T) {
	svc := newRaftVectorServiceForResult(t, sm.Result{Value: 1})

	if err := createNamespaceThroughRaft(t, svc); err != nil {
		t.Fatalf("an applied result was rejected: %v", err)
	}
}

// interfaces.RaftNode types its result as interface{}, so nothing statically
// prevents an implementation returning some other shape. Skipping the check in
// that case is the same fail-open in a subtler place: the outcome would go
// unverified, and whether it did would depend on which implementation happened
// to be wired in.
//
// Not being able to read an outcome is not evidence that the outcome was good,
// so each of these must be refused. *sm.Result is the one to watch — it is the
// natural mistake, it carries a perfectly readable refusal, and a plain type
// assertion silently declines to look at it.
func TestVectorProposeToRaft_RefusesAnUnreadableResult(t *testing.T) {
	refusal := sm.Result{Data: protocol.EncodeCapabilityError("statemachine: mvcc not configured")}

	for _, tc := range []struct {
		name   string
		result interface{}
	}{
		{"nil", nil},
		{"pointer to sm.Result carrying a refusal", &refusal},
		{"unrelated type", "applied"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := newRaftVectorServiceForResult(t, tc.result)

			err := createNamespaceThroughRaft(t, svc)
			if err == nil {
				t.Fatalf("SyncPropose returned %T, whose outcome this code cannot read, and the "+
					"caller was told the write succeeded", tc.result)
			}
		})
	}
}

// listCursorVectors is the size of the namespace the cursor tests page.
const listCursorVectors = 2500

// newListCursorService builds a vector service over the in-memory store,
// with namespace ns holding the given IDs, written in descending order and
// each in two versions, so neither write order nor versions can pass for
// ID order.
func newListCursorService(t *testing.T, ns string, ids []uint64) (*vectorService, vector.Storage) {
	t.Helper()
	storage := vector.NewMemoryVectorStorage()
	t.Cleanup(func() { _ = storage.Close() })
	ctx := context.Background()
	scoped := scopedNamespace(tenantid.System, ns)
	require.NoError(t, storage.CreateNamespace(ctx, &vector.NamespaceInfo{Name: scoped, Dimension: 2}))
	for version := uint64(1); version <= 2; version++ {
		batch := make([]*vector.VectorValue, 0, len(ids))
		for i := len(ids) - 1; i >= 0; i-- {
			batch = append(batch, &vector.VectorValue{
				ID:        ids[i],
				Version:   version,
				Embedding: []float32{float32(i), float32(version)},
			})
		}
		require.NoError(t, storage.BatchUpsertVectors(ctx, scoped, batch))
	}
	svc, err := NewVectorService(storage, newVecTestLogger())
	require.NoError(t, err)
	return svc.(*vectorService), storage
}

// listCursorIDs is listCursorVectors IDs spaced three apart.
func listCursorIDs() []uint64 {
	ids := make([]uint64, listCursorVectors)
	for i := range ids {
		ids[i] = uint64(i)*3 + 1
	}
	return ids
}

// listAll pages ns through ListVectors at the given page size, following
// NextCursor, and returns every ID seen in order.
func listAll(t *testing.T, svc VectorService, ns string, size int) []uint64 {
	t.Helper()
	var (
		seen   []uint64
		cursor string
	)
	for pages := 0; ; pages++ {
		require.LessOrEqual(t, pages, listCursorVectors/size+1, "page size %d: the walk did not end", size)
		resp, err := svc.ListVectors(context.Background(), &ListVectorsRequest{Namespace: ns, Limit: size, Cursor: cursor})
		require.NoError(t, err)
		require.LessOrEqual(t, len(resp.Vectors), size)
		for _, vec := range resp.Vectors {
			seen = append(seen, vec.ID)
		}
		if resp.NextCursor == "" {
			return seen
		}
		cursor = resp.NextCursor
	}
}

func TestListVectors_CursorPagesEveryIDOnceInOrder(t *testing.T) {
	ids := listCursorIDs()
	svc, _ := newListCursorService(t, "docs", ids)
	for _, size := range []int{1, 7, 1000} {
		require.Equal(t, ids, listAll(t, svc, "docs", size), "page size %d", size)
	}
}

func TestListVectors_NextCursorIsOnePastTheLastID(t *testing.T) {
	ids := listCursorIDs()
	svc, _ := newListCursorService(t, "docs", ids)

	resp, err := svc.ListVectors(context.Background(), &ListVectorsRequest{Namespace: "docs", Limit: 2})
	require.NoError(t, err)
	require.Equal(t, strconv.FormatUint(ids[1]+1, 10), resp.NextCursor)

	// A full last page has no vector after it, so no cursor either.
	resp, err = svc.ListVectors(context.Background(), &ListVectorsRequest{
		Namespace: "docs", Limit: 2, Cursor: strconv.FormatUint(ids[listCursorVectors-2], 10),
	})
	require.NoError(t, err)
	require.Len(t, resp.Vectors, 2)
	require.Empty(t, resp.NextCursor)
}

func TestListVectors_MalformedCursorIsRefused(t *testing.T) {
	svc, _ := newListCursorService(t, "docs", listCursorIDs())
	for _, cursor := range []string{"abc", "-1", "1.5", "18446744073709551616", " 7"} {
		resp, err := svc.ListVectors(context.Background(), &ListVectorsRequest{Namespace: "docs", Cursor: cursor})
		require.Nil(t, resp, "cursor %q", cursor)
		requireErrorAs[*InvalidVectorError](t, err)
	}
}

func TestListVectors_CursorPastTheEndIsAnEmptyLastPage(t *testing.T) {
	ids := listCursorIDs()
	svc, _ := newListCursorService(t, "docs", ids)
	resp, err := svc.ListVectors(context.Background(), &ListVectorsRequest{
		Namespace: "docs", Limit: 10, Cursor: strconv.FormatUint(ids[listCursorVectors-1]+1, 10),
	})
	require.NoError(t, err)
	require.Empty(t, resp.Vectors)
	require.Empty(t, resp.NextCursor)
}

func TestListVectors_MaxUint64LastIDEndsTheWalk(t *testing.T) {
	ids := []uint64{1, 2, math.MaxUint64}
	svc, _ := newListCursorService(t, "edge", ids)
	require.Equal(t, ids, listAll(t, svc, "edge", 1))

	resp, err := svc.ListVectors(context.Background(), &ListVectorsRequest{
		Namespace: "edge", Limit: 1, Cursor: strconv.FormatUint(math.MaxUint64, 10),
	})
	require.NoError(t, err)
	require.Len(t, resp.Vectors, 1)
	require.Equal(t, uint64(math.MaxUint64), resp.Vectors[0].ID)
	require.Empty(t, resp.NextCursor, "no ID follows MaxUint64")
}

// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

func TestParseDistanceMetric_AcceptsEveryImplementedMetric(t *testing.T) {
	cases := map[string]hnsw.DistanceMetric{
		"":            hnsw.L2Distance,
		"L2":          hnsw.L2Distance,
		"l2":          hnsw.L2Distance,
		"EUCLIDEAN":   hnsw.L2Distance,
		"COSINE":      hnsw.CosineDistance,
		"cosine":      hnsw.CosineDistance,
		"DOT_PRODUCT": hnsw.DotProductDistance,
		"MANHATTAN":   hnsw.ManhattanDistance,
		"Manhattan":   hnsw.ManhattanDistance,
	}
	for name, want := range cases {
		got, err := parseDistanceMetric(name)
		require.NoError(t, err, "metric %q", name)
		assert.Equal(t, want, got, "metric %q", name)
	}
}

func TestParseDistanceMetric_RefusesUnknownMetric(t *testing.T) {
	for _, name := range []string{"HAMMING", "UNKNOWN_METRIC", " L2", "DOT"} {
		_, err := parseDistanceMetric(name)
		var metricErr *UnknownDistanceMetricError
		require.ErrorAs(t, err, &metricErr, "metric %q", name)
		assert.Equal(t, name, metricErr.Metric)
	}
}

func TestUnknownDistanceMetricError_NamesTheMetricAndTheChoices(t *testing.T) {
	msg := (&UnknownDistanceMetricError{Metric: "HAMMING"}).Error()
	assert.Contains(t, msg, `"HAMMING"`)
	assert.Contains(t, msg, "MANHATTAN")
}

func TestUnknownDistanceMetricError_QuotesControlCharacters(t *testing.T) {
	msg := (&UnknownDistanceMetricError{Metric: "a\nb"}).Error()
	assert.NotContains(t, msg, "\n")
	assert.Contains(t, msg, `"a\nb"`)
}

func TestVecCreateNamespace_UnknownMetricRefusedBeforeStorage(t *testing.T) {
	svc, storage := newBasicVecSvc(t)
	stored := false
	storage.createNamespaceFn = func(ctx context.Context, info *vector.NamespaceInfo) error {
		stored = true
		return nil
	}

	resp, err := svc.CreateNamespace(context.Background(), &CreateNamespaceRequest{
		Namespace:      "hamming-ns",
		Dimension:      4,
		DistanceMetric: "HAMMING",
	})

	require.Error(t, err)
	assert.Nil(t, resp)
	requireErrorAs[*UnknownDistanceMetricError](t, err)
	assert.False(t, stored, "a refused namespace must not reach storage")
}

func TestValidateCreateNamespaceRequest_Metric(t *testing.T) {
	vs := &vectorService{}
	require.NoError(t, vs.validateCreateNamespaceRequest(&CreateNamespaceRequest{
		Namespace: "ns", Dimension: 4, DistanceMetric: "cosine",
	}))
	err := vs.validateCreateNamespaceRequest(&CreateNamespaceRequest{
		Namespace: "ns", Dimension: 4, DistanceMetric: "JACCARD",
	})
	requireErrorAs[*UnknownDistanceMetricError](t, err)
}

func TestNewNamespaceIndex_RefusesUnknownMetric(t *testing.T) {
	svc, _ := newBasicVecSvc(t)
	vs := svc.(*vectorService)

	idx, err := vs.newNamespaceIndex(&vector.NamespaceInfo{Name: "ns", Dimension: 2, DistanceMetric: "HAMMING"}, nil)
	assert.Nil(t, idx)
	requireErrorAs[*UnknownDistanceMetricError](t, err)
}

func TestApplyHNSWParams_ParsesKnownParameters(t *testing.T) {
	svc, _ := newBasicVecSvc(t)
	vs := svc.(*vectorService)
	config := &hnsw.Config{M: 16, MMax: 32, EfConstruction: 200, EfSearch: 50}

	vs.applyHNSWParams(config, map[string]string{"m": "8", "ef_construction": "100", "ef_search": "20", "other": "x"})

	assert.Equal(t, 8, config.M)
	assert.Equal(t, 16, config.MMax)
	assert.Equal(t, 100, config.EfConstruction)
	assert.Equal(t, 20, config.EfSearch)
}

func TestApplyHNSWParams_KeepsDefaultOnUnparsableValue(t *testing.T) {
	svc, _ := newBasicVecSvc(t)
	vs := svc.(*vectorService)
	config := &hnsw.Config{M: 16, MMax: 32, EfConstruction: 200, EfSearch: 50}

	vs.applyHNSWParams(config, map[string]string{"m": "many", "ef_search": "?"})

	assert.Equal(t, 16, config.M)
	assert.Equal(t, 32, config.MMax)
	assert.Equal(t, 50, config.EfSearch)
}

// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// TestVectorNamespaceLocker_ReclaimWaitsForAnInFlightWrite proves the
// primitive reclaimVectorNamespaces relies on: a write holding a
// namespace's lock excludes a concurrent exclusive (reclaim) acquisition of
// the SAME namespace's lock until the write releases it, and an exclusive
// acquisition in turn excludes a new write from starting until it releases.
func TestVectorNamespaceLocker_ReclaimWaitsForAnInFlightWrite(t *testing.T) {
	svc, err := NewVectorService(newVecMockStorage(), newVecTestLogger())
	require.NoError(t, err)
	locker := svc.(VectorNamespaceLocker)

	const ns = "acme/orders/"
	unlockWrite := locker.LockVectorNamespaceWrite(ns)

	reclaimGranted := make(chan struct{})
	go func() {
		unlockReclaim := locker.LockVectorNamespaceReclaim(ns)
		close(reclaimGranted)
		unlockReclaim()
	}()

	select {
	case <-reclaimGranted:
		t.Fatal("reclaim acquired the namespace lock while a write still held it")
	case <-time.After(50 * time.Millisecond):
	}

	unlockWrite()

	select {
	case <-reclaimGranted:
	case <-time.After(2 * time.Second):
		t.Fatal("reclaim never acquired the namespace lock after the write released it")
	}

	// And the direction reverses: once reclaim (simulated here directly, since
	// the goroutine above already released it) holds the lock, a new write
	// must wait for it.
	unlockReclaim := locker.LockVectorNamespaceReclaim(ns)
	writeGranted := make(chan struct{})
	go func() {
		unlock := locker.LockVectorNamespaceWrite(ns)
		close(writeGranted)
		unlock()
	}()

	select {
	case <-writeGranted:
		t.Fatal("a write acquired the namespace lock while reclaim still held it")
	case <-time.After(50 * time.Millisecond):
	}

	unlockReclaim()

	select {
	case <-writeGranted:
	case <-time.After(2 * time.Second):
		t.Fatal("the write never acquired the namespace lock after reclaim released it")
	}
}

// TestKeyspaceReclaim_VectorReclaimWaitsForAnInFlightWrite proves
// reclaimVectorNamespaces -- the step Manager.Drop takes to tear down a
// database's vector namespaces -- actually takes the lock a write holds: a
// write that began its check-then-write window before the drop started
// always finishes before the namespace it wrote to is reclaimed.
func TestKeyspaceReclaim_VectorReclaimWaitsForAnInFlightWrite(t *testing.T) {
	storage := newVecMockStorage()
	storage.listNamespacesFn = func(ctx context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{{Name: "acme/orders/default"}}, nil
	}
	vecSvc, err := NewVectorService(storage, newVecTestLogger())
	require.NoError(t, err)

	reclaimer := NewKeyspaceReclaimService(ReclaimTarget{Vector: vecSvc})

	const ns = "acme/orders/"
	unlockWrite := vecSvc.(VectorNamespaceLocker).LockVectorNamespaceWrite(ns)

	done := make(chan error, 1)
	go func() {
		done <- reclaimer.ReclaimDatabaseKeyspace(context.Background(), "acme", "orders", "", "")
	}()

	select {
	case <-done:
		t.Fatal("ReclaimDatabaseKeyspace returned while a write held the namespace lock")
	case <-time.After(50 * time.Millisecond):
	}

	unlockWrite()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("ReclaimDatabaseKeyspace did not finish after the write lock was released")
	}
}

// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// =============================================================================
// Mock Raft Node for Vector Tests
// =============================================================================

// mockRaftNode implements interfaces.RaftNode for testing.
//
// It returns a real sm.Result rather than the nil it used to return. A real
// state machine always answers with one, and the caller now READS that answer
// to find an encoded refusal (go-qrdb#129), so a double that returns nil no
// longer stands in for the thing it doubles: it exercises only the
// unreadable-result path and never the success path it was written for.
type mockRaftNode struct {
	syncProposeFn func(ctx context.Context, shardID uint64, data []byte) error

	// result overrides what SyncPropose returns on success. Zero value means
	// an ordinary empty sm.Result, i.e. applied with nothing to report.
	result interface{}
	// resultSet distinguishes "no override" from an override to a nil or
	// otherwise zero-valued result, which is exactly what the fail-closed
	// path has to be tested with.
	resultSet bool
}

func (m *mockRaftNode) SyncPropose(ctx context.Context, shardID uint64, data []byte) (interface{}, error) {
	if m.syncProposeFn != nil {
		if err := m.syncProposeFn(ctx, shardID, data); err != nil {
			return nil, err
		}
	}
	if m.resultSet {
		return m.result, nil
	}
	return sm.Result{}, nil
}
