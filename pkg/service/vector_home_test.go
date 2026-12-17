package service

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/interfaces"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/vector/hnsw"
)

// TestVectorHome_FirstNamespaceAfterMoveHomeNeverLandsInTheSharedStore
// creates a namespace while a tenant is shared, moves the tenant home, and
// creates the next one. Standalone, that namespace lives in the tenant's
// home store; on a Raft node the create is refused and never proposed to the
// shared vector shard. In neither mode does it reach the shared store.
func TestVectorHome_FirstNamespaceAfterMoveHomeNeverLandsInTheSharedStore(t *testing.T) {
	for _, raft := range []bool{false, true} {
		name := "standalone"
		if raft {
			name = "raft"
		}
		t.Run(name, func(t *testing.T) {
			proposals := 0
			opts := []VectorServiceOption{WithNodeID("node-1")}
			if raft {
				opts = append(opts, WithRaftNode(&mockRaftNode{syncProposeFn: func(context.Context, uint64, []byte) error {
					proposals++
					return nil
				}}))
			}
			svc, err := NewVectorService(vector.NewMemoryVectorStorage(), newVecTestLogger(), opts...)
			require.NoError(t, err)
			vs := svc.(*vectorService)
			homes := &routedHomes{store: kvstoretest.NewGuardedMemoryStore()}
			vs.SetTenantHomeResolver(homes)
			ctx := tenant.WithTenantID(context.Background(), "acme")

			_, err = vs.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "before", Dimension: 2})
			require.NoError(t, err)
			sharedProposals := proposals

			homes.inHome = true
			_, err = vs.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "after", Dimension: 2})
			if raft {
				var refused *RaftVectorIsolatedHomeError
				require.ErrorAs(t, err, &refused)
				require.Equal(t, sharedProposals, proposals, "the moved tenant's create was proposed to the shared vector shard")
			} else {
				require.NoError(t, err)
				_, err = mustStorageFor(t, vs, "acme").GetNamespaceInfo(context.Background(), scopedNamespace("acme", "after"))
				require.NoError(t, err, "the namespace is not in the tenant's home store")
			}
			_, err = vs.storage.GetNamespaceInfo(context.Background(), scopedNamespace("acme", "after"))
			require.ErrorIs(t, err, vector.ErrNamespaceNotFound, "the namespace landed in the shared store")
		})
	}
}

// cachedHomeIndex reports whether svc still holds a cached index or a home
// generation (which references the built index) for scoped.
func cachedHomeIndex(t *testing.T, svc VectorService, scoped string) (index, gen bool) {
	t.Helper()
	v, ok := svc.(*vectorService)
	require.True(t, ok, "svc is %T, want *vectorService", svc)
	v.indexMu.RLock()
	defer v.indexMu.RUnlock()
	_, index = v.hnswIndexes[scoped]
	_, gen = v.homeGens[scoped]
	return index, gen
}

// TestVectorHome_DeleteNamespaceReleasesTheSearchedIndex: a home-backed
// namespace that was searched (so this node built and cached its index) and
// then deleted leaves nothing cached: neither the index nor the home
// generation, which holds the same built graph.
func TestVectorHome_DeleteNamespaceReleasesTheSearchedIndex(t *testing.T) {
	homes := newFakeVectorHomes()
	nodeA, _ := newHomedVectorService(t, homes)
	nodeB, _ := newHomedVectorService(t, homes)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	scoped := scopedNamespace("acme", "docs")

	_, err := nodeA.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "docs", Dimension: 2, DistanceMetric: "cosine"})
	require.NoError(t, err)
	_, err = nodeA.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "docs", ID: 1, Vector: []float32{0, 1}})
	require.NoError(t, err)

	search := &SearchSimilarRequest{Namespace: "docs", QueryVector: []float32{1, 0}, K: 1}
	for name, node := range map[string]VectorService{"A": nodeA, "B": nodeB} {
		res, err := node.SearchSimilar(ctx, search)
		require.NoError(t, err)
		require.Len(t, res.Results, 1)
		index, gen := cachedHomeIndex(t, node, scoped)
		require.True(t, index && gen, "node %s caches the index it searched", name)
	}

	_, err = nodeA.DeleteNamespace(ctx, &DeleteNamespaceRequest{Namespace: "docs"})
	require.NoError(t, err)
	index, gen := cachedHomeIndex(t, nodeA, scoped)
	require.False(t, index, "node A keeps the deleted namespace's index")
	require.False(t, gen, "node A keeps the deleted namespace's home generation and its index")
}

func TestVectorHome_RebuildIndexKeepsItsConfigAndGeneration(t *testing.T) {
	svc, _ := newHomedVectorService(t, newFakeVectorHomes())
	ctx := tenant.WithTenantID(context.Background(), "acme")
	scoped := scopedNamespace("acme", "docs")

	_, err := svc.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "docs", Dimension: 2, DistanceMetric: "cosine"})
	require.NoError(t, err)
	_, err = svc.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "docs", ID: 1, Vector: []float32{0, 1}})
	require.NoError(t, err)

	config := map[string]string{"ef_search": "77"}
	_, err = svc.RebuildIndex(ctx, &RebuildIndexRequest{Namespace: "docs", IndexConfig: config})
	require.NoError(t, err)

	info, err := svc.GetNamespaceInfo(ctx, &GetNamespaceInfoRequest{Namespace: "docs"})
	require.NoError(t, err)
	require.Equal(t, "77", info.IndexConfig["ef_search"], "the requested index config is persisted for the home namespace")

	v := svc.(*vectorService)
	v.indexMu.RLock()
	rebuilt := v.hnswIndexes[scoped]
	seen, known := v.homeGens[scoped]
	v.indexMu.RUnlock()
	require.True(t, known, "the rebuilt index is published with its home generation")
	require.True(t, rebuilt != nil && seen.index == rebuilt, "the generation names the rebuilt index")

	res, err := svc.SearchSimilar(ctx, &SearchSimilarRequest{Namespace: "docs", QueryVector: []float32{0, 1}, K: 1})
	require.NoError(t, err)
	require.Len(t, res.Results, 1)
	v.indexMu.RLock()
	searched := v.hnswIndexes[scoped]
	v.indexMu.RUnlock()
	require.True(t, searched == rebuilt, "the search reuses the rebuilt index rather than reconstructing it")
}

// TestVectorHome_RefusedRebuildConfigIsNotPersisted is #1576 Codex P1: a
// home-backed rebuild whose merged index config the index refuses (m=0)
// fails without persisting that config, so a node with no cached index,
// which builds from the stored config, still serves searches.
func TestVectorHome_RefusedRebuildConfigIsNotPersisted(t *testing.T) {
	homes := newFakeVectorHomes()
	svc, _ := newHomedVectorService(t, homes)
	ctx := tenant.WithTenantID(context.Background(), "acme")

	_, err := svc.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "docs", Dimension: 2, DistanceMetric: "cosine"})
	require.NoError(t, err)
	_, err = svc.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "docs", ID: 1, Vector: []float32{0, 1}})
	require.NoError(t, err)

	_, err = svc.RebuildIndex(ctx, &RebuildIndexRequest{Namespace: "docs", IndexConfig: map[string]string{"m": "0"}})
	require.Error(t, err, "a rebuild with an index config the index refuses fails")

	info, err := svc.GetNamespaceInfo(ctx, &GetNamespaceInfoRequest{Namespace: "docs"})
	require.NoError(t, err)
	require.NotEqual(t, "0", info.IndexConfig["m"], "the refused config is not persisted")

	fresh, _ := newHomedVectorService(t, homes)
	res, err := fresh.SearchSimilar(ctx, &SearchSimilarRequest{Namespace: "docs", QueryVector: []float32{0, 1}, K: 1})
	require.NoError(t, err, "a fresh node builds its index from the stored config")
	require.Len(t, res.Results, 1)
}

// TestVectorHome_ConfigUpdateInvalidatesOtherNodesCachedIndex is #1576
// Codex P1: an index-config update through one node advances the home
// generation, so another node whose cached index predates it rebuilds
// from the new config instead of serving the old index indefinitely.
func TestVectorHome_ConfigUpdateInvalidatesOtherNodesCachedIndex(t *testing.T) {
	homes := newFakeVectorHomes()
	a, _ := newHomedVectorService(t, homes)
	b, _ := newHomedVectorService(t, homes)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	scoped := scopedNamespace("acme", "docs")

	_, err := a.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "docs", Dimension: 2, DistanceMetric: "cosine"})
	require.NoError(t, err)
	_, err = a.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "docs", ID: 1, Vector: []float32{0, 1}})
	require.NoError(t, err)

	search := func(svc VectorService) {
		t.Helper()
		res, err := svc.SearchSimilar(ctx, &SearchSimilarRequest{Namespace: "docs", QueryVector: []float32{0, 1}, K: 1})
		require.NoError(t, err)
		require.Len(t, res.Results, 1)
	}
	cachedGen := func(svc VectorService) (any, uint64) {
		v := svc.(*vectorService)
		v.indexMu.RLock()
		defer v.indexMu.RUnlock()
		return v.hnswIndexes[scoped], v.homeGens[scoped].ver.Generation
	}
	search(a)
	search(b)
	warmed, warmedGen := cachedGen(b)
	require.NotNil(t, warmed)

	_, err = a.UpdateNamespace(ctx, &UpdateNamespaceRequest{Namespace: "docs", IndexConfig: map[string]string{"ef_search": "77"}})
	require.NoError(t, err)

	search(b)
	rebuilt, rebuiltGen := cachedGen(b)
	require.Greater(t, rebuiltGen, warmedGen, "the config update advanced the home generation")
	require.True(t, rebuilt != warmed, "the other node rebuilt its cached index after the config update")
}

// TestNodeKeyLogProbe_HomeBackedVectorsAreNotNodeKeyed: the probe reads the
// node-local vector store, so an isolated tenant whose vectors live in its
// tenant-keyed home is not reported (its tightening may proceed), while a
// tenant whose vectors are node-local still is.
func TestNodeKeyLogProbe_HomeBackedVectorsAreNotNodeKeyed(t *testing.T) {
	homes := newFakeVectorHomes()
	svc, nodeWide := newHomedVectorService(t, homes)
	for _, id := range []string{"acme", "bt"} {
		ctx := tenant.WithTenantID(context.Background(), id)
		ns := tenant.ComposeNamespace(id, tenant.DefaultDatabase) + "docs"
		if _, err := svc.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: ns, Dimension: 2}); err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
		if _, err := svc.UpsertVector(ctx, &UpsertVectorRequest{Namespace: ns, ID: 1, Vector: []float32{1, 0}}); err != nil {
			t.Fatalf("upsert %s: %v", id, err)
		}
	}
	if len(vectorHomeKeys(t, homes.home("acme"))) == 0 {
		t.Fatal("acme's vectors must be in its home")
	}

	reader := NewKVSharedNamespaceReader(sharedShardKeys{}, WithSharedVectorNamespaces(nodeWide))
	probe := NewNodeKeyLogProbe(unopenableCatalog{}, WithSharedNamespaces(reader, tenant.DefaultDatabase))

	home, err := probe.NodeKeyLogDatabases(context.Background(), "acme")
	if err != nil {
		t.Fatalf("NodeKeyLogDatabases acme: %v", err)
	}
	if len(home) != 0 {
		t.Fatalf("home-backed tenant: got %v, want none", home)
	}
	local, err := probe.NodeKeyLogDatabases(context.Background(), "bt")
	if err != nil {
		t.Fatalf("NodeKeyLogDatabases bt: %v", err)
	}
	if len(local) != 1 || local[0] != tenant.DefaultDatabase {
		t.Fatalf("node-local tenant: got %v, want [%s]", local, tenant.DefaultDatabase)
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
		return nil, vector.ErrNamespaceNotFound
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

// TestKeyspaceReclaim_DropReclaimsMoreThan100Namespaces drops a database
// holding more vector namespaces than one listing page, through the real
// vector service over the tenant's home store. Every namespace of the
// dropped database must go, and the namespace of another database (which
// sorts first, on the first page) must stay.
func TestKeyspaceReclaim_DropReclaimsMoreThan100Namespaces(t *testing.T) {
	homes := newFakeVectorHomes()
	vecSvc, _ := newHomedVectorService(t, homes)
	ctx := tenant.WithTenantID(context.Background(), "acme")

	kept := tenant.ComposeNamespace("acme", "ledger") + "docs"
	dropped := tenant.ComposeNamespace("acme", "reports")
	create := func(name string) {
		_, err := vecSvc.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: name, Dimension: 2, DistanceMetric: "cosine", IndexType: "FLAT"})
		require.NoError(t, err)
	}
	create(kept)
	const n = 205
	for i := 0; i < n; i++ {
		create(fmt.Sprintf("%sdocs%03d", dropped, i))
	}

	reclaimer := NewKeyspaceReclaimService(ReclaimTarget{KV: newMemoryKVSvc(), Vector: vecSvc})
	require.NoError(t, fenceThenReclaim(ctx, reclaimer, "acme", "reports", ""))

	list, err := vecSvc.ListNamespaces(ctx, &ListNamespacesRequest{Limit: 1000})
	require.NoError(t, err)
	left := make([]string, 0, len(list.Namespaces))
	for _, info := range list.Namespaces {
		left = append(left, info.Namespace)
	}
	require.Equal(t, []string{kept}, left, "the drop leaves every namespace of the dropped database gone and the other database's kept")
}
