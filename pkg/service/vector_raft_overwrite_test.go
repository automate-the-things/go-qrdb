//go:build raft && qrdb_vector

package service

import (
	"bytes"
	"context"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/logger"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
)

// TestVectorService_RaftOverwriteReplacesTheIndexedValue checks that
// overwriting a vector on a Raft-configured service, alone or in a batch,
// logs no warning in the service or in the state machine, and that a search
// ranks the vector by its new value (#3106).
func TestVectorService_RaftOverwriteReplacesTheIndexedValue(t *testing.T) {
	ctx := context.Background()
	mem := vector.NewMemoryVectorStorage()
	require.NoError(t, mem.CreateNamespace(ctx, &vector.NamespaceInfo{
		Name: scopedFromContext(ctx, "docs"), Dimension: 2, DistanceMetric: "L2",
	}))

	var out bytes.Buffer
	log, err := logger.NewWithHandler(slog.NewTextHandler(&out, &slog.HandlerOptions{Level: slog.LevelWarn}), logger.Default())
	require.NoError(t, err)
	fsm := statemachine.NewVectorConsensusFSMWithStorage(VectorShardID, 1, mem, log)
	t.Cleanup(func() { _ = fsm.Close(context.Background()) })

	var index uint64
	node := &mockRaftNode{
		syncProposeFn: func(ctx context.Context, _ uint64, data []byte) error {
			index++
			return fsm.Update(ctx, []sm.Entry{{Index: index, Cmd: data}}, make([]sm.Result, 1))
		},
	}
	svc, err := NewVectorService(mem, logger.NewAdapter(log), WithRaftNode(node), WithNodeID("node-1"))
	require.NoError(t, err)

	nearest := func(query []float32) uint64 {
		t.Helper()
		resp, err := svc.SearchSimilar(ctx, &SearchSimilarRequest{Namespace: "docs", QueryVector: query, K: 1})
		require.NoError(t, err)
		require.Len(t, resp.Results, 1)
		return resp.Results[0].ID
	}

	for _, v := range []VectorData{
		{ID: 1, Vector: []float32{0, 0}},
		{ID: 2, Vector: []float32{5, 5}},
		{ID: 1, Vector: []float32{10, 10}},
	} {
		_, err := svc.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "docs", ID: v.ID, Vector: v.Vector})
		require.NoError(t, err)
	}
	require.EqualValues(t, 1, nearest([]float32{10, 10}))
	require.EqualValues(t, 2, nearest([]float32{0, 0}))

	_, err = svc.BatchUpsert(ctx, &BatchUpsertRequest{Namespace: "docs", Vectors: []*VectorData{
		{ID: 1, Vector: []float32{-10, -10}},
		{ID: 3, Vector: []float32{20, 20}},
	}})
	require.NoError(t, err)
	require.EqualValues(t, 1, nearest([]float32{-10, -10}))
	require.EqualValues(t, 3, nearest([]float32{20, 20}))

	require.Empty(t, out.String(), "overwriting a vector logged a warning")
}
