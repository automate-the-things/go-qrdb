//go:build raft && qrdb_vector

package service

import (
	"bytes"
	"context"
	"log/slog"
	"slices"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/logger"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/vector/hnsw"
)

// overwritePaths names the two write paths of the vector service: through a
// Raft node, and straight to storage as a service without one writes.
var overwritePaths = map[string]bool{"raft": true, "standalone": false}

// newOverwriteService returns a vector service over the two-dimensional L2
// namespace "docs", built with the given index configuration, and the buffer
// that collects its warnings and the state machine's.
func newOverwriteService(t *testing.T, raft bool, indexConfig map[string]string) (*vectorService, *bytes.Buffer) {
	t.Helper()
	ctx := context.Background()
	mem := vector.NewMemoryVectorStorage()
	require.NoError(t, mem.CreateNamespace(ctx, &vector.NamespaceInfo{
		Name: scopedFromContext(ctx, "docs"), Dimension: 2, DistanceMetric: "L2", IndexConfig: indexConfig,
	}))

	out := &bytes.Buffer{}
	log, err := logger.NewWithHandler(slog.NewTextHandler(out, &slog.HandlerOptions{Level: slog.LevelWarn}), logger.Default())
	require.NoError(t, err)

	opts := []VectorServiceOption{WithNodeID("node-1")}
	if raft {
		fsm := statemachine.NewVectorConsensusFSMWithStorage(VectorShardID, 1, mem, log)
		t.Cleanup(func() { _ = fsm.Close(context.Background()) })
		var index uint64
		opts = append(opts, WithRaftNode(&mockRaftNode{
			syncProposeFn: func(ctx context.Context, _ uint64, data []byte) error {
				index++
				return fsm.Update(ctx, []sm.Entry{{Index: index, Cmd: data}}, make([]sm.Result, 1))
			},
		}))
	}
	svc, err := NewVectorService(mem, logger.NewAdapter(log), opts...)
	require.NoError(t, err)
	impl, ok := svc.(*vectorService)
	require.True(t, ok)
	return impl, out
}

// upsertDoc writes one vector to the namespace "docs".
func upsertDoc(t *testing.T, svc *vectorService, id uint64, value []float32) {
	t.Helper()
	_, err := svc.UpsertVector(context.Background(), &UpsertVectorRequest{Namespace: "docs", ID: id, Vector: value})
	require.NoError(t, err)
}

// nearestDocs returns the IDs of the k vectors of "docs" nearest to query.
func nearestDocs(svc *vectorService, query []float32, k int) ([]uint64, error) {
	resp, err := svc.SearchSimilar(context.Background(), &SearchSimilarRequest{Namespace: "docs", QueryVector: query, K: k})
	if err != nil {
		return nil, err
	}
	ids := make([]uint64, len(resp.Results))
	for i, r := range resp.Results {
		ids[i] = r.ID
	}
	return ids, nil
}

// TestVectorService_OverwriteReplacesTheIndexedValue checks that overwriting
// a vector, alone or in a batch, with a Raft node or without one, logs no
// warning in the service or in the state machine, and that a search ranks the
// vector by its new value (#3106).
func TestVectorService_OverwriteReplacesTheIndexedValue(t *testing.T) {
	writes := map[string]func(*testing.T, *vectorService, uint64, []float32){
		"single": upsertDoc,
		"batch": func(t *testing.T, svc *vectorService, id uint64, value []float32) {
			t.Helper()
			_, err := svc.BatchUpsert(context.Background(), &BatchUpsertRequest{
				Namespace: "docs", Vectors: []*VectorData{{ID: id, Vector: value}, {ID: 9, Vector: []float32{90, 90}}},
			})
			require.NoError(t, err)
		},
	}
	for path, raft := range overwritePaths {
		for kind, write := range writes {
			t.Run(path+"/"+kind, func(t *testing.T) {
				svc, out := newOverwriteService(t, raft, nil)
				requireNearest := func(want uint64, query ...float32) {
					t.Helper()
					ids, err := nearestDocs(svc, query, 1)
					require.NoError(t, err)
					require.Equal(t, []uint64{want}, ids)
				}

				// The first search builds the index the writes then keep current.
				_, err := nearestDocs(svc, []float32{0, 0}, 1)
				require.NoError(t, err)

				write(t, svc, 1, []float32{0, 0})
				write(t, svc, 2, []float32{5, 5})
				requireNearest(1, 0, 0)

				write(t, svc, 1, []float32{10, 10})
				requireNearest(1, 10, 10)
				requireNearest(2, 0, 0)

				require.Empty(t, out.String(), "overwriting a vector logged a warning")
			})
		}
	}
}

// TestVectorService_OverwriteKeepsTheOtherVectorsReachable overwrites and
// then deletes a vector that alone joins two groups of the search graph. A
// search still finds every other vector.
func TestVectorService_OverwriteKeepsTheOtherVectorsReachable(t *testing.T) {
	const bridge = 4
	left, right := []uint64{1, 2, 3}, []uint64{5, 6, 7}
	all := append(append(slices.Clone(left), bridge), right...)

	for name, raft := range overwritePaths {
		t.Run(name, func(t *testing.T) {
			svc, _ := newOverwriteService(t, raft, map[string]string{"m": "2"})
			_, err := nearestDocs(svc, []float32{0, 0}, 1)
			require.NoError(t, err)
			for _, id := range all {
				upsertDoc(t, svc, id, []float32{float32(id) * 10, 0})
			}

			adapter, ok := svc.hnswIndexes[scopedFromContext(context.Background(), "docs")].(*hnsw.IndexAdapter)
			require.True(t, ok)
			wire := func(id uint64, neighbors ...uint64) {
				node, err := adapter.Unwrap().Get(id)
				require.NoError(t, err)
				node.SetConnections(0, neighbors)
			}
			for _, group := range [][]uint64{left, right} {
				for _, id := range group {
					wire(id, append(slices.DeleteFunc(slices.Clone(group), func(n uint64) bool { return n == id }), bridge)...)
				}
			}
			wire(bridge, append(slices.Clone(left), right...)...)

			requireFound := func(want []uint64) {
				t.Helper()
				for _, x := range []float32{0, 40, 80} {
					ids, err := nearestDocs(svc, []float32{x, 0}, len(all))
					require.NoError(t, err)
					require.ElementsMatch(t, want, ids)
				}
			}
			requireFound(all)

			upsertDoc(t, svc, bridge, []float32{-50, 0})
			requireFound(all)

			_, err = svc.DeleteVector(context.Background(), &DeleteVectorRequest{Namespace: "docs", ID: bridge})
			require.NoError(t, err)
			requireFound(append(slices.Clone(left), right...))
		})
	}
}

// TestVectorService_SearchDuringOverwriteFindsTheVector overwrites the only
// vector of a namespace while searches run. Every search finds it.
func TestVectorService_SearchDuringOverwriteFindsTheVector(t *testing.T) {
	const searchers, overwrites = 4, 500

	for name, raft := range overwritePaths {
		t.Run(name, func(t *testing.T) {
			svc, _ := newOverwriteService(t, raft, nil)
			_, err := nearestDocs(svc, []float32{0, 0}, 1)
			require.NoError(t, err)
			upsertDoc(t, svc, 1, []float32{1, 1})

			done := make(chan struct{})
			misses := make([]int, searchers)
			errs := make([]error, searchers)
			var wg sync.WaitGroup
			for i := range searchers {
				wg.Go(func() {
					for {
						select {
						case <-done:
							return
						default:
						}
						ids, err := nearestDocs(svc, []float32{0, 0}, 1)
						if err != nil {
							errs[i] = err
							return
						}
						if len(ids) != 1 {
							misses[i]++
						}
					}
				})
			}
			for n := range overwrites {
				upsertDoc(t, svc, 1, []float32{float32(n), 1})
			}
			close(done)
			wg.Wait()

			for i := range searchers {
				require.NoError(t, errs[i])
				require.Zero(t, misses[i], "searches that found no vector")
			}
		})
	}
}
