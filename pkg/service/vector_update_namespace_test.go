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

package service

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
)

// updateNamespaceStore returns a mock storage holding one 128-dimension
// namespace "docs" with an HNSW m of 16 and an owner metadata entry.
func updateNamespaceStore() *vecMockStorage {
	store := newVecMockStorage()
	store.listNamespacesFn = func(_ context.Context) ([]vector.NamespaceInfo, error) {
		return nil, nil
	}
	store.getNamespaceInfoFn = func(_ context.Context, ns string) (*vector.NamespaceInfo, error) {
		if ns != scopedFromContext(context.Background(), "docs") {
			return nil, vector.ErrNamespaceNotFound
		}
		return &vector.NamespaceInfo{
			Name:        "docs",
			Dimension:   128,
			IndexConfig: map[string]string{"m": "16"},
			Metadata:    map[string]string{"owner": "alice"},
		}, nil
	}
	return store
}

// TestVectorService_UpdateNamespace_StoragePath merges the request into the
// stored namespace and writes the merged update to storage, reporting a
// rebuild only when an index parameter changes.
func TestVectorService_UpdateNamespace_StoragePath(t *testing.T) {
	store := updateNamespaceStore()
	var gotNS string
	var got *vector.NamespaceUpdate
	store.updateNamespaceFn = func(_ context.Context, ns string, update *vector.NamespaceUpdate) error {
		gotNS, got = ns, update
		return nil
	}
	svc, err := NewVectorService(store, newVecTestLogger())
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	ctx := context.Background()

	resp, err := svc.UpdateNamespace(ctx, &UpdateNamespaceRequest{
		Namespace:   "docs",
		Dimension:   128,
		IndexConfig: map[string]string{"m": "32"},
		Metadata:    map[string]interface{}{"team": "search"},
	})
	if err != nil {
		t.Fatalf("UpdateNamespace: %v", err)
	}
	if !resp.Success || !resp.RequiresRebuild || resp.Namespace != "docs" || resp.Timestamp == 0 {
		t.Fatalf("UpdateNamespace response = %+v, want success with rebuild", resp)
	}
	if gotNS != scopedFromContext(ctx, "docs") || got == nil {
		t.Fatalf("storage update for %q = %+v", gotNS, got)
	}
	// The update is a patch storage applies to the record its write
	// replaces: it carries the request's keys only, and the merge keeps the
	// stored owner beside the new team.
	if got.IndexConfig["m"] != "32" || got.Metadata["team"] != "search" || got.UpdatedAt != resp.Timestamp {
		t.Fatalf("storage update = %+v, want m=32 and team metadata", got)
	}
	stored, err := store.getNamespaceInfoFn(ctx, gotNS)
	if err != nil {
		t.Fatalf("stored record: %v", err)
	}
	if merged, _ := vector.ApplyNamespaceUpdate(stored, got); merged.IndexConfig["m"] != "32" || merged.Metadata["owner"] != "alice" || merged.Metadata["team"] != "search" {
		t.Fatalf("merged record = %+v, want m=32 with owner and team metadata", merged)
	}

	resp, err = svc.UpdateNamespace(ctx, &UpdateNamespaceRequest{
		Namespace: "docs",
		Metadata:  map[string]interface{}{"team": "ranking"},
	})
	if err != nil {
		t.Fatalf("metadata-only UpdateNamespace: %v", err)
	}
	if resp.RequiresRebuild {
		t.Fatal("a metadata-only update must not require a rebuild")
	}
}

// TestVectorService_WritesToANamespaceWaitForVectorData: a namespace created
// before vector data was recorded has no record, so each later write to it
// asks for one, and a write that is refused reaches no storage.
func TestVectorService_WritesToANamespaceWaitForVectorData(t *testing.T) {
	ctx := context.Background()
	vec := make([]float32, 128)
	vec[0] = 1
	writes := map[string]func(VectorService) error{
		"update namespace": func(svc VectorService) error {
			_, err := svc.UpdateNamespace(ctx, &UpdateNamespaceRequest{Namespace: "docs"})
			return err
		},
		"upsert": func(svc VectorService) error {
			_, err := svc.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "docs", ID: 1, Vector: vec})
			return err
		},
		"batch upsert": func(svc VectorService) error {
			_, err := svc.BatchUpsert(ctx, &BatchUpsertRequest{Namespace: "docs", Vectors: []*VectorData{{ID: 1, Vector: vec}}})
			return err
		},
	}
	for name, write := range writes {
		t.Run(name, func(t *testing.T) {
			stored := 0
			store := updateNamespaceStore()
			store.updateNamespaceFn = func(context.Context, string, *vector.NamespaceUpdate) error {
				stored++
				return nil
			}
			store.upsertVectorFn = func(context.Context, string, *vector.VectorValue) error {
				stored++
				return nil
			}
			store.batchUpsertVectorsFn = func(context.Context, string, []*vector.VectorValue) error {
				stored++
				return nil
			}
			gates := &gatedRaftNode{}
			svc, err := NewVectorService(store, newVecTestLogger(), WithFeatureGates(gates))
			if err != nil {
				t.Fatalf("NewVectorService: %v", err)
			}

			var inactive *feature.NotActiveError
			if err := write(svc); !errors.As(err, &inactive) || inactive.Feature != featuregate.VectorData {
				t.Fatalf("write before %s is active = %v, want *feature.NotActiveError naming it", featuregate.VectorData, err)
			}
			if stored != 0 {
				t.Fatalf("a refused write reached storage %d times", stored)
			}

			gates.enabled = map[feature.Feature]bool{featuregate.VectorData: true}
			if err := write(svc); err != nil {
				t.Fatalf("write once %s is active: %v", featuregate.VectorData, err)
			}
			if stored != 1 {
				t.Fatalf("storage writes = %d, want 1", stored)
			}
		})
	}
}

// TestVectorService_UpdateNamespace_Refusals covers every refusal before and
// at the storage write.
func TestVectorService_UpdateNamespace_Refusals(t *testing.T) {
	ctx := context.Background()

	t.Run("invalid request", func(t *testing.T) {
		svc, err := NewVectorService(updateNamespaceStore(), newVecTestLogger())
		if err != nil {
			t.Fatalf("NewVectorService: %v", err)
		}
		var invalid *InvalidVectorError
		if _, err := svc.UpdateNamespace(ctx, nil); !errors.As(err, &invalid) {
			t.Fatalf("nil request: want InvalidVectorError, got %v", err)
		}
		if _, err := svc.UpdateNamespace(ctx, &UpdateNamespaceRequest{}); !errors.As(err, &invalid) {
			t.Fatalf("empty namespace: want InvalidVectorError, got %v", err)
		}
	})

	t.Run("unknown namespace", func(t *testing.T) {
		svc, err := NewVectorService(updateNamespaceStore(), newVecTestLogger())
		if err != nil {
			t.Fatalf("NewVectorService: %v", err)
		}
		var notFound *NamespaceNotFoundError
		_, err = svc.UpdateNamespace(ctx, &UpdateNamespaceRequest{Namespace: "missing"})
		if !errors.As(err, &notFound) || notFound.Namespace != "missing" {
			t.Fatalf("want NamespaceNotFoundError for missing, got %v", err)
		}
	})

	t.Run("dimension change", func(t *testing.T) {
		svc, err := NewVectorService(updateNamespaceStore(), newVecTestLogger())
		if err != nil {
			t.Fatalf("NewVectorService: %v", err)
		}
		var mismatch *DimensionMismatchError
		_, err = svc.UpdateNamespace(ctx, &UpdateNamespaceRequest{Namespace: "docs", Dimension: 64})
		if !errors.As(err, &mismatch) || mismatch.Expected != 128 || mismatch.Actual != 64 {
			t.Fatalf("want DimensionMismatchError 128/64, got %v", err)
		}
	})

	t.Run("storage error", func(t *testing.T) {
		store := updateNamespaceStore()
		writeErr := errors.New("disk full")
		store.updateNamespaceFn = func(context.Context, string, *vector.NamespaceUpdate) error {
			return writeErr
		}
		svc, err := NewVectorService(store, newVecTestLogger())
		if err != nil {
			t.Fatalf("NewVectorService: %v", err)
		}
		if _, err := svc.UpdateNamespace(ctx, &UpdateNamespaceRequest{Namespace: "docs"}); !errors.Is(err, writeErr) {
			t.Fatalf("want an error wrapping %v, got %v", writeErr, err)
		}
	})

	t.Run("closed service", func(t *testing.T) {
		svc, err := NewVectorService(updateNamespaceStore(), newVecTestLogger())
		if err != nil {
			t.Fatalf("NewVectorService: %v", err)
		}
		closer, ok := svc.(interface{ Close() error })
		if !ok {
			t.Fatal("the vector service does not implement Close")
		}
		if err := closer.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		var closed *VectorServiceClosedError
		if _, err := svc.UpdateNamespace(ctx, &UpdateNamespaceRequest{Namespace: "docs"}); !errors.As(err, &closed) {
			t.Fatalf("want VectorServiceClosedError, got %v", err)
		}
	})
}

// TestVectorService_UpdateNamespace_RaftPath proposes the update through Raft
// instead of writing storage directly, and surfaces a failed proposal.
func TestVectorService_UpdateNamespace_RaftPath(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		propose error
	}{
		{name: "proposed", propose: nil},
		{name: "proposal fails", propose: errors.New("raft unavailable")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := updateNamespaceStore()
			store.updateNamespaceFn = func(context.Context, string, *vector.NamespaceUpdate) error {
				t.Error("the Raft path must not write storage directly")
				return nil
			}
			// The state machine reports the merge it applied; the service
			// answers with that report, not with a guess of its own.
			applied, err := (&statemachine.UpdateNamespaceResult{Updated: true, RequiresRebuild: true}).Encode()
			if err != nil {
				t.Fatalf("encode applied result: %v", err)
			}
			proposals := 0
			raftNode := &mockRaftNode{
				syncProposeFn: func(_ context.Context, _ uint64, _ []byte) error {
					proposals++
					return tc.propose
				},
				result:    sm.Result{Data: applied},
				resultSet: true,
			}
			svc, err := NewVectorService(store, newVecTestLogger(), WithRaftNode(raftNode), WithNodeID("node-1"))
			if err != nil {
				t.Fatalf("NewVectorService: %v", err)
			}
			resp, err := svc.UpdateNamespace(ctx, &UpdateNamespaceRequest{
				Namespace:   "docs",
				Dimension:   128,
				IndexConfig: map[string]string{"ef_construction": "200"},
			})
			if proposals != 1 {
				t.Fatalf("proposals = %d, want 1", proposals)
			}
			if tc.propose != nil {
				if err == nil {
					t.Fatal("want the proposal error, got nil")
				}
				return
			}
			if err != nil || !resp.Success || !resp.RequiresRebuild {
				t.Fatalf("UpdateNamespace = %+v, %v; want success with rebuild", resp, err)
			}
		})
	}
}
