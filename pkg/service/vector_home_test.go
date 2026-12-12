package service

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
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
