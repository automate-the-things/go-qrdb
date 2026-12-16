package credentials_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
)

// Soft delete, destroy, metadata and the sealed values in raft mode: each
// operation runs on one node and is seen by its peers through the
// replicated store (ruling 1350).
func TestReplicatedCluster_SecretLifecycle(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a three-node Raft cluster")
	}
	c := startReplicatedCluster(t)
	ctx := context.Background()
	for _, store := range []struct {
		name  string
		nodes []*credentials.CredentialService
	}{
		{name: "system", nodes: c.system},
		{name: "tenant", nodes: c.tenant},
	} {
		nodes := store.nodes
		t.Run(store.name+"/sealed value read on peers", func(t *testing.T) {
			name := store.name + "-sealed"
			require.NoError(t, nodes[0].StoreCredential(ctx, name, []byte("v1")))
			for i, peer := range nodes[1:] {
				assert.Equal(t, "v1", retrieved(t, peer, name, 0), "peer %d opens the value", i+1)
			}
		})

		t.Run(store.name+"/soft delete and undelete", func(t *testing.T) {
			name := store.name + "-soft"
			require.NoError(t, nodes[0].StoreCredential(ctx, name, []byte("v1")))
			_, err := nodes[0].RotateCredential(ctx, name, credentials.RotateOptions{NewValue: []byte("v2"), GracePeriod: time.Hour})
			require.NoError(t, err)

			require.NoError(t, nodes[1].SoftDeleteCredential(ctx, name))
			for _, i := range []int{0, 2} {
				_, err := nodes[i].RetrieveCredentialBuffer(ctx, name)
				require.ErrorIs(t, err, credentials.ErrCredentialDeleted, "node %d", i)
				_, err = nodes[i].RetrieveCredentialVersionBuffer(ctx, name, 1)
				require.ErrorIs(t, err, credentials.ErrCredentialDeleted, "node %d", i)
				info, err := nodes[i].DescribeCredential(ctx, name)
				require.NoError(t, err)
				assert.False(t, info.DeletedAt.IsZero(), "node %d sees the mark", i)
			}

			require.NoError(t, nodes[2].UndeleteCredential(ctx, name))
			for _, i := range []int{0, 1} {
				assert.Equal(t, "v2", retrieved(t, nodes[i], name, 0), "node %d", i)
				assert.Equal(t, "v1", retrieved(t, nodes[i], name, 1), "node %d keeps the version", i)
			}
		})

		t.Run(store.name+"/destroy keeps the tombstone", func(t *testing.T) {
			name := store.name + "-destroy"
			require.NoError(t, nodes[0].StoreCredential(ctx, name, []byte("v1")))
			_, err := nodes[0].RotateCredential(ctx, name, credentials.RotateOptions{NewValue: []byte("v2"), GracePeriod: time.Hour})
			require.NoError(t, err)

			require.NoError(t, nodes[1].DestroyCredentialVersions(ctx, name, 1))
			for _, i := range []int{0, 2} {
				_, err := nodes[i].RetrieveCredentialVersionBuffer(ctx, name, 1)
				require.ErrorIs(t, err, credentials.ErrVersionDestroyed, "node %d", i)
				assert.Equal(t, "v2", retrieved(t, nodes[i], name, 0), "node %d", i)
			}

			require.NoError(t, nodes[2].DestroyCredentialVersions(ctx, name))
			res, err := nodes[0].RotateCredential(ctx, name, credentials.RotateOptions{NewValue: []byte("v3")})
			require.NoError(t, err)
			assert.Equal(t, uint64(3), res.NewVersion, "destroyed numbers are not reused")
			for i, node := range nodes {
				_, err := node.RetrieveCredentialVersionBuffer(ctx, name, 2)
				require.ErrorIs(t, err, credentials.ErrVersionDestroyed, "node %d", i)
				info, err := node.DescribeCredential(ctx, name)
				require.NoError(t, err)
				assert.Equal(t, []uint64{1, 2}, info.Destroyed, "node %d", i)
			}
		})

		t.Run(store.name+"/metadata", func(t *testing.T) {
			name := store.name + "-meta"
			require.NoError(t, nodes[0].StoreCredential(ctx, name, []byte("v1")))
			require.NoError(t, nodes[1].SetCredentialMetadata(ctx, name, map[string]string{"owner": "ops"}))
			for i, node := range nodes {
				info, err := node.DescribeCredential(ctx, name)
				require.NoError(t, err)
				assert.Equal(t, map[string]string{"owner": "ops"}, info.Metadata, "node %d", i)
			}
		})
	}
}
