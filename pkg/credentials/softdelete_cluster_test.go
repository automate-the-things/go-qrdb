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

package credentials_test

import (
	"context"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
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

// raftTenantHomes serves one node's replica of the tenant home shard as
// every tenant's home store.
type raftTenantHomes struct{ kv kvstore.KVStore }

func (h raftTenantHomes) EnsureHome(context.Context, string) error { return nil }

func (h raftTenantHomes) HomeStore(context.Context, string) (kvstore.KVStore, error) {
	return h.kv, nil
}

// On a Raft node whose credential-sealed-values gate is not active, the
// lifecycle mutations of a tenant store with a pending migration are refused
// with *LifecycleInactiveError and leave the tenant barrier's old record and
// the replicated home shard as they were; once the gate is active the same
// operations migrate the record and succeed, and the home shard replicates
// the result to the peers.
func TestReplicatedCluster_LifecycleInactiveLeavesMigrationPending(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a three-node Raft cluster")
	}
	c := startReplicatedCluster(t)
	ctx := context.Background()
	logger := slog.New(slog.DiscardHandler)

	registry, err := seal.NewBarrierRegistry(logger, newNodeBarrier(t, logger))
	require.NoError(t, err)
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte("tenant-b-pass"))
	require.NoError(t, err)
	tb, err := registry.RegisterTenant(ctx, "tenant-b", seal.NewMemoryBackend(), seal.BarrierConfig{}, strategy)
	require.NoError(t, err)
	legacy := tb.Barrier()
	require.NoError(t, legacy.Initialize(ctx, seal.MustCredentials(ctx, []byte("tenant-b-pass"))))
	require.NoError(t, legacy.Put(ctx, "credentials/db", []byte("node-local")))

	var active atomic.Bool
	c.system[0].SetSealedFormatGate(active.Load)
	// Each call derives the tenant store afresh, as the service layer does.
	store := func() *credentials.CredentialService {
		t.Helper()
		st, err := credentials.TenantStore(ctx, registry, raftTenantHomes{kv: c.homes[0]}, c.system[0], "tenant-b")
		require.NoError(t, err)
		return st
	}
	contents := func(st credentials.Store, prefix string) map[string]string {
		t.Helper()
		keys, err := st.List(ctx, prefix)
		require.NoError(t, err)
		out := make(map[string]string, len(keys))
		for _, k := range keys {
			v, err := st.Get(ctx, k)
			require.NoError(t, err)
			out[k] = string(v)
		}
		return out
	}
	// The records a migration of "db" writes to the home shard, read by key:
	// the shard's listing does not cover the store's system keys.
	records := func(st credentials.Store) map[string]string {
		t.Helper()
		out := map[string]string{}
		for _, k := range []string{
			"__sys:credentials/db",
			credentials.MetaKeyPrefix + "db",
			credentials.MigrationClaimPrefix + "db",
		} {
			v, err := st.Get(ctx, k)
			if err != nil {
				out[k] = "error: " + err.Error()
				continue
			}
			out[k] = string(v)
		}
		return out
	}
	homes := make([]credentials.Store, len(c.homes))
	for i, kv := range c.homes {
		homes[i], err = credentials.NewKVStore(kv)
		require.NoError(t, err)
	}
	barrierBefore := contents(legacy, "credentials/")
	require.Contains(t, barrierBefore, "credentials/db")
	homeBefore := records(homes[0])

	for name, call := range map[string]func() error{
		"soft delete": func() error { return store().SoftDeleteCredential(ctx, "db") },
		"undelete":    func() error { return store().UndeleteCredential(ctx, "db") },
		"destroy":     func() error { return store().DestroyCredentialVersions(ctx, "db", 1) },
		"metadata":    func() error { return store().SetCredentialMetadata(ctx, "db", map[string]string{"k": "v"}) },
	} {
		err := call()
		require.ErrorIs(t, err, credentials.ErrLifecycleInactive, name)
		var inactive *credentials.LifecycleInactiveError
		require.ErrorAs(t, err, &inactive, name)
		assert.Equal(t, barrierBefore, contents(legacy, "credentials/"), "%s: the old record is not migrated", name)
		for i, home := range homes {
			assert.Equal(t, homeBefore, records(home), "%s: node %d's home shard is unchanged", name, i)
		}
	}

	active.Store(true)
	require.NoError(t, store().SetCredentialMetadata(ctx, "db", map[string]string{"k": "v"}))
	assert.NotContains(t, contents(legacy, "credentials/"), "credentials/db", "the active gate lets the migration run")
	_, err = store().RotateCredential(ctx, "db", credentials.RotateOptions{NewValue: []byte("v2"), GracePeriod: time.Hour})
	require.NoError(t, err)
	require.NoError(t, store().SoftDeleteCredential(ctx, "db"))
	_, err = store().RetrieveCredentialBuffer(ctx, "db")
	require.ErrorIs(t, err, credentials.ErrCredentialDeleted)
	require.NoError(t, store().UndeleteCredential(ctx, "db"))
	require.NoError(t, store().DestroyCredentialVersions(ctx, "db", 1))

	info, err := store().DescribeCredential(ctx, "db")
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"k": "v"}, info.Metadata)
	assert.Equal(t, []uint64{1}, info.Destroyed)
	assert.True(t, info.DeletedAt.IsZero())
	assert.Equal(t, "v2", retrieved(t, store(), "db", 0))

	written := records(homes[0])
	assert.NotEqual(t, homeBefore, written, "the operations reach the home shard")
	for i, home := range homes[1:] {
		require.Eventually(t, func() bool {
			return assert.ObjectsAreEqual(written, records(home))
		}, 10*time.Second, 50*time.Millisecond, "node %d replicates the home shard", i+1)
		assert.Equal(t, written, records(home), "node %d", i+1)
	}
}
