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

//go:build !integration && codec_json && raft

package node

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/dao"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
)

// openMembers opens tenantID's member DAO the way a layer above does.
func openMembers(ctx context.Context, t *testing.T, n *Node, tenantID string) sdk.GenericDAO[*indexedMember] {
	t.Helper()
	d, err := sdk.OpenTenantDAO(ctx, n.Services().StoreResolver, tenantID, "member", newIndexedMember)
	require.NoErrorf(t, err, "OpenTenantDAO(%s)", tenantID)
	return d
}

// requireOpenerServesTenants saves through one open and reads through the
// next, for each tenant: its own records only, by index and by scan.
func requireOpenerServesTenants(ctx context.Context, t *testing.T, n *Node, tenants ...string) {
	t.Helper()
	for _, id := range tenants {
		require.NoError(t, openMembers(ctx, t, n, id).Save(ctx, &indexedMember{Name: id + "-1", Team: "alpha"}))
		require.NoError(t, openMembers(ctx, t, n, id).Save(ctx, &indexedMember{Name: id + "-2", Team: "beta"}))
	}
	for _, id := range tenants {
		d := openMembers(ctx, t, n, id)
		found, err := d.Find(ctx).Where("Team = ?", "alpha").Execute()
		require.NoError(t, err)
		require.Len(t, found, 1, "Find in tenant %s", id)
		require.Equal(t, id+"-1", found[0].Name)

		indexed, err := d.QueryByIndex(ctx, "Team", "alpha")
		require.NoError(t, err, "the index tenant %s's opens registered must exist", id)
		require.Len(t, indexed, 1)
		require.Equal(t, id+"-1", indexed[0].Name)
	}
}

// uniqueMember is indexedMember with a team of its own for each member.
type uniqueMember struct {
	ID   uint64 `json:"id"`
	Name string `json:"name"`
	Team string `json:"team" index:"unique"`
}

func (m *uniqueMember) EntityID() uint64      { return m.ID }
func (m *uniqueMember) SetEntityID(id uint64) { m.ID = id }

// requireUniqueChangeRefused opens an entity type whose index is in use as not
// unique with the index made unique. The store would keep the index it has, so
// an open that succeeded would promise what nothing enforces.
func requireUniqueChangeRefused(ctx context.Context, t *testing.T, n *Node, tenants ...string) {
	t.Helper()
	for _, id := range tenants {
		resolver := n.Services().StoreResolver
		plain, err := sdk.OpenTenantDAO(ctx, resolver, id, "crew", newIndexedMember)
		require.NoError(t, err)
		require.NoError(t, plain.Save(ctx, &indexedMember{Name: "ada", Team: "alpha"}))

		_, err = sdk.OpenTenantDAO(ctx, resolver, id, "crew", func() *uniqueMember { return &uniqueMember{} })
		require.ErrorContains(t, err, "crew.Team", "tenant %s", id)
		require.NotErrorIs(t, err, sdk.ErrTenantStoreSealed)

		plain, err = sdk.OpenTenantDAO(ctx, resolver, id, "crew", newIndexedMember)
		require.NoError(t, err)
		require.NoError(t, plain.Save(ctx, &indexedMember{Name: "grace", Team: "alpha"}))
		found, err := plain.QueryByIndex(ctx, "Team", "alpha")
		require.NoError(t, err)
		require.Len(t, found, 2)

		// Declared unique from the first open, the index is enforced.
		unique, err := sdk.OpenTenantDAO(ctx, resolver, id, "roster", func() *uniqueMember { return &uniqueMember{} })
		require.NoError(t, err)
		require.NoError(t, unique.Save(ctx, &uniqueMember{Name: "ada", Team: "alpha"}))
		require.Error(t, unique.Save(ctx, &uniqueMember{Name: "grace", Team: "alpha"}))
	}
}

// requireSealedTenantRefused seals tenantID's barrier and opens again.
func requireSealedTenantRefused(ctx context.Context, t *testing.T, n *Node, tenantID string) {
	t.Helper()
	barrier, err := n.BarrierRegistry().GetTenant(tenantID)
	require.NoError(t, err)
	require.NoError(t, barrier.Seal())
	d, err := sdk.OpenTenantDAO(ctx, n.Services().StoreResolver, tenantID, "member", newIndexedMember)
	require.ErrorIs(t, err, sdk.ErrTenantStoreSealed)
	require.Nil(t, d)
}

func TestOpenTenantDAO_StandaloneSharedStore(t *testing.T) {
	ctx := context.Background()
	n := newSharedTenantNode(ctx, t)
	requireOpenerServesTenants(ctx, t, n, tenantid.System, "acme", "globex")
	requireUniqueChangeRefused(ctx, t, n, tenantid.System, "acme")

	require.NoError(t, n.Services().Tenant.DeleteTenant(ctx, "acme"))
	_, err := sdk.OpenTenantDAO(ctx, n.Services().StoreResolver, "acme", "member", newIndexedMember)
	var deleted *sdk.TenantDeletedError
	require.ErrorAs(t, err, &deleted)
}

func TestOpenTenantDAO_StandaloneIsolatedTenant(t *testing.T) {
	ctx := context.Background()
	n, err := NewStandaloneNode(ctx, newTenantIsolationConfig(t), nil,
		WithTenantIsolation(), WithDefaultTenantEntitlements(volumeEntitlements()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	createDefaultPool(t, n)
	_, err = n.Services().Tenant.CreateTenant(ctx, "acme", "Acme Corp",
		tenant.IsolationVolume, tenant.WithBarrierAutoUnseal(true), tenanttest.FirstAdmin())
	require.NoError(t, err)

	requireOpenerServesTenants(ctx, t, n, tenantid.System, "acme")
	requireUniqueChangeRefused(ctx, t, n, "acme")
	requireSealedTenantRefused(ctx, t, n, "acme")
}

// A database may carry any name, the entity type's included: creating and
// dropping it leaves the DAO's records alone.
func TestOpenTenantDAO_DroppedDatabaseLeavesTheRecords(t *testing.T) {
	ctx := context.Background()
	n := newSharedTenantNode(ctx, t)
	member := &indexedMember{Name: "ada", Team: "alpha"}
	require.NoError(t, openMembers(ctx, t, n, "acme").Save(ctx, member))

	databases, acme := n.Services().Database, tenant.WithTenantID(ctx, "acme")
	_, err := databases.CreateForTenant(acme, database.DatabaseConfig{Name: "member", Backend: database.BackendMemory})
	require.NoError(t, err)
	require.NoError(t, databases.DropForTenant(acme, "member"))

	found, err := openMembers(ctx, t, n, "acme").QueryByIndex(ctx, "Team", "alpha")
	require.NoError(t, err)
	require.Len(t, found, 1, "dropping database member deleted the DAO's record")
	require.Equal(t, "ada", found[0].Name)
}

// The node's own data probe counts a DAO's records: an isolation change that
// would leave them in the shared store is refused.
func TestOpenTenantDAO_RecordsBlockAnIsolationChange(t *testing.T) {
	ctx := context.Background()
	n, err := NewStandaloneNode(ctx, newTenantIsolationConfig(t), nil,
		WithTenantIsolation(), WithDefaultTenantEntitlements(volumeEntitlements()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	createDefaultPool(t, n)
	tenants := n.Services().Tenant
	_, err = tenants.CreateTenant(ctx, "acme", "Acme Corp", tenant.IsolationPrefix, tenanttest.FirstAdmin())
	require.NoError(t, err)

	d := openMembers(ctx, t, n, "acme")
	member := &indexedMember{Name: "ada", Team: "alpha"}
	require.NoError(t, d.Save(ctx, member))
	_, err = tenants.UpdateTenant(ctx, "acme", tenant.TenantPatch{Name: "Acme Corp", IsolationType: tenant.IsolationVolume})
	require.ErrorIs(t, err, tenant.ErrTenantHasData)
	_, err = openMembers(ctx, t, n, "acme").Get(ctx, member.ID)
	require.NoError(t, err)
}

// TestOpenTenantDAO_Raft proves on the groups' logs that a later open proposes
// nothing: dao.New, the control, appends an entry each time it registers.
func TestOpenTenantDAO_Raft(t *testing.T) {
	ctx := context.Background()
	n, err := NewClusteredNode(ctx, newRaftIsolationConfig(t), raftMembers(), nil,
		WithTenantIsolation(),
		WithDefaultTenantEntitlements(raftEntitlements()),
		WithNoSyncWrites(),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	createDefaultPool(t, n)
	createRaftTenant(t, n, "acme", "Acme Corp")

	tenants := []string{tenantid.System, "acme"}
	requireOpenerServesTenants(ctx, t, n, tenants...)
	requireUniqueChangeRefused(ctx, t, n, tenants...)

	const opens = 100
	for _, id := range tenants {
		before := appliedEntries(ctx, t, n)
		for range opens {
			openMembers(ctx, t, n, id)
		}
		// The node's own background proposals are the slack.
		require.Less(t, appliedEntries(ctx, t, n)-before, uint64(opens/2),
			"opening again in tenant %s proposed its registration again", id)

		store, err := n.Services().StoreResolver.Resolve(ctx, id)
		require.NoError(t, err)
		before = appliedEntries(ctx, t, n)
		for range opens {
			_, err := dao.New(store, "member", newIndexedMember)
			require.NoError(t, err)
		}
		require.GreaterOrEqual(t, appliedEntries(ctx, t, n)-before, uint64(opens),
			"control: a registration in tenant %s must show in the applied index", id)
	}

	requireSealedTenantRefused(ctx, t, n, "acme")
}

// appliedEntries sums the applied index of every replica on n.
func appliedEntries(ctx context.Context, t *testing.T, n *Node) uint64 {
	t.Helper()
	hasher, ok := n.Services().Admin.(service.ReplicaStateHasher)
	require.Truef(t, ok, "admin service %T reports no replica state", n.Services().Admin)
	states, err := hasher.StateHashes(ctx, nil)
	require.NoError(t, err)
	require.NotEmpty(t, states.Replicas)
	var total uint64
	for _, r := range states.Replicas {
		require.Empty(t, r.Error, "shard %d of tenant %q", r.ShardID, r.TenantID)
		total += r.AppliedIndex
	}
	return total
}
