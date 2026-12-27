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
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
)

// wrappingMembers is one cluster's credential stores as two members see them,
// with an admin service on member 1.
type wrappingMembers struct {
	*tenantCredentialFixture
	host  *mockHost
	admin *AdminService
	two   *CredentialService
	// proposed counts the removals proposed.
	proposed int
}

func memberKEK(t *testing.T, replica byte) credentials.Option {
	t.Helper()
	kek, err := credentials.NewSoftwareKeyWrapper(bytes.Repeat([]byte{replica}, 32))
	require.NoError(t, err)
	return credentials.WithKeyWrapper(kek)
}

func (m *wrappingMembers) stores() []context.Context {
	return []context.Context{m.system, m.acme, m.globex}
}

// newWrappingMembers starts both members, each getting a store's data key
// from the other, with member 1 leading.
func newWrappingMembers(t *testing.T) *wrappingMembers {
	t.Helper()
	m := &wrappingMembers{
		tenantCredentialFixture: newTenantCredentialFixture(t, memberKEK(t, 1), credentials.WithReplicaID(1)),
		host:                    &mockHost{},
	}
	one := m.svc.(*CredentialService)
	inner, err := credentials.NewCredentialService(&credentials.Config{Strategy: credentials.StrategyBarrier},
		m.registry.SystemBarrier(), testLogger(), memberKEK(t, 2), credentials.WithReplicaID(2))
	require.NoError(t, err)
	m.two = NewCredentialService(inner, WithCredentialTenantBarriers(m.registry)).(*CredentialService)
	m.two.SetTenantHomes(m.homes)
	one.creds.SetDataKeyDeliverer(func(ctx context.Context, tenantID string) ([]byte, error) {
		return m.two.DataKeyForMember(ctx, tenantID, "node-1")
	})
	inner.SetDataKeyDeliverer(func(ctx context.Context, tenantID string) ([]byte, error) {
		return one.DataKeyForMember(ctx, tenantID, "node-2")
	})
	m.host.requestRemoveNodeFn = func(context.Context, uint64, uint64) (*quicraft.RequestState, error) {
		m.proposed++
		return newCompletedRequestState(quicraft.RequestResult{}), nil
	}
	m.admin = NewAdminService(m.host).(*AdminService)
	m.admin.SetCredentialKeys(one)
	return m
}

// store writes a credential to every store through each of members in turn.
func (m *wrappingMembers) store(t *testing.T, members ...CredentialServicer) {
	t.Helper()
	for _, ctx := range m.stores() {
		for _, svc := range members {
			require.NoError(t, svc.CredentialStore(ctx, "db", []byte("value")))
		}
	}
}

// replicas returns the members with a wrapping of the store ctx names.
func (m *wrappingMembers) replicas(t *testing.T, ctx context.Context) []uint64 {
	t.Helper()
	c, err := m.svc.(*CredentialService).store(ctx)
	require.NoError(t, err)
	st, err := c.CredentialKeyStatus(ctx)
	require.NoError(t, err)
	ids := make([]uint64, 0, len(st))
	for _, w := range st {
		ids = append(ids, w.ReplicaID)
	}
	return ids
}

func (m *wrappingMembers) requireReplicas(t *testing.T, want ...uint64) {
	t.Helper()
	for _, ctx := range m.stores() {
		require.Equal(t, want, m.replicas(t, ctx))
	}
}

func requireWrappingsError(t *testing.T, err error) {
	t.Helper()
	var me *MembershipError
	require.ErrorAs(t, err, &me)
	require.Equal(t, "remove credential key wrappings", me.Op)
}

func TestRemoveMember_RemovesItsWrappings(t *testing.T) {
	m := newWrappingMembers(t)
	m.store(t, m.svc, m.two)
	m.requireReplicas(t, 1, 2)

	// Asked by a tenant's administrator the stores are the same ones, and
	// only a removal from the system shard is one from the cluster.
	require.NoError(t, m.admin.RemoveMember(m.system, shard.ShardKV+1, 2))
	m.requireReplicas(t, 1, 2)

	require.NoError(t, m.admin.RemoveMember(m.acme, shard.ShardKV, 2))
	m.requireReplicas(t, 1)
	assert.Equal(t, 2, m.proposed)
	for _, ctx := range m.stores() {
		got, err := retrieveBytesFrom(ctx, m.svc, "db")
		require.NoError(t, err)
		assert.Equal(t, []byte("value"), got)
	}

	// With no stores bound the member is removed all the same.
	m.admin.SetCredentialKeys(nil)
	require.NoError(t, m.admin.RemoveMember(m.system, shard.ShardKV, 1))
	m.requireReplicas(t, 1)
}

// A store that only the leaving member can open is first opened to this one.
func TestRemoveMember_TakesOverTheOnlyWrapping(t *testing.T) {
	m := newWrappingMembers(t)
	m.store(t, m.two)
	m.requireReplicas(t, 2)
	remove := m.host.requestRemoveNodeFn
	m.host.requestRemoveNodeFn = func(ctx context.Context, shardID, replicaID uint64) (*quicraft.RequestState, error) {
		m.requireReplicas(t, 1, 2)
		return remove(ctx, shardID, replicaID)
	}
	require.NoError(t, m.admin.RemoveMember(m.system, shard.ShardKV, 2))
	m.requireReplicas(t, 1)
	got, err := retrieveBytesFrom(m.acme, m.svc, "db")
	require.NoError(t, err)
	assert.Equal(t, []byte("value"), got)
}

// When the member can no longer deliver, its wrapping stays and is reported:
// the data key is never dropped with it.
func TestRemoveMember_KeepsAWrappingNobodyTookOver(t *testing.T) {
	m := newWrappingMembers(t)
	m.store(t, m.two)
	unreachable := errors.New("no answer")
	m.svc.(*CredentialService).creds.SetDataKeyDeliverer(func(context.Context, string) ([]byte, error) { return nil, unreachable })

	err := m.admin.RemoveMember(m.system, shard.ShardKV, 2)
	requireWrappingsError(t, err)
	require.ErrorIs(t, err, credentials.ErrOnlyKeyWrapping)
	require.ErrorIs(t, err, unreachable)
	assert.Equal(t, 1, m.proposed)
	m.requireReplicas(t, 2)
}

func TestRemoveMember_ALeaderRemovesItself(t *testing.T) {
	m := newWrappingMembers(t)
	m.store(t, m.svc)
	err := m.admin.RemoveMember(m.system, shard.ShardKV, 1)
	requireWrappingsError(t, err)
	require.ErrorIs(t, err, credentials.ErrOnlyKeyWrapping)
	assert.Zero(t, m.proposed, "it stays while only it can open a store")

	m.store(t, m.two)
	remove := m.host.requestRemoveNodeFn
	m.host.requestRemoveNodeFn = func(ctx context.Context, shardID, replicaID uint64) (*quicraft.RequestState, error) {
		m.requireReplicas(t, 2)
		return remove(ctx, shardID, replicaID)
	}
	require.NoError(t, m.admin.RemoveMember(m.system, shard.ShardKV, 1))
	assert.Equal(t, 1, m.proposed)

	refused := errors.New("refused")
	m.host.requestRemoveNodeFn = func(context.Context, uint64, uint64) (*quicraft.RequestState, error) { return nil, refused }
	require.ErrorIs(t, m.admin.RemoveMember(m.system, shard.ShardKV, 1), refused)
}

// A removal that is not committed removes no wrapping.
func TestRemoveMember_ARefusedRemovalKeepsTheWrappings(t *testing.T) {
	m := newWrappingMembers(t)
	m.store(t, m.svc, m.two)
	var refusal error
	m.host.requestRemoveNodeFn = func(context.Context, uint64, uint64) (*quicraft.RequestState, error) { return nil, refusal }

	refusal = errors.New("refused")
	require.ErrorIs(t, m.admin.RemoveMember(m.system, shard.ShardKV, 2), refusal)
	m.host.membershipErr = errors.New("no quorum")
	require.ErrorIs(t, m.admin.RemoveMember(m.system, shard.ShardKV, 2), refusal)
	m.host.membershipErr = nil

	refusal = &quicraft.NotLeaderError{ShardID: shard.ShardKV}
	var notLeader *NotLeaderError
	require.ErrorAs(t, m.admin.RemoveMember(m.system, shard.ShardKV, 2), &notLeader)
	m.requireReplicas(t, 1, 2)

	calls := 0
	lookup := errors.New("shard stopped")
	m.host.getLeaderIDFn = func(uint64) (uint64, bool, error) {
		if calls++; calls > 2 { // RemoveMember has seen the leader

			return 0, false, lookup
		}
		return 1, true, nil
	}
	require.ErrorIs(t, m.admin.RemoveMember(m.system, shard.ShardKV, 2), lookup)
	m.requireReplicas(t, 1, 2)
}

// A wrapping that stayed is an error, and repeating the call removes it.
func TestRemoveMember_RepeatedRemovesWhatWasLeft(t *testing.T) {
	m := newWrappingMembers(t)
	m.store(t, m.svc, m.two)
	acme, err := m.registry.GetTenant("acme")
	require.NoError(t, err)
	require.NoError(t, acme.Seal())

	err = m.admin.RemoveMember(m.system, shard.ShardKV, 2)
	requireWrappingsError(t, err)
	var sealed *BarrierSealedError
	require.ErrorAs(t, err, &sealed)
	assert.Contains(t, err.Error(), `"acme"`)
	assert.Equal(t, []uint64{1}, m.replicas(t, m.globex), "the other stores are done")

	require.NoError(t, m.registry.UnsealTenant(m.system, "acme", seal.MustCredentials(m.system, []byte("acme-pass"))))
	assert.Equal(t, []uint64{1, 2}, m.replicas(t, m.acme))
	gone := errors.New("no such member")
	m.host.requestRemoveNodeFn = func(context.Context, uint64, uint64) (*quicraft.RequestState, error) { return nil, gone }
	m.host.memberships = map[uint64]*quicraft.Membership{shard.ShardKV: {Removed: map[uint64]struct{}{2: {}}}}
	require.NoError(t, m.admin.RemoveMember(m.system, shard.ShardKV, 2))
	m.requireReplicas(t, 1)

	// With nothing left the member is reported as absent.
	require.ErrorIs(t, m.admin.RemoveMember(m.system, shard.ShardKV, 2), gone)
}

func TestRemoveMember_WithoutADataKey(t *testing.T) {
	manual, err := credentials.NewCredentialService(&credentials.Config{Strategy: credentials.StrategyManual}, nil, testLogger())
	require.NoError(t, err)
	m := newWrappingMembers(t)
	m.admin.SetCredentialKeys(NewCredentialService(manual).(*CredentialService))
	require.NoError(t, m.admin.RemoveMember(m.system, shard.ShardKV, 2))
	assert.Equal(t, 1, m.proposed)
}
