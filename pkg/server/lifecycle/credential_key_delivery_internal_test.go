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

package lifecycle

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterkeys"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
)

var errNotPlaced = errors.New("not placed")

// homePlacements answers one tenant's home placement.
type homePlacements struct {
	tenantID string
	p        placement.Placement
}

func (h homePlacements) Get(_ context.Context, tenantID, db string) (*placement.Placement, error) {
	if tenantID != h.tenantID || db != database.TenantHomeName {
		return nil, errNotPlaced
	}
	p := h.p
	return &p, nil
}

func memberNodes(p *placement.Placement) []string {
	var nodes []string
	for _, r := range p.Replicas {
		nodes = append(nodes, r.NodeID)
	}
	return nodes
}

func TestCredentialKeyMembers(t *testing.T) {
	ctx := context.Background()
	host := &membershipHost{m: &quicraft.Membership{
		Nodes:     map[uint64]string{3: "node-3", 1: "node-1"},
		Observers: map[uint64]string{2: "node-2"},
		Witnesses: map[uint64]string{4: "node-4"},
	}}
	home := homePlacements{tenantID: "acme", p: placement.Placement{
		TenantID: "acme", Database: database.TenantHomeName, ShardID: 77,
		Replicas: []placement.Replica{
			{ReplicaID: 1, NodeID: "node-1"}, {ReplicaID: 2, NodeID: "node-gone"}, {ReplicaID: 3, NodeID: "node-3"},
		},
	}}
	members := credentialKeyMembers(host, home)

	// A witness holds no data of the system store, so it is no member of it.
	p, err := members(ctx, "system")
	require.NoError(t, err)
	assert.EqualValues(t, shard.ShardKV, host.shardID)
	assert.Equal(t, []string{"node-1", "node-2", "node-3"}, memberNodes(p))

	// A tenant's store is on its home group, less a node that left.
	p, err = members(ctx, "acme")
	require.NoError(t, err)
	assert.EqualValues(t, 77, p.ShardID)
	assert.Equal(t, []string{"node-1", "node-3"}, memberNodes(p))
	assert.Len(t, home.p.Replicas, 3, "the placement read is not changed")

	_, err = members(ctx, "globex")
	require.ErrorIs(t, err, errNotPlaced)
	host.err = errors.New("no leader")
	_, err = members(ctx, "acme")
	require.ErrorIs(t, err, host.err)
}

func TestWireCredentialKeyDelivery(t *testing.T) {
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	newCore := func(replica uint64) *credentials.CredentialService {
		kek, err := credentials.NewSoftwareKeyWrapper(bytes.Repeat([]byte{byte(replica)}, 32))
		require.NoError(t, err)
		core, err := credentials.NewCredentialService(&credentials.Config{Strategy: credentials.StrategyBarrier}, mem,
			slog.New(slog.DiscardHandler), credentials.WithKeyWrapper(kek), credentials.WithReplicaID(replica))
		require.NoError(t, err)
		return core
	}
	require.NoError(t, newCore(1).StoreCredential(ctx, "db", []byte("v1")))

	plane := &RaftTenantCluster{KeyReceiver: &clusterkeys.Receiver{}, KeySender: &clusterkeys.Sender{}}
	host := &membershipHost{m: &quicraft.Membership{Nodes: map[uint64]string{1: "node-1"}}}
	for name, tc := range map[string]struct {
		servicer func(*credentials.CredentialService) service.CredentialServicer
		out      *RaftTenantCluster
		wired    bool
	}{
		"key plane": {out: plane, wired: true,
			servicer: func(c *credentials.CredentialService) service.CredentialServicer {
				return service.NewCredentialService(c)
			}},
		"no key plane": {out: &RaftTenantCluster{},
			servicer: func(c *credentials.CredentialService) service.CredentialServicer {
				return service.NewCredentialService(c)
			}},
		"another servicer": {out: plane,
			servicer: func(*credentials.CredentialService) service.CredentialServicer {
				return struct{ service.CredentialServicer }{}
			}},
	} {
		t.Run(name, func(t *testing.T) {
			core := newCore(2)
			wireCredentialKeyDelivery(&Node{credentialCore: core, Credential: tc.servicer(core)}, tc.out, host)
			_, err := core.RetrieveCredentialBuffer(ctx, "db")
			require.ErrorIs(t, err, credentials.ErrDataKeyUnavailable)
			// The receiver here is no member of the store, which it says
			// once it is the one asked.
			assert.Equal(t, tc.wired, errors.Is(err, clusterkeys.ErrPlacementGate))
		})
	}
	wireCredentialKeyDelivery(&Node{}, plane, host)
}

// leaderHost is a node host that knows its leader.
type leaderHost struct {
	service.AdminHost
	leader uint64
}

func (h leaderHost) LeaderID(uint64) (uint64, bool, error) { return h.leader, true, nil }

// The node's admin service looks after the data-key wrappings of the
// credential service it is bound to; a servicer of another kind binds none.
func TestBindCredentialKeys(t *testing.T) {
	ctx := context.Background()
	core, err := credentials.NewCredentialService(&credentials.Config{Strategy: credentials.StrategyBarrier}, seal.NewMemoryBackend(),
		slog.New(slog.DiscardHandler), credentials.WithReplicaID(1))
	require.NoError(t, err)
	require.NoError(t, core.StoreCredential(ctx, "db", []byte("v1")))
	creds := service.NewCredentialService(core)

	admin := service.NewAdminService(leaderHost{leader: 1})
	bindCredentialKeys(admin, struct{ service.CredentialServicer }{})
	bindCredentialKeys(struct{ service.AdminServicer }{}, creds)
	bindCredentialKeys(admin, creds)
	require.ErrorIs(t, admin.RemoveMember(ctx, shard.ShardKV, 1), credentials.ErrOnlyKeyWrapping)
}
