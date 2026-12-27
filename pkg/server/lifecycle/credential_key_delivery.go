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
	"context"
	"slices"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterkeys"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// credentialMembersTimeout bounds the reads that find a store's members.
const credentialMembersTimeout = 5 * time.Second

// membershipReader reads a shard's committed membership; *quicraft.Host
// implements it.
type membershipReader interface {
	SyncGetShardMembership(ctx context.Context, shardID uint64) (*quicraft.Membership, error)
}

// wireCredentialKeyDelivery lets this node ask the other members for a
// credential store's data key it cannot open, and answer them, over the key
// plane out carries. Without a key plane or a credential service it wires
// nothing: the store then answers credentials.ErrDataKeyUnavailable.
// bindCredentialKeys lets the removal of a member take its credential
// data-key wrappings with it.
func bindCredentialKeys(admin service.AdminServicer, creds service.CredentialServicer) {
	a, ok := admin.(*service.AdminService)
	if !ok {
		return
	}
	if c, ok := creds.(*service.CredentialService); ok {
		a.SetCredentialKeys(c)
	}
}

func wireCredentialKeyDelivery(n *Node, out *RaftTenantCluster, host membershipReader) {
	if out.KeyReceiver == nil || out.KeySender == nil || n.credentialCore == nil {
		return
	}
	svc, ok := n.Credential.(*service.CredentialService)
	if !ok {
		return
	}
	out.KeyReceiver.ServeCredentialKeys(out.KeySender, credentialKeyMembers(host, n.PlacementStore), svc.DataKeyForMember)
	n.credentialCore.SetDataKeyDeliverer(out.KeyReceiver.AskCredentialKey)
}

// credentialKeyMembers finds the members that hold a tenant's credential
// store: for the system tenant the voters and observers of the system shard,
// which hold its data, and for any other the replicas of its home group that
// are still members of the cluster.
func credentialKeyMembers(host membershipReader, placements clusterkeys.PlacementGetter) clusterkeys.CredentialKeyMembers {
	return func(ctx context.Context, tenantID string) (*placement.Placement, error) {
		ctx, cancel := context.WithTimeout(ctx, credentialMembersTimeout)
		defer cancel()
		m, err := host.SyncGetShardMembership(ctx, shard.ShardKV)
		if err != nil {
			return nil, err
		}
		var members []placement.Replica
		for _, set := range []map[uint64]string{m.Nodes, m.Observers} {
			for id, addr := range set {
				members = append(members, placement.Replica{ReplicaID: id, NodeID: addr, RaftAddr: addr})
			}
		}
		slices.SortFunc(members, func(a, b placement.Replica) int { return int(a.ReplicaID) - int(b.ReplicaID) })
		system := &placement.Placement{
			TenantID: tenantid.System, Database: database.TenantHomeName, ShardID: shard.ShardKV, Replicas: members,
		}
		if tenantid.IsSystem(tenantID) {
			return system, nil
		}
		home, err := placements.Get(ctx, tenantID, database.TenantHomeName)
		if err != nil {
			return nil, err
		}
		placed := *home
		placed.Replicas = nil
		for _, r := range home.Replicas {
			if _, ok := system.ReplicaForNode(r.NodeID); ok {
				placed.Replicas = append(placed.Replicas, r)
			}
		}
		return &placed, nil
	}
}
