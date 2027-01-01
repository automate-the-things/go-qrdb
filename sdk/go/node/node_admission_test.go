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

//go:build !integration

package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
)

// admittedNode is the admission of a node at raftAddr with a certificate that
// ca, the embedding layer's own CA, issued.
func admittedNode(t *testing.T, ca operatorCA, replicaID uint64, raftAddr string) NodeAdmissionRecord {
	t.Helper()
	certPEM, _ := ca.nodeIdentity(t, raftAddr)
	identity, err := MemberIdentityFromPEM(certPEM)
	if err != nil {
		t.Fatalf("MemberIdentityFromPEM: %v", err)
	}
	return NodeAdmissionRecord{
		ReplicaID: replicaID, RaftAddress: raftAddr, MemberIdentity: identity,
		NotAfter: time.Now().Add(time.Hour),
	}
}

// recordOnce records rec, and again while the new cluster has no leader yet.
func recordOnce(t *testing.T, n *Node, rec NodeAdmissionRecord) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), embeddedCABudget)
	defer cancel()
	if err := retryUntil(ctx, func() error { return n.RecordNodeAdmission(ctx, rec) }); err != nil {
		t.Fatalf("RecordNodeAdmission: %v", err)
	}
}

// A layer that issued a node's certificate itself records the node on any
// member, and the cluster then adds it, with no token and no identity given by
// hand, under the identity that layer named.
func TestNode_EmbedderRecordsAnAdmission(t *testing.T) {
	ca, replicas := newFormationReplicas(t, 3)
	nodes, err := bootFormationCluster(t, ca, replicas, func(self uint64) string {
		return peerIdentitySpecs(t, self, replicas)
	})
	if err != nil {
		t.Fatalf("NewClusteredNode: %v", err)
	}
	leaderID := awaitAgreedLeader(t, nodes)
	leader, follower := nodes[leaderID-1], nodes[leaderID%3]
	admin, ok := leader.AdminService().(*service.AdminService)
	if !ok {
		t.Fatalf("admin service is a %T", leader.AdminService())
	}
	ctx, cancel := context.WithTimeout(context.Background(), clusterFormationBudget)
	defer cancel()

	joiner := admittedNode(t, newOperatorCA(t), 4, "127.0.0.1:1")
	// Its release is announced, so only its identity is in question.
	advertiseJoiner(ctx, t, leader, joiner.ReplicaID, joiner.RaftAddress)
	var refused *service.MemberIdentityError
	if err := admin.AddObserverMember(ctx, shard.ShardKV, joiner.ReplicaID, joiner.RaftAddress, ""); !errors.As(err, &refused) || refused.Refusal() != service.IdentityUnknown {
		t.Fatalf("adding a node nobody admitted = %v, want a refusal for the missing identity", err)
	}

	recordOnce(t, follower, joiner)
	recordOnce(t, leader, joiner)
	if err := admin.AddObserverMember(ctx, shard.ShardKV, joiner.ReplicaID, joiner.RaftAddress, ""); err != nil {
		t.Fatalf("adding the admitted node: %v", err)
	}
	members, err := service.CommittedMembers(admin).SyncGetShardMembership(ctx, shard.ShardKV)
	if err != nil {
		t.Fatalf("SyncGetShardMembership: %v", err)
	}
	if got := members.Identities[joiner.ReplicaID]; got != joiner.MemberIdentity {
		t.Fatalf("committed identity = %q, want the recorded %q", got, joiner.MemberIdentity)
	}
}

// recordedSystemNode reports whether n's join ledger records the node at
// raftAddr as one of the system tenant's own.
func recordedSystemNode(ctx context.Context, t *testing.T, n *Node, raftAddr string) bool {
	t.Helper()
	key := "__sys:cluster_join_identities/" + spiffe.NodeURI(testTrustDomain, raftAddr)
	value, err := n.svcNode.Load().KV.Get(ctx, key)
	if err != nil {
		t.Fatalf("Get %s: %v", key, err)
	}
	var rec struct {
		SystemNode bool `json:"system_node"`
	}
	if err := json.Unmarshal(bytes.TrimPrefix(value, []byte("admitted:")), &rec); err != nil {
		t.Fatalf("join ledger record %q: %v", value, err)
	}
	return rec.SystemNode
}

// A node that the layer above admits without saying that it is a system node
// is recorded as none and is added as an observer. Neither the repeat of its
// record nor its membership makes it one.
func TestNode_EmbedderAdmissionWithoutTheMarkIsAnObserver(t *testing.T) {
	ca, replicas := newFormationReplicas(t, 3)
	nodes, err := bootFormationCluster(t, ca, replicas, func(self uint64) string {
		return peerIdentitySpecs(t, self, replicas)
	})
	if err != nil {
		t.Fatalf("NewClusteredNode: %v", err)
	}
	n := nodes[awaitAgreedLeader(t, nodes)-1]
	admin, ok := n.AdminService().(*service.AdminService)
	if !ok {
		t.Fatalf("admin service is a %T", n.AdminService())
	}
	ctx, cancel := context.WithTimeout(context.Background(), clusterFormationBudget)
	defer cancel()
	// The refusal below is for the contradiction, not for a mark that some
	// member does not know yet.
	awaitActivatedFeatures(t, ctx, nodes)

	joiner := admittedNode(t, newOperatorCA(t), 4, "127.0.0.1:1")
	recordOnce(t, n, joiner)
	recordOnce(t, n, joiner)
	advertiseJoiner(ctx, t, n, joiner.ReplicaID, joiner.RaftAddress)
	if err := admin.AddObserverMember(ctx, shard.ShardKV, joiner.ReplicaID, joiner.RaftAddress, ""); err != nil {
		t.Fatalf("adding the admitted node: %v", err)
	}
	members, err := service.CommittedMembers(admin).SyncGetShardMembership(ctx, shard.ShardKV)
	if err != nil {
		t.Fatalf("SyncGetShardMembership: %v", err)
	}
	if _, voter := members.Nodes[joiner.ReplicaID]; voter || members.Observers[joiner.ReplicaID] != joiner.RaftAddress {
		t.Fatalf("voters %v, observers %v; want the node as an observer only", members.Nodes, members.Observers)
	}

	says := joiner
	says.SystemNode, says.NotAfter = true, joiner.NotAfter.Add(time.Hour)
	var conflict *cluster.MemberIdentityConflictError
	var refused *service.MemberIdentityError
	if err := n.RecordNodeAdmission(ctx, says); !errors.As(err, &conflict) || !errors.As(err, &refused) || refused.Refusal() != service.IdentityConflict {
		t.Fatalf("a second record that says it is a system node = %v (%T), want the typed conflict", err, err)
	}
	if recordedSystemNode(ctx, t, n, joiner.RaftAddress) {
		t.Fatal("the node is recorded as a system node, and no admission of it stands that says so")
	}
}

// A node that the layer above says is a system node is recorded as one, and a
// later record that does not say so is refused and changes nothing.
func TestNode_EmbedderRecordsASystemNode(t *testing.T) {
	ctx := context.Background()
	ca := newOperatorCA(t)
	n, _ := singleMemberClustered(t, false)
	system, customer := admittedNode(t, ca, 2, "127.0.0.1:1"), admittedNode(t, ca, 3, "127.0.0.1:2")
	system.SystemNode = true
	for range 2 {
		recordOnce(t, n, system)
		recordOnce(t, n, customer)
	}
	for _, rec := range []NodeAdmissionRecord{system, customer} {
		if got := recordedSystemNode(ctx, t, n, rec.RaftAddress); got != rec.SystemNode {
			t.Fatalf("replica %d is recorded as a system node: %t, want %t", rec.ReplicaID, got, rec.SystemNode)
		}
	}

	silent := system
	silent.SystemNode = false
	var conflict *cluster.MemberIdentityConflictError
	if err := n.RecordNodeAdmission(ctx, silent); !errors.As(err, &conflict) {
		t.Fatalf("a second record that does not say it is a system node = %v (%T), want the typed conflict", err, err)
	}
	if !recordedSystemNode(ctx, t, n, system.RaftAddress) {
		t.Fatal("the refused record took the mark away")
	}
}

// The first record of a number, an address or an identity stands.
func TestNode_EmbedderAdmissionContradictingTheLedgerRefused(t *testing.T) {
	ca := newOperatorCA(t)
	n, _ := singleMemberClustered(t, false)
	first := admittedNode(t, ca, 2, "127.0.0.1:1")
	recordOnce(t, n, first)
	other := admittedNode(t, ca, 3, "127.0.0.1:2")

	conflict := func(err error) bool {
		var e *cluster.MemberIdentityConflictError
		return errors.As(err, &e)
	}
	mismatch := func(err error) bool {
		var e *cluster.MemberAddressMismatchError
		return errors.As(err, &e)
	}
	for name, tc := range map[string]struct {
		change func(*NodeAdmissionRecord)
		want   func(error) bool
	}{
		"another key for the address":    {func(r *NodeAdmissionRecord) { r.MemberIdentity = other.MemberIdentity }, conflict},
		"another number for the address": {func(r *NodeAdmissionRecord) { r.ReplicaID = 3 }, conflict},
		"the number at another address": {func(r *NodeAdmissionRecord) {
			r.RaftAddress, r.MemberIdentity = other.RaftAddress, other.MemberIdentity
		}, mismatch},
		"the key at another address": {func(r *NodeAdmissionRecord) {
			r.ReplicaID, r.RaftAddress = 3, other.RaftAddress
		}, mismatch},
	} {
		t.Run(name, func(t *testing.T) {
			rec := first
			tc.change(&rec)
			err := n.RecordNodeAdmission(context.Background(), rec)
			var refused *service.MemberIdentityError
			if !tc.want(err) || !errors.As(err, &refused) || refused.Refusal() != service.IdentityConflict {
				t.Fatalf("RecordNodeAdmission = %v (%T), want the typed conflict", err, err)
			}
		})
	}
	// The refused records took nothing: the other node is admitted, and the
	// first still is.
	recordOnce(t, n, other)
	recordOnce(t, n, first)
}

// A sealed node records nothing and says why; unsealed it records.
func TestNode_EmbedderAdmissionOnASealedNodeRefused(t *testing.T) {
	ports, err := qrdbdharness.ReserveUDPPorts(1)
	if err != nil {
		t.Fatal(err)
	}
	raftAddr := fmt.Sprintf("127.0.0.1:%d", ports[0])
	cfg := sealClustered(formationConfig(t, formationReplica{id: 1, addr: raftAddr}, ""))
	n, err := NewClusteredNode(context.Background(), cfg, map[uint64]string{1: raftAddr}, nil)
	if err != nil {
		t.Fatalf("NewClusteredNode: %v", err)
	}
	t.Cleanup(func() { _ = n.Close() })
	if !n.IsSealed() {
		t.Fatal("the node booted unsealed")
	}
	rec := admittedNode(t, newOperatorCA(t), 2, "127.0.0.1:1")
	var refused *ClusterJoinError
	if err := n.RecordNodeAdmission(context.Background(), rec); !errors.Is(err, seal.ErrSealed) || !errors.As(err, &refused) {
		t.Fatalf("RecordNodeAdmission on a sealed node = %v, want *ClusterJoinError with seal.ErrSealed", err)
	}
	if err := n.Unseal(context.Background(), seal.MustCredentials(context.Background(), []byte("admission-passphrase"))); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	recordOnce(t, n, rec)
}

// A node that serves nobody, or is no cluster member, records nothing.
func TestNode_EmbedderAdmissionWithoutALedgerRefused(t *testing.T) {
	ctx := context.Background()
	rec := NodeAdmissionRecord{
		ReplicaID: 2, RaftAddress: "127.0.0.1:1", NotAfter: time.Now().Add(time.Hour),
		MemberIdentity: "spki:" + strings.Repeat("22", 32),
	}
	standalone, err := NewStandaloneNode(ctx, newTenantIsolationConfig(t), nil)
	if err != nil {
		t.Fatalf("NewStandaloneNode: %v", err)
	}
	t.Cleanup(func() { _ = standalone.Close() })
	if err := standalone.RecordNodeAdmission(ctx, rec); err == nil || !strings.Contains(err.Error(), "keeps no join ledger") {
		t.Errorf("RecordNodeAdmission on a standalone node = %v, want a refusal", err)
	}

	n := &Node{}
	if err := n.RecordNodeAdmission(ctx, rec); !errors.Is(err, errServicesNotStarted) {
		t.Errorf("RecordNodeAdmission before the boot = %v, want errServicesNotStarted", err)
	}
	quarantine := errors.New("this release may not run here")
	n.refusal.Store(&nodeRefusal{err: quarantine})
	if err := n.RecordNodeAdmission(ctx, rec); !errors.Is(err, quarantine) {
		t.Errorf("RecordNodeAdmission on a quarantined node = %v, want its refusal", err)
	}
}
