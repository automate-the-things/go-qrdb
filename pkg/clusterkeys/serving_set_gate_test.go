package clusterkeys_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterkeys"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
)

// stubServingSet refuses every node in refused and reports attest for
// RequiresAttestation.
type stubServingSet struct {
	refused map[string]bool
	attest  bool
}

func (g *stubServingSet) AdmitDelivery(_ context.Context, tenantID, raftAddr string) error {
	if g.refused[raftAddr] {
		return &placement.NodeRefusedError{TenantID: tenantID, NodeID: raftAddr, Reason: placement.NodeRefusalNotInSet}
	}
	return nil
}

func (g *stubServingSet) RequiresAttestation(context.Context, string) (bool, error) {
	return g.attest, nil
}

// servingSetFixture is a leader with an owner-sealed tenant barrier and one
// follower whose keydelivery POSTs are counted.
func servingSetFixture(t *testing.T) (*clusterkeys.Sender, *placement.Placement, func() int64, func(*clusterkeys.Sender) error) {
	t.Helper()
	leaderReg, leaderAlloc := newTestRegistry(t)
	initTestSystemBarrier(t, leaderReg)
	leaderBarrier := initLeaderTenant(t, leaderReg, leaderAlloc, "tenant-ss")

	ca := newTestCA(t)
	follower := newTestNodeCert(t, ca, "cluster.local", "follower-node-1")
	followerDataRoot := t.TempDir()
	p := newTestPlacement("tenant-ss", "db-main", 1, 2, "follower-node-1", followerDataRoot)
	followerReg, followerAlloc := newTestRegistry(t)
	initTestSystemBarrier(t, followerReg)
	sealtest.ReserveVolumeTenant(t, followerAlloc, "tenant-ss")

	var posts atomic.Int64
	kd := newTestKDReceiver(t, follower.key, "follower-node-1")
	recv, err := clusterkeys.NewReceiver(kd, followerReg, &staticPlacementGetter{p: p},
		"cluster.local", "follower-node-1", ca.pool, nil, follower.pem, newTestLogger())
	if err != nil {
		t.Fatalf("NewReceiver: %v", err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/cluster/nodekey", recv.NodeKeyHandler())
	mux.HandleFunc("/v1/cluster/keydelivery", func(w http.ResponseWriter, r *http.Request) {
		posts.Add(1)
		asNode(t, ca, recv.Handler())(w, r)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	resolver := &staticURLResolver{raftAddr: "follower-node-1:9000", adminURL: srv.URL}
	sender, err := clusterkeys.NewSender(resolver, srv.Client(), ca.pool, "cluster.local", nil, newTestLogger())
	if err != nil {
		t.Fatalf("NewSender: %v", err)
	}
	dist := &placement.Placement{
		TenantID: "tenant-ss", Database: "db-main", ShardID: 1, RF: 2, LeaderReplicaID: 1,
		Replicas: []placement.Replica{
			{ReplicaID: 1, NodeID: "leader-node-1", RaftAddr: "leader-node-1:9000", DataRoot: t.TempDir()},
			{ReplicaID: 2, NodeID: "follower-node-1", RaftAddr: "follower-node-1:9000", DataRoot: followerDataRoot},
		},
	}
	distribute := func(s *clusterkeys.Sender) error {
		return s.DistributeTenantKey(context.Background(), dist, leaderBarrier, "leader-node-1")
	}
	return sender, dist, posts.Load, distribute
}

// A node outside the tenant's serving set gets no sealed blob
// (go-qrdb#2210).
func TestDistributeTenantKey_RefusedNodeGetsNoSealedBlob(t *testing.T) {
	sender, _, posts, distribute := servingSetFixture(t)
	sender.SetServingSetGate(&stubServingSet{refused: map[string]bool{"follower-node-1:9000": true}})

	err := distribute(sender)
	var refused *placement.NodeRefusedError
	if !errors.As(err, &refused) {
		t.Fatalf("DistributeTenantKey = %v, want *placement.NodeRefusedError", err)
	}
	if n := posts(); n != 0 {
		t.Fatalf("refused node got %d keydelivery POSTs, want 0", n)
	}
}

// SealFor seals nothing to a refused node.
func TestSender_SealFor_RefusedNodeGetsNoEnvelope(t *testing.T) {
	sender, dist, _, _ := servingSetFixture(t)
	sender.SetServingSetGate(&stubServingSet{refused: map[string]bool{"follower-node-1:9000": true}})

	env, err := sender.SealFor(context.Background(), dist.Replicas[1], followerMeta(), []byte("key"))
	if !errors.Is(err, placement.ErrNodeRefused) {
		t.Fatalf("SealFor = %v, want ErrNodeRefused", err)
	}
	if env != nil {
		t.Fatal("SealFor sealed an envelope to a node outside the serving set")
	}
}

// An owner-sealed blob is never shipped for a tenant whose policy requires
// attestation, even to an admitted node.
func TestDistributeTenantKey_AttestationRequired_ShipsNoOwnerSealedBlob(t *testing.T) {
	sender, _, posts, distribute := servingSetFixture(t)
	sender.SetServingSetGate(&stubServingSet{attest: true})

	err := distribute(sender)
	var refused *clusterkeys.OwnerSealedRefusedError
	if !errors.As(err, &refused) || refused.TenantID != "tenant-ss" {
		t.Fatalf("DistributeTenantKey = %v, want *OwnerSealedRefusedError for tenant-ss", err)
	}
	if n := posts(); n != 0 {
		t.Fatalf("got %d keydelivery POSTs, want 0", n)
	}
}

// An admitted node of a tenant without the attestation requirement still
// gets its blob.
func TestDistributeTenantKey_AdmittedNodeGetsSealedBlob(t *testing.T) {
	sender, _, posts, distribute := servingSetFixture(t)
	sender.SetServingSetGate(&stubServingSet{})

	if err := distribute(sender); err != nil {
		t.Fatalf("DistributeTenantKey: %v", err)
	}
	if n := posts(); n != 1 {
		t.Fatalf("got %d keydelivery POSTs, want 1", n)
	}
}
