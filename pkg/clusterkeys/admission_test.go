// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
)

const admissionTenant = "tenant-policy"

// admissionDouble is a tenant's placement policy: it refuses the named nodes
// and reports whether the policy requires attestation.
type admissionDouble struct {
	refused  map[string]bool
	attested bool
}

func (d *admissionDouble) AdmitReplica(_ context.Context, tenantID string, _ uint64, replica placement.Replica) (bool, error) {
	if d.refused[replica.NodeID] {
		return d.attested, &placementpolicy.NodeRefusedError{Tenant: tenantID, Node: replica.NodeID, Reason: placementpolicy.ReasonNotInSet}
	}
	return d.attested, nil
}

// policyFollower is a placed follower that can take a key delivery, and the
// count of requests it was sent.
type policyFollower struct {
	nodeID   string
	reg      *seal.BarrierRegistry
	requests atomic.Int64
	url      string
}

func (f *policyFollower) imported() bool {
	_, err := f.reg.GetTenant(admissionTenant)
	return err == nil
}

// policyCluster is a leader holding an initialized tenant and the followers
// its placement names.
type policyCluster struct {
	leader    *seal.StorageBarrier
	placement *placement.Placement
	followers []*policyFollower
	ca        *testCABundle
}

func newPolicyCluster(t *testing.T, nodeIDs ...string) *policyCluster {
	t.Helper()
	leaderReg, leaderAlloc := newTestRegistry(t)
	initTestSystemBarrier(t, leaderReg)
	c := &policyCluster{
		leader: initLeaderTenant(t, leaderReg, leaderAlloc, admissionTenant),
		ca:     newTestCA(t),
		placement: &placement.Placement{
			TenantID: admissionTenant, Database: "db-main", ShardID: 1, RF: len(nodeIDs) + 1, LeaderReplicaID: 1,
			Replicas: []placement.Replica{{ReplicaID: 1, NodeID: "leader-node-1", RaftAddr: "leader-node-1:9000"}},
		},
	}
	for i, id := range nodeIDs {
		c.placement.Replicas = append(c.placement.Replicas, placement.Replica{
			ReplicaID: uint64(i + 2), NodeID: id, RaftAddr: id + ":9000", DataRoot: t.TempDir(),
		})
	}
	for _, id := range nodeIDs {
		reg, alloc := newTestRegistry(t)
		initTestSystemBarrier(t, reg)
		sealtest.ReserveVolumeTenant(t, alloc, admissionTenant)
		node := newTestNodeCert(t, c.ca, "cluster.local", id)
		_, srv := newTestReceiverFull(t, c.ca, node, id, reg, &staticPlacementGetter{p: c.placement})
		f := &policyFollower{nodeID: id, reg: reg}
		counted := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			f.requests.Add(1)
			srv.Config.Handler.ServeHTTP(w, r)
		}))
		t.Cleanup(counted.Close)
		f.url = counted.URL
		c.followers = append(c.followers, f)
	}
	return c
}

// distribute ships the tenant's key under policy and returns the error.
func (c *policyCluster) distribute(t *testing.T, policy *admissionDouble) error {
	t.Helper()
	urls := mapURLResolver{}
	for _, f := range c.followers {
		urls[f.nodeID+":9000"] = f.url
	}
	sender, err := clusterkeys.NewSender(urls, http.DefaultClient, c.ca.pool, "cluster.local", nil, policy, newTestLogger())
	if err != nil {
		t.Fatalf("NewSender: %v", err)
	}
	return sender.DistributeTenantKey(t.Context(), c.placement, c.leader, "leader-node-1")
}

// TestDistributeTenantKey_RefusedNodeGetsNothing pins that a node the
// tenant's placement policy refuses is not contacted, though placement still
// names it, and that the refusal does not hold back the admitted node's key.
func TestDistributeTenantKey_RefusedNodeGetsNothing(t *testing.T) {
	c := newPolicyCluster(t, "node-admitted", "node-refused")
	err := c.distribute(t, &admissionDouble{refused: map[string]bool{"node-refused": true}})

	var refusal *placementpolicy.NodeRefusedError
	if !errors.As(err, &refusal) || refusal.Node != "node-refused" || refusal.Tenant != admissionTenant {
		t.Fatalf("DistributeTenantKey = %v, want the refusal of node-refused", err)
	}
	admitted, refused := c.followers[0], c.followers[1]
	if n := refused.requests.Load(); n != 0 || refused.imported() {
		t.Fatalf("refused node: %d requests, imported %v; want nothing sent", n, refused.imported())
	}
	if !admitted.imported() {
		t.Fatal("the admitted node did not receive the tenant's key")
	}
}

// TestDistributeTenantKey_AttestationPolicyNeverShipsBlob pins that the
// owner-sealed blob of a tenant whose policy requires attestation goes to no
// node, admitted or refused.
func TestDistributeTenantKey_AttestationPolicyNeverShipsBlob(t *testing.T) {
	c := newPolicyCluster(t, "node-admitted", "node-refused")
	err := c.distribute(t, &admissionDouble{attested: true, refused: map[string]bool{"node-refused": true}})

	var blobRefused *clusterkeys.AttestedTenantBlobRefusedError
	if !errors.As(err, &blobRefused) || blobRefused.Tenant != admissionTenant || blobRefused.Error() == "" {
		t.Fatalf("DistributeTenantKey = %v, want *AttestedTenantBlobRefusedError", err)
	}
	if !errors.Is(err, placementpolicy.ErrNodeRefused) {
		t.Fatalf("DistributeTenantKey = %v, want the refused node's own refusal kept", err)
	}
	for _, f := range c.followers {
		if n := f.requests.Load(); n != 0 || f.imported() {
			t.Fatalf("%s: %d requests, imported %v; want nothing sent", f.nodeID, n, f.imported())
		}
	}
}

// TestReceiver_RefusesWhenPolicyExcludesSelf pins the receiving side: a node
// the tenant's policy excludes, or a tenant whose policy requires
// attestation, refuses a delivery a sender on an older view still made,
// though placement names the node. The refusal comes before Open, so the same
// envelope is accepted once the policy admits the node.
func TestReceiver_RefusesWhenPolicyExcludesSelf(t *testing.T) {
	f := newReleaseGapFixture(t)
	policy := &admissionDouble{}
	ca := newTestCA(t)
	node := newTestNodeCert(t, ca, "cluster.local", "follower-node-1")
	recv, err := clusterkeys.NewReceiver(
		newTestKDReceiver(t, node.key, "follower-node-1"), f.followerReg,
		&staticPlacementGetter{p: newTestPlacement("tenant-gap", "db-main", 1, 2, "follower-node-1", f.replica.DataRoot)},
		"cluster.local", "follower-node-1", ca.pool, nil, policy, node.pem, newTestLogger(),
	)
	if err != nil {
		t.Fatalf("NewReceiver: %v", err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/cluster/nodekey", recv.NodeKeyHandler())
	mux.HandleFunc("/v1/cluster/keydelivery", asNode(t, ca, recv.Handler()))
	f.srv = httptest.NewServer(mux)
	t.Cleanup(f.srv.Close)
	f.sender, err = clusterkeys.NewSender(
		&staticURLResolver{raftAddr: "follower-node-1:9000", adminURL: f.srv.URL},
		f.srv.Client(), ca.pool, "cluster.local", nil, nil, newTestLogger())
	if err != nil {
		t.Fatalf("NewSender: %v", err)
	}
	body := f.seal(t)

	for name, set := range map[string]admissionDouble{
		"node outside the set": {refused: map[string]bool{"follower-node-1": true}},
		"attestation required": {attested: true},
	} {
		*policy = set
		if code, _ := f.post(t, body); code != http.StatusForbidden {
			t.Fatalf("%s: status %d, want 403", name, code)
		}
		if f.imported() {
			t.Fatalf("%s: a refused delivery imported the tenant barrier", name)
		}
	}

	*policy = admissionDouble{}
	if code, out := f.post(t, body); code != http.StatusOK {
		t.Fatalf("same envelope once admitted: status %d (%v), want 200", code, out)
	}
	if !f.imported() {
		t.Fatal("the accepted delivery must import the tenant barrier")
	}
}
