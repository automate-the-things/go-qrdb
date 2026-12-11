// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package lifecycle

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/placement"
)

type lcPolicies map[string]*placement.ServingPolicy

func (p lcPolicies) ServingPolicy(_ context.Context, tenantID string) (*placement.ServingPolicy, bool, error) {
	pol, ok := p[tenantID]
	return pol, ok, nil
}

type lcAdmission struct{ refuse string }

func (a lcAdmission) AdmitNode(_ context.Context, _, nodeID string) error {
	if nodeID == a.refuse {
		return errors.New("appraisal failed")
	}
	return nil
}

// TestServingSetReplicaFilter_FromInfra proves the scheduler filter is built
// from Infra's injected policy source and seams: absent without a source,
// admitting only the policy's admitted nodes, refusing an address with no
// known node, and unaffected by a later change to the address map.
func TestServingSetReplicaFilter_FromInfra(t *testing.T) {
	if _, _, ok := servingSetPlacement(Infra{}); ok {
		t.Fatal("a filter was built with no ServingPolicies source")
	}
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	policy, err := placement.SignServingPolicy(key, placement.ServingPolicySchemeEd25519, placement.ServingPolicy{
		TenantID: "acme", Version: 1, Kind: placement.ServingPolicyNodeSet, Nodes: []string{"1", "2"},
	})
	if err != nil {
		t.Fatalf("SignServingPolicy: %v", err)
	}
	addrs := map[string]string{"a:1": "1", "b:1": "2", "c:1": "3"}
	infra := Infra{
		RaftAddrToNodeID: addrs,
		ServingPolicies:  lcPolicies{"acme": &policy},
		NodeAdmission:    lcAdmission{refuse: "2"},
	}
	filter, _, ok := servingSetPlacement(infra)
	if !ok {
		t.Fatal("no filter built with a ServingPolicies source")
	}
	addrs["c:1"] = "1"

	if err := filter("acme", 7, "a:1"); err != nil {
		t.Fatalf("node 1 is in acme's set and admitted: %v", err)
	}
	if err := filter("other", 7, "c:1"); err != nil {
		t.Fatalf("a tenant with no policy is refused: %v", err)
	}
	for addr, want := range map[string]placement.NodeRefusal{
		"b:1":     placement.NodeRefusalNotAdmitted,
		"c:1":     placement.NodeRefusalNotInSet,
		"ghost:1": placement.NodeRefusalNotInSet,
	} {
		var refused *placement.NodeRefusedError
		if err := filter("acme", 7, addr); !errors.As(err, &refused) || refused.Reason != want {
			t.Fatalf("filter(%s) = %v, want reason %q", addr, err, want)
		}
	}
	var unknown *placement.UnknownNodeAddressError
	if err := filter("acme", 7, "ghost:1"); !errors.As(err, &unknown) {
		t.Fatalf("filter(ghost) = %v, want *UnknownNodeAddressError", err)
	}
}

// Without serving-set placement a policy change moves nothing; the
// candidates are the cluster's Raft addresses in a stable order.
func TestNode_ApplyServingSetPolicy_NoServingSetMovesNothing(t *testing.T) {
	res, err := (&Node{}).ApplyServingSetPolicy(context.Background(), "acme")
	if err != nil || res == nil || res.MovesCompleted != 0 {
		t.Fatalf("ApplyServingSetPolicy = %+v, %v; want nothing moved", res, err)
	}
	got := servingSetCandidates(Infra{RaftAddrToNodeID: map[string]string{"c:1": "3", "a:1": "1", "b:1": "2"}})
	if !slices.Equal(got, []string{"a:1", "b:1", "c:1"}) {
		t.Fatalf("servingSetCandidates = %v", got)
	}
}

// The key sender's gate refuses what the serving-set filter refuses and
// reports a tenant's attestation requirement from its policy (go-qrdb#2210).
func TestServingSetGate_FromNode(t *testing.T) {
	if newServingSetGate(&Node{}) != nil {
		t.Fatal("a gate was built with no serving-set filter")
	}
	attest := &placement.ServingPolicy{TenantID: "acme", RequireAttestation: true}
	plain := &placement.ServingPolicy{TenantID: "globex"}
	n := &Node{
		ServingSetFilter: func(tenantID string, _ uint64, raftAddr string) error {
			if raftAddr == "out:1" {
				return &placement.NodeRefusedError{TenantID: tenantID, NodeID: raftAddr, Reason: placement.NodeRefusalNotInSet}
			}
			return nil
		},
		ServingPolicies: lcPolicies{"acme": attest, "globex": plain},
	}
	g := newServingSetGate(n)
	ctx := context.Background()
	if err := g.AdmitDelivery(ctx, "acme", "in:1"); err != nil {
		t.Fatalf("AdmitDelivery(in) = %v", err)
	}
	if err := g.AdmitDelivery(ctx, "acme", "out:1"); !errors.Is(err, placement.ErrNodeRefused) {
		t.Fatalf("AdmitDelivery(out) = %v, want ErrNodeRefused", err)
	}
	for tenant, want := range map[string]bool{"acme": true, "globex": false, "initech": false} {
		got, err := g.RequiresAttestation(ctx, tenant)
		if err != nil || got != want {
			t.Fatalf("RequiresAttestation(%s) = %v, %v; want %v", tenant, got, err, want)
		}
	}
}
