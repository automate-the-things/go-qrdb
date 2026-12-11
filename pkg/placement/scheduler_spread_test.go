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

package placement

import (
	"context"
	"errors"
	"slices"
	"testing"
)

// spreadScheduler builds a scheduler over four nodes whose load order is
// n1 < n2 < n3 < n4, sites fra, fra, ams, ams, with the serving-set spread of
// tenant acme's policy (spread on site) installed.
func spreadScheduler(t *testing.T, attrs attrTable, extra ...NodeLoad) *Scheduler {
	t.Helper()
	nodes := append([]NodeLoad{
		{NodeID: "n1", RaftAddr: "n1:1", Bytes: 1, Healthy: true},
		{NodeID: "n2", RaftAddr: "n2:1", Bytes: 2, Healthy: true},
		{NodeID: "n3", RaftAddr: "n3:1", Bytes: 3, Healthy: true},
		{NodeID: "n4", RaftAddr: "n4:1", Bytes: 4, Healthy: true},
	}, extra...)
	pol := &ServingPolicy{TenantID: "acme", Version: 1, Kind: ServingPolicySelector, Scheme: ServingPolicySchemeEd25519,
		Selector: []AttributeMatch{{Key: NodeAttributeOperator, Values: []string{"op-a"}}}, SpreadKeys: []string{NodeAttributeSite}}
	nodeOf := func(addr string) (string, bool) {
		for _, n := range nodes {
			if n.RaftAddr == addr {
				return n.NodeID, true
			}
		}
		return "", false
	}
	s, err := NewScheduler(&mockTopology{nodes: nodes},
		WithReplicaSpread(ServingSetSpread(policyTable{"acme": pol}, ServingSet{Attributes: attrs}, nodeOf)))
	if err != nil {
		t.Fatalf("NewScheduler: %v", err)
	}
	return s
}

func addrsOf(p *Placement) []string {
	var out []string
	for _, r := range p.Replicas {
		out = append(out, r.RaftAddr)
	}
	slices.Sort(out)
	return out
}

// TestScheduler_SpreadKeysSpreadCreateAndScale proves the scheduler applies
// the policy's spread keys: create takes one node per site where load order
// alone would take both fra nodes, and scale adds the next replica on the
// site the group holds fewest of.
func TestScheduler_SpreadKeysSpreadCreateAndScale(t *testing.T) {
	attrs := attrTable{"n1": siteAttrs("fra", true), "n2": siteAttrs("fra", true),
		"n3": siteAttrs("ams", true), "n4": siteAttrs("ams", true)}
	s := spreadScheduler(t, attrs)

	p, err := s.Place(context.Background(), PlaceRequest{TenantID: "acme", Database: "db", ShardID: 7, RF: 2})
	if err != nil {
		t.Fatalf("Place: %v", err)
	}
	if got := addrsOf(p); !slices.Equal(got, []string{"n1:1", "n3:1"}) {
		t.Fatalf("Place RF 2 on %v, want one per site [n1:1 n3:1]", got)
	}

	one := &Placement{TenantID: "acme", Database: "db", ShardID: 7, RF: 1, Replicas: []Replica{{ReplicaID: 1, NodeID: "n1", RaftAddr: "n1:1"}}}
	grown, err := s.PlaceAdditional(context.Background(), one, 1)
	if err != nil {
		t.Fatalf("PlaceAdditional: %v", err)
	}
	if got := addrsOf(grown); !slices.Equal(got, []string{"n1:1", "n3:1"}) {
		t.Fatalf("PlaceAdditional on %v, want the ams node n3:1 beside n1:1", got)
	}

	// A tenant with no policy places by load alone.
	other, err := s.Place(context.Background(), PlaceRequest{TenantID: "other", Database: "db", ShardID: 8, RF: 2})
	if err != nil {
		t.Fatalf("Place other: %v", err)
	}
	if got := addrsOf(other); !slices.Equal(got, []string{"n1:1", "n2:1"}) {
		t.Fatalf("Place for a tenant without policy on %v, want [n1:1 n2:1]", got)
	}
}

// TestScheduler_SpreadKeysRefuseUnevenAndUnattested proves a scale that
// cannot spread evenly is refused with a *SpreadError, and a candidate whose
// attested attributes lack the spread key refuses the placement with a typed
// *NodeRefusedError.
func TestScheduler_SpreadKeysRefuseUnevenAndUnattested(t *testing.T) {
	attrs := attrTable{"n1": siteAttrs("fra", true), "n2": siteAttrs("fra", true),
		"n3": siteAttrs("ams", true), "n4": siteAttrs("ams", true), "n5": siteAttrs("fra", true)}
	s := spreadScheduler(t, attrs, NodeLoad{NodeID: "n5", RaftAddr: "n5:1", Bytes: 5, Healthy: true})

	// The group already holds three fra nodes; one more replica leaves fra 3
	// against ams 1.
	fra := &Placement{TenantID: "acme", Database: "db", ShardID: 7, RF: 3, Replicas: []Replica{
		{ReplicaID: 1, NodeID: "n1", RaftAddr: "n1:1"}, {ReplicaID: 2, NodeID: "n2", RaftAddr: "n2:1"},
		{ReplicaID: 3, NodeID: "n5", RaftAddr: "n5:1"}}}
	_, err := s.PlaceAdditional(context.Background(), fra, 1)
	var spread *SpreadError
	if !errors.As(err, &spread) || spread.Key != NodeAttributeSite || spread.Counts["fra"] != 3 || spread.Counts["ams"] != 1 {
		t.Fatalf("PlaceAdditional = %v, want *SpreadError on site fra 3 ams 1", err)
	}

	delete(attrs, "n4")
	_, err = s.Place(context.Background(), PlaceRequest{TenantID: "acme", Database: "db", ShardID: 9, RF: 2})
	var refused *NodeRefusedError
	if !errors.As(err, &refused) || refused.NodeID != "n4" || refused.Reason != NodeRefusalNoAttributes {
		t.Fatalf("Place with n4 unattested = %v, want *NodeRefusedError no-attributes for n4", err)
	}
}
