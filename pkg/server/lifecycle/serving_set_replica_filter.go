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
	"maps"

	"github.com/jeremyhahn/go-qrdb/pkg/placement"
)

// servingSetPlacement builds the serving-set replica filter and the spread
// the scheduler applies with it (go-qrdb#2210) from the injected policy
// source and the two seams. It reports false when no policy source is
// injected: every tenant then places as before. The raft-address map is
// copied, so a later change to Infra does not change which node an address
// names.
func servingSetPlacement(infra Infra) (placement.ReplicaFilter, placement.ReplicaSpread, bool) {
	if infra.ServingPolicies == nil {
		return nil, nil, false
	}
	addrs := maps.Clone(infra.RaftAddrToNodeID)
	nodeOf := func(raftAddr string) (string, bool) {
		id, ok := addrs[raftAddr]
		return id, ok
	}
	set := placement.ServingSet{Attributes: infra.NodeAttributes, Admission: infra.NodeAdmission}
	return placement.ServingSetFilter(infra.ServingPolicies, set, nodeOf),
		placement.ServingSetSpread(infra.ServingPolicies, set, nodeOf), true
}

// servingSetGate is the clusterkeys.ServingSetGate over the node's
// serving-set filter and policy source (go-qrdb#2210): a node the filter
// refuses gets no sealed blob, and a tenant whose policy requires
// attestation gets no owner-sealed blob shipped.
type servingSetGate struct {
	filter   placement.ReplicaFilter
	policies placement.ServingPolicySource
}

// newServingSetGate returns the gate for n, or nil when no serving policy
// source is injected.
func newServingSetGate(n *Node) *servingSetGate {
	if n == nil || n.ServingSetFilter == nil || n.ServingPolicies == nil {
		return nil
	}
	return &servingSetGate{filter: n.ServingSetFilter, policies: n.ServingPolicies}
}

func (g *servingSetGate) AdmitDelivery(_ context.Context, tenantID, raftAddr string) error {
	return g.filter(tenantID, 0, raftAddr)
}

func (g *servingSetGate) RequiresAttestation(ctx context.Context, tenantID string) (bool, error) {
	p, ok, err := g.policies.ServingPolicy(ctx, tenantID)
	if err != nil {
		return false, &placement.NodeRefusedError{TenantID: tenantID, Reason: placement.NodeRefusalNoPolicy, Err: err}
	}
	return ok && p.RequireAttestation, nil
}
