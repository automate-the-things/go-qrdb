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
	"slices"
)

// NodeAttributes is what a NodeAttributeSource reports about one node.
// Values holds the attribute keys (NodeAttribute*); Attested reports that a
// verifier's appraisal of the node currently stands.
type NodeAttributes struct {
	Values   map[string]string
	Attested bool
}

// NodeAttributeSource is the only writer of a node's attributes: go-qrdb
// reads them through it and never takes them from the node itself. go-xkms
// fills it (attested class and level from appraisal; operator, site and
// jurisdiction from the enrolment record).
type NodeAttributeSource interface {
	NodeAttributes(ctx context.Context, nodeID string) (NodeAttributes, error)
}

// NodeAdmission says whether a node may be in a tenant's serving set now. A
// non-nil error refuses it. go-xkms fills it (admission on appraisal).
type NodeAdmission interface {
	AdmitNode(ctx context.Context, tenantID, nodeID string) error
}

// ServingSet evaluates a tenant's ServingPolicy against the two injected
// seams. A nil seam refuses every node that needs it: a node is in a serving
// set only while NodeAdmission admits it, so a ServingSet with no Admission
// admits nothing.
type ServingSet struct {
	Attributes NodeAttributeSource
	Admission  NodeAdmission
}

// Admit reports whether nodeID may hold a replica of a Raft group of the
// policy's tenant. A refusal is a *NodeRefusedError. Placement (create,
// scale, both rebalance paths, the reconciler) and every delivery to a member
// (init statement, sealed blob, passphrase verifier) ask Admit first.
func (s ServingSet) Admit(ctx context.Context, p *ServingPolicy, nodeID string) error {
	if err := p.Validate(); err != nil {
		return err
	}
	refuse := func(reason NodeRefusal, err error) error {
		return &NodeRefusedError{TenantID: p.TenantID, NodeID: nodeID, Reason: reason, Err: err}
	}
	if p.Kind == ServingPolicyNodeSet && !slices.Contains(p.Nodes, nodeID) {
		return refuse(NodeRefusalNotInSet, nil)
	}
	if p.Kind == ServingPolicySelector || p.RequireAttestation {
		attrs, err := s.attributes(ctx, nodeID)
		if err != nil {
			return refuse(NodeRefusalNoAttributes, err)
		}
		if p.RequireAttestation && !attrs.Attested {
			return refuse(NodeRefusalNotAttested, nil)
		}
		for _, m := range p.Selector {
			v, ok := attrs.Values[m.Key]
			if !ok || !slices.Contains(m.Values, v) {
				return refuse(NodeRefusalSelector, &SelectorMismatchError{Key: m.Key, Value: v, Want: slices.Clone(m.Values)})
			}
		}
	}
	if s.Admission == nil {
		return refuse(NodeRefusalNotAdmitted, errNoAdmissionSeam)
	}
	if err := s.Admission.AdmitNode(ctx, p.TenantID, nodeID); err != nil {
		return refuse(NodeRefusalNotAdmitted, err)
	}
	return nil
}

func (s ServingSet) attributes(ctx context.Context, nodeID string) (NodeAttributes, error) {
	if s.Attributes == nil {
		return NodeAttributes{}, errNoAttributeSeam
	}
	return s.Attributes.NodeAttributes(ctx, nodeID)
}

// CheckSpread reports whether members spread evenly over each of the
// policy's SpreadKeys: over the values that key takes among the admitted
// pool, no value holds more than one member more than another. A member or
// pool node the attribute source cannot describe, or that lacks a spread key,
// refuses the set. A violation is a *SpreadError.
func (s ServingSet) CheckSpread(ctx context.Context, p *ServingPolicy, members, pool []string) error {
	if err := p.Validate(); err != nil {
		return err
	}
	if len(p.SpreadKeys) == 0 {
		return nil
	}
	values := func(nodes []string, key string) (map[string]string, error) {
		out := make(map[string]string, len(nodes))
		for _, n := range nodes {
			attrs, err := s.attributes(ctx, n)
			if err != nil {
				return nil, &NodeRefusedError{TenantID: p.TenantID, NodeID: n, Reason: NodeRefusalNoAttributes, Err: err}
			}
			v, ok := attrs.Values[key]
			if !ok || v == "" {
				return nil, &NodeRefusedError{TenantID: p.TenantID, NodeID: n, Reason: NodeRefusalNoAttributes,
					Err: &SelectorMismatchError{Key: key}}
			}
			out[n] = v
		}
		return out, nil
	}
	for _, key := range p.SpreadKeys {
		poolValues, err := values(pool, key)
		if err != nil {
			return err
		}
		memberValues, err := values(members, key)
		if err != nil {
			return err
		}
		counts := make(map[string]int)
		for _, v := range poolValues {
			counts[v] = 0
		}
		for _, v := range memberValues {
			counts[v]++
		}
		lo, hi := len(members), 0
		for _, c := range counts {
			lo = min(lo, c)
			hi = max(hi, c)
		}
		if hi-lo > 1 {
			return &SpreadError{TenantID: p.TenantID, Key: key, Counts: counts}
		}
	}
	return nil
}

// ServingSetMove is one step of a policy change: Add joins the group first,
// then Remove leaves it, so the group never has fewer voting members than it
// started with and never loses quorum.
type ServingSetMove struct {
	Add    string
	Remove string
}

// PlanServingSetMoves plans moving a group from members to a set the new
// policy admits, one member at a time. admitted reports whether the new
// policy admits a node; candidates are the nodes that may join, in order of
// preference. A member the policy still admits stays. A move is planned for
// each refused member; with too few admitted candidates the plan is refused
// with an *InsufficientNodesError and no move is made.
func PlanServingSetMoves(members, candidates []string, admitted func(nodeID string) bool) ([]ServingSetMove, error) {
	var refused []string
	for _, m := range members {
		if !admitted(m) {
			refused = append(refused, m)
		}
	}
	var joiners []string
	for _, c := range candidates {
		if len(joiners) == len(refused) {
			break
		}
		if !slices.Contains(members, c) && !slices.Contains(joiners, c) && admitted(c) {
			joiners = append(joiners, c)
		}
	}
	if len(joiners) < len(refused) {
		return nil, &InsufficientNodesError{Have: len(members) - len(refused) + len(joiners), Need: len(members)}
	}
	moves := make([]ServingSetMove, len(refused))
	for i := range refused {
		moves[i] = ServingSetMove{Add: joiners[i], Remove: refused[i]}
	}
	return moves, nil
}

// ServingPolicySource returns a tenant's verified serving policy. ok is
// false for a tenant that has declared none.
type ServingPolicySource interface {
	ServingPolicy(ctx context.Context, tenantID string) (policy *ServingPolicy, ok bool, err error)
}

// ServingSetFilter is the ReplicaFilter that confines every placement the
// Scheduler makes for a tenant to the nodes its serving policy admits.
// nodeOf resolves a candidate's raft address to its node id; an address it
// cannot resolve is refused (*UnknownNodeAddressError), as is a tenant whose
// policy cannot be read.
func ServingSetFilter(src ServingPolicySource, set ServingSet, nodeOf func(raftAddr string) (string, bool)) ReplicaFilter {
	return func(tenantID string, _ uint64, raftAddr string) error {
		ctx := context.Background()
		p, ok, err := src.ServingPolicy(ctx, tenantID)
		if err != nil {
			return &NodeRefusedError{TenantID: tenantID, NodeID: raftAddr, Reason: NodeRefusalNoPolicy, Err: err}
		}
		if !ok {
			return nil
		}
		nodeID, known := nodeOf(raftAddr)
		if !known {
			return &NodeRefusedError{TenantID: tenantID, NodeID: raftAddr, Reason: NodeRefusalNotInSet,
				Err: &UnknownNodeAddressError{RaftAddr: raftAddr}}
		}
		return set.Admit(ctx, p, nodeID)
	}
}

// ServingSetSpread is the scheduler's ReplicaSpread built from the tenant's
// verified policy and the attested attributes of the ServingSet's
// NodeAttributeSource: the policy's SpreadKeys and each address's value of
// them. A tenant without a policy, or whose policy names no spread key, has
// no spread. An address the cluster does not know, or whose attested
// attributes lack a spread key, is refused with a *NodeRefusedError.
func ServingSetSpread(src ServingPolicySource, set ServingSet, nodeOf func(raftAddr string) (string, bool)) ReplicaSpread {
	return func(tenantID string, raftAddrs []string) ([]string, map[string]map[string]string, error) {
		ctx := context.Background()
		p, ok, err := src.ServingPolicy(ctx, tenantID)
		if err != nil {
			return nil, nil, &NodeRefusedError{TenantID: tenantID, Reason: NodeRefusalNoPolicy, Err: err}
		}
		if !ok || len(p.SpreadKeys) == 0 {
			return nil, nil, nil
		}
		values := make(map[string]map[string]string, len(raftAddrs))
		for _, addr := range raftAddrs {
			nodeID, known := nodeOf(addr)
			if !known {
				return nil, nil, &NodeRefusedError{TenantID: tenantID, NodeID: addr, Reason: NodeRefusalNotInSet,
					Err: &UnknownNodeAddressError{RaftAddr: addr}}
			}
			attrs, err := set.attributes(ctx, nodeID)
			if err != nil {
				return nil, nil, &NodeRefusedError{TenantID: tenantID, NodeID: nodeID, Reason: NodeRefusalNoAttributes, Err: err}
			}
			row := make(map[string]string, len(p.SpreadKeys))
			for _, key := range p.SpreadKeys {
				v, ok := attrs.Values[key]
				if !ok || v == "" {
					return nil, nil, &NodeRefusedError{TenantID: tenantID, NodeID: nodeID, Reason: NodeRefusalNoAttributes,
						Err: &SelectorMismatchError{Key: key}}
				}
				row[key] = v
			}
			values[addr] = row
		}
		return slices.Clone(p.SpreadKeys), values, nil
	}
}
