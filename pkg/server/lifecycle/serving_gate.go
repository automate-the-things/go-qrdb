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

package lifecycle

import (
	"context"
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// servingGate answers whether a node may be given a tenant's key or init
// statement (SPEC row serving-set-placement), from the tenant's signed
// placement policy. It judges nodes by their committed member identity.
//
// It asks neither a composer's NodeAttributeSource nor its NodeAdmission:
// they do not reach this package yet. A tenant whose policy has a selector or
// requires attestation is therefore refused on every node, never admitted
// unappraised; a tenant with no policy is admitted without an appraisal.
type servingGate struct {
	init *BarrierInit
	// self is this node's Raft address, empty on a standalone node.
	self string
}

// AdmitReplica returns nil when the node holding replica of shardID may serve
// tenantID, and a *placementpolicy.NodeRefusedError when it may not. attested
// reports that the tenant's policy requires attestation.
func (g *servingGate) AdmitReplica(ctx context.Context, tenantID string, shardID uint64, replica placement.Replica) (attested bool, err error) {
	policy := readPolicy{}
	policy.policy, policy.found, policy.err = g.init.policies.Current(ctx, tenantID, placementpolicy.Trust{})
	member := placementpolicy.Member{Address: replica.RaftAddr}
	var identityErr error
	if policy.found {
		// Only a policy names identities, so a tenant with none needs no
		// membership read.
		member.Identity, identityErr = g.identity(ctx, shardID, replica)
	}
	err = placementpolicy.NewEvaluator(policy, statementTrust{g.init}, nil, nil).Admit(ctx, tenantID, member)
	if err != nil {
		// A node whose identity could not be resolved is refused for having
		// none; the join says why.
		err = errors.Join(err, identityErr)
	}
	return policy.found && policy.policy.RequireAttestation, err
}

// identity returns the member identity of the node holding replica: this
// node's own as its host presents it, any other's as the cluster committed it.
func (g *servingGate) identity(ctx context.Context, shardID uint64, replica placement.Replica) (string, error) {
	host := g.init.members
	if host == nil {
		return "", nil
	}
	if replica.RaftAddr == g.self {
		return host.NodeIdentity(), nil
	}
	return service.ResolveMemberIdentity(ctx, host, shardID, replica.ReplicaID, replica.RaftAddr, "")
}

// readPolicy is the PolicySource of the one record already read for a
// decision, so the evaluator judges the policy the node's identity was
// resolved for. The evaluator verifies it.
type readPolicy struct {
	policy placementpolicy.Policy
	found  bool
	err    error
}

var _ placementpolicy.PolicySource = readPolicy{}

// Current implements placementpolicy.PolicySource.
func (p readPolicy) Current(context.Context, string, placementpolicy.Trust) (placementpolicy.Policy, bool, error) {
	return p.policy, p.found, p.err
}

// statementTrust is the TrustSource of the tenants' placement policies: the
// anchors their barrier init statements verify against, and the cluster's
// allowed algorithms.
type statementTrust struct{ init *BarrierInit }

var _ placementpolicy.TrustSource = statementTrust{}

// PolicyTrust implements placementpolicy.TrustSource.
func (t statementTrust) PolicyTrust(ctx context.Context, tenantID string) (placementpolicy.Trust, error) {
	a, err := t.init.anchors(ctx, clusterseal.TenantBarrier(tenantID))
	if err != nil {
		return placementpolicy.Trust{}, err
	}
	return placementpolicy.Trust{Anchors: a, Algorithms: placementpolicy.DefaultAlgorithms()}, nil
}

// replicaAdmission is what the key plane and the init watcher ask before a
// node gets a tenant's key or init statement; *servingGate implements it.
type replicaAdmission interface {
	AdmitReplica(ctx context.Context, tenantID string, shardID uint64, replica placement.Replica) (attested bool, err error)
}

// admission returns the gate over b's policy records for the node at self, or
// nil, which enforces nothing, when b holds none: a node with no tenant
// service.
func (b *BarrierInit) admission(self string) replicaAdmission {
	if b == nil || b.policies == nil {
		return nil
	}
	return &servingGate{init: b, self: self}
}
