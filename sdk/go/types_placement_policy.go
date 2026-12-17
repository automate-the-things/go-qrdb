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

package sdk

import "github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"

// A tenant's signed placement policy (SPEC row serving-set-placement): which
// nodes may hold the tenant's Raft groups, a named set of member identities or
// a selector over attested node attributes with spread keys. qrdb owns the
// policy, its signer chain and the evaluator; it appraises no node itself.
// The two seams the evaluator asks are go-xkms's, supplied by the composer
// with node.WithNodeAttributeSource and node.WithNodeAdmission. In this
// release those options only supply the dependencies for the row's placement
// slices: no running node's placement or key delivery asks them yet.
type (
	// PlacementPolicy is one epoch of a tenant's placement policy, signed by
	// the tenant.
	PlacementPolicy = placementpolicy.Policy
	// PlacementPolicyAlgorithm names the policy's signature algorithm.
	PlacementPolicyAlgorithm = placementpolicy.Algorithm
	// PlacementPolicyTrust is what a node verifies a policy against.
	PlacementPolicyTrust = placementpolicy.Trust
	// NodeAttributeSource returns a node's attested attributes. go-xkms
	// implements it.
	NodeAttributeSource = placementpolicy.NodeAttributeSource
	// NodeAdmission appraises whether a node may serve a tenant now. go-xkms
	// implements it.
	NodeAdmission = placementpolicy.NodeAdmission
	// PlacementMember is the node a placement step would serve a tenant from.
	PlacementMember = placementpolicy.Member
	// NodeRefusalReason says why a node may not serve a tenant.
	NodeRefusalReason = placementpolicy.RefusalReason
	// NodeRefusedError is the refusal of a node for a tenant: the tenant, the
	// node and the reason. It matches ErrNodeRefused.
	NodeRefusedError = placementpolicy.NodeRefusedError
	// PlacementPolicyError is the refusal of a policy: a wrong signer, an
	// algorithm outside the cluster's list, a malformed record.
	PlacementPolicyError = placementpolicy.PolicyError
	// PlacementPolicyExistsError is returned when a tenant's first policy is
	// already recorded.
	PlacementPolicyExistsError = placementpolicy.PolicyExistsError
	// PlacementPolicyEpochConflictError is returned when a policy's epoch
	// does not follow the tenant's current one.
	PlacementPolicyEpochConflictError = placementpolicy.EpochConflictError
)

// ErrNodeRefused is matched (errors.Is) by every NodeRefusedError.
var ErrNodeRefused = placementpolicy.ErrNodeRefused

// SignPlacementPolicy signs a policy with the tenant's key; a device-held key
// signs through the crypto.Signer seam.
var SignPlacementPolicy = placementpolicy.Sign
