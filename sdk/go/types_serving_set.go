// Copyright (c) 2026 Jeremy Hahn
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

import (
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
)

// Serving-set placement: a tenant's signed placement policy and the two
// seams it is evaluated against. go-xkms fills NodeAttributeSource (attested
// attributes) and NodeAdmission (admission on appraisal); go-quicbaas tenant
// control nodes and go-trusted-platform peer-to-peer cells consume them.
type (
	// ServingPolicy is a tenant's signed placement policy: a named node set
	// or a selector over attested node attributes with spread keys. Its
	// signature scheme is carried inside what is signed.
	ServingPolicy = placement.ServingPolicy
	// ServingPolicyKind names a node-set or a selector policy.
	ServingPolicyKind = placement.ServingPolicyKind
	// AttributeMatch is one selector term.
	AttributeMatch = placement.AttributeMatch
	// ServingPolicyAnchors are the cluster's allowed schemes and the
	// tenant's trusted signer keys a policy is verified against.
	ServingPolicyAnchors = placement.ServingPolicyAnchors
	// NodeAttributes is what a NodeAttributeSource reports about a node.
	NodeAttributes = placement.NodeAttributes
	// NodeAttributeSource is the only writer of a node's attributes.
	NodeAttributeSource = placement.NodeAttributeSource
	// NodeAdmission says whether a node may be in a tenant's serving set now.
	NodeAdmission = placement.NodeAdmission
	// ServingPolicySource serves each tenant's verified serving policy; pass
	// it with both seams to node.WithServingSetPlacement.
	ServingPolicySource = placement.ServingPolicySource
	// ServingSet evaluates a policy against the two seams.
	ServingSet = placement.ServingSet
	// ServingSetMove is one add-then-remove step of a policy change.
	ServingSetMove = placement.ServingSetMove
	// NodeRefusal names why a policy refused a node.
	NodeRefusal = placement.NodeRefusal
	// NodeRefusedError refuses a node a replica or a delivery.
	NodeRefusedError = placement.NodeRefusedError
	// ServingPolicySchemeError refuses a scheme outside the cluster's policy.
	ServingPolicySchemeError = placement.ServingPolicySchemeError
	// ServingPolicySignatureError refuses a policy whose signature fails.
	ServingPolicySignatureError = placement.ServingPolicySignatureError
	// ServingPolicyInvalidError refuses a malformed policy.
	ServingPolicyInvalidError = placement.ServingPolicyInvalidError
	// SpreadError refuses members not spread over a spread key.
	SpreadError = placement.SpreadError
)

// Serving policy kinds, attribute keys and signature schemes.
const (
	ServingPolicyNodeSet  = placement.ServingPolicyNodeSet
	ServingPolicySelector = placement.ServingPolicySelector

	NodeAttributeClass        = placement.NodeAttributeClass
	NodeAttributeLevel        = placement.NodeAttributeLevel
	NodeAttributeOperator     = placement.NodeAttributeOperator
	NodeAttributeSite         = placement.NodeAttributeSite
	NodeAttributeJurisdiction = placement.NodeAttributeJurisdiction

	ServingPolicySchemeEd25519         = placement.ServingPolicySchemeEd25519
	ServingPolicySchemeECDSAP256SHA256 = placement.ServingPolicySchemeECDSAP256SHA256
	ServingPolicySchemeECDSAP384SHA384 = placement.ServingPolicySchemeECDSAP384SHA384
)

var (
	// SignServingPolicy signs a policy under an identified scheme.
	SignServingPolicy = placement.SignServingPolicy
	// VerifyServingPolicy verifies a policy against the cluster's anchors.
	VerifyServingPolicy = placement.VerifyServingPolicy
	// PlanServingSetMoves plans a policy change one member at a time.
	PlanServingSetMoves = placement.PlanServingSetMoves
	// ErrNodeRefused matches every *NodeRefusedError.
	ErrNodeRefused = placement.ErrNodeRefused
)
