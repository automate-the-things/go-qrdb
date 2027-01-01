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

import (
	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
)

// A tenant's signed placement policy (SPEC row serving-set-placement): the
// record that names the nodes a tenant's Raft groups may be placed on, how a
// tenant signs it, and how a node verifies it. The admission seams the policy
// is evaluated through are re-exported beside it as they land.
type (
	// PlacementPolicy is one epoch of a tenant's placement policy, signed by
	// the tenant: a named node set, or a selector over attested node
	// attributes with spread keys.
	PlacementPolicy = placementpolicy.Policy
	// PlacementPolicyTrust is what a policy verifies against: the tenant's
	// signer anchors, the acceptance time and the cluster's allowed signature
	// algorithms.
	PlacementPolicyTrust = placementpolicy.Trust
	// PlacementPolicyAnchors are the tenant's signer anchors, the same as its
	// barrier's: the first admin for epoch 1, the tenant's CA after it.
	PlacementPolicyAnchors = barrierinit.Anchors
	// PlacementPolicyAlgorithm names a policy's signature algorithm, carried
	// inside the signed bytes.
	PlacementPolicyAlgorithm = placementpolicy.Algorithm
	// PlacementPolicyReason is why a policy was refused.
	PlacementPolicyReason = barrierinit.Reason
	// PlacementPolicyError is the refusal of a policy that is malformed, or
	// that the tenant's chain does not vouch for.
	PlacementPolicyError = placementpolicy.PolicyError
	// PlacementPolicyExistsError is the refusal of a first policy for a
	// tenant that already has one.
	PlacementPolicyExistsError = placementpolicy.PolicyExistsError
	// PlacementPolicyEpochConflictError is the refusal of a policy whose epoch
	// does not follow the tenant's current one.
	PlacementPolicyEpochConflictError = placementpolicy.EpochConflictError
	// PlacementPolicyCorruptRecordError is a stored policy record that does
	// not decode, is not the tenant's, or does not verify.
	PlacementPolicyCorruptRecordError = placementpolicy.CorruptRecordError
)

// The signature algorithms a placement policy can be signed with.
const (
	PlacementPolicyECDSASHA256       = placementpolicy.AlgorithmECDSASHA256
	PlacementPolicyRSAPKCS1v15SHA256 = placementpolicy.AlgorithmRSAPKCS1v15SHA256
	PlacementPolicyEd25519           = placementpolicy.AlgorithmEd25519
)

// The refusal reasons a placement policy adds to the signer chain's.
const (
	PlacementPolicyReasonAlgorithmRefused       = placementpolicy.ReasonAlgorithmRefused
	PlacementPolicyReasonAlgorithmMismatch      = placementpolicy.ReasonAlgorithmMismatch
	PlacementPolicyReasonCertificateNotValidNow = placementpolicy.ReasonCertificateNotValidNow
)

// PlacementPolicyAlgorithmFor names the algorithm a public key signs a policy
// with, and false for a key no algorithm covers.
var PlacementPolicyAlgorithmFor = placementpolicy.AlgorithmFor

// SignPlacementPolicy fills in the signer's key and algorithm and signs p.
var SignPlacementPolicy = placementpolicy.Sign

// PlacementPolicyForSigner prepares p for a detached signature by pub: the
// signer fields set, the signature empty. Sign its Message elsewhere and
// attach the result with AttachPlacementPolicySignature.
var PlacementPolicyForSigner = placementpolicy.ForSigner

// AttachPlacementPolicySignature attaches a detached signature to p.
var AttachPlacementPolicySignature = placementpolicy.Attach

// VerifyPlacementPolicy reports whether p is well formed and signed by its
// tenant's chain under an allowed algorithm.
var VerifyPlacementPolicy = placementpolicy.Verify

// ParsePlacementPolicy decodes a stored or transmitted policy.
var ParsePlacementPolicy = placementpolicy.Parse

// DefaultPlacementPolicyAlgorithms is the allowed list of a cluster that
// configures none.
var DefaultPlacementPolicyAlgorithms = placementpolicy.DefaultAlgorithms

// The admission seams a tenant's placement policy is evaluated through. qrdb
// owns the policy, its signer chain and the evaluator; it appraises no node
// itself. The two seams the evaluator asks are go-xkms's, supplied by the
// composer with node.WithNodeAttributeSource and node.WithNodeAdmission. In
// this release those options only supply the dependencies: key delivery and
// barrier init enforce a named set, and refuse every node under a selector or
// a required attestation, without asking them; placement asks nothing yet.
type (
	// NodeAttributeSource returns a node's attested attributes. go-xkms
	// implements it.
	NodeAttributeSource = placementpolicy.NodeAttributeSource
	// NodeAdmission appraises whether a node may serve a tenant now. go-xkms
	// implements it.
	NodeAdmission = placementpolicy.NodeAdmission
	// NodeRefusalReason says why a node may not serve a tenant.
	NodeRefusalReason = placementpolicy.RefusalReason
	// NodeRefusedError is the refusal of a node for a tenant: the tenant, the
	// node and the reason. It matches ErrNodeRefused.
	NodeRefusedError = placementpolicy.NodeRefusedError
)

// ErrNodeRefused is matched (errors.Is) by every NodeRefusedError.
var ErrNodeRefused = placementpolicy.ErrNodeRefused
