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

// A tenant's signed placement policy (SPEC row serving-set-placement): which
// nodes may hold the tenant's Raft groups, signed through the tenant's
// barrier signer chain. The SDK re-exports the policy with the change that
// adds it, so a consumer signs and checks a policy with the server's own code;
// the admission seams that answer for a node are re-exported here with the
// change that adds them.
type (
	// PlacementPolicy is one epoch of a tenant's placement policy.
	PlacementPolicy = placementpolicy.Policy
	// PlacementPolicyTrust is what a policy verifies against: the tenant's
	// signer anchors and the cluster's allowed signature algorithms.
	PlacementPolicyTrust = placementpolicy.Trust
	// PlacementPolicyAlgorithm names a policy's signature algorithm, carried
	// inside the signed bytes.
	PlacementPolicyAlgorithm = placementpolicy.Algorithm
	// PlacementPolicyReason is why a policy was refused.
	PlacementPolicyReason = barrierinit.Reason
	// PlacementPolicyError is the refusal of a policy.
	PlacementPolicyError = placementpolicy.PolicyError
	// PlacementPolicyExistsError: the tenant already has a first policy.
	PlacementPolicyExistsError = placementpolicy.PolicyExistsError
	// PlacementPolicyEpochConflictError: the policy's epoch does not follow
	// the tenant's current one.
	PlacementPolicyEpochConflictError = placementpolicy.EpochConflictError
	// PlacementPolicyCorruptRecordError: a stored policy record does not
	// decode, is not the tenant's, or does not verify.
	PlacementPolicyCorruptRecordError = placementpolicy.CorruptRecordError
)

// The signature algorithms a placement policy can be signed with.
const (
	PlacementPolicyAlgorithmECDSASHA256       = placementpolicy.AlgorithmECDSASHA256
	PlacementPolicyAlgorithmRSAPKCS1v15SHA256 = placementpolicy.AlgorithmRSAPKCS1v15SHA256
	PlacementPolicyAlgorithmEd25519           = placementpolicy.AlgorithmEd25519
)

// The refusal reasons a placement policy adds to the signer chain's.
const (
	PlacementPolicyReasonAlgorithmRefused  = placementpolicy.ReasonAlgorithmRefused
	PlacementPolicyReasonAlgorithmMismatch = placementpolicy.ReasonAlgorithmMismatch
)

var (
	// SignPlacementPolicy records the signer's key in a policy and signs it.
	SignPlacementPolicy = placementpolicy.Sign
	// PlacementPolicyForSigner names a key as a policy's signer, unsigned:
	// the first half of a detached signature.
	PlacementPolicyForSigner = placementpolicy.ForSigner
	// AttachPlacementPolicySignature completes a detached signature.
	AttachPlacementPolicySignature = placementpolicy.Attach
	// VerifyPlacementPolicy reports whether a policy is signed by its tenant.
	VerifyPlacementPolicy = placementpolicy.Verify
	// ParsePlacementPolicy decodes an encoded policy.
	ParsePlacementPolicy = placementpolicy.Parse
	// DefaultPlacementPolicyAlgorithms is the allowed list of a cluster that
	// configures none.
	DefaultPlacementPolicyAlgorithms = placementpolicy.DefaultAlgorithms
	// PlacementPolicyAlgorithmFor names the algorithm a public key signs with.
	PlacementPolicyAlgorithmFor = placementpolicy.AlgorithmFor
)
