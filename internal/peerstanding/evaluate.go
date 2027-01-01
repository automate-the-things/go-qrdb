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

// Package peerstanding holds what a member knows about the attested standing
// of its peers: the one function that judges a verifier's verdict, and the
// registry of each peer's open connections and last judgment.
//
// A peer is its certificate's SPKI thumbprint (user.ComputeSPKIThumbprint).
// The package never decides whether a peer's measured state is acceptable;
// the embedder's auth.PeerAttestationVerifier does.
package peerstanding

import (
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

// Reason says why a verdict does not establish standing. The values are the
// ones the request gate audits (middleware.PeerAttestationReason).
type Reason string

const (
	// ReasonNoVerdict: the verifier returned neither a verdict nor an error.
	ReasonNoVerdict Reason = "no-verdict"

	// ReasonPeerMismatch: the verdict is about a different peer.
	ReasonPeerMismatch Reason = "peer-mismatch"

	// ReasonNoEvidence: the verdict names no collection time.
	ReasonNoEvidence Reason = "no-evidence"

	// ReasonEvidenceStale: the evidence is older than the age bound.
	ReasonEvidenceStale Reason = "evidence-stale"

	// ReasonEvidenceFromFuture: the evidence claims to have been collected
	// after now, which would make it fresh forever.
	ReasonEvidenceFromFuture Reason = "evidence-from-future"

	// ReasonStateRejected: the verifier judged the evidence and refused it.
	ReasonStateRejected Reason = "state-rejected"

	// ReasonInconsistentVerdict: the verdict passed and named a failure class
	// at the same time.
	ReasonInconsistentVerdict Reason = "inconsistent-verdict"
)

// Refusal is the judgment that a peer has no standing.
type Refusal struct {
	// Reason says which check failed.
	Reason Reason

	// SecurityRelevant separates evidence that is present and wrong from
	// evidence that is missing or old.
	SecurityRelevant bool

	// Detail is the text for the audit record.
	Detail string
}

// Evaluate judges a verifier's verdict about the peer with the given
// thumbprint. It returns nil when the verdict establishes standing at now, and
// the refusal otherwise. maxAge is enforced here whatever bound the verifier
// applied. A caller whose verifier returned an error has no verdict to judge
// and handles that itself.
func Evaluate(verdict *auth.PeerAttestation, thumbprint string, now time.Time, maxAge time.Duration) *Refusal {
	switch {
	case verdict == nil:
		return &Refusal{Reason: ReasonNoVerdict}
	case verdict.PeerThumbprint != thumbprint:
		// Evidence for somebody else presented as this peer's is not an
		// absence -- it is the substitution the binding exists to stop.
		return &Refusal{Reason: ReasonPeerMismatch, SecurityRelevant: true, Detail: verdict.Reason}
	case verdict.CollectedAt.IsZero():
		return &Refusal{Reason: ReasonNoEvidence, Detail: verdict.Reason}
	}

	age := now.Sub(verdict.CollectedAt)
	switch {
	case age < 0:
		return &Refusal{Reason: ReasonEvidenceFromFuture, SecurityRelevant: true, Detail: verdict.Reason}
	case age > maxAge:
		return &Refusal{
			Reason: ReasonEvidenceStale,
			Detail: "evidence age " + age.Truncate(time.Second).String() + " exceeds " + maxAge.String(),
		}
	case !verdict.Passed:
		return &Refusal{
			Reason:           ReasonStateRejected,
			SecurityRelevant: verdict.Failure == auth.PeerAttestationFailureCryptographic,
			Detail:           verdict.Reason,
		}
	case verdict.Failure != auth.PeerAttestationFailureNone:
		return &Refusal{Reason: ReasonInconsistentVerdict, Detail: verdict.Reason}
	}
	return nil
}
