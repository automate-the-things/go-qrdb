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

import "github.com/jeremyhahn/go-qrdb/pkg/joinattest"

// The replica-join attestation gate (SPEC row ephemeral-replica-join). qrdb
// owns the seam: the verifier interface, the verdict it returns and the gate
// that admits a replica to a Raft group only on fresh, passing attestation.
// The concrete verifier is go-xkms's, and is supplied by the composer.
type (
	// JoinAttestationVerifier renders a verdict on a join candidate's
	// attestation. go-xkms implements it.
	JoinAttestationVerifier = joinattest.Verifier
	// JoinCandidate is the replica a join would add: its group and the Raft
	// address of the node that would host it.
	JoinCandidate = joinattest.Candidate
	// JoinAttestation is the verifier's verdict about one node.
	JoinAttestation = joinattest.Evidence
	// JoinAttestationGate is the validated gate a node installs.
	JoinAttestationGate = joinattest.Gate
	// JoinAttestationOption configures a JoinAttestationGate.
	JoinAttestationOption = joinattest.Option
	// JoinAttestationRefusedError is the refusal of a join without fresh
	// attestation; it matches ErrJoinAttestationRefused.
	JoinAttestationRefusedError = joinattest.RefusedError
)

// ErrJoinAttestationRefused is matched (errors.Is) by every refusal of the
// gate.
var ErrJoinAttestationRefused = joinattest.ErrRefused

// NewJoinAttestationGate builds the gate from a verifier and the maximum
// evidence age; pass it to the node with node.WithJoinAttestation.
var NewJoinAttestationGate = joinattest.New

// WithJoinAttestationTimeout bounds each verifier call; a call that does not
// answer in time refuses the join.
var WithJoinAttestationTimeout = joinattest.WithTimeout
