// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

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
