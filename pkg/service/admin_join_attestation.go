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

package service

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
)

// AttestedMemberAdder is the attested replica join an AdminService serves
// when it holds a join-attestation gate (WithJoinAttestation). A caller
// asks for a nonce, has the joining replica attest over it, and presents the
// attestation with the membership change.
type AttestedMemberAdder interface {
	IssueJoinNonce(shardID, replicaID uint64) ([]byte, error)
	AddMemberAttested(ctx context.Context, shardID, replicaID uint64, raftAddr, identity string, att *cluster.JoinAttestation) error
}

var _ AttestedMemberAdder = (*AdminService)(nil)

// WithJoinAttestation makes the AdminService admit a replica to a group only
// with a fresh attestation: AddMemberAttested admits what gate admits, and
// every path that would add a member without one is refused. AddMember and
// AddObserverMember are refused with *cluster.JoinAttestationError (reason
// missing); MintJoinToken and ApproveJoinRequest, which enrol a node without
// an attestation, are refused with *JoinAttestationRequiredError.
//
// It is library-only for now: no server sets it, and no RPC route carries
// IssueJoinNonce or AddMemberAttested.
// JoinAttestationRequiredError refuses a join path that cannot carry a join
// attestation while the AdminService holds a join-attestation gate. It
// matches cluster.ErrJoinAttestationRefused with errors.Is.
type JoinAttestationRequiredError struct {
	// Op names the refused path, e.g. "mint-join-token".
	Op string
}

// Error returns a human-readable description.
func (e *JoinAttestationRequiredError) Error() string {
	return "service: " + e.Op + " refused: this node admits members only with a join attestation (AddMemberAttested)"
}

// Is matches cluster.ErrJoinAttestationRefused.
func (e *JoinAttestationRequiredError) Is(target error) bool {
	return target == cluster.ErrJoinAttestationRefused
}

func WithJoinAttestation(gate *cluster.JoinAttestationGate) AdminServiceOption {
	return func(s *AdminService) { s.joinAttestation = gate }
}

// IssueJoinNonce mints the nonce replicaID's attestation must cover to join
// shardID. Without a gate it is refused as unavailable.
func (s *AdminService) IssueJoinNonce(shardID, replicaID uint64) ([]byte, error) {
	if s.joinAttestation == nil {
		return nil, &cluster.JoinAttestationError{ShardID: shardID, ReplicaID: replicaID, Reason: cluster.JoinAttestationUnavailable}
	}
	return s.joinAttestation.IssueNonce(shardID, replicaID)
}

// AddMemberAttested adds replicaID to shardID as AddMember does, once the
// gate admits att. Without a gate no attestation can be checked, so the join
// is refused as unavailable rather than admitted unchecked.
func (s *AdminService) AddMemberAttested(ctx context.Context, shardID, replicaID uint64, raftAddr, identity string, att *cluster.JoinAttestation) error {
	if s.joinAttestation == nil {
		return &cluster.JoinAttestationError{ShardID: shardID, ReplicaID: replicaID, Reason: cluster.JoinAttestationUnavailable}
	}
	if err := s.joinAttestation.Admit(ctx, shardID, replicaID, raftAddr, identity, att); err != nil {
		return err
	}
	return s.addMember(ctx, shardID, replicaID, raftAddr, identity)
}
