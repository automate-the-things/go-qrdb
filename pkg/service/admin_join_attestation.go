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
// with a fresh attestation: AddMember is refused (*cluster.JoinAttestationError,
// reason missing) and AddMemberAttested admits what gate admits.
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
