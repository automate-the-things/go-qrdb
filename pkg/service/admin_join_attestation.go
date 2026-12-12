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
// attestation with the membership change: AddMemberAttested to join as a
// voter, PromoteMemberAttested to turn a committed observer into one.
type AttestedMemberAdder interface {
	IssueJoinNonce(shardID, replicaID uint64) ([]byte, error)
	AddMemberAttested(ctx context.Context, shardID, replicaID uint64, raftAddr, identity string, att *cluster.JoinAttestation) error
	PromoteMemberAttested(ctx context.Context, shardID, replicaID uint64, att *cluster.JoinAttestation) error
}

var _ AttestedMemberAdder = (*AdminService)(nil)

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

// WithJoinAttestation makes the AdminService admit a voter to a group only
// with a fresh attestation: AddMemberAttested and PromoteMemberAttested
// admit what gate admits, and every path that would make a voter or add a
// member without one is refused. AddMember, AddObserverMember and
// PromoteMember are refused with *cluster.JoinAttestationError (reason
// missing); MintJoinToken and ApproveJoinRequest, which enrol a node without
// an attestation, are refused with *JoinAttestationRequiredError.
//
// The gate covers this AdminService only: an observer added by another path
// still cannot become a voter through it without an attestation. Tenant-shard
// placement adds observers that the tenant shard reconciler promotes without
// an AdminService, so give DatabaseService and RebalanceService the same gate
// (WithDatabaseJoinAttestation, WithRebalanceJoinAttestation).
//
// It is library-only for now: no server sets it, and no RPC route carries
// IssueJoinNonce, AddMemberAttested or PromoteMemberAttested.
func WithJoinAttestation(gate *cluster.JoinAttestationGate) AdminServiceOption {
	return func(s *AdminService) { s.joinAttestation = gate }
}

// WithDatabaseJoinAttestation makes the DatabaseService refuse to place a
// replica into a tenant shard's group (scale-up) with
// *cluster.JoinAttestationError (reason missing). A placed replica joins as
// an observer that the tenant shard reconciler promotes to a voter on its
// own, and placement carries no attestation, so with the gate set placement
// would otherwise admit a voter around it. The refusal comes before the
// placement is written, so no reconciler starts the replica. Library-only,
// as WithJoinAttestation is.
func WithDatabaseJoinAttestation(gate *cluster.JoinAttestationGate) DatabaseServiceOption {
	return func(s *DatabaseService) { s.joinAttestation = gate }
}

// WithRebalanceJoinAttestation makes the RebalanceService refuse a MOVE's
// destination replica for the reason WithDatabaseJoinAttestation refuses a
// scale-up replica. Library-only, as WithJoinAttestation is.
func WithRebalanceJoinAttestation(gate *cluster.JoinAttestationGate) RebalanceServiceOption {
	return func(r *RebalanceService) { r.joinAttestation = gate }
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

// PromoteMemberAttested promotes replicaID from a committed observer of
// shardID to a voter, as PromoteMember does, once the gate admits att for
// the observer's committed identity and Raft address. Without a gate it is
// refused as unavailable rather than promoted unchecked.
func (s *AdminService) PromoteMemberAttested(ctx context.Context, shardID, replicaID uint64, att *cluster.JoinAttestation) error {
	if s.joinAttestation == nil {
		return &cluster.JoinAttestationError{ShardID: shardID, ReplicaID: replicaID, Reason: cluster.JoinAttestationUnavailable}
	}
	if att == nil {
		return s.joinAttestation.Admit(ctx, shardID, replicaID, "", "", nil)
	}
	return s.promoteMember(ctx, shardID, replicaID, att)
}
