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
	"errors"
	"fmt"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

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
// shardID, bound to the leader and Raft term this node sees for shardID: a
// leader change or a new term before the join is admitted refuses it
// (cluster.JoinAttestationLeadershipChanged), and the joiner asks for a
// fresh nonce. A request that read a leadership older than one a later
// request has already issued under is refused with
// cluster.ErrJoinNonceSuperseded. Without a gate it is refused as
// unavailable.
func (s *AdminService) IssueJoinNonce(shardID, replicaID uint64) ([]byte, error) {
	if s.joinAttestation == nil {
		return nil, &cluster.JoinAttestationError{ShardID: shardID, ReplicaID: replicaID, Reason: cluster.JoinAttestationUnavailable}
	}
	lead, err := s.joinLeadership(shardID, replicaID)
	if err != nil {
		return nil, err
	}
	return s.joinAttestation.IssueNonceFor(shardID, replicaID, lead)
}

// joinLeadership is the leader and Raft term this node sees for shardID,
// the leadership a join nonce is bound to and every proposal for an
// admitted join is checked against. Only the leader answers: no known
// leader, or a leader that is not this node's replica of shardID, is
// refused with *NotLeaderError. The leader and term are read twice and
// must agree, so a leadership change between the reads is refused
// (cluster.JoinAttestationLeadershipChanged) rather than mixed into one
// observation.
func (s *AdminService) joinLeadership(shardID, replicaID uint64) (cluster.JoinLeadership, error) {
	first, err := s.readJoinLeadership(shardID)
	if err != nil {
		return cluster.JoinLeadership{}, err
	}
	if first.LeaderReplicaID == 0 {
		return cluster.JoinLeadership{}, &NotLeaderError{ShardID: shardID}
	}
	// Raft has no term 0 once a leader is elected: a host that reports a
	// leader in term 0 reports no term at all, and a nonce bound to term 0
	// would survive every re-election. Refuse rather than bind to nothing.
	if first.Term == 0 {
		return cluster.JoinLeadership{}, &cluster.JoinAttestationError{
			ShardID: shardID, ReplicaID: replicaID, Reason: cluster.JoinAttestationUnavailable,
			Err: fmt.Errorf("leader %d is reported in term 0: the host reports no Raft term to bind the join to", first.LeaderReplicaID),
		}
	}
	local, ok := s.localReplicaID(shardID)
	if !ok || local != first.LeaderReplicaID {
		return cluster.JoinLeadership{}, &NotLeaderError{ShardID: shardID, LeaderID: first.LeaderReplicaID}
	}
	again, err := s.readJoinLeadership(shardID)
	if err != nil {
		return cluster.JoinLeadership{}, err
	}
	if again != first {
		return cluster.JoinLeadership{}, &cluster.JoinAttestationError{
			ShardID: shardID, ReplicaID: replicaID, Reason: cluster.JoinAttestationLeadershipChanged,
			Err: fmt.Errorf("leader %d term %d, then leader %d term %d", first.LeaderReplicaID, first.Term, again.LeaderReplicaID, again.Term),
		}
	}
	return first, nil
}

// readJoinLeadership reads shardID's leader and term once; an unknown
// leader reads as leader 0.
func (s *AdminService) readJoinLeadership(shardID uint64) (cluster.JoinLeadership, error) {
	leaderID, known, err := s.host.LeaderID(shardID)
	if err != nil {
		return cluster.JoinLeadership{}, s.translateMembershipError("join-leadership", err)
	}
	if !known {
		leaderID = 0
	}
	_, term, err := s.host.GetShardRaftState(shardID)
	if err != nil {
		return cluster.JoinLeadership{}, s.translateMembershipError("join-leadership", err)
	}
	return cluster.JoinLeadership{LeaderReplicaID: leaderID, Term: term}, nil
}

// localReplicaID is this host's replica ID in shardID, false when the
// shard is not loaded here.
func (s *AdminService) localReplicaID(shardID uint64) (uint64, bool) {
	info := s.host.NodeHostInfo(quicraft.NodeHostInfoOption{SkipLogInfo: true})
	if info == nil {
		return 0, false
	}
	for _, si := range info.ShardInfoList {
		if si.ShardID == shardID {
			return si.ReplicaID, true
		}
	}
	return 0, false
}

// admitJoin asks the gate to admit att under the leadership this node sees
// now, and returns ctx carrying the admission's deadline and that
// leadership, which every membership proposal made for the join checks
// first (checkJoinAdmission).
func (s *AdminService) admitJoin(ctx context.Context, shardID, replicaID uint64, raftAddr, identity string, att *cluster.JoinAttestation) (context.Context, error) {
	lead, err := s.joinLeadership(shardID, replicaID)
	if err != nil {
		return ctx, err
	}
	adm, err := s.joinAttestation.AdmitFor(ctx, shardID, replicaID, raftAddr, identity, lead, att)
	if err != nil {
		return ctx, err
	}
	return context.WithValue(ctx, joinAdmissionKey{}, joinAdmission{gate: s.joinAttestation, adm: adm, lead: lead}), nil
}

type joinAdmissionKey struct{}

type joinAdmission struct {
	gate *cluster.JoinAttestationGate
	adm  cluster.JoinAdmission
	lead cluster.JoinLeadership
}

// expired refuses (reason stale) once the admission's deadline has passed.
func (a joinAdmission) expired(shardID, replicaID uint64) error {
	if !a.gate.Expired(a.adm) {
		return nil
	}
	return &cluster.JoinAttestationError{
		ShardID: shardID, ReplicaID: replicaID, Reason: cluster.JoinAttestationStale,
		Err: fmt.Errorf("the admission's deadline %s passed before the membership proposal", a.adm.Deadline.UTC().Format(time.RFC3339Nano)),
	}
}

// joinProposalContext bounds ctx by the deadline of the join admission
// admitted carries, so a proposal for an attested join cannot outlive the
// evidence that admitted it; a ctx with no admission is returned as is. The
// caller calls the CancelFunc once the proposal's result is in.
func joinProposalContext(admitted, ctx context.Context) (context.Context, context.CancelFunc) {
	a, ok := admitted.Value(joinAdmissionKey{}).(joinAdmission)
	if !ok {
		return ctx, func() {}
	}
	return context.WithDeadline(ctx, a.adm.Deadline)
}

// checkJoinAdmission refuses a membership proposal for an admitted join
// whose deadline has passed (reason stale): the admission is a freshness
// proof, and a join that waited out an election or a slow leader past it is
// proposed under a fresh attestation or not at all. It also refuses one made
// once this host no longer leads the shard in the term the join was admitted
// under (reason leadership-changed): the nonce was redeemed against that
// leadership, and a proposal under another one is not bound to it. A ctx that
// carries no admission is not a gated join and passes.
func (s *AdminService) checkJoinAdmission(ctx context.Context, shardID, replicaID uint64) error {
	a, ok := ctx.Value(joinAdmissionKey{}).(joinAdmission)
	if !ok {
		return nil
	}
	if err := a.expired(shardID, replicaID); err != nil {
		return err
	}
	now, err := s.joinLeadership(shardID, replicaID)
	if err == nil && now == a.lead {
		// The leadership reads take time of their own (a slow host, a
		// contended lock): sample the clock again, so a proposal never
		// starts past the admission's deadline.
		return a.expired(shardID, replicaID)
	}
	var jae *cluster.JoinAttestationError
	if errors.As(err, &jae) && jae.Reason == cluster.JoinAttestationLeadershipChanged {
		return err
	}
	if err == nil {
		err = fmt.Errorf("admitted under leader %d term %d, proposing under leader %d term %d",
			a.lead.LeaderReplicaID, a.lead.Term, now.LeaderReplicaID, now.Term)
	}
	return &cluster.JoinAttestationError{
		ShardID: shardID, ReplicaID: replicaID, Reason: cluster.JoinAttestationLeadershipChanged, Err: err,
	}
}

// AddMemberAttested adds replicaID to shardID as AddMember does, once the
// gate admits att. Without a gate no attestation can be checked, so the join
// is refused as unavailable rather than admitted unchecked.
func (s *AdminService) AddMemberAttested(ctx context.Context, shardID, replicaID uint64, raftAddr, identity string, att *cluster.JoinAttestation) error {
	if s.joinAttestation == nil {
		return &cluster.JoinAttestationError{ShardID: shardID, ReplicaID: replicaID, Reason: cluster.JoinAttestationUnavailable}
	}
	ctx, err := s.admitJoin(ctx, shardID, replicaID, raftAddr, identity, att)
	if err != nil {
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
