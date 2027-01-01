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

package service

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterenroll"
)

// PendingJoinRequest is the operator-facing view of a queued, tokenless
// member-side CSR join request. See clusterenroll.PendingJoinRequest.
type PendingJoinRequest = clusterenroll.PendingJoinRequest

// JoinRequestReviewer lists, approves and rejects CSRs a joiner queued
// through the member-side CSR approval path (req.Token == ""; see
// pkg/clusterenroll's pending_join.go). It is a distinct interface from
// AdminServicer, not methods added to it, for the identical reason
// ClusterJoinTokenMinter and MemberPromoter are distinct interfaces (see
// admin_join_token.go): every transport binding that wants to expose it
// type-asserts for this interface (adminSvc.(JoinRequestReviewer)) rather
// than every AdminServicer implementation -- including every test double
// across this repo -- needing to grow three methods most of them have no
// store to serve. AdminService implements it once member-side CSR join is
// configured (WithClusterJoinTokenStore / SetClusterJoinTokenStore) --
// Approve and Reject need no cakey.Provider of their own: deciding who may
// be admitted is a store-only operation, and the actual signing happens the
// next time the joiner's own retry reaches HandleJoinRequest on the join
// listener, exactly as it does for a minted token.
//
// cluster:join_token (ScopeCross, platform-only) gates every method here on
// every transport that wires this interface: reviewing a tokenless CSR is
// the same whole-cluster admission decision minting a token already is, not
// a narrower one.
type JoinRequestReviewer interface {
	// ListPendingJoinRequests returns every request awaiting a decision.
	ListPendingJoinRequests(ctx context.Context) ([]*PendingJoinRequest, error)

	// ApproveJoinRequest binds id's queued CSR to
	// spiffe://<trust domain>/node/<nodeID> -- the identity the eventual
	// leaf carries, an operator choice, never the joiner's self-reported
	// one. systemNode records the node as the system tenant's, which needs
	// admin:system_node besides. See clusterenroll.ApproveJoinRequest.
	ApproveJoinRequest(ctx context.Context, id, nodeID string, systemNode bool) error

	// RejectJoinRequest records a terminal refusal of id's queued CSR.
	RejectJoinRequest(ctx context.Context, id, reason string) error
}

// ClusterJoinRequestReviewUnsupportedError is returned by a transport
// binding when its configured AdminServicer does not implement
// JoinRequestReviewer, for a join-request review call, or
// ObserverMemberAdder, for an add-observer call. The real AdminService always
// implements both; this is reached only by a test double or an alternate
// AdminServicer implementation that has not grown the methods.
type ClusterJoinRequestReviewUnsupportedError struct{}

// Error returns a human-readable description.
func (e *ClusterJoinRequestReviewUnsupportedError) Error() string {
	return "service: this admin service does not support reviewing join requests or adding an observer"
}

// approverIdentity reports the deciding operator's identity for the audit
// trail ApproveJoinRequest/RejectJoinRequest records, or "" when ctx carries
// none (e.g. the embedded transport, which authenticates no caller of its
// own -- see docs/embedding.md).
func approverIdentity(ctx context.Context) string {
	if id := auth.IdentityFromContext(ctx); id != nil {
		return id.Subject
	}
	return ""
}

// ListPendingJoinRequests implements JoinRequestReviewer.
func (s *AdminService) ListPendingJoinRequests(ctx context.Context) ([]*PendingJoinRequest, error) {
	if err := refuseStandalone(s.host, "ListPendingJoinRequests"); err != nil {
		return nil, err
	}
	store, _ := s.clusterJoinStoreAndDomain()
	if store == nil {
		// Member-side join is off (or no cluster CA yet): this node holds no
		// join requests, so there is nothing pending to list.
		return []*PendingJoinRequest{}, nil
	}
	return clusterenroll.ListPendingJoinRequests(ctx, store)
}

// ApproveJoinRequest implements JoinRequestReviewer. With a join-attestation
// gate set (WithJoinAttestation) it is refused with
// *JoinAttestationRequiredError: an approval enrols the node on the
// operator's word alone, so it would admit the node around the gate.
func (s *AdminService) ApproveJoinRequest(ctx context.Context, id, nodeID string, systemNode bool) error {
	if systemNode {
		return s.sayingSystemNode(ctx, actionApproveSystemNode, map[string]any{
			"node": nodeID, "request_id": id, "system_node": true,
		}, func(map[string]any) error { return s.approveJoinRequest(ctx, id, nodeID, true) })
	}
	return s.approveJoinRequest(ctx, id, nodeID, false)
}

func (s *AdminService) approveJoinRequest(ctx context.Context, id, nodeID string, systemNode bool) error {
	if s.joinAttestation != nil {
		return &JoinAttestationRequiredError{Op: "approve-join-request"}
	}
	if err := refuseStandalone(s.host, "ApproveJoinRequest"); err != nil {
		return err
	}
	store, trustDomain := s.clusterJoinStoreAndDomain()
	if store == nil || trustDomain == "" {
		return &ClusterJoinTokenNotConfiguredError{}
	}
	_, err := clusterenroll.ApproveJoinRequest(ctx, store, trustDomain, id, nodeID, approverIdentity(ctx), systemNode)
	return err
}

// RejectJoinRequest implements JoinRequestReviewer.
func (s *AdminService) RejectJoinRequest(ctx context.Context, id, reason string) error {
	if err := refuseStandalone(s.host, "RejectJoinRequest"); err != nil {
		return err
	}
	store, _ := s.clusterJoinStoreAndDomain()
	if store == nil {
		return &ClusterJoinTokenNotConfiguredError{}
	}
	_, err := clusterenroll.RejectJoinRequest(ctx, store, id, reason, approverIdentity(ctx))
	return err
}

var _ JoinRequestReviewer = (*AdminService)(nil)

// ObserverMemberAdder adds a replica to a shard as a non-voting observer
// rather than a voter. It is a distinct interface from AdminServicer for
// the identical reason JoinRequestReviewer is -- see that type's own doc
// comment. AdminService implements it unconditionally (see
// AdminService.AddObserverMember in service.go); admin:add_member
// (ScopeCross) gates it on every transport that wires this interface, the
// same reconfiguration permission AddMember, RemoveMember and PromoteMember
// already require.
type ObserverMemberAdder interface {
	// AddObserverMember adds replicaID to shardID as an observer. See
	// MemberPromoter.PromoteMember for turning it into a voter later.
	AddObserverMember(ctx context.Context, shardID, replicaID uint64, raftAddr, identity string) error
}

var _ ObserverMemberAdder = (*AdminService)(nil)
