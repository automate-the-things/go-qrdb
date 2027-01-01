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
	"maps"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

const (
	// actionSetSystemNode, actionMintSystemNodeToken and
	// actionApproveSystemNode are the acts that record a node as the system
	// tenant's: said of an admitted node, on a join token, on an approval.
	actionSetSystemNode       = "cluster.system_node.set"
	actionMintSystemNodeToken = "cluster.system_node.join_token"
	actionApproveSystemNode   = "cluster.system_node.join_approval"

	// systemNodeAuditComponent labels a record of these acts that could not be
	// written, on qrdb_audit_write_failures_total{component=...}.
	systemNodeAuditComponent = "system_node"

	// systemNodeAuditSettleTimeout bounds the write of the outcome record,
	// which is made after the act and so does not ride on the request's budget.
	systemNodeAuditSettleTimeout = 5 * time.Second
)

// SystemNodeSetter records whether an admitted node is the system tenant's. It
// is a distinct interface from AdminServicer for the reason
// ClusterJoinTokenMinter is.
//
// admin:system_node (pkg/permission, ScopeCross) gates it: only a principal of
// the system tenant that holds it can call it, on every transport.
type SystemNodeSetter interface {
	// SetSystemNode records in the join ledger whether the node admitted as
	// replicaID of the system shard is the system tenant's. It returns
	// *UnknownReplicaError when no standing admission has that number. The
	// record is not withdrawn from a member of the system shard, nor while it
	// is being added to it: that is *SystemNodeMemberError.
	SetSystemNode(ctx context.Context, replicaID uint64, systemNode bool) error
}

var _ SystemNodeSetter = (*AdminService)(nil)

// systemNodeControls is who may say that a node is the system tenant's, and
// where the act is recorded.
type systemNodeControls struct {
	authorizer ProvisioningAuthorizer
	trail      audit.AuditLogger
	policy     audit.FailurePolicy
}

// BindSystemNodeControls gives admin the authorizer that decides who may
// record a node as the system tenant's, and the audit trail that records the
// act under policy. A nil *middleware.AuthMiddleware admits every caller, as
// it does everywhere on a node without authentication; a nil trail records
// nothing. Until it is called every such act is refused. An admin that is no
// *AdminService is left as it is. It is a function and no method for the
// reason BindMemberLedger is.
func BindSystemNodeControls(admin AdminServicer, authorizer ProvisioningAuthorizer, trail audit.AuditLogger, policy audit.FailurePolicy) {
	if s, ok := admin.(*AdminService); ok && s != nil {
		s.systemNode.Store(&systemNodeControls{authorizer: authorizer, trail: trail, policy: policy})
	}
}

// systemNodeUnboundError refuses to record a node as the system tenant's on a
// service that has nothing to decide who may.
type systemNodeUnboundError struct{}

// Error returns a human-readable description.
func (e *systemNodeUnboundError) Error() string {
	return "service: this admin service has no authorizer for " + string(permission.AdminSystemNode)
}

// SetSystemNode implements SystemNodeSetter.
func (s *AdminService) SetSystemNode(ctx context.Context, replicaID uint64, systemNode bool) error {
	return s.sayingSystemNode(ctx, actionSetSystemNode, map[string]any{
		"replica_id": replicaID, "system_node": systemNode,
	}, func(attrs map[string]any) error {
		ledger := s.memberLedger.Load()
		if ledger == nil {
			return &ClusterJoinTokenNotConfiguredError{}
		}
		if !systemNode {
			// The adds that give a vote run on the leader, so only there
			// does the withdrawal see one under way.
			if err := s.awaitAddLeader(ctx, "set-system-node", shard.ShardKV); err != nil {
				return err
			}
			s.systemVotes.mu.Lock()
			defer s.systemVotes.mu.Unlock()
			if s.systemVotes.underWay[replicaID] > 0 {
				return &SystemNodeMemberError{ShardID: shard.ShardKV, ReplicaID: replicaID}
			}
		}
		members, err := s.host.SyncGetShardMembership(ctx, shard.ShardKV)
		if err != nil {
			return &MembershipError{Op: "set-system-node", Err: err}
		}
		if !systemNode && membershipHolds(members, replicaID) {
			return &SystemNodeMemberError{ShardID: shard.ShardKV, ReplicaID: replicaID}
		}
		nodeURI, recorded, err := ledger.SetSystemNode(ctx, replicaID, systemNode, cluster.MembersOf(members))
		if err != nil {
			return err
		}
		if !recorded {
			return &UnknownReplicaError{ShardID: shard.ShardKV, ReplicaID: replicaID}
		}
		attrs["node"] = nodeURI
		return nil
	})
}

// sayingSystemNode runs act, which says of a node whether it is the system
// tenant's, for a caller that holds admin:system_node in the system tenant,
// and audits it: what is about to happen, under the failure policy, and then
// its outcome. act may add to attrs what it learned about the node.
func (s *AdminService) sayingSystemNode(ctx context.Context, action string, attrs map[string]any, act func(attrs map[string]any) error) error {
	controls := s.systemNode.Load()
	if controls == nil || controls.authorizer == nil {
		return &systemNodeUnboundError{}
	}
	if err := controls.authorizer.AuthorizeTenantTarget(ctx, tenantid.System, permission.AdminSystemNode); err != nil {
		return err
	}
	if controls.trail == nil {
		return act(attrs)
	}
	event := func(outcome string) audit.AuditEvent {
		ev := audit.AuditEvent{
			TenantID:   tenantid.System,
			Resource:   "cluster",
			Action:     action,
			Outcome:    outcome,
			Attributes: maps.Clone(attrs),
		}
		if id := auth.IdentityFromContext(ctx); id != nil {
			ev.Actor = id.Subject
		}
		return ev
	}
	if err := audit.EmitGated(ctx, controls.trail, systemNodeAuditComponent, controls.policy, event(audit.OutcomePermitted)); err != nil {
		return err
	}
	err := act(attrs)
	outcome := audit.OutcomeSuccess
	if err != nil {
		outcome = audit.OutcomeFailure + ":not-recorded"
	}
	actx, cancel := context.WithTimeout(context.WithoutCancel(ctx), systemNodeAuditSettleTimeout)
	defer cancel()
	audit.EmitBestEffort(actx, controls.trail, systemNodeAuditComponent, event(outcome))
	return err
}
