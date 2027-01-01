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
	"errors"
	"maps"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterenroll"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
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
	// *UnknownReplicaError when no standing admission has that number, and
	// *feature.NotActiveError for systemNode true while a member of the cluster
	// may not know the mark (featuregate.SystemNodeRecord). The record is not
	// withdrawn from a member of the system shard, nor while it is being added
	// to it: that is *SystemNodeMemberError.
	SetSystemNode(ctx context.Context, replicaID uint64, systemNode bool) error
}

var _ SystemNodeSetter = (*AdminService)(nil)

// systemNodeAuthorizer decides who may say that a node is the system tenant's.
type systemNodeAuthorizer interface {
	ProvisioningAuthorizer

	// AuthorizeTenant is the whole authorization a request for perm gets at
	// its entry, and so the one for a permission its entry did not ask for:
	// AuthorizeTenantTarget leaves out what the entry has checked already, the
	// attestation of the calling peer among it.
	AuthorizeTenant(ctx context.Context, tenantID string, perm permission.Permission) error
}

// systemNodeControls is who may say that a node is the system tenant's, and
// where the act is recorded.
type systemNodeControls struct {
	authorizer systemNodeAuthorizer
	trail      audit.AuditLogger
	policy     audit.FailurePolicy
}

// BindSystemNodeControls gives admin the authorizer that decides who may
// record a node as the system tenant's, and the audit trail that records the
// act under policy. The authorizer of a node without authentication admits
// every caller, as that node does for every other verb. A node that keeps no
// audit trail, as an embedded one may, passes nil and has the act recorded in
// its process log. Until it is called every such act is refused. An admin that
// is no *AdminService is left as it is. It is a function and no method for the
// reason BindMemberLedger is.
func BindSystemNodeControls(admin AdminServicer, authorizer systemNodeAuthorizer, trail audit.AuditLogger, policy audit.FailurePolicy) {
	if trail == nil {
		trail = audit.NewSlogSink()
	}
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
	return s.sayingSystemNode(ctx, actionSetSystemNode, systemNode, map[string]any{
		"replica_id": replicaID,
	}, func(attrs map[string]any) error {
		if err := refuseStandalone(s.host, "SetSystemNode"); err != nil {
			return err
		}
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
//
// An act that sets the mark is refused with *feature.NotActiveError until every
// member of the cluster knows it: one that does not would sign, approve or
// renew the node's record without it. A withdrawal needs no such check.
func (s *AdminService) sayingSystemNode(ctx context.Context, action string, systemNode bool, attrs map[string]any, act func(attrs map[string]any) error) error {
	controls := s.systemNode.Load()
	if controls == nil || controls.authorizer == nil {
		return &systemNodeUnboundError{}
	}
	// The verb's own entry has asked for admin:system_node already. A token and
	// an approval have entered on cluster:join_token.
	authorize := controls.authorizer.AuthorizeTenant
	if action == actionSetSystemNode {
		authorize = controls.authorizer.AuthorizeTenantTarget
	}
	if err := authorize(ctx, tenantid.System, permission.AdminSystemNode); err != nil {
		return err
	}
	if gated, ok := s.host.(FeatureGatedHost); ok && systemNode && !gated.FeatureEnabled(shard.ShardKV, featuregate.SystemNodeRecord) {
		return &feature.NotActiveError{Feature: featuregate.SystemNodeRecord, ShardID: shard.ShardKV}
	}
	attrs["system_node"] = systemNode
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
	actx, cancel := context.WithTimeout(context.WithoutCancel(ctx), systemNodeAuditSettleTimeout)
	defer cancel()
	audit.EmitBestEffort(actx, controls.trail, systemNodeAuditComponent, event(systemNodeOutcome(err)))
	return err
}

// systemNodeOutcome is what the trail says of an act that returned err: the
// node was recorded, it was not, or nobody knows. Only a failed write of the
// record leaves it unknown, and only when its error does not prove that
// nothing was written.
func systemNodeOutcome(err error) string {
	if err == nil {
		return audit.OutcomeSuccess
	}
	var (
		op       string
		ledger   *clusterenroll.JoinTokenStoreError
		approval *clusterenroll.PendingJoinStoreError
	)
	switch {
	case errors.Is(err, kvstore.ErrNotApplied):
	case errors.As(err, &ledger):
		op = ledger.Op
	case errors.As(err, &approval):
		op = approval.Op
	}
	if op == "putifabsent" || op == "compareandswap" {
		return audit.OutcomeFailure + ":outcome-unknown"
	}
	return audit.OutcomeFailure + ":not-recorded"
}
