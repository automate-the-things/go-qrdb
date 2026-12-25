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
	"strconv"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
)

// ShardStatsError is returned when querying shard statistics fails.
type ShardStatsError struct {
	ShardID uint64
	Err     error
}

// Error returns a human-readable description of the shard stats failure.
func (e *ShardStatsError) Error() string {
	return "service: get shard stats " + strconv.FormatUint(e.ShardID, 10) + " failed: " + e.Err.Error()
}

// Unwrap returns the underlying error for use with errors.Is and errors.As.
func (e *ShardStatsError) Unwrap() error {
	return e.Err
}

// RebalancePlanError is returned when generating a rebalance plan fails.
type RebalancePlanError struct {
	Err error
}

// Error returns a human-readable description of the rebalance plan failure.
func (e *RebalancePlanError) Error() string {
	return "service: create rebalance plan failed: " + e.Err.Error()
}

// Unwrap returns the underlying error for use with errors.Is and errors.As.
func (e *RebalancePlanError) Unwrap() error {
	return e.Err
}

// RebalanceExecuteError is returned when executing a rebalance plan fails.
type RebalanceExecuteError struct {
	Err error
}

// Error returns a human-readable description of the rebalance execution failure.
func (e *RebalanceExecuteError) Error() string {
	return "service: execute rebalance failed: " + e.Err.Error()
}

// Unwrap returns the underlying error for use with errors.Is and errors.As.
func (e *RebalanceExecuteError) Unwrap() error {
	return e.Err
}

// RebalancePlacementReadError is returned when ExecuteRebalance cannot read
// the placement records before executing a plan. Those records are what tells
// a dedicated tenant shard, which needs the tenant-aware MOVE, from a generic
// one, so the plan is refused as a whole rather than executed against a guess.
// Nothing was changed; the plan can be resubmitted.
type RebalancePlacementReadError struct {
	Err error
}

// Error returns a human-readable description of the placement read failure.
func (e *RebalancePlacementReadError) Error() string {
	return "service: execute rebalance: read placements failed: " + e.Err.Error()
}

// Unwrap returns the underlying error for use with errors.Is and errors.As.
func (e *RebalancePlacementReadError) Unwrap() error {
	return e.Err
}

// RebalanceMoveError is returned when a single shard move fails during
// ExecuteRebalance. It carries the shard, the tenant whose dedicated group was
// being moved (empty for a shared shard), the name of the step that failed,
// and the underlying cause.
type RebalanceMoveError struct {
	// ShardID is the Raft shard that was being moved.
	ShardID uint64

	// TenantID is the tenant whose dedicated Raft group was being moved. It is
	// empty for a shared shard.
	TenantID string

	// Step names the move phase that failed. Both kinds of move use
	// "leader-routing", "wait-leader", "find-source", "add-observer" and
	// "remove-node". A dedicated group's move adds "dropping", "volume-move",
	// "add-placement" and "remove-placement"; a shared shard's adds
	// "leader-transfer", "catch-up" and "promote".
	Step string

	// Err is the underlying error that caused the step to fail.
	Err error
}

// Error returns a human-readable description of the MOVE failure.
func (e *RebalanceMoveError) Error() string {
	tenant := ""
	if e.TenantID != "" {
		tenant = " tenant " + e.TenantID
	}
	return "service: rebalance move shard " + strconv.FormatUint(e.ShardID, 10) +
		tenant + " failed at " + e.Step + ": " + e.Err.Error()
}

// Unwrap returns the underlying error for use with errors.Is and errors.As.
func (e *RebalanceMoveError) Unwrap() error { return e.Err }

// HomeGroupMoveError is the rebalancer's refusal to move a replica of a
// tenant's home group. The home group spans the cluster -- a joining node
// receives the home placement from the reconciler -- so a rebalance never
// needs to move it, and moving its source replica without the tenant's
// database replicas would strand them outside the serving set.
// CreateRebalancePlan lists it as a skipped move; moveTenantGroupShard
// refuses a hand-built plan with it before any mutation.
type HomeGroupMoveError struct {
	// TenantID owns the home group.
	TenantID string

	// ShardID is the home group's Raft shard.
	ShardID uint64
}

// Error implements error.
func (e *HomeGroupMoveError) Error() string {
	return "rebalance: tenant " + e.TenantID + " home group shard " +
		strconv.FormatUint(e.ShardID, 10) + " is not moved; it spans the cluster"
}

// sourceReplicaNotFoundError is returned when the FromNode address in a
// RebalanceMovePlan names no replica the move could take away: no Replica in
// the Placement entry of a dedicated-tenant shard, or no voter in the committed
// membership of a shared one. The plan must name a node that currently hosts
// the shard.
type sourceReplicaNotFoundError struct {
	ShardID  uint64
	FromNode string
}

// Error returns a human-readable description.
func (e *sourceReplicaNotFoundError) Error() string {
	return "rebalance: source replica not found for shard " +
		strconv.FormatUint(e.ShardID, 10) + " node " + e.FromNode
}

// RebalanceSystemShardMoveError is returned (and logged) for a planned move of
// the system shard, which ExecuteRebalance refuses. Every host of a cluster is
// a member of the system shard — its membership is where each host's identity
// is committed — so a destination the cluster can vouch for already hosts a
// replica of it, and adding a second one on that host is not a move. A
// destination that is not a member is a brand-new node, whose identity no
// committed membership holds: it joins through AddMember with an
// operator-supplied identity, never through a rebalance.
type RebalanceSystemShardMoveError struct {
	ShardID uint64
	ToNode  string
}

// Error returns a human-readable description.
func (e *RebalanceSystemShardMoveError) Error() string {
	return "service: rebalance refuses to move system shard " + strconv.FormatUint(e.ShardID, 10) +
		" to " + e.ToNode + ": every cluster host already hosts it; a new host joins through AddMember with its identity"
}

// RebalanceTargetHostsReplicaError is returned (and logged) for a planned move
// whose destination already hosts a replica of the shard: a host holds at
// most one replica of a shard, so the add would bind a second replica ID to
// the same host and identity.
type RebalanceTargetHostsReplicaError struct {
	ShardID uint64
	ToNode  string
}

// Error returns a human-readable description.
func (e *RebalanceTargetHostsReplicaError) Error() string {
	return "service: rebalance refuses to add shard " + strconv.FormatUint(e.ShardID, 10) +
		" to " + e.ToNode + ": it already hosts a replica of that shard"
}

// InvalidTargetBalanceError is returned by CreateRebalancePlan for a target
// balance that is not a percentage from 0 to 100.
type InvalidTargetBalanceError struct {
	TargetBalance float64
}

// Error returns a human-readable description.
func (e *InvalidTargetBalanceError) Error() string {
	return "service: rebalance target balance " + strconv.FormatFloat(e.TargetBalance, 'g', -1, 64) +
		" is not a percentage from 0 to 100"
}

// RebalanceSoleReplicaError is returned (and logged) for a planned move of a
// shared shard whose source is its only voter. That voter is the leader, and a
// leader that removes itself can strand the one replica left behind, so the
// shard needs a second voter before its first can move.
type RebalanceSoleReplicaError struct {
	ShardID  uint64
	FromNode string
}

// Error returns a human-readable description.
func (e *RebalanceSoleReplicaError) Error() string {
	return "service: rebalance refuses to move shard " + strconv.FormatUint(e.ShardID, 10) +
		" off " + e.FromNode + ": it is the shard's only voter; add a second replica first"
}

// RebalanceCatchUpError is returned when the replica a shared shard's move
// added did not catch up with the leader in time. The source replica is still
// a voter.
type RebalanceCatchUpError struct {
	ShardID   uint64
	ReplicaID uint64
	ToNode    string
	Waited    time.Duration
}

// Error returns a human-readable description.
func (e *RebalanceCatchUpError) Error() string {
	return "service: rebalance: replica " + strconv.FormatUint(e.ReplicaID, 10) + " of shard " +
		strconv.FormatUint(e.ShardID, 10) + " on " + e.ToNode + " did not catch up within " +
		e.Waited.String() + "; check that the replica is started on that node"
}

// moveMembershipChangedError is returned when a shared shard's membership no
// longer holds a replica in the role the move left it in: something else
// changed the membership while the move ran.
type moveMembershipChangedError struct {
	ShardID   uint64
	ReplicaID uint64
	Node      string
	Role      quicraft.ReplicaRole
}

// Error returns a human-readable description.
func (e *moveMembershipChangedError) Error() string {
	return "rebalance: membership of shard " + strconv.FormatUint(e.ShardID, 10) +
		" changed during the move: replica " + strconv.FormatUint(e.ReplicaID, 10) + " on " + e.Node +
		" is no longer its " + string(e.Role)
}
