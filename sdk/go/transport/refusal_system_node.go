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

package transport

import "strconv"

// Structured-refusal reasons of the system shard's voters. Every transport
// carries the reason and its metadata, and a client rebuilds the typed error
// below from them, so errors.As matches the same refusal on every transport.
const (
	// ReasonNotSystemNode: the node gets no vote in the system shard
	// (NotSystemNodeError).
	ReasonNotSystemNode = "NOT_SYSTEM_NODE"
	// ReasonSystemNodeMember: a member's system-node record is not withdrawn
	// (SystemNodeMemberError).
	ReasonSystemNodeMember = "SYSTEM_NODE_MEMBER"
)

// Metadata keys of the system-node refusals.
const (
	systemNodeMDShard   = "shard_id"
	systemNodeMDReplica = "replica_id"
)

// NotSystemNodeError is a vote in the system shard refused because the join
// ledger does not record the replica's node as one of the system tenant's
// own. The node is admitted without a vote by ObserverMemberAdder.
type NotSystemNodeError struct {
	ShardID   uint64
	ReplicaID uint64
}

func (e *NotSystemNodeError) Error() string {
	return "replica " + strconv.FormatUint(e.ReplicaID, 10) + " gets no vote in system shard " +
		strconv.FormatUint(e.ShardID, 10) + ": its node is not recorded as a system node; " +
		"member add-observer admits it without a vote"
}

// Metadata is the refusal's wire metadata.
func (e *NotSystemNodeError) Metadata() map[string]string {
	return systemNodeMetadata(e.ShardID, e.ReplicaID)
}

// SystemNodeMemberError is a withdrawal of the system-node record refused
// because the node is a member of the system shard.
type SystemNodeMemberError struct {
	ShardID   uint64
	ReplicaID uint64
}

func (e *SystemNodeMemberError) Error() string {
	return "replica " + strconv.FormatUint(e.ReplicaID, 10) + " is a member of system shard " +
		strconv.FormatUint(e.ShardID, 10) + ", and its system-node record is not withdrawn from a member; " +
		"remove it with member remove"
}

// Metadata is the refusal's wire metadata.
func (e *SystemNodeMemberError) Metadata() map[string]string {
	return systemNodeMetadata(e.ShardID, e.ReplicaID)
}

// systemNodeMetadata names the shard and the replica of a refusal.
func systemNodeMetadata(shardID, replicaID uint64) map[string]string {
	return map[string]string{
		systemNodeMDShard:   strconv.FormatUint(shardID, 10),
		systemNodeMDReplica: strconv.FormatUint(replicaID, 10),
	}
}
