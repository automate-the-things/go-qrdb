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

package memberidentity

import (
	"errors"
	"strconv"
)

// The refusals the Raft engine has for a number or an identity, with its
// texts. pkg/service adds the engine's own errors to them, so its callers match
// quicraft.ErrNodeRemoved, quicraft.ErrRemovedMemberIdentity and
// quicraft.ErrZeroReplicaID.
var (
	// ErrReplicaRemoved refuses a replica number the shard has removed.
	ErrReplicaRemoved = errors.New("raft: node was previously removed")
	// ErrIdentityRemoved refuses an identity the shard has removed.
	ErrIdentityRemoved = errors.New("raft: node identity belongs to a replica this shard has removed")
	// ErrZeroReplicaID refuses the replica number 0, which names no replica.
	ErrZeroReplicaID = errors.New("raft: replica ID must be non-zero")
)

// The texts below begin with "cluster:" because these are the errors
// administrators know as pkg/cluster's, on every transport.

// ParseError is returned when a member-identity specification is not
// "replicaID=identity" with a non-zero replica ID, or names a replica a second
// time.
type ParseError struct {
	// Input is the malformed specification.
	Input string
}

// Error returns a human-readable description of the parse failure.
func (e *ParseError) Error() string {
	return "cluster: invalid member identity " + strconv.Quote(e.Input) +
		", expected a unique replicaID=spki:<sha256-hex> with a non-zero replica ID"
}

// FormatError is returned when an identity is not the
// "spki:<64 lower-case hex digits>" form go-quicraft produces.
type FormatError struct {
	// Identity is the rejected value.
	Identity string
}

// Error returns a human-readable description of the format failure.
func (e *FormatError) Error() string {
	return "cluster: member identity " + strconv.Quote(e.Identity) +
		" is not of the form spki:<64 lower-case hex digits>"
}

// AddressMismatchError is returned when an add or a join names a replica ID,
// or an identity, that the cluster already has at a different address.
type AddressMismatchError struct {
	ShardID   uint64
	ReplicaID uint64
	Committed string
	Address   string
}

// Error returns a human-readable description.
func (e *AddressMismatchError) Error() string {
	return "cluster: replica " + strconv.FormatUint(e.ReplicaID, 10) + " of shard " + strconv.FormatUint(e.ShardID, 10) +
		" is committed at " + e.Committed + ", not " + e.Address
}

// ConflictError is returned when a supplied identity contradicts the identity
// the cluster already has for the replica (or its host). Committing it would
// bind a second keypair to one member.
type ConflictError struct {
	ShardID   uint64
	ReplicaID uint64
	Committed string
	Override  string
}

// Error returns a human-readable description.
func (e *ConflictError) Error() string {
	return "cluster: identity " + e.Override + " for replica " + strconv.FormatUint(e.ReplicaID, 10) +
		" of shard " + strconv.FormatUint(e.ShardID, 10) +
		" contradicts the committed identity " + e.Committed
}
