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

package lease

// Lease represents a distributed time-to-live lease that can be attached
// to keys. When a lease expires, all attached keys are deleted.
type Lease struct {
	// ID is the unique lease identifier.
	ID int64

	// TTL is the advisory time-to-live in seconds.
	TTL int64

	// GrantedTTL is the initial TTL granted when the lease was created.
	GrantedTTL int64

	// RemainingTTL is the current remaining TTL in seconds.
	RemainingTTL int64

	// Keys lists the keys currently attached to this lease.
	Keys [][]byte
}

// LeaseTimeToLiveQuery queries the state of a lease by its ID.
type LeaseTimeToLiveQuery struct {
	ID int64
}

// LeaseKeepAliveQuery renews a lease in the memory of the replica that answers
// it, which must be the Raft leader. It travels as a linearizable read, not a
// proposal: the read confirms leadership with a heartbeat quorum and writes
// nothing to the log. A replica that is not the lease primary answers with
// *NotPrimaryError, and a lease whose checkpoint the renewal would change
// with *CheckpointedError (see Lessor.RenewLocal).
type LeaseKeepAliveQuery struct {
	ID int64
}

// LeaseCheckpointNowQuery asks the leader's lessor to checkpoint every live
// lease at once (see Lessor.RequestCheckpoint). It travels as a local read of
// the replica that answers it and is answered with a <-chan error that
// receives the outcome once the checkpoint has been applied, or with
// *NotPrimaryError on a replica that is not the lease primary.
type LeaseCheckpointNowQuery struct{}

// LeasesQuery queries all active leases.
type LeasesQuery struct{}
