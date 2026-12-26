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

import "context"

// LeaseService manages distributed time-to-live leases. Keys attached
// to a lease are automatically deleted when the lease expires. Leases
// are replicated through Raft consensus so they survive leader failover.
type LeaseServicer interface {
	// Grant creates a new lease with the specified TTL in seconds.
	// The server may adjust the TTL to fit within configured bounds.
	Grant(ctx context.Context, ttl int64) (*Lease, error)

	// Revoke immediately expires a lease and deletes all attached keys.
	Revoke(ctx context.Context, leaseID int64) error

	// KeepAlive resets the TTL on an existing lease, preventing it
	// from expiring. Returns the refreshed lease with updated TTL.
	KeepAlive(ctx context.Context, leaseID int64) (*Lease, error)

	// TimeToLive returns the current state of a lease including its
	// remaining TTL and attached keys.
	TimeToLive(ctx context.Context, leaseID int64) (*Lease, error)

	// Leases returns all active leases.
	Leases(ctx context.Context) ([]*Lease, error)
}
