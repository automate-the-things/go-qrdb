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

package main

import (
	"context"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// LeaseBinding exposes distributed lease management to the Wails
// frontend. Every method takes the database it is scoped to first, as
// MVCCBinding does; "" and "system" name the connection's default database.
type LeaseBinding struct {
	logger *sdk.ConcreteLogger
	conn   *ConnectionBinding
}

// NewLeaseBinding creates a new LeaseBinding backed by the given
// connection.
func NewLeaseBinding(log *sdk.ConcreteLogger, conn *ConnectionBinding) *LeaseBinding {
	return &LeaseBinding{logger: log, conn: conn}
}

// Grant creates a new lease with the specified TTL in seconds.
func (b *LeaseBinding) Grant(database string, ttl int64) (*transport.LeaseInfo, error) {
	b.logger.Debug("Grant called", "ttl", ttl)
	cl, err := scopedClient(b.conn, database)
	if err != nil {
		b.logger.Error("Grant failed", "error", err)
		return nil, err
	}
	info, err := cl.Lease().LeaseGrant(context.Background(), ttl)
	if err != nil {
		b.logger.Error("Grant failed", "ttl", ttl, "error", err)
		return nil, err
	}
	b.logger.Debug("Grant completed", "leaseID", info.ID)
	return info, nil
}

// Revoke immediately expires a lease and deletes all attached keys.
func (b *LeaseBinding) Revoke(database string, leaseID int64) error {
	b.logger.Debug("Revoke called", "leaseID", leaseID)
	cl, err := scopedClient(b.conn, database)
	if err != nil {
		b.logger.Error("Revoke failed", "error", err)
		return err
	}
	if err := cl.Lease().LeaseRevoke(context.Background(), leaseID); err != nil {
		b.logger.Error("Revoke failed", "leaseID", leaseID, "error", err)
		return err
	}
	b.logger.Debug("Revoke completed", "leaseID", leaseID)
	return nil
}

// KeepAlive resets the TTL on an existing lease.
func (b *LeaseBinding) KeepAlive(database string, leaseID int64) (*transport.LeaseInfo, error) {
	b.logger.Debug("KeepAlive called", "leaseID", leaseID)
	cl, err := scopedClient(b.conn, database)
	if err != nil {
		b.logger.Error("KeepAlive failed", "error", err)
		return nil, err
	}
	info, err := cl.Lease().LeaseKeepAlive(context.Background(), leaseID)
	if err != nil {
		b.logger.Error("KeepAlive failed", "leaseID", leaseID, "error", err)
		return nil, err
	}
	b.logger.Debug("KeepAlive completed", "leaseID", leaseID)
	return info, nil
}

// TimeToLive returns the current state of a lease including its
// remaining TTL and attached keys.
func (b *LeaseBinding) TimeToLive(database string, leaseID int64) (*transport.LeaseInfo, error) {
	b.logger.Debug("TimeToLive called", "leaseID", leaseID)
	cl, err := scopedClient(b.conn, database)
	if err != nil {
		b.logger.Error("TimeToLive failed", "error", err)
		return nil, err
	}
	info, err := cl.Lease().LeaseTimeToLive(context.Background(), leaseID)
	if err != nil {
		b.logger.Error("TimeToLive failed", "leaseID", leaseID, "error", err)
		return nil, err
	}
	b.logger.Debug("TimeToLive completed", "leaseID", leaseID)
	return info, nil
}

// List returns all active leases.
func (b *LeaseBinding) List(database string) ([]*transport.LeaseInfo, error) {
	b.logger.Debug("List called")
	cl, err := scopedClient(b.conn, database)
	if err != nil {
		b.logger.Error("List failed", "error", err)
		return nil, err
	}
	leases, err := cl.Lease().LeaseList(context.Background())
	if err != nil {
		b.logger.Error("List failed", "error", err)
		return nil, err
	}
	b.logger.Debug("List completed", "count", len(leases))
	return leases, nil
}
