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

// Package discovery provides peer discovery methods for QuicRaft cluster
// formation. Multiple discovery strategies are supported: static configuration,
// UDP multicast with HMAC authentication, and DNS SRV record lookup.
// The Manager orchestrates multiple methods with retry logic.
package discovery

import (
	"context"
	"time"
)

// Peer represents a discovered Raft peer.
type Peer struct {
	// NodeID is the unique identifier for this peer.
	NodeID uint64

	// Address is the network address of this peer (host:port).
	Address string
}

// Config holds common discovery configuration.
type Config struct {
	// DeploymentID isolates discovery to a specific cluster deployment.
	DeploymentID uint64

	// SharedSecret is the optional HMAC-SHA256 key for authenticating
	// cluster membership. When set, all discovery methods can use it
	// to verify that peers belong to the same cluster.
	SharedSecret []byte
}

// Method is the interface that all discovery implementations must satisfy.
type Method interface {
	// Discover returns a list of discovered peers. The provided context
	// allows the caller to cancel or set a deadline on the discovery
	// operation. Implementations that perform I/O (DNS lookups, HTTP
	// requests, multicast listening) should respect context cancellation.
	// Simple implementations (e.g., static) may accept and ignore the
	// context.
	Discover(ctx context.Context) ([]Peer, error)

	// Name returns the human-readable name of this discovery method.
	Name() string

	// Stop releases resources held by the discovery method.
	Stop() error
}

// ManagerConfig configures the discovery manager.
type ManagerConfig struct {
	// Methods is the ordered list of discovery methods to try.
	// The manager tries them in order and returns the first successful result.
	Methods []Method

	// RetryInterval is the time between discovery retries.
	RetryInterval time.Duration

	// MaxRetries is the maximum number of retry attempts. 0 means no retry.
	MaxRetries int
}
