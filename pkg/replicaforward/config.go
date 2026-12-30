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

package replicaforward

import (
	"crypto/x509"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// DefaultTimeout bounds one forward, connection included, when Config sets
// none: the cluster.replica_forwarding_timeout default.
const DefaultTimeout = 10 * time.Second

// Config is one listener's replica forwarding. Each transport takes it
// through its WithReplicaForwarding option; a listener without one never
// forwards, and answers the refusal.
type Config struct {
	// Locator resolves the targets.
	Locator *Locator

	// RootCAs verifies a target's listener certificate: the cluster CA, and
	// on a node with operator-supplied TLS the operator's peer CA. The node
	// presents its own listener certificate as its client certificate.
	RootCAs *x509.CertPool

	// Timeout bounds one forward, connection included. Zero is
	// DefaultTimeout.
	Timeout time.Duration
}

// ForwardTimeout returns the bound on one forward.
func (c Config) ForwardTimeout() time.Duration {
	if c.Timeout <= 0 {
		return DefaultTimeout
	}
	return c.Timeout
}

// ConnectTimeout returns the bound on reaching one target: half the
// forward's, so a target that never answers leaves time for the one retry.
// A target whose connection fails within it is reconnected to (Reconnect)
// until it passes.
func (c Config) ConnectTimeout() time.Duration {
	return c.ForwardTimeout() / 2
}

// LeaderForwardTimeout returns the bound on one forward of an admin write
// to the shard's leader. The leader may hold a membership change (a
// database scale) for up to service.MembershipLeaderWait while the
// dedicated shard elects before it answers, so the forward allows that
// wait on top of ForwardTimeout: with ForwardTimeout alone the forwarding
// node gave up first and relayed a transport failure, not the leader's
// retryable answer. The lookup of the leader's member record has no
// election wait and stays bounded by ForwardTimeout.
func (c Config) LeaderForwardTimeout() time.Duration {
	return c.ForwardTimeout() + service.MembershipLeaderWait
}
