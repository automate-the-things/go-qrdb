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

package discovery

import "context"

// StaticConfig configures static peer discovery from a fixed peer list.
type StaticConfig struct {
	// Peers is the fixed list of peers to return on discovery.
	Peers []Peer

	// SharedSecret is the optional HMAC-SHA256 key for authenticating
	// cluster membership. When set, static peers must present a matching
	// secret to join. The secret is stored for downstream consumption
	// by the Raft transport layer.
	SharedSecret []byte
}

// StaticDiscovery returns a fixed set of peers provided at construction time.
// This is the simplest discovery method, suitable for deployments where all
// peer addresses are known in advance.
type StaticDiscovery struct {
	peers        []Peer
	sharedSecret []byte
}

// NewStaticDiscovery creates a StaticDiscovery that returns the configured peers.
// The peers and shared secret are deep-copied to prevent external mutation.
func NewStaticDiscovery(cfg StaticConfig) *StaticDiscovery {
	peers := make([]Peer, len(cfg.Peers))
	copy(peers, cfg.Peers)

	var secret []byte
	if len(cfg.SharedSecret) > 0 {
		secret = make([]byte, len(cfg.SharedSecret))
		copy(secret, cfg.SharedSecret)
	}

	return &StaticDiscovery{
		peers:        peers,
		sharedSecret: secret,
	}
}

// Discover returns the configured peer list. Each call returns a fresh copy
// to prevent callers from mutating the internal state. The context parameter
// is accepted for interface compliance but is not used since static discovery
// performs no I/O.
func (s *StaticDiscovery) Discover(_ context.Context) ([]Peer, error) {
	if len(s.peers) == 0 {
		return nil, &NoPeersError{Method: s.Name()}
	}
	result := make([]Peer, len(s.peers))
	copy(result, s.peers)
	return result, nil
}

// Name returns "static".
func (s *StaticDiscovery) Name() string {
	return "static"
}

// Stop is a no-op for static discovery.
func (s *StaticDiscovery) Stop() error {
	return nil
}
