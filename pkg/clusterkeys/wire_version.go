// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package clusterkeys holds the refusal a node-to-node channel returns when
// the two nodes share no wire version (WireVersionError).
//
// No barrier key travels between nodes (SPEC row barrier-key-provider): every
// node makes or opens its own tenant barrier keys, so the package carries no
// key transport.
package clusterkeys

import "strings"

// WireVersionError refuses a node-to-node channel on which the two nodes
// share no wire version (SPEC row rolling-upgrades, clauses (2) and (3)). It
// is not a release gap: the two releases may be adjacent while the channel
// shares no wire version. It names the wire versions on both sides and the
// peer's release.
//
// Replica forwarding (channel "replica-forwarding") returns it on the
// receiving node when the signed on-behalf assertion names a forwarding wire
// version this node does not speak, or none (pkg/auth/middleware); there the
// peer is the forwarder. QUIC replica forwarding returns it under channel
// "quic".
type WireVersionError struct {
	// Channel is the refused node-to-node channel, such as
	// "replica-forwarding".
	Channel string
	// Local is this node's release.
	Local string
	// Peer is the peer's release; empty when it named none.
	Peer string
	// Offered lists the channel's wire versions this node speaks.
	Offered []string
	// PeerProtocols lists the channel's wire versions the peer speaks;
	// empty when it named none.
	PeerProtocols []string
}

// Error names the channel, both sides' wire versions and both releases.
func (e *WireVersionError) Error() string {
	peer := e.Peer
	if peer == "" {
		peer = "unknown"
	}
	peerProtocols := strings.Join(e.PeerProtocols, ", ")
	if peerProtocols == "" {
		peerProtocols = "unknown"
	}
	return "clusterkeys: " + e.Channel + ": no common wire version: this node (release " + e.Local +
		") speaks [" + strings.Join(e.Offered, ", ") + "], the peer (release " + peer +
		") speaks [" + peerProtocols + "]"
}
