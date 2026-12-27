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

package release

import "strconv"

// GapError refuses a peer whose release is outside the range this node
// accepts (see Adjacent). It names the channel the peer arrived on and both
// releases, so the operator reading either node's log sees the gap.
type GapError struct {
	// Channel is the node-to-node channel that refused the peer, for
	// example "enrollment" or "raft-membership".
	Channel string
	// Local is the refusing node's release.
	Local string
	// Peer is the release the peer announced; empty when it announced none.
	Peer string
}

// Error names the channel and both versions.
func (e *GapError) Error() string {
	return "release: " + e.Channel + ": peer release " + strconv.Quote(e.Peer) +
		" is not adjacent to local release " + strconv.Quote(e.Local) +
		"; a cluster runs only adjacent releases (same or consecutive minor)"
}
