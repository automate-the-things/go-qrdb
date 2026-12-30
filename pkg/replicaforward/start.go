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
	"context"
	"log/slog"
)

// Members is the member-record surface forwarding reads and watches; a
// cluster.MembershipStore is one.
type Members interface {
	MemberSource
	MemberWatcher
}

// Start returns this node's Locator over the member records, with a fresh
// leader cache kept honest by placement and member watches (RunInvalidation)
// until ctx ends. It is how a node composes forwarding; selfRaftAddr is the
// node's Raft address.
//
// done closes once the watches have returned, after ctx ends, so the caller
// can wait for them before closing the services they read through.
func Start(ctx context.Context, members Members, placements PlacementWatcher, selfRaftAddr string, logger *slog.Logger) (locator *Locator, done <-chan struct{}) {
	cache := NewLeaderCache()
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		RunInvalidation(ctx, cache, placements, members, logger)
	}()
	return NewLocator(members, cache, selfRaftAddr, logger), closed
}
