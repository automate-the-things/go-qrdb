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

package node

import (
	"log/slog"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
)

// placementChangesOf is the node's placement change feed, or a nil watcher
// when it has none.
func placementChangesOf(n *lifecycle.Node) replicaforward.PlacementWatcher {
	if n == nil || n.PlacementChanges == nil {
		return nil
	}
	return n.PlacementChanges
}

// replicaForwardingOption composes replica forwarding for a clustered node's
// listeners, as qrdbd does for its own: a Locator over the member records
// every raft node publishes, its leader cache kept honest by the placement
// and member watches for the node's life. It returns nil -- the listeners
// then answer the typed refusal -- when forwarding is turned off, on a
// standalone node, or without the placement table's change feed. The
// listeners verify a replica against the server.WithCACertPool pool the
// embedder supplies.
func (n *Node) replicaForwardingOption(cfg *qrdbconfig.Config, standalone bool, placements replicaforward.PlacementWatcher, client *sdk.Client) (server.ServerOption, error) {
	if standalone || cfg == nil || !cfg.ReplicaForwarding.On() || placements == nil || client == nil {
		return nil, nil
	}
	timeout, err := cfg.ReplicaForwarding.TimeoutDuration()
	if err != nil {
		return nil, err
	}
	logger := n.logger
	if logger == nil {
		logger = slog.Default()
	}
	// The watches read through the host's membership and placement stores, so
	// Close waits for them on bgWG before it closes the host.
	locator, done := replicaforward.Start(n.background(), client.NewMembershipStore(), placements, cfg.Raft.RaftAddress, logger)
	n.bgWG.Go(func() { <-done })
	return server.WithReplicaForwarding(locator, timeout), nil
}
