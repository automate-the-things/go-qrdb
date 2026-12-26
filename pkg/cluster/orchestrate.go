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

package cluster

import (
	"context"

	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// BootstrapShard forms a Raft shard from discovered peers. It builds the
// discovery method named by opts.Method, then runs the bootstrap sequence
// (discover -> validate -> quorum -> build member map -> StartShard) against
// node. This is the single reusable entry point for cluster formation, used
// by the qrdbd daemon and embeddable by downstream composers.
//
// The provided context is propagated to the discovery method, allowing the
// caller to cancel discovery during shutdown.
func BootstrapShard(
	ctx context.Context,
	node RaftNode,
	opts Options,
	shardID uint64,
	createFn sm.CreateFunc,
	shardCfg quicraftconfig.Config,
) error {
	disc, err := BuildDiscovery(opts)
	if err != nil {
		return err
	}
	// Bootstrap is one-shot: once the shard is started, ongoing discovery is
	// no longer needed. Stop the method so methods that run background
	// goroutines (e.g. multicast's announce/listen loop) and hold sockets are
	// released on both the success and error paths.
	defer func() { _ = disc.Stop() }()

	b := NewBootstrapper(Config{
		NodeID:      opts.NodeID,
		Address:     opts.RaftAddress,
		ShardID:     shardID,
		ReplicaID:   opts.NodeID,
		Discovery:   disc,
		CreateFn:    createFn,
		ShardConfig: shardCfg,
		MinPeers:    opts.MinPeers,
	}, node)

	return b.Bootstrap(ctx)
}
