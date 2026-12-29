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
	"log/slog"

	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"

	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
)

// introduceWaitingNode introduces a node that starts with --join to the peers
// it was given, for as long as it waits to be added. The returned stop ends
// it; it does nothing on any other node.
func introduceWaitingNode(ctx context.Context, f *startFlags, host interface {
	LeaderID(shardID uint64) (uint64, bool, error)
}, bundle *TLSBundle) (stop func()) {
	if !f.join || isSingleNode(f) || bundle == nil {
		return func() {}
	}
	peers, err := parsePeers(f.peers)
	if err != nil {
		slog.Warn("this node does not introduce itself: its peers do not parse", slog.Any("error", err))
		return func() {}
	}
	identity, err := lifecycle.NodeIdentity(&quicraftconfig.MTLSConfig{
		CACert: bundle.CACertPEM,
		Cert:   bundle.CertPEM,
		Key:    bundle.KeyPEM,
	})
	if err != nil {
		slog.Warn("this node does not introduce itself: no usable node identity", slog.Any("error", err))
		return func() {}
	}
	return lifecycle.IntroduceWaitingNode(ctx, lifecycle.WaitingNodeConfig{
		ReplicaID: f.replicaID,
		RaftAddr:  f.raftAddress,
		Peers:     peers,
		PeerAdmin: lifecycle.NewPeerAdminRegistry(lifecycle.PeerAdminConfig{
			RaftAddr:      f.raftAddress,
			AdvertiseHost: f.advertiseHost,
			AdminPort:     f.adminPort,
			Peers:         f.peerAdminURLs,
			Logger:        slog.Default(),
		}),
		Identity:   identity,
		CACertPool: bundle.CACertPool,
		Host:       host,
		Logger:     slog.Default(),
	})
}
