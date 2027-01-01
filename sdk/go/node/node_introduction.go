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
	"context"
	"crypto/x509"
	"log/slog"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
)

// nodeServiceOptions composes the node-to-node service -- the question whether
// this node is in a cluster, and the introduction of a waiting node -- on a
// clustered node, through the same lifecycle.NodeServiceOptions qrdbd composes
// it with.
func (n *Node) nodeServiceOptions(svcNode *lifecycle.Node, cfg *qrdbconfig.Config, authMW *middleware.AuthMiddleware, policy audit.FailurePolicy, standalone bool) []server.ServerOption {
	if standalone || cfg == nil || n.clusterIdentity == nil {
		return nil
	}
	c := lifecycle.NodeServiceConfig{
		Services:    svcNode,
		ReplicaID:   cfg.Raft.ReplicaID,
		TrustDomain: cfg.Auth.EffectiveClusterTrustDomain(),
		CACertPool:  clusterCAPool(n.clusterIdentity),
		Audit:       n.auditLogger,
		AuditPolicy: policy,
		Logger:      n.logger,
	}
	// Without the middleware NodeServiceOptions reads the revocations from the
	// node's certificate store, and serves nothing on a node without one.
	if authMW != nil {
		c.Revocation = authMW.RevocationChecker()
	}
	return lifecycle.NodeServiceOptions(c)
}

// introduceWaitingNode introduces a node built with raft.join to the members
// it was given, for as long as it waits to be added. The returned stop ends
// it; it does nothing on any other node.
func introduceWaitingNode(ctx context.Context, cfg *qrdbconfig.Config, members map[uint64]string, mtls *quicraftconfig.MTLSConfig, host *quicraft.Host, log *slog.Logger) (stop func()) {
	if !cfg.Raft.Join || mtls == nil {
		return func() {}
	}
	identity, err := lifecycle.NodeIdentity(mtls)
	if err != nil {
		log.Warn("this node does not introduce itself: no usable node identity", slog.Any("error", err))
		return func() {}
	}
	return lifecycle.IntroduceWaitingNode(ctx, lifecycle.WaitingNodeConfig{
		ReplicaID:  cfg.Raft.ReplicaID,
		RaftAddr:   cfg.Raft.RaftAddress,
		Peers:      members,
		PeerAdmin:  peerAdminRegistry(cfg, log),
		Identity:   identity,
		CACertPool: clusterCAPool(mtls),
		Host:       host,
		Logger:     log,
	})
}

// peerAdminRegistry resolves a peer's admin URL from its Raft address:
// auth.peer_admin_urls and, for the rest, the node's own admin port.
func peerAdminRegistry(cfg *qrdbconfig.Config, log *slog.Logger) lifecycle.PeerAdminRegistry {
	return lifecycle.NewPeerAdminRegistry(lifecycle.PeerAdminConfig{
		RaftAddr:      cfg.Raft.RaftAddress,
		AdvertiseHost: cfg.Server.AdvertiseHost,
		AdminPort:     cfg.Server.AdminPort,
		Peers:         lifecycle.PeerAdminURLMap(cfg.Auth.PeerAdminURLs),
		Logger:        log,
	})
}

// clusterCAPool is the pool of the cluster CA a node identity was issued
// under, or nil when its PEM holds no certificate.
func clusterCAPool(id *quicraftconfig.MTLSConfig) *x509.CertPool {
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(id.CACert) {
		return nil
	}
	return pool
}
