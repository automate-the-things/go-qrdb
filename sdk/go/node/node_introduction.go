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
	"crypto/tls"
	"crypto/x509"
	"log/slog"
	"slices"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"

	"github.com/jeremyhahn/go-qrdb/internal/nodeintro"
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

// nodeWireTrust is the client trust of the listeners the server provisions
// from a ceremony CA. Their certificate names a host and no node, which a
// waiting node does not accept as a member's. So on a handshake that offers the
// node-to-node service and nothing else, the listener presents the certificate
// this node has in the cluster; every other handshake is the pool's alone.
type nodeWireTrust struct {
	server.TLSClientTrust
	identity tls.Certificate
}

// Wire implements server.TLSClientTrust.
func (t nodeWireTrust) Wire(cfg *tls.Config) {
	t.TLSClientTrust.Wire(cfg)
	trusted := cfg.GetConfigForClient
	cfg.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
		base := cfg
		if trusted != nil {
			got, err := trusted(hello)
			if err != nil {
				return nil, err
			}
			if got != nil {
				base = got
			}
		}
		if !offersOnlyNodeWire(hello.SupportedProtos) {
			return base, nil
		}
		own := base.Clone()
		own.Certificates = []tls.Certificate{t.identity}
		own.GetCertificate = nil
		return own, nil
	}
}

// offersOnlyNodeWire reports whether protos, what a handshake offers, are wire
// versions of the node-to-node service.
func offersOnlyNodeWire(protos []string) bool {
	return len(protos) != 0 && !slices.ContainsFunc(protos, func(p string) bool {
		return !slices.Contains(nodeintro.Protocols, p)
	})
}

// autoTLSTrust is the client trust of the listeners the server provisions
// itself: pool and, on a node with a usable cluster identity, that identity for
// the node-to-node service.
func (n *Node) autoTLSTrust(pool server.TLSClientTrust) server.TLSClientTrust {
	identity, err := lifecycle.NodeIdentity(n.clusterIdentity)
	if err != nil {
		n.logger.Warn("no waiting node can introduce itself here: no usable node identity", slog.Any("error", err))
	}
	if err != nil || identity == nil {
		return pool
	}
	return nodeWireTrust{TLSClientTrust: pool, identity: *identity}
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
