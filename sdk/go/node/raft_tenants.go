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
	"encoding/pem"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
)

// composeRaftTenantCluster composes the multi-node half of raft tenant
// isolation on a clustered node -- the platform-init signer, the rebalance
// dependencies and the replica host -- through the same
// lifecycle.ComposeRaftTenantCluster qrdbd composes it with, and reports
// whether it composed. The node's identity to its peers is its WithRaftMTLS
// material. A standalone node composes nothing. No barrier key travels
// between nodes (SPEC row barrier-key-provider), so the composition adds no
// server route.
func (n *Node) composeRaftTenantCluster(svcNode *lifecycle.Node, cfg *qrdbconfig.Config, standalone bool) bool {
	host, ok := n.host.(*quicraft.Host)
	if standalone || !ok || host == nil || cfg == nil {
		return false
	}
	c := lifecycle.RaftTenantClusterConfig{
		Services:      svcNode,
		Host:          host,
		FeatureGate:   n.featureGate,
		DedicatedRaft: n.raftBackend != nil,
		RaftAddr:      cfg.Raft.RaftAddress,
		Logger:        n.logger,
	}
	if id := n.clusterIdentity; id != nil {
		identity, err := lifecycle.NodeIdentity(id)
		if err != nil {
			n.logger.Warn("raft tenants: no usable node identity", "error", err)
		}
		c.Identity = identity
		if pool := x509.NewCertPool(); pool.AppendCertsFromPEM(id.CACert) {
			c.CACertPool = pool
		}
	}
	lifecycle.ComposeRaftTenantCluster(c)
	return true
}

// byoTLS reports whether this node runs on operator-supplied cluster TLS: a
// clustered node handed its cluster identity (WithRaftMTLS) and no cluster CA
// key of its own (neither WithClusterCAKeyProvider nor WithClusterCAMaterial)
// -- the embedded counterpart of qrdbd's --tls-ca-file, --tls-cert-file and
// --tls-key-file. Such a node holds no Key A, and the CA its identity was
// issued under is the cluster CA (owner ruling 5).
func (n *Node) byoTLS() bool {
	return n.clusterIdentity != nil && n.clusterCAKeyProvider == nil && len(n.clusterCACertPEM) == 0
}

// identityCertPEM is the PEM of the node's cluster leaf certificate: the
// leaf of RaftMTLSConfig.Certificate when set, else Cert; nil without an
// identity.
func identityCertPEM(id *RaftMTLSConfig) []byte {
	switch {
	case id == nil:
		return nil
	case id.Certificate != nil && len(id.Certificate.Certificate) > 0:
		return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: id.Certificate.Certificate[0]})
	default:
		return id.Cert
	}
}

// startClusterJoin composes the node's member-side CSR join through
// lifecycle.StartClusterJoin, once, on a clustered node.
func (n *Node) startClusterJoin(ctx context.Context, svcNode *lifecycle.Node, cfg *qrdbconfig.Config, standalone bool) error {
	if standalone || cfg == nil || n.clusterJoin != nil {
		return nil
	}
	certPEM := identityCertPEM(n.clusterIdentity)
	cj, err := lifecycle.StartClusterJoin(ctx, svcNode, lifecycle.ClusterJoinConfig{
		Enabled:     cfg.ClusterJoin.Enabled,
		ListenHost:  cfg.ClusterJoin.ListenHost,
		ListenPort:  cfg.ClusterJoin.ListenPort,
		AdminPort:   cfg.Server.AdminPort,
		TrustDomain: cfg.Auth.EffectiveClusterTrustDomain(),
		DataDir:     cfg.Raft.DataDir,
		NodeCertPEM: certPEM,
		Logger:      n.logger,
	})
	if err != nil {
		return &ClusterJoinError{Err: err}
	}
	n.clusterJoin = cj
	return nil
}

// ClusterJoinError reports that a clustered node's member-side CSR join
// could not be composed.
type ClusterJoinError struct {
	Err error
}

// Error returns a human-readable description.
func (e *ClusterJoinError) Error() string {
	return "node: cluster join: " + e.Err.Error()
}

// Unwrap returns the cause.
func (e *ClusterJoinError) Unwrap() error { return e.Err }
