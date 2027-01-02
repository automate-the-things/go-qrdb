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

	"github.com/jeremyhahn/go-qrdb/pkg/clusterenroll"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
)

// defaultSingleNodeRaftAddress is the Raft address a single-member cluster
// configured with none runs under. It is a loopback address, so the host has a
// transport on it only when the node signs joins; it always names the node, in
// its host config and in the SPIFFE URI of the certificate
// resolveClusterIdentity issues it.
const defaultSingleNodeRaftAddress = "127.0.0.1:63901"

// resolveClusterIdentity gives a single-member clustered node handed no
// cluster identity the one qrdbd gives itself with no TLS flags:
// clusterenroll.Resolve, the issuance path qrdbd's resolveTLS takes, loads the
// node certificate and cluster CA cached in dataDir, or, on the first boot,
// generates them there. The node then carries a node identity, so the
// composition both binaries share (lifecycle.ComposeRaftTenantCluster) wires
// the platform-init signer and the barrier-init watcher from it, and the
// cluster CA it generated is offered as Key A's bootstrap material, as qrdbd
// offers it.
//
// It resolves nothing for a node whose identity its embedder chose: one handed
// WithRaftMTLS, WithClusterCAKeyProvider or WithClusterCAMaterial. Nor for a
// multi-member node, or one that joins a cluster whatever its members map
// names: each needs WithRaftMTLS for its transport, and the cluster it belongs
// to has a CA already. A node without an identity carries no signer, and
// refuses a Raft auto-unseal tenant create with *tenant.InitStatementRequiredError.
func (n *Node) resolveClusterIdentity(ctx context.Context, cfg *qrdbconfig.Config, members map[uint64]string, dataDir string) error {
	if n.clusterIdentity != nil || n.clusterCAKeyProvider != nil || len(n.clusterCACertPEM) != 0 ||
		len(members) != 1 || cfg.Raft.Join {
		return nil
	}
	raftAddress := cfg.Raft.RaftAddress
	if raftAddress == "" {
		raftAddress = defaultSingleNodeRaftAddress
	}
	mat, adv, err := clusterenroll.Resolve(ctx, &clusterenroll.Options{
		RaftAddress: raftAddress,
		ReplicaID:   cfg.Raft.ReplicaID,
		TrustDomain: cfg.Auth.EffectiveClusterTrustDomain(),
		DataDir:     dataDir,
		SingleNode:  true,
	}, n.logger)
	if err != nil {
		return &ClusterIdentityError{Err: err}
	}
	n.enrollAdvertiser = adv
	n.clusterIdentity = &RaftMTLSConfig{CACert: mat.CACertPEM, Cert: mat.CertPEM, Key: mat.KeyPEM}
	n.clusterCACertPEM = mat.CACertPEM
	n.clusterCAKeyPEM = mat.CAKeyPEM
	if len(mat.CAKeyPEM) != 0 {
		n.clusterCAKeyCacheDir = dataDir
	}
	return nil
}

// removeClusterCAKeyCache deletes the cluster CA key resolveClusterIdentity
// generated into the data directory once Key A is established in the
// replicated store, as qrdbd deletes its own, and drops the node's in-memory
// copy with it. A node whose key it did not generate has no cache to remove.
func (n *Node) removeClusterCAKeyCache() {
	if n.clusterCAKeyCacheDir == "" {
		return
	}
	lifecycle.RemoveClusterCAKeyCache(n.clusterCAKeyCacheDir, n.logger)
	n.clusterCAKeyCacheDir = ""
	n.clusterCAKeyPEM = nil
}
