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
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/clustertls"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
)

// leafURIs is the URI SANs of the leaf certificate in certPEM.
func leafURIs(t *testing.T, certPEM []byte) []string {
	t.Helper()
	block, _ := pem.Decode(certPEM)
	require.NotNil(t, block, "the node certificate is not PEM")
	leaf, err := x509.ParseCertificate(block.Bytes)
	require.NoError(t, err)
	uris := make([]string, 0, len(leaf.URIs))
	for _, u := range leaf.URIs {
		uris = append(uris, u.String())
	}
	return uris
}

// A single-member clustered node handed no identity resolves its own as qrdbd
// does with no TLS flags: a node certificate under the cluster trust domain,
// generated into its data directory on the first boot and loaded from there
// on the next, with the cluster CA key removed from disk once Key A is in the
// replicated store.
func TestNewClusteredNode_ResolvesItsOwnClusterIdentity(t *testing.T) {
	ctx := context.Background()
	cfg := newRaftIsolationConfig(t)

	n, err := NewClusteredNode(ctx, cfg, raftMembers(), nil, WithNoSyncWrites())
	require.NoError(t, err)
	require.NotNil(t, n.clusterIdentity, "a node handed no identity must resolve its own")
	require.False(t, n.byoTLS(), "a self-issued identity is not operator-supplied TLS")
	require.Contains(t, leafURIs(t, n.clusterIdentity.Cert),
		spiffe.NodeURI(qrdbconfig.DefaultClusterTrustDomain, cfg.Raft.RaftAddress))
	firstCert := n.clusterIdentity.Cert

	_, err = os.Stat(filepath.Join(cfg.Raft.DataDir, "node-cert.pem"))
	require.NoError(t, err, "the node certificate must be cached in the data directory")
	_, err = os.Stat(filepath.Join(cfg.Raft.DataDir, "ca-key.pem"))
	require.True(t, os.IsNotExist(err), "the cluster CA key must leave the disk once Key A is established: %v", err)
	require.Empty(t, n.clusterCAKeyPEM, "the node must drop its copy of the cluster CA key with the cache")
	require.NoError(t, n.Close())

	again, err := NewClusteredNode(ctx, cfg, raftMembers(), nil, WithNoSyncWrites())
	require.NoError(t, err)
	t.Cleanup(func() { _ = again.Close() })
	require.NotNil(t, again.clusterIdentity)
	require.Equal(t, firstCert, again.clusterIdentity.Cert, "a restart must load the cached identity, not issue another")
}

// The default Raft address of a single-member cluster names the node in its
// certificate.
func TestNewClusteredNode_ResolvedIdentityNamesTheDefaultRaftAddress(t *testing.T) {
	cfg := newRaftIsolationConfig(t)
	cfg.Raft.RaftAddress = ""

	n, err := NewClusteredNode(context.Background(), cfg, raftMembers(), nil, WithNoSyncWrites())
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	require.NotNil(t, n.clusterIdentity)
	require.Contains(t, leafURIs(t, n.clusterIdentity.Cert),
		spiffe.NodeURI(qrdbconfig.DefaultClusterTrustDomain, defaultSingleNodeRaftAddress))
}

// An identity that can be neither loaded nor generated fails construction
// with a typed error, rather than booting a node with no identity.
func TestNewClusteredNode_UnresolvableIdentityIsTyped(t *testing.T) {
	cfg := newRaftIsolationConfig(t)
	// DataDir stays a real directory so the run-mode claim succeeds; only the
	// identity is made unresolvable: clusterenroll keeps its material flat in
	// DataDir, and a directory where ca.pem belongs cannot be read as material.
	dataDir := filepath.Join(t.TempDir(), "data")
	require.NoError(t, os.MkdirAll(filepath.Join(dataDir, "ca.pem"), 0o700))
	cfg.Raft.DataDir = dataDir

	n, err := NewClusteredNode(context.Background(), cfg, raftMembers(), nil, WithNoSyncWrites())
	var idErr *ClusterIdentityError
	require.ErrorAs(t, err, &idErr)
	require.Nil(t, n)
	require.NotNil(t, errors.Unwrap(idErr), "the error must carry its cause")
	require.Contains(t, idErr.Error(), "node: failed to resolve the cluster identity: ")
}

// TestNewClusteredNode_RunModeGuardRunsBeforeIdentity pins the order: the
// run-mode claim refuses an unusable data dir before identity resolution
// writes anything into it.
func TestNewClusteredNode_RunModeGuardRunsBeforeIdentity(t *testing.T) {
	cfg := newRaftIsolationConfig(t)
	notADir := filepath.Join(t.TempDir(), "data")
	require.NoError(t, os.WriteFile(notADir, []byte("a file"), 0o600))
	cfg.Raft.DataDir = notADir

	n, err := NewClusteredNode(context.Background(), cfg, raftMembers(), nil, WithNoSyncWrites())
	require.Nil(t, n)
	var markerErr *lifecycle.RunModeMarkerError
	require.ErrorAs(t, err, &markerErr)
	var idErr *ClusterIdentityError
	require.False(t, errors.As(err, &idErr), "the run-mode guard must fail before identity resolution")
}

// An identity the embedder chose is never replaced, and a multi-member node,
// whose transport needs WithRaftMTLS, resolves nothing.
func TestResolveClusterIdentity_LeavesAnEmbeddersChoiceAlone(t *testing.T) {
	ctx := context.Background()
	cfg := newRaftIsolationConfig(t)
	given := &RaftMTLSConfig{Cert: []byte("given")}

	for name, tc := range map[string]struct {
		n       *Node
		members map[uint64]string
	}{
		"raft mTLS":        {n: &Node{clusterIdentity: given}, members: raftMembers()},
		"CA key provider":  {n: &Node{clusterCAKeyProvider: nopCAProvider{}}, members: raftMembers()},
		"CA material":      {n: &Node{clusterCACertPEM: []byte("ca")}, members: raftMembers()},
		"multiple members": {n: &Node{}, members: map[uint64]string{1: "127.0.0.1:1", 2: "127.0.0.1:2"}},
	} {
		t.Run(name, func(t *testing.T) {
			dataDir := t.TempDir()
			require.NoError(t, tc.n.resolveClusterIdentity(ctx, cfg, tc.members, dataDir))
			if tc.n.clusterIdentity != nil && tc.n.clusterIdentity != given {
				t.Fatal("the embedder's choice was replaced by a resolved identity")
			}
			entries, err := os.ReadDir(dataDir)
			require.NoError(t, err)
			require.Empty(t, entries, "nothing may be issued into the data directory")
		})
	}
}

// A node built without a node identity carries no platform-init signer, so
// the signed init statement every Raft auto-unseal tenant create requires
// cannot be made, and the create is refused with the typed error rather than
// let through unsigned.
func TestNode_ClusteredIsolationRaft_WithoutAnIdentityRefusesTheCreate(t *testing.T) {
	ctx := context.Background()
	cfg := newRaftIsolationConfig(t)
	ca, err := clustertls.GenerateCABundle()
	require.NoError(t, err)

	// Cluster CA material and no WithRaftMTLS: Key A is the embedder's, and
	// so is the choice of identity, which here is none.
	n, err := NewClusteredNode(ctx, cfg, raftMembers(), nil,
		WithTenantIsolation(),
		WithDefaultTenantEntitlements(raftEntitlements()),
		WithNoSyncWrites(),
		WithClusterCAMaterial(ca.CACertPEM, ca.CAKeyPEM),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	require.Nil(t, n.clusterIdentity)

	createDefaultPool(t, n)
	_, err = n.Services().Tenant.CreateTenant(ctx, "acme", "Acme Corp",
		tenant.IsolationRaft, tenant.WithBarrierAutoUnseal(true), tenanttest.FirstAdmin())
	var required *tenant.InitStatementRequiredError
	require.ErrorAs(t, err, &required, "an identity-less node must refuse the create")
}

// A transport-less founder seeds its own identity into the membership it
// founds (go-qrdb#671): the first member it later adds authorizes it by that
// committed identity, and refuses it as missing_identity without one. It names
// no other member, so a configured entry for another replica is not seeded.
func TestBuildClusteredRaftConfigs_TransportlessSeedsItsOwnIdentity(t *testing.T) {
	der, _ := selfSignedIdentity(t)
	leafPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	self, err := MemberIdentityFromPEM(leafPEM)
	require.NoError(t, err)
	cfg := tuningTestConfig(t)
	cfg.Raft.MemberIdentities = "2=spki:" + strings.Repeat("ab", 32)

	_, shardCfg, _, err := buildClusteredRaftConfigs(cfg, singleMember(), &RaftMTLSConfig{Cert: leafPEM})
	require.NoError(t, err)
	require.Equal(t, map[uint64]string{1: self}, shardCfg.MemberIdentities)

	_, shardCfg, _, err = buildClusteredRaftConfigs(tuningTestConfig(t), singleMember(), nil)
	require.NoError(t, err)
	require.Empty(t, shardCfg.MemberIdentities, "a node with no certificate has no identity to seed")
}

// The nodes a founder records as the system tenant's are itself and the ones
// raft.member_identities names; a node that joins names none.
func TestFoundingIdentities(t *testing.T) {
	der, _ := selfSignedIdentity(t)
	leafPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	self, err := MemberIdentityFromPEM(leafPEM)
	require.NoError(t, err)
	two := "spki:" + strings.Repeat("ab", 32)
	cfg := tuningTestConfig(t)
	cfg.Raft.MemberIdentities = "2=" + two

	ids, err := foundingIdentities(cfg, singleMember(), leafPEM)
	require.NoError(t, err)
	require.Equal(t, map[uint64]string{1: self}, ids)

	ids, err = foundingIdentities(cfg, threeMembers(), leafPEM)
	require.NoError(t, err)
	require.Equal(t, map[uint64]string{1: self, 2: two}, ids)

	ids, err = foundingIdentities(cfg, threeMembers(), nil)
	require.NoError(t, err)
	require.Empty(t, ids, "a node without a certificate has no identity to record")

	cfg.Raft.Join = true
	ids, err = foundingIdentities(cfg, threeMembers(), leafPEM)
	require.NoError(t, err)
	require.Empty(t, ids, "a node that joins founds nothing")
}

// A node that founds its cluster is in the join ledger as the system tenant's,
// with its replica number and its key, before anybody asks for a join.
func TestNewClusteredNode_FounderIsRecordedAsASystemNode(t *testing.T) {
	ctx := context.Background()
	cfg := newRaftIsolationConfig(t)
	n, err := NewClusteredNode(ctx, cfg, raftMembers(), nil, WithNoSyncWrites())
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	self, err := MemberIdentityFromPEM(n.clusterIdentity.Cert)
	require.NoError(t, err)

	record, err := n.Services().KV.Get(ctx, "__sys:cluster_join_identities/"+
		spiffe.NodeURI(qrdbconfig.DefaultClusterTrustDomain, cfg.Raft.RaftAddress))
	require.NoError(t, err)
	require.Contains(t, string(record), `"system_node":true`)
	require.Contains(t, string(record), `"replica_id":1,"identity":"`+self+`"`)
}

func TestBuildClusteredRaftConfigs_TransportlessBadCertificateIsTyped(t *testing.T) {
	_, _, _, err := buildClusteredRaftConfigs(tuningTestConfig(t), singleMember(),
		&RaftMTLSConfig{Cert: []byte("not a certificate")})
	var cfgErr *ConfigError
	require.ErrorAs(t, err, &cfgErr)
	require.Equal(t, "raft.member_identities", cfgErr.Field)
}

// A node that joined takes the members the signing member named with its
// certificate from its data directory, beside raft.member_identities.
func TestBuildClusteredRaftConfigs_JoinedNodeNeedsNoMemberIdentities(t *testing.T) {
	der, _ := selfSignedIdentity(t)
	mtls := &RaftMTLSConfig{Cert: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}
	self, err := MemberIdentityFromPEM(mtls.Cert)
	require.NoError(t, err)
	two, three := "spki:"+strings.Repeat("2b", 32), "spki:"+strings.Repeat("3c", 32)
	cfg := tuningTestConfig(t)
	cfg.Raft.RaftAddress, cfg.Raft.ListenAddress = "127.0.0.1:63901", "127.0.0.1:63901"
	members := filepath.Join(cfg.Raft.DataDir, "join-members")
	require.NoError(t, os.WriteFile(members, []byte("2="+two+"\n3="+three+"\n"), 0o600))

	_, shardCfg, _, err := buildClusteredRaftConfigs(cfg, threeMembers(), mtls)
	require.NoError(t, err)
	require.Equal(t, map[uint64]string{1: self, 2: two, 3: three}, shardCfg.MemberIdentities)

	require.NoError(t, os.WriteFile(members, []byte("2=not-an-identity\n"), 0o600))
	_, _, _, err = buildClusteredRaftConfigs(cfg, threeMembers(), mtls)
	var formatErr *cluster.MemberIdentityFormatError
	require.ErrorAs(t, err, &formatErr)
}
