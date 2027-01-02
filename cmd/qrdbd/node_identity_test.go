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
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/internal/netport"
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/clustertls"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
)

func TestNodeIdentityCmd_PrintsCertificateIdentity(t *testing.T) {
	bundle, err := generateCATLS()
	require.NoError(t, err)
	certFile := filepath.Join(t.TempDir(), "node.pem")
	require.NoError(t, os.WriteFile(certFile, bundle.CertPEM, 0o600))

	want, err := cluster.MemberIdentityFromPEM(bundle.CertPEM)
	require.NoError(t, err)

	cmd := newNodeIdentityCmd()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"--cert", certFile})
	require.NoError(t, cmd.Execute())
	require.Equal(t, want+"\n", out.String())
}

func TestNodeIdentityCmd_Errors(t *testing.T) {
	notPEM := filepath.Join(t.TempDir(), "junk.pem")
	require.NoError(t, os.WriteFile(notPEM, []byte("not a certificate"), 0o600))

	tests := []struct {
		name string
		args []string
		want func(error) bool
	}{
		{name: "missing file", args: []string{"--cert", filepath.Join(t.TempDir(), "absent.pem")}, want: func(err error) bool {
			var ce *cluster.MemberIdentityCertificateError
			return errors.As(err, &ce) && errors.Is(err, os.ErrNotExist)
		}},
		{name: "not a certificate", args: []string{"--cert", notPEM}, want: func(err error) bool {
			var ce *cluster.MemberIdentityCertificateError
			return errors.As(err, &ce)
		}},
		{name: "flag required", args: nil, want: func(err error) bool { return err != nil }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cmd := newNodeIdentityCmd()
			cmd.SetOut(&bytes.Buffer{})
			cmd.SetErr(&bytes.Buffer{})
			cmd.SetArgs(tc.args)
			err := cmd.Execute()
			require.True(t, tc.want(err), "unexpected error: %v", err)
		})
	}
}

// multiNodeIdentityFlags is a two-replica static cluster whose OTHER replica
// never runs: enough for StartShard to decide whether the founding membership
// names an identity for every member.
func multiNodeIdentityFlags(t *testing.T, memberIdentities []string) *startFlags {
	t.Helper()
	port, err := netport.FreePortOn(testBindHost, netport.NetworkUDP)
	require.NoError(t, err)
	addr := "127.0.0.1:" + strconv.Itoa(port)
	return &startFlags{
		smType:           "memory",
		discoveryMethod:  "static",
		peers:            []string{"1=" + addr, "2=127.0.0.2:63001"},
		memberIdentities: memberIdentities,
		dataDir:          t.TempDir(),
		listen:           addr,
		raftAddress:      addr,
		shardID:          1,
		replicaID:        1,
		deploymentID:     1,
		logFormat:        "text",
		logLevel:         "error",
		host:             testBindHost,
	}
}

// peerTwoIdentity is a well-formed identity for the replica that never runs.
var peerTwoIdentity = "spki:" + strings.Repeat("2b", 32)

// TestInitializeNode_MemberIdentitiesFormTheShard is go-qrdb#556 on the
// daemon path: with the peer's identity supplied and its own derived from the
// transport certificate, the founding StartShard is accepted.
func TestInitializeNode_MemberIdentitiesFormTheShard(t *testing.T) {
	bundle, err := generateCATLS()
	require.NoError(t, err)
	f := multiNodeIdentityFlags(t, []string{"2=" + peerTwoIdentity})

	host, err := initializeNode(context.Background(), f, bundle, nil, audit.FailClosed)
	require.NoError(t, err)
	t.Cleanup(func() { _ = host.Close() })

	self, err := cluster.MemberIdentityFromPEM(bundle.CertPEM)
	require.NoError(t, err)
	require.Equal(t, self, host.NodeIdentity(),
		"the identity derived from the certificate must be the one the transport presents")
}

// TestInitializeNode_MissingPeerIdentityRefused pins the refusal the daemon
// used to hit on every multi-node start: no identity for replica 2.
func TestInitializeNode_MissingPeerIdentityRefused(t *testing.T) {
	bundle, err := generateCATLS()
	require.NoError(t, err)
	f := multiNodeIdentityFlags(t, nil)

	host, err := initializeNode(context.Background(), f, bundle, nil, audit.FailClosed)
	if err == nil {
		_ = host.Close()
	}
	var invalid *quicraft.InvalidMemberError
	require.ErrorAs(t, err, &invalid)
}

// TestInitializeNode_BadMemberIdentityRefusedBeforeHost pins that a malformed
// or contradicting identity is refused before any host is built.
func TestInitializeNode_BadMemberIdentityRefusedBeforeHost(t *testing.T) {
	bundle, err := generateCATLS()
	require.NoError(t, err)

	t.Run("malformed", func(t *testing.T) {
		f := multiNodeIdentityFlags(t, []string{"2=not-an-identity"})
		_, err := initializeNode(context.Background(), f, bundle, nil, audit.FailClosed)
		var formatErr *cluster.MemberIdentityFormatError
		require.ErrorAs(t, err, &formatErr)
		_, statErr := os.Stat(filepath.Join(f.dataDir, "wal"))
		require.ErrorIs(t, statErr, os.ErrNotExist, "no host directory may be created for a refused configuration")
	})
	t.Run("contradicts the certificate", func(t *testing.T) {
		f := multiNodeIdentityFlags(t, []string{"1=" + peerTwoIdentity, "2=" + peerTwoIdentity})
		_, err := initializeNode(context.Background(), f, bundle, nil, audit.FailClosed)
		var mismatch *cluster.MemberIdentityMismatchError
		require.ErrorAs(t, err, &mismatch)
	})
}

// singleNodeIdentityFlags is multiNodeIdentityFlags with this node as the one
// static peer: a founder alone in its list.
func singleNodeIdentityFlags(t *testing.T, memberIdentities []string) *startFlags {
	t.Helper()
	f := multiNodeIdentityFlags(t, memberIdentities)
	f.peers = f.peers[:1]
	require.True(t, isSingleNode(f))
	return f
}

// TestResolveMemberIdentities_SingleNodeSeedsItsOwn pins go-qrdb#671: a
// transportless founder still commits its own identity, so the first member it
// adds does not refuse it as missing_identity. A single node names no other
// member, so a configured entry for another replica is not seeded.
func TestResolveMemberIdentities_SingleNodeSeedsItsOwn(t *testing.T) {
	bundle, err := generateCATLS()
	require.NoError(t, err)
	self, err := cluster.MemberIdentityFromPEM(bundle.CertPEM)
	require.NoError(t, err)

	ids, err := resolveMemberIdentities(singleNodeIdentityFlags(t, []string{"2=" + peerTwoIdentity}), bundle)
	require.NoError(t, err)
	require.Equal(t, map[uint64]string{1: self}, ids)
}

// TestInitializeNode_FounderTransport: a daemon alone in its peer list that
// signs joins starts its host with a Raft transport under the identity it
// founds the shard with, and one that signs none and has a loopback Raft
// address starts without.
func TestInitializeNode_FounderTransport(t *testing.T) {
	bundle, err := generateCATLS()
	require.NoError(t, err)
	self, err := cluster.MemberIdentityFromPEM(bundle.CertPEM)
	require.NoError(t, err)

	for _, signsJoins := range []bool{true, false} {
		f := singleNodeIdentityFlags(t, nil)
		f.clusterJoinEnabled = signsJoins
		host, err := initializeNode(context.Background(), f, bundle, nil, audit.FailClosed)
		require.NoError(t, err)
		t.Cleanup(func() { _ = host.Close() })
		if signsJoins {
			require.Equal(t, self, host.NodeIdentity())
		} else {
			require.Empty(t, host.NodeIdentity())
		}
	}
}

// TestInitializeNode_FounderSigningJoinsNeedsAFixedPort: a daemon alone in its
// peer list that signs joins is refused on port 0 as a multi-node one is, with
// or without a Raft certificate, and before any host directory is created. One
// that signs none has no transport there, so its port is never bound.
func TestInitializeNode_FounderSigningJoinsNeedsAFixedPort(t *testing.T) {
	bundle, err := generateCATLS()
	require.NoError(t, err)

	for _, tc := range []struct {
		field  string
		mutate func(f *startFlags)
	}{
		{field: "--raft-address", mutate: func(f *startFlags) { f.raftAddress = "127.0.0.1:0" }},
		{field: "--listen", mutate: func(f *startFlags) { f.listen = "127.0.0.1:0" }},
	} {
		t.Run(tc.field, func(t *testing.T) {
			f := singleNodeIdentityFlags(t, nil)
			f.clusterJoinEnabled = true
			tc.mutate(f)
			for _, material := range []*TLSBundle{bundle, nil} {
				_, err := initializeNode(context.Background(), f, material, nil, audit.FailClosed)
				var zero *cluster.RaftPortZeroError
				require.ErrorAs(t, err, &zero)
				require.Equal(t, tc.field, zero.Field)
			}
			_, statErr := os.Stat(filepath.Join(f.dataDir, "wal"))
			require.ErrorIs(t, statErr, os.ErrNotExist)

			f = singleNodeIdentityFlags(t, nil)
			tc.mutate(f)
			host, err := initializeNode(context.Background(), f, bundle, nil, audit.FailClosed)
			require.NoError(t, err)
			t.Cleanup(func() { _ = host.Close() })
			require.Empty(t, host.NodeIdentity())
		})
	}
}

// TestInitializeNode_GrownFounderKeepsItsTransport: a founder that admitted a
// second member while it signed joins is started again signing none. Its Raft
// log still names that member, so the host keeps its transport, whichever
// at-rest format the log has and whether the member is in the log or in the
// snapshot that replaced it. A founder whose member was removed again has no
// transport, like one that never grew.
func TestInitializeNode_GrownFounderKeepsItsTransport(t *testing.T) {
	type grow func(ctx context.Context, host *quicraft.Host) error
	addVoter := func(ctx context.Context, host *quicraft.Host) error {
		return host.SyncRequestAddNodeWithIdentity(ctx, 1, 2, "127.0.0.2:63001", peerTwoIdentity, 0)
	}
	addObserver := func(ctx context.Context, host *quicraft.Host) error {
		return host.SyncRequestAddObserverWithIdentity(ctx, 1, 2, "127.0.0.2:63001", peerTwoIdentity, 0)
	}
	for _, tc := range []struct {
		name   string
		sealed bool
		grow   []grow
		want   bool
	}{
		{"never grew", false, nil, false},
		{"voter", false, []grow{addVoter}, true},
		{"voter, encrypted log", true, []grow{addVoter}, true},
		{"member behind a snapshot", false, []grow{addObserver, func(ctx context.Context, host *quicraft.Host) error {
			_, err := host.SyncRequestSnapshot(ctx, 1, quicraft.SnapshotOption{CompactionOverhead: 1, OverrideCompactionOverhead: true})
			return err
		}}, true},
		{"member removed again", false, []grow{addObserver, func(ctx context.Context, host *quicraft.Host) error {
			return host.SyncRequestRemoveNode(ctx, 1, 2, 0)
		}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bundle, err := generateCATLS()
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			f := singleNodeIdentityFlags(t, nil)
			f.clusterJoinEnabled = true
			unseal := func() {}
			if tc.sealed {
				f.walSystemBarrier, unseal = encryptingSystemBarrier(t)
			}
			host, err := initializeNode(ctx, f, bundle, nil, audit.FailClosed)
			require.NoError(t, err)
			t.Cleanup(func() { _ = host.Close() })
			require.NoError(t, server.WaitForShardServing(ctx, host, 1))
			for _, step := range tc.grow {
				require.NoError(t, step(ctx, host))
			}
			require.NoError(t, host.Close())

			unseal()
			f.clusterJoinEnabled = false
			again, err := initializeNode(ctx, f, bundle, nil, audit.FailClosed)
			require.NoError(t, err)
			t.Cleanup(func() { _ = again.Close() })
			if tc.want {
				require.Equal(t, host.NodeIdentity(), again.NodeIdentity())
			} else {
				require.Empty(t, again.NodeIdentity())
			}
		})
	}
}

// TestInitializeNode_FounderKeepsItsTransportUntilARemovalCommits: a founder of
// two voters asks to remove the other one while it is down, so its Raft log
// holds a removal the shard has not committed. Started again signing no joins,
// it keeps its transport, and the shard commits writes again once the other
// voter is back.
func TestInitializeNode_FounderKeepsItsTransportUntilARemovalCommits(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	start := func(f *startFlags, bundle *TLSBundle) *quicraft.Host {
		t.Helper()
		host, err := initializeNode(ctx, f, bundle, nil, audit.FailClosed)
		require.NoError(t, err)
		t.Cleanup(func() { _ = host.Close() })
		return host
	}

	bundle, err := generateCATLS()
	require.NoError(t, err)
	f := singleNodeIdentityFlags(t, nil)
	f.clusterJoinEnabled = true
	founder := start(f, bundle)
	require.NoError(t, server.WaitForShardServing(ctx, founder, 1))

	peerBundle := issueFromCA(t, bundle)
	peerFlags := joinerIdentityFlags(t, f.raftAddress, founder.NodeIdentity())
	peerIdentity, err := cluster.MemberIdentityFromPEM(peerBundle.CertPEM)
	require.NoError(t, err)
	require.NoError(t, founder.SyncRequestAddNodeWithIdentity(ctx, 1, 2, peerFlags.raftAddress, peerIdentity, 0))
	peer := start(peerFlags, peerBundle)
	proposeUntilCommitted(ctx, t, founder, "both", "up")

	require.NoError(t, peer.Close())
	removal, cancelRemoval := context.WithTimeout(ctx, 2*time.Second)
	defer cancelRemoval()
	require.Error(t, founder.SyncRequestRemoveNode(removal, 1, 2, 0))
	require.NoError(t, founder.Close())
	requireUncommittedRemoval(t, f, 2)

	f.clusterJoinEnabled = false
	again := start(f, bundle)
	require.Equal(t, founder.NodeIdentity(), again.NodeIdentity())
	start(peerFlags, peerBundle)
	proposeUntilCommitted(ctx, t, again, "peer", "back")
}

// issueFromCA is a node's TLS material under the CA of bundle.
func issueFromCA(t *testing.T, bundle *TLSBundle) *TLSBundle {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	certPEM, err := clustertls.IssueLeafForKey(bundle.CACertPEM, bundle.CAKeyPEM, key.Public())
	require.NoError(t, err)
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	issued, err := tlsBundleFromMaterial(&clustertls.Material{
		CACertPEM: bundle.CACertPEM,
		CertPEM:   certPEM,
		KeyPEM:    pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}),
	})
	require.NoError(t, err)
	return issued
}

// joinerIdentityFlags starts replica 2 of the shard the founder at
// founderAddress has with --join.
func joinerIdentityFlags(t *testing.T, founderAddress, founderIdentity string) *startFlags {
	t.Helper()
	f := multiNodeIdentityFlags(t, []string{"1=" + founderIdentity})
	f.replicaID = 2
	f.join = true
	f.peers = []string{"1=" + founderAddress, "2=" + f.raftAddress}
	return f
}

// proposeUntilCommitted writes key through host, again while the shard has no
// leader that can commit it.
func proposeUntilCommitted(ctx context.Context, t *testing.T, host *quicraft.Host, key, value string) {
	t.Helper()
	put, err := kv.EncodePut([]byte(key), []byte(value))
	require.NoError(t, err)
	for {
		attempt, cancel := context.WithTimeout(ctx, 2*time.Second)
		_, err = host.SyncPropose(attempt, 1, put)
		cancel()
		if err == nil {
			return
		}
		select {
		case <-ctx.Done():
			require.NoError(t, err, "the write of %q never committed", key)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// requireUncommittedRemoval requires that the Raft log f's host left ends with
// the removal of replicaID, above what the log knows to be committed.
func requireUncommittedRemoval(t *testing.T, f *startFlags, replicaID uint64) {
	t.Helper()
	log, err := database.OpenWAL(raftWALDir(f))
	require.NoError(t, err)
	defer func() { require.NoError(t, log.Close()) }()
	state, _, err := log.ReadState(f.shardID, f.replicaID)
	require.NoError(t, err)
	first, length, err := log.EntryRange(f.shardID, f.replicaID)
	require.NoError(t, err)
	entries, _, err := log.IterateEntries(nil, 0, f.shardID, f.replicaID, first, first+length, 0)
	require.NoError(t, err)
	for _, entry := range entries {
		var change proto.ConfigChange
		if entry.Index <= state.Commit || entry.Type&proto.EntryTypeMask != proto.EntryConfigChange {
			continue
		}
		_, err := change.UnmarshalFrom(entry.Cmd)
		require.NoError(t, err)
		if change.Type == proto.RemoveNode && change.ReplicaID == replicaID {
			return
		}
	}
	t.Fatalf("the log holds no removal of replica %d above its commit index %d", replicaID, state.Commit)
}

// encryptingSystemBarrier is an unsealed system barrier under a software
// strategy, so a Raft log written under it is ciphertext, and the function that
// unseals it again once the host it was given to has closed and sealed it.
func encryptingSystemBarrier(t *testing.T) (*seal.EpochBarrier, func()) {
	t.Helper()
	barrier, err := seal.NewEpochBarrier(seal.DefaultEpochBarrierConfig(1))
	require.NoError(t, err)
	strategy, err := seal.NewSoftwareStrategy(context.Background(), []byte("grown-founder"))
	require.NoError(t, err)
	credentials := func() seal.Credentials {
		return seal.MustCredentials(context.Background(), []byte("grown-founder"))
	}
	require.NoError(t, barrier.Initialize(context.Background(), strategy, credentials()))
	require.False(t, barrier.IsPlaintextMode())
	return barrier, func() {
		require.NoError(t, barrier.Unseal(context.Background(), strategy, credentials()))
	}
}

func TestResolveMemberIdentities_SingleNodeWithoutCertificate(t *testing.T) {
	f := singleNodeIdentityFlags(t, nil)

	ids, err := resolveMemberIdentities(f, nil)
	require.NoError(t, err)
	require.Nil(t, ids)

	ids, err = resolveMemberIdentities(f, &TLSBundle{})
	require.NoError(t, err)
	require.Nil(t, ids)
}

func TestResolveMemberIdentities_SingleNodeBadCertificateRefused(t *testing.T) {
	_, err := resolveMemberIdentities(singleNodeIdentityFlags(t, nil),
		&TLSBundle{CertPEM: []byte("not a certificate")})
	require.Error(t, err)
}

func TestResolveMemberIdentities_MultiNodeMergesConfigured(t *testing.T) {
	bundle, err := generateCATLS()
	require.NoError(t, err)
	self, err := cluster.MemberIdentityFromPEM(bundle.CertPEM)
	require.NoError(t, err)

	ids, err := resolveMemberIdentities(multiNodeIdentityFlags(t, []string{"2=" + peerTwoIdentity}), bundle)
	require.NoError(t, err)
	require.Equal(t, map[uint64]string{1: self, 2: peerTwoIdentity}, ids)
}

func TestResolveMemberIdentities_MultiNodeSelfMismatchRefused(t *testing.T) {
	bundle, err := generateCATLS()
	require.NoError(t, err)

	_, err = resolveMemberIdentities(multiNodeIdentityFlags(t, []string{"1=" + peerTwoIdentity}), bundle)
	var mismatch *cluster.MemberIdentityMismatchError
	require.ErrorAs(t, err, &mismatch)
	require.Equal(t, uint64(1), mismatch.ReplicaID)
}

// A node that joined starts with the members the signing member named with its
// certificate; what --member-identities names stands beside them.
func TestResolveMemberIdentities_JoinedNodeNeedsNoList(t *testing.T) {
	bundle, err := generateCATLS()
	require.NoError(t, err)
	self, err := cluster.MemberIdentityFromPEM(bundle.CertPEM)
	require.NoError(t, err)
	peerThree := "spki:" + strings.Repeat("3c", 32)
	f := multiNodeIdentityFlags(t, nil)
	members := filepath.Join(f.dataDir, "join-members")
	require.NoError(t, os.WriteFile(members, []byte("2="+peerTwoIdentity+"\n3="+peerThree+"\n"), 0o600))

	ids, err := resolveMemberIdentities(f, bundle)
	require.NoError(t, err)
	require.Equal(t, map[uint64]string{1: self, 2: peerTwoIdentity, 3: peerThree}, ids)

	named := "spki:" + strings.Repeat("4d", 32)
	f.memberIdentities = []string{"2=" + named}
	ids, err = resolveMemberIdentities(f, bundle)
	require.NoError(t, err)
	require.Equal(t, map[uint64]string{1: self, 2: named, 3: peerThree}, ids)

	require.NoError(t, os.WriteFile(members, []byte("2=not-an-identity\n"), 0o600))
	_, err = resolveMemberIdentities(f, bundle)
	var formatErr *cluster.MemberIdentityFormatError
	require.ErrorAs(t, err, &formatErr)
}
