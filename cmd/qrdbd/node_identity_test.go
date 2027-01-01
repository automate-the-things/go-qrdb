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
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/internal/netport"
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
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
// static peer, the shape that runs no Raft transport.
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

// The nodes the founder records as the system tenant's are itself and the ones
// its own list names, and never the members a join reply named.
func TestFoundingIdentities(t *testing.T) {
	bundle, err := generateCATLS()
	require.NoError(t, err)
	self, err := cluster.MemberIdentityFromPEM(bundle.CertPEM)
	require.NoError(t, err)
	list := []string{"2=" + peerTwoIdentity}

	ids, err := foundingIdentities(singleNodeIdentityFlags(t, list), bundle)
	require.NoError(t, err)
	require.Equal(t, map[uint64]string{1: self}, ids)

	f := multiNodeIdentityFlags(t, list)
	joined := "3=spki:" + strings.Repeat("3c", 32) + "\n"
	require.NoError(t, os.WriteFile(filepath.Join(f.dataDir, "join-members"), []byte(joined), 0o600))
	ids, err = foundingIdentities(f, bundle)
	require.NoError(t, err)
	require.Equal(t, map[uint64]string{1: self, 2: peerTwoIdentity}, ids)

	for _, none := range []*TLSBundle{nil, {}} {
		ids, err = foundingIdentities(f, none)
		require.NoError(t, err)
		require.Empty(t, ids, "a node without a certificate has no identity to record")
	}
	f.join = true
	ids, err = foundingIdentities(f, bundle)
	require.NoError(t, err)
	require.Empty(t, ids, "a node that joins founds nothing")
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
