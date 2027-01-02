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

//go:build !integration

package node

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"path/filepath"
	"sync"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/internal/nodeintro"
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/joinadvertise"
	"github.com/jeremyhahn/go-qrdb/pkg/release"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
)

// TestClusteredNode_WaitingNodeStaysAddable: a node the cluster admitted, whose
// advertisement is gone, cannot be added until it introduces itself. Started
// with raft.join, it does so to a member, over the listener that serves key
// delivery, and an operator adds it by its number and address alone. It then
// serves.
func TestClusteredNode_WaitingNodeStaysAddable(t *testing.T) {
	ca, replicas := newFormationReplicas(t, 4)
	pki := t.TempDir()
	for i, r := range replicas {
		name := fmt.Sprintf("introduced-%d", r.id)
		kp, err := ca.Issue(filepath.Join(pki, name), qrdbdharness.WithSubject(name, "raft"), qrdbdharness.WithServerAuth(),
			qrdbdharness.WithURISAN(spiffe.NodeURI(qrdbconfig.DefaultClusterTrustDomain, r.addr)))
		if err != nil {
			t.Fatalf("Issue(%s): %v", name, err)
		}
		replicas[i].cert = kp
	}
	founders, waiting := replicas[:3], replicas[3]
	ports, err := qrdbdharness.ReserveTCPPorts(len(founders))
	if err != nil {
		t.Fatalf("ReserveTCPPorts: %v", err)
	}
	var admins []qrdbconfig.PeerAdminEntry
	for i, r := range founders {
		admins = append(admins, qrdbconfig.PeerAdminEntry{RaftAddr: r.addr, AdminURL: fmt.Sprintf("https://127.0.0.1:%d", ports[i])})
	}
	nodes := bootServingFounders(t, ca, founders, ports)
	leader := nodes[awaitAgreedLeader(t, nodes)-1]
	ctx, cancel := context.WithTimeout(context.Background(), clusterFormationBudget)
	defer cancel()
	awaitActivatedFeatures(t, ctx, nodes)

	// What the node's enrolment left behind: the identity and the replica
	// number in the join ledger
	// and the activations the node was told of. Its advertisement has lapsed.
	identity, err := MemberIdentityFromPEM(waiting.cert.CertPEM)
	if err != nil {
		t.Fatalf("MemberIdentityFromPEM: %v", err)
	}
	svc := leader.svcNode.Load()
	record := fmt.Sprintf(`admitted:{"admitted_at":"2026-01-02T03:04:05Z","not_after":"0001-01-01T00:00:00Z","replica_id":%d,"identity":%q}`, waiting.id, identity)
	if err := svc.KV.Put(ctx, "__sys:cluster_join_identities/"+spiffe.NodeURI(qrdbconfig.DefaultClusterTrustDomain, waiting.addr), []byte(record)); err != nil {
		t.Fatalf("record the admitted identity: %v", err)
	}
	claim := fmt.Sprintf(`{"node_uri":%q,"nonce":"1"}`, spiffe.NodeURI(qrdbconfig.DefaultClusterTrustDomain, waiting.addr))
	if err := svc.KV.Put(ctx, fmt.Sprintf("__sys:cluster_join_members/replica/%d", waiting.id), []byte(claim)); err != nil {
		t.Fatalf("record the replica number: %v", err)
	}
	enrolment := joinadvertise.New(svc.Lease, svc.MVCC, nil,
		featuregate.SupportedNames(), featuregate.AdvertisementPrefix,
		featuregate.ActivatedFeatures, featuregate.RecordedFeatures, featuregate.RecordTold)
	activated, err := enrolment.ActivatedFeatures(ctx)
	if err != nil {
		t.Fatalf("ActivatedFeatures: %v", err)
	}
	if err := enrolment.RecordTold(ctx, waiting.id, activated); err != nil {
		t.Fatalf("RecordTold: %v", err)
	}
	add := func() error {
		return leader.Client().Admin().AddMember(ctx, shard.ShardKV, waiting.id, waiting.addr, "")
	}
	var unannounced *featuregate.UnannouncedCandidateError
	if err := add(); !errors.As(err, &unannounced) {
		t.Fatalf("AddMember before the introduction = %v, want *featuregate.UnannouncedCandidateError", err)
	}

	cfg := formationConfig(t, waiting, peerIdentitySpecs(t, waiting.id, replicas))
	cfg.Raft.Join = true
	cfg.Auth.PeerAdminURLs = admins
	told := make([]feature.Feature, 0, len(activated))
	for _, name := range activated {
		told = append(told, feature.Feature(name))
	}
	if err := featuregate.RecordCommitted(cfg.Raft.DataDir, told...); err != nil {
		t.Fatalf("RecordCommitted: %v", err)
	}
	members := make(map[uint64]string, len(replicas))
	for _, r := range replicas {
		members[r.id] = r.addr
	}
	mtls := &RaftMTLSConfig{CACert: mustReadCAPEM(t, ca), Cert: waiting.cert.CertPEM, Key: waiting.cert.KeyPEM}
	type booted struct {
		node *Node
		err  error
	}
	boot := make(chan booted, 1)
	go func() {
		n, err := NewClusteredNode(ctx, cfg, members, nil, WithRaftMTLS(mtls))
		boot <- booted{n, err}
	}()
	var joiner booted
	poll := time.NewTicker(clusterPollInterval)
	defer poll.Stop()
	for err := add(); err != nil; err = add() {
		if !errors.As(err, &unannounced) {
			t.Fatalf("AddMember while the node waits = %v, want only *featuregate.UnannouncedCandidateError until it is introduced", err)
		}
		select {
		case joiner = <-boot:
			t.Fatalf("the waiting node ended before it could be added: %v (last add: %v)", joiner.err, err)
		case <-poll.C:
		}
	}
	joiner = <-boot
	if joiner.err != nil {
		t.Fatalf("NewClusteredNode(waiting): %v", joiner.err)
	}
	t.Cleanup(func() { _ = joiner.node.Close() })

	m, err := leader.host.(*quicraft.Host).SyncGetShardMembership(ctx, shard.ShardKV)
	if err != nil {
		t.Fatalf("SyncGetShardMembership: %v", err)
	}
	if m.Identities[waiting.id] != identity {
		t.Fatalf("committed identity = %q, want the ledger's %q", m.Identities[waiting.id], identity)
	}
	if err := putUntilCommitted(ctx, leader.Client().KV(), "introduction/probe", []byte("joined")); err != nil {
		t.Fatalf("write through the leader: %v", err)
	}
	pollUntilNoErr(t, ctx, func() error {
		got, err := joiner.node.Client().KV().Get(ctx, "introduction/probe")
		if err == nil && string(got) != "joined" {
			err = fmt.Errorf("the added node reads %q", got)
		}
		return err
	})
}

// TestClusteredNode_AutoProvisionedListener_AnswersAWaitingNode: a member whose
// listeners are provisioned from a ceremony CA, whose certificates name no node,
// answers a waiting node under the certificate it has in the cluster, and its
// other clients under the provisioned one.
func TestClusteredNode_AutoProvisionedListener_AnswersAWaitingNode(t *testing.T) {
	ca, replicas := newFormationReplicas(t, 2)
	issued := make([]tls.Certificate, len(replicas))
	pki := t.TempDir()
	for i, r := range replicas {
		name := fmt.Sprintf("auto-%d", r.id)
		kp, err := ca.Issue(filepath.Join(pki, name), qrdbdharness.WithSubject(name, "raft"), qrdbdharness.WithServerAuth(),
			qrdbdharness.WithURISAN(spiffe.NodeURI(qrdbconfig.DefaultClusterTrustDomain, r.addr)))
		if err != nil {
			t.Fatalf("Issue(%s): %v", name, err)
		}
		replicas[i].cert = kp
		if issued[i], err = kp.TLSCertificate(); err != nil {
			t.Fatalf("TLSCertificate: %v", err)
		}
	}
	member, waiting := replicas[0], replicas[1]
	cfg := formationConfig(t, member, "")
	cfg.Seal.Enabled = true
	cfg.Seal.Strategy = "none"
	cfg.Protocols.REST = true
	cfg.Server.Host = "127.0.0.1"
	cfg.Server.AdminPort = freeTCPPort(t)
	// The node has no audit log, and its refusal is what the test reads.
	cfg.Auth.AuditFailurePolicy = audit.FailOpen.String()
	ctx, cancel := context.WithTimeout(context.Background(), clusterFormationBudget)
	defer cancel()
	ceremonyCA := testCeremonyCA(t)
	n, err := NewClusteredNode(ctx, cfg, map[uint64]string{member.id: member.addr},
		[]server.ServerOption{server.WithCeremonyCA(ceremonyCA)},
		WithRaftMTLS(&RaftMTLSConfig{CACert: mustReadCAPEM(t, ca), Cert: member.cert.CertPEM, Key: member.cert.KeyPEM}))
	if err != nil {
		t.Fatalf("NewClusteredNode: %v", err)
	}
	t.Cleanup(func() { _ = n.Close() })

	addr := fmt.Sprintf("127.0.0.1:%d", cfg.Server.AdminPort)
	client := nodeintro.NewClient(issued[1], ca.Pool)
	if answer, err := client.Formation(ctx, "https://"+addr); err != nil || !answer.InCluster {
		t.Errorf("Formation = %+v, %v; want that the member is in a cluster", answer, err)
	}
	// The cluster has not admitted the node, so the answer is a decision.
	var refused *nodeintro.StatusError
	_, err = client.Introduce(ctx, "https://"+addr, nodeintro.Introduction{ReplicaID: waiting.id, Address: waiting.addr, ReleaseVersion: release.Version()})
	if !errors.As(err, &refused) || refused.Status != http.StatusForbidden {
		t.Errorf("Introduce of a node nobody admitted = %v, want status 403", err)
	}

	root, err := ceremonyCA.CACertificate(ctx)
	if err != nil {
		t.Fatalf("CACertificate: %v", err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(root)
	for _, protos := range [][]string{nil, {"h2", "http/1.1"}, {"http/1.1", nodeintro.ProtocolV1}} {
		conn, err := tls.Dial("tcp", addr, &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: pool, NextProtos: protos})
		if err != nil {
			t.Errorf("a client offering %q = %v, want the provisioned certificate", protos, err)
			continue
		}
		_ = conn.Close()
	}
}

// bootServingFounders boots the founders of a cluster, each serving REST under
// its own certificate on its port. Each has its own server options: a server
// adds its trust to the TLS configuration it is given. They run without an
// authentication middleware, so the seal is what gives them the certificate
// store the node-to-node service reads revocations from.
func bootServingFounders(t *testing.T, ca *qrdbdharness.CA, founders []formationReplica, ports []int) []*Node {
	t.Helper()
	members := make(map[uint64]string, len(founders))
	for _, r := range founders {
		members[r.id] = r.addr
	}
	nodes := make([]*Node, len(founders))
	errs := make([]error, len(founders))
	var wg sync.WaitGroup
	for i, r := range founders {
		cert, err := r.cert.TLSCertificate()
		if err != nil {
			t.Fatalf("TLSCertificate: %v", err)
		}
		cfg := formationConfig(t, r, peerIdentitySpecs(t, r.id, founders))
		cfg.Seal.Enabled = true
		cfg.Seal.Strategy = "none"
		cfg.Protocols.REST = true
		cfg.Server.Host = "127.0.0.1"
		cfg.Server.AdminPort = ports[i]
		opts := []server.ServerOption{server.WithCACertPool(ca.Pool), server.WithTLS(&tls.Config{
			Certificates: []tls.Certificate{cert},
			ClientAuth:   tls.VerifyClientCertIfGiven,
			ClientCAs:    ca.Pool,
			MinVersion:   tls.VersionTLS13,
		})}
		mtls := &RaftMTLSConfig{CACert: mustReadCAPEM(t, ca), Cert: r.cert.CertPEM, Key: r.cert.KeyPEM}
		wg.Go(func() {
			nodes[i], errs[i] = NewClusteredNode(context.Background(), cfg, members, opts, WithRaftMTLS(mtls))
		})
	}
	wg.Wait()
	for _, n := range nodes {
		if n != nil {
			t.Cleanup(func() { _ = n.Close() })
		}
	}
	if err := errors.Join(errs...); err != nil {
		t.Fatalf("NewClusteredNode: %v", err)
	}
	return nodes
}

// A node that founds, or holds no usable identity, introduces nothing, and a
// node without a cluster identity serves no node-to-node service.
func TestNodeIntroduction_OnlyWhereItApplies(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	joining := qrdbconfig.DefaultConfig()
	joining.Raft.Join = true
	broken := &RaftMTLSConfig{CACert: []byte("no PEM"), Cert: []byte("no PEM"), Key: []byte("no PEM")}
	for name, tc := range map[string]struct {
		cfg  *qrdbconfig.Config
		mtls *RaftMTLSConfig
	}{
		"a founder":       {qrdbconfig.DefaultConfig(), broken},
		"no identity":     {joining, nil},
		"an unusable one": {joining, broken},
	} {
		t.Run(name, func(t *testing.T) {
			introduceWaitingNode(context.Background(), tc.cfg, nil, tc.mtls, nil, log)()
		})
	}

	n := &Node{logger: log}
	if opts := n.nodeServiceOptions(&lifecycle.Node{}, joining, nil, audit.FailurePolicy(0), false); opts != nil {
		t.Fatalf("a node without a cluster identity serves %d options", len(opts))
	}
	n.clusterIdentity = broken
	if opts := n.nodeServiceOptions(&lifecycle.Node{}, joining, nil, audit.FailurePolicy(0), false); opts != nil {
		t.Fatalf("a node without a cluster authority serves %d options", len(opts))
	}
}
