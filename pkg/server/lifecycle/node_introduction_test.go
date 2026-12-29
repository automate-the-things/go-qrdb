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

package lifecycle_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
)

const (
	memberRaftAddr  = "one.example:1"
	waitingRaftAddr = "two.example:1"
	introTimeout    = 30 * time.Second
	introPoll       = 10 * time.Millisecond
)

// leaderKnown is a waiting node's host: it hears of a leader once added.
type leaderKnown struct{ added atomic.Bool }

func (h *leaderKnown) LeaderID(uint64) (uint64, bool, error) { return 1, h.added.Load(), nil }

// peerAt is the waiting node's peer registry with the member's admin URL.
func peerAt(url string) lifecycle.PeerAdminRegistry {
	return lifecycle.NewPeerAdminRegistry(lifecycle.PeerAdminConfig{
		RaftAddr: waitingRaftAddr, AdminPort: 1, Peers: map[string]string{memberRaftAddr: url},
		Logger: slog.New(slog.DiscardHandler),
	})
}

// introductionPKI is a cluster CA pool and the node certificates it issued.
type introductionPKI struct {
	pool            *x509.CertPool
	member, waiting tls.Certificate
}

func newIntroductionPKI(t *testing.T) introductionPKI {
	t.Helper()
	dir := t.TempDir()
	ca, err := qrdbdharness.NewCA(dir)
	if err != nil {
		t.Fatal(err)
	}
	caPEM, err := os.ReadFile(ca.CertPath)
	if err != nil {
		t.Fatal(err)
	}
	pki := introductionPKI{pool: x509.NewCertPool()}
	pki.pool.AppendCertsFromPEM(caPEM)
	issue := func(name, addr string) tls.Certificate {
		kp, err := ca.Issue(filepath.Join(dir, name), qrdbdharness.WithSubject(name, "raft"), qrdbdharness.WithServerAuth(),
			qrdbdharness.WithURISAN(spiffe.NodeURI("qrdb.cluster", addr)))
		if err != nil {
			t.Fatal(err)
		}
		pair, err := tls.X509KeyPair(kp.CertPEM, kp.KeyPEM)
		if err != nil {
			t.Fatal(err)
		}
		return pair
	}
	pki.member, pki.waiting = issue("member", memberRaftAddr), issue("waiting", waitingRaftAddr)
	return pki
}

// serveNodeService serves the REST listener of a member with the options the
// composition returns for it, and returns its admin URL.
func serveNodeService(t *testing.T, n *lifecycle.Node, pki introductionPKI) string {
	t.Helper()
	opts := lifecycle.NodeServiceOptions(lifecycle.NodeServiceConfig{
		Services: n, ReplicaID: 1, TrustDomain: "qrdb.cluster", CACertPool: pki.pool, Logger: slog.New(slog.DiscardHandler),
	})
	if len(opts) != 1 {
		t.Fatalf("NodeServiceOptions = %d options, want the service's", len(opts))
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg := qrdbconfig.DefaultConfig()
	cfg.Server.Host = "127.0.0.1"
	cfg.Auth.Enabled = qrdbconfig.BoolPtr(false)
	cfg.Protocols.REST = true
	cfg.Protocols.GRPC, cfg.Protocols.QUIC, cfg.Protocols.Unix, cfg.Protocols.MCP = false, false, false, false
	srv := server.New(cfg, n.KV, n.Admin, append(opts,
		server.WithRESTListener(ln),
		server.WithCACertPool(pki.pool),
		server.WithTLS(&tls.Config{
			Certificates: []tls.Certificate{pki.member},
			ClientAuth:   tls.VerifyClientCertIfGiven,
			ClientCAs:    pki.pool,
			MinVersion:   tls.VersionTLS13,
		}))...)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)
	return "https://" + srv.RESTAddr()
}

// admit records identity for the waiting node's address in the join ledger, as
// its enrolment does.
func admit(t *testing.T, n *lifecycle.Node, identity string) {
	t.Helper()
	record := fmt.Sprintf(`admitted:{"admitted_at":"2026-01-02T03:04:05Z","not_after":"0001-01-01T00:00:00Z","replica_id":2,"identity":%q}`, identity)
	if err := n.KV.Put(context.Background(), "__sys:cluster_join_identities/"+spiffe.NodeURI("qrdb.cluster", waitingRaftAddr), []byte(record)); err != nil {
		t.Fatalf("Put: %v", err)
	}
}

// A node that starts to be added introduces itself over the member's own REST
// listener, the member publishes its advertisement, and the node stops asking
// once it is added.
func TestIntroduceWaitingNode_ReachesTheMembersService(t *testing.T) {
	n := joinNodeOver(t, &clusteredHost{LocalBackend: newLocalHost()})
	pki := newIntroductionPKI(t)
	leaf, err := x509.ParseCertificate(pki.waiting.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	admit(t, n, cluster.MemberIdentityFromCertificate(leaf))
	url := serveNodeService(t, n, pki)

	host := &leaderKnown{}
	stop := lifecycle.IntroduceWaitingNode(context.Background(), lifecycle.WaitingNodeConfig{
		ReplicaID: 2, RaftAddr: waitingRaftAddr,
		Peers:     map[uint64]string{1: memberRaftAddr, 2: waitingRaftAddr},
		PeerAdmin: peerAt(url), Identity: &pki.waiting, CACertPool: pki.pool, Host: host,
		Logger: slog.New(slog.DiscardHandler),
	})
	defer stop()

	ctx, cancel := context.WithTimeout(context.Background(), introTimeout)
	defer cancel()
	poll := time.NewTicker(introPoll)
	defer poll.Stop()
	for {
		raw, err := n.KV.Get(ctx, featuregate.AdvertisementPrefix+"2")
		if err == nil && len(raw) > 0 {
			var m cluster.Member
			if err := json.Unmarshal(raw, &m); err != nil {
				t.Fatalf("advertisement %q: %v", raw, err)
			}
			if m.NodeID != 2 || m.Address != waitingRaftAddr || len(m.Features) != len(featuregate.SupportedNames()) {
				t.Fatalf("advertisement = %+v, want the waiting node's own", m)
			}
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("no advertisement for the waiting node: %v", err)
		case <-poll.C:
		}
	}
	host.added.Store(true)
	stop()
	stop() // a second call returns at once
}

// A node with nothing to introduce itself by starts nothing.
func TestIntroduceWaitingNode_WithoutAnIdentityDoesNothing(t *testing.T) {
	pki := newIntroductionPKI(t)
	whole := lifecycle.WaitingNodeConfig{ReplicaID: 2, RaftAddr: waitingRaftAddr, PeerAdmin: peerAt("https://127.0.0.1:1"),
		Peers: map[uint64]string{1: memberRaftAddr}, Identity: &pki.waiting, CACertPool: pki.pool, Host: &leaderKnown{}}
	for name, drop := range map[string]func(*lifecycle.WaitingNodeConfig){
		"identity":   func(c *lifecycle.WaitingNodeConfig) { c.Identity = nil },
		"CA pool":    func(c *lifecycle.WaitingNodeConfig) { c.CACertPool = nil },
		"peer admin": func(c *lifecycle.WaitingNodeConfig) { c.PeerAdmin = nil },
		"host":       func(c *lifecycle.WaitingNodeConfig) { c.Host = nil },
	} {
		t.Run(name, func(t *testing.T) {
			c := whole
			drop(&c)
			lifecycle.IntroduceWaitingNode(context.Background(), c)()
		})
	}
}

// Only a member of a cluster with an authority serves the service.
func TestNodeServiceOptions_WithoutAPieceTheServiceIsOff(t *testing.T) {
	n := joinNodeOver(t, &clusteredHost{LocalBackend: newLocalHost()})
	pool := x509.NewCertPool()
	noKV, noAdmin := &lifecycle.Node{Admin: n.Admin}, &lifecycle.Node{KV: n.KV}
	for name, c := range map[string]lifecycle.NodeServiceConfig{
		"no services":       {ReplicaID: 1, CACertPool: pool},
		"no store":          {ReplicaID: 1, CACertPool: pool, Services: noKV},
		"no membership":     {ReplicaID: 1, CACertPool: pool, Services: noAdmin},
		"no authority":      {ReplicaID: 1, Services: n},
		"no replica number": {CACertPool: pool, Services: n},
	} {
		if opts := lifecycle.NodeServiceOptions(c); opts != nil {
			t.Errorf("%s: %d options, want none", name, len(opts))
		}
	}
}
