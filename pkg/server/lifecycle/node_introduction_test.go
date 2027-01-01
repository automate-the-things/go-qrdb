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
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/nodeintro"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/cert"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/release"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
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

// memberWithCertStore builds a member's services over a seal barrier, and so
// with the certificate store that holds the revocations.
func memberWithCertStore(t *testing.T) *lifecycle.Node {
	t.Helper()
	return memberWithCertStoreOver(t, &clusteredHost{LocalBackend: newLocalHost()})
}

// memberWithCertStoreOver is memberWithCertStore on a given host.
func memberWithCertStoreOver(t *testing.T, host *clusteredHost) *lifecycle.Node {
	t.Helper()
	t.Cleanup(func() { _ = host.Close() })
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	barrier, registry, credSvc := newTestBarrier(t)
	n, err := lifecycle.BuildServices(context.Background(), lifecycle.Infra{
		Host: host, WatchHub: hub, DataDir: t.TempDir(), ClusterTrustDomain: "qrdb.cluster",
		SealBarrier: barrier, BarrierRegistry: registry, CredentialCoreSvc: credSvc,
	})
	if err != nil {
		t.Fatalf("BuildServices: %v", err)
	}
	t.Cleanup(func() { _ = n.Stop(context.Background()) })
	return n
}

// serveNodeService serves the REST listener of a member with the options the
// composition returns for it and with extra, and returns its admin URL.
func serveNodeService(t *testing.T, n *lifecycle.Node, pki introductionPKI, extra ...server.ServerOption) string {
	t.Helper()
	return serveNodeServiceWith(t, n, pki, nil, extra...)
}

// serveNodeServiceWith is serveNodeService with a revocation checker, as a node
// with an authentication middleware has one.
func serveNodeServiceWith(t *testing.T, n *lifecycle.Node, pki introductionPKI, revocation auth.RevocationChecker, extra ...server.ServerOption) string {
	t.Helper()
	opts := lifecycle.NodeServiceOptions(lifecycle.NodeServiceConfig{
		Services: n, ReplicaID: 1, TrustDomain: "qrdb.cluster", CACertPool: pki.pool, Revocation: revocation,
		Logger: slog.New(slog.DiscardHandler),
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
	srv := server.New(cfg, n.KV, n.Admin, append(append(opts, extra...),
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

// admit records identity and the replica number for the waiting node's address
// in the join ledger, as its enrolment does.
func admit(t *testing.T, n *lifecycle.Node, identity string) {
	t.Helper()
	record := fmt.Sprintf(`admitted:{"admitted_at":"2026-01-02T03:04:05Z","not_after":"0001-01-01T00:00:00Z","replica_id":2,"identity":%q}`, identity)
	if err := n.KV.Put(context.Background(), "__sys:cluster_join_identities/"+spiffe.NodeURI("qrdb.cluster", waitingRaftAddr), []byte(record)); err != nil {
		t.Fatalf("Put: %v", err)
	}
	claim := fmt.Sprintf(`{"node_uri":%q,"nonce":"1"}`, spiffe.NodeURI("qrdb.cluster", waitingRaftAddr))
	if err := n.KV.Put(context.Background(), "__sys:cluster_join_members/replica/2", []byte(claim)); err != nil {
		t.Fatalf("Put: %v", err)
	}
}

// A node that starts to be added introduces itself over the member's own REST
// listener, the member publishes its advertisement, and the node stops asking
// once it is added.
func TestIntroduceWaitingNode_ReachesTheMembersService(t *testing.T) {
	n := memberWithCertStore(t)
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

// A member without an authentication middleware reads the revocations from its
// certificate store: a certificate revoked there is refused on both routes.
func TestNodeIntroduction_RevokedWithoutAuthMiddleware(t *testing.T) {
	n := memberWithCertStore(t)
	pki := newIntroductionPKI(t)
	url := serveNodeService(t, n, pki)
	leaf, err := x509.ParseCertificate(pki.waiting.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), introTimeout)
	defer cancel()
	client := nodeintro.NewClient(pki.waiting, pki.pool)
	if _, err := client.Formation(ctx, url); err != nil {
		t.Fatalf("Formation before the revocation: %v", err)
	}
	if _, err := n.CertProv.RevokeCert(ctx, cert.FormatSerial(leaf.SerialNumber)); err != nil {
		t.Fatalf("RevokeCert: %v", err)
	}
	_, formation := client.Formation(ctx, url)
	_, introduction := client.Introduce(ctx, url, nodeintro.Introduction{ReplicaID: 2, Address: waitingRaftAddr})
	for route, err := range map[string]error{"formation": formation, "introduction": introduction} {
		var refused *nodeintro.StatusError
		if !errors.As(err, &refused) || refused.Status != http.StatusUnauthorized {
			t.Errorf("%s with a revoked certificate = %v, want status 401", route, err)
		}
	}
}

// barrierProbe is the sealed-window probe over a node's barrier service.
type barrierProbe struct{ n *lifecycle.Node }

func (p barrierProbe) IsSealed() bool {
	status, err := p.n.Barrier.BarrierStatus(context.Background())
	return err != nil || status.Sealed
}

// A member whose barrier is sealed cannot read the revocations, and answers no
// node whose certificate it has not checked before.
func TestNodeIntroduction_SealedRevocationsAnswerNobody(t *testing.T) {
	n := memberWithCertStore(t)
	pki := newIntroductionPKI(t)
	url := serveNodeServiceWith(t, n, pki, cert.NewRevocationCache(n.CertProv, time.Hour))
	ctx, cancel := context.WithTimeout(context.Background(), introTimeout)
	defer cancel()
	if err := n.Barrier.BarrierSeal(ctx); err != nil {
		t.Fatalf("BarrierSeal: %v", err)
	}
	client := nodeintro.NewClient(pki.waiting, pki.pool)
	_, formation := client.Formation(ctx, url)
	_, introduction := client.Introduce(ctx, url, nodeintro.Introduction{ReplicaID: 2, Address: waitingRaftAddr, ReleaseVersion: release.Version()})
	for route, err := range map[string]error{"formation": formation, "introduction": introduction} {
		var refused *nodeintro.StatusError
		if !errors.As(err, &refused) || refused.Status != http.StatusServiceUnavailable || refused.Reason != "certificate revocation status unavailable" {
			t.Errorf("%s with the revocations sealed = %v, want status 503 for them", route, err)
		}
	}
}

// A member whose barrier is sealed still says that it is in a cluster to a node
// whose certificate it has checked, and takes no introduction: nothing is
// written for a node it would otherwise advertise.
func TestNodeIntroduction_SealedWindowWritesNothing(t *testing.T) {
	n := memberWithCertStore(t)
	pki := newIntroductionPKI(t)
	leaf, err := x509.ParseCertificate(pki.waiting.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	admit(t, n, cluster.MemberIdentityFromCertificate(leaf))
	url := serveNodeServiceWith(t, n, pki, cert.NewRevocationCache(n.CertProv, time.Hour), server.WithSealedWindowProbe(barrierProbe{n}))
	ctx, cancel := context.WithTimeout(context.Background(), introTimeout)
	defer cancel()
	client := nodeintro.NewClient(pki.waiting, pki.pool)
	if _, err := client.Formation(ctx, url); err != nil {
		t.Fatalf("Formation while the barrier is open: %v", err)
	}
	if err := n.Barrier.BarrierSeal(ctx); err != nil {
		t.Fatalf("BarrierSeal: %v", err)
	}

	if answer, err := client.Formation(ctx, url); err != nil || !answer.InCluster {
		t.Errorf("Formation of a sealed member = %+v, %v; want that it is in a cluster", answer, err)
	}
	var refused *nodeintro.StatusError
	_, err = client.Introduce(ctx, url, nodeintro.Introduction{ReplicaID: 2, Address: waitingRaftAddr, ReleaseVersion: release.Version()})
	if !errors.As(err, &refused) || refused.Status != http.StatusServiceUnavailable {
		t.Errorf("Introduce at a sealed member = %v, want status 503", err)
	}
	keys, err := n.KV.List(ctx, featuregate.AdvertisementPrefix)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(keys) != 0 {
		t.Errorf("a sealed member wrote %v", keys)
	}
}

// startsBeforePut runs start right before a leased write.
type startsBeforePut struct {
	service.MVCCKVServicer
	start func()
}

func (s startsBeforePut) PutWithLease(ctx context.Context, key string, value []byte, leaseID int64) (*service.KeyValue, error) {
	s.start()
	return s.MVCCKVServicer.PutWithLease(ctx, key, value, leaseID)
}

// startsBeforeReplace runs start right before a transaction that replaces a
// value.
type startsBeforeReplace struct {
	service.TransactionServicer
	start func()
}

func (s startsBeforeReplace) Execute(ctx context.Context, compares []service.Compare, success, failure []service.Op) (*service.TransactionResponse, error) {
	if slices.ContainsFunc(compares, func(c service.Compare) bool { return c.Target == service.CompareValue }) {
		s.start()
	}
	return s.TransactionServicer.Execute(ctx, compares, success, failure)
}

// A node that is added and starts while an introduction of it is still being
// answered keeps the advertisement it wrote, under its own lease.
func TestNodeIntroduction_LateOneKeepsTheStartedNodesRecord(t *testing.T) {
	stg, err := lifecycle.NewLocalStorage(database.BackendMemory, t.TempDir(), nil, qrdbconfig.StorageConfig{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stg.Close() })
	eng, err := lifecycle.NewLocalEngine(database.BackendMemory, stg, nil, lease.NewLessor())
	if err != nil {
		t.Fatal(err)
	}
	host := &clusteredHost{LocalBackend: backend.NewLocalBackend(eng)}
	n := memberWithCertStoreOver(t, host)
	pki := newIntroductionPKI(t)
	leaf, err := x509.ParseCertificate(pki.waiting.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	admit(t, n, cluster.MemberIdentityFromCertificate(leaf))
	ctx, cancel := context.WithTimeout(context.Background(), introTimeout)
	defer cancel()
	const key = featuregate.AdvertisementPrefix + "2"
	record, err := json.Marshal(cluster.Member{NodeID: 2, Address: waitingRaftAddr, Features: featuregate.SupportedNames(), ReleaseVersion: release.Version()})
	if err != nil {
		t.Fatal(err)
	}
	mvcc := n.MVCC
	var own int64
	startNode := sync.OnceFunc(func() {
		host.waitingAdded.Store(true)
		granted, err := n.Lease.Grant(ctx, 600)
		if err != nil {
			t.Errorf("Grant: %v", err)
			return
		}
		own = granted.ID
		if _, err := mvcc.PutWithLease(ctx, key, record, own); err != nil {
			t.Errorf("PutWithLease: %v", err)
		}
	})
	var late atomic.Bool
	start := func() {
		if late.Load() {
			startNode()
		}
	}
	n.MVCC = startsBeforePut{mvcc, start}
	n.Transaction = startsBeforeReplace{n.Transaction, start}
	url := serveNodeService(t, n, pki)
	client := nodeintro.NewClient(pki.waiting, pki.pool)
	waiting := nodeintro.Introduction{ReplicaID: 2, Address: waitingRaftAddr, Features: featuregate.SupportedNames(), ReleaseVersion: release.Version()}
	for _, isLate := range []bool{false, true} {
		late.Store(isLate)
		if _, err := client.Introduce(ctx, url, waiting); err != nil {
			t.Fatalf("Introduce (late: %t): %v", isLate, err)
		}
	}
	if own == 0 {
		t.Fatal("the node did not start while an introduction was written")
	}
	if got, err := mvcc.Get(ctx, key); err != nil || !bytes.Equal(got, record) {
		t.Errorf("the record = %s, %v; want the one the started node wrote", got, err)
	}
	if err := n.Lease.Revoke(ctx, own); err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	var gone *service.KeyNotFoundError
	if got, err := mvcc.Get(ctx, key); !errors.As(err, &gone) {
		t.Errorf("without the started node's lease the record = %s, %v; want none", got, err)
	}
}

// heldSeal is a cluster seal that holds the node until released.
type heldSeal struct {
	server.ClusterSeal
	released atomic.Bool
}

func (s *heldSeal) Refusing() bool { return !s.released.Load() }

func (*heldSeal) Status(clusterseal.Barrier) clusterseal.Status {
	return clusterseal.Status{Active: true, Local: clusterseal.LocalHeld}
}

// A member a cluster seal holds says that it is in a cluster and takes no
// introduction, though its own barrier is open. It takes one once released.
func TestNodeIntroduction_HeldMemberWritesNothing(t *testing.T) {
	n := memberWithCertStore(t)
	pki := newIntroductionPKI(t)
	leaf, err := x509.ParseCertificate(pki.waiting.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	admit(t, n, cluster.MemberIdentityFromCertificate(leaf))
	seal := &heldSeal{}
	url := serveNodeService(t, n, pki, server.WithSealedWindowProbe(barrierProbe{n}), server.WithClusterSeal(seal))
	ctx, cancel := context.WithTimeout(context.Background(), introTimeout)
	defer cancel()
	client := nodeintro.NewClient(pki.waiting, pki.pool)
	if answer, err := client.Formation(ctx, url); err != nil || !answer.InCluster {
		t.Errorf("Formation of a held member = %+v, %v; want that it is in a cluster", answer, err)
	}
	waiting := nodeintro.Introduction{ReplicaID: 2, Address: waitingRaftAddr, ReleaseVersion: release.Version()}
	var refused *nodeintro.StatusError
	if _, err = client.Introduce(ctx, url, waiting); !errors.As(err, &refused) || refused.Status != http.StatusServiceUnavailable {
		t.Errorf("Introduce at a held member = %v, want status 503", err)
	}
	keys, err := n.KV.List(ctx, featuregate.AdvertisementPrefix)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(keys) != 0 {
		t.Errorf("a held member wrote %v", keys)
	}
	seal.released.Store(true)
	if _, err := client.Introduce(ctx, url, waiting); err != nil {
		t.Errorf("Introduce at the released member = %v", err)
	}
}

// Only a member of a cluster with an authority and a source of revocations
// serves the service.
func TestNodeServiceOptions_WithoutAPieceTheServiceIsOff(t *testing.T) {
	n := memberWithCertStore(t)
	pool := x509.NewCertPool()
	noKV := &lifecycle.Node{Admin: n.Admin, CertProv: n.CertProv}
	noAdmin := &lifecycle.Node{KV: n.KV, CertProv: n.CertProv}
	noRevocations := joinNodeOver(t, &clusteredHost{LocalBackend: newLocalHost()})
	for name, c := range map[string]lifecycle.NodeServiceConfig{
		"no services":       {ReplicaID: 1, TrustDomain: "qrdb.cluster", CACertPool: pool},
		"no store":          {ReplicaID: 1, TrustDomain: "qrdb.cluster", CACertPool: pool, Services: noKV},
		"no membership":     {ReplicaID: 1, TrustDomain: "qrdb.cluster", CACertPool: pool, Services: noAdmin},
		"no authority":      {ReplicaID: 1, TrustDomain: "qrdb.cluster", Services: n},
		"no replica number": {TrustDomain: "qrdb.cluster", CACertPool: pool, Services: n},
		"no revocations":    {ReplicaID: 1, TrustDomain: "qrdb.cluster", CACertPool: pool, Services: noRevocations},
		"no trust domain":   {ReplicaID: 1, CACertPool: pool, Services: n},
		"a malformed one":   {ReplicaID: 1, TrustDomain: "Not A Domain", CACertPool: pool, Services: n},
	} {
		if opts := lifecycle.NodeServiceOptions(c); opts != nil {
			t.Errorf("%s: %d options, want none", name, len(opts))
		}
	}
}
