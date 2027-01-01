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

package clusterkeys_test

import (
	"context"
	"crypto/tls"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterkeys"
	"github.com/jeremyhahn/go-qrdb/pkg/keydelivery"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/release"
	"github.com/jeremyhahn/go-qrdb/pkg/release/releasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
)

// TestHandler_RealTLS_AuthOff_NodeCertDelivers runs a key delivery over a
// real TLS listener configured the way qrdbd configures its shared listener
// when user authentication is off: the client certificate is requested and
// verified against the cluster CA if given (VerifyClientCertIfGiven), never
// required at the handshake. No peer certificate is injected: the receiver
// sees exactly what TLS delivered. A sender presenting its node certificate
// imports the tenant key on the follower; a request without a certificate
// completes the handshake and is refused 401 by the receiver itself.
func TestHandler_RealTLS_AuthOff_NodeCertDelivers(t *testing.T) {
	ctx := context.Background()
	f := newRealTLSFixture(t)

	// Without a certificate: the handshake succeeds (auth off keeps
	// certificate-less requests working) and the receiver refuses 401.
	bare := f.srv.Client()
	resp, err := bare.Post(f.srv.URL+"/v1/cluster/keydelivery", "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatalf("POST without certificate: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("delivery without certificate: status %d, want 401", resp.StatusCode)
	}

	// With the leader's node certificate, offering the key-delivery
	// protocols as the production sender does: the full delivery succeeds.
	sender := f.sender(t, f.nodeClient(t, keydelivery.Protocols, false))
	if err := sender.DistributeTenantKey(ctx, f.dist, f.leaderBarrier, "leader-node-1"); err != nil {
		t.Fatalf("DistributeTenantKey over real TLS with a node certificate: %v", err)
	}
	if _, err := f.followerReg.GetTenant("tenant-tls"); err != nil {
		t.Fatalf("follower tenant barrier not imported: %v", err)
	}
}

// realTLSFixture is a follower's key receiver behind a real TLS listener
// offering, as the REST listener of a key-receiving node does, h2 and
// http/1.1 followed by keydelivery.Protocols, and the leader state that
// delivers to it.
type realTLSFixture struct {
	srv           *httptest.Server
	ca            *testCABundle
	leader        *testNodeBundle
	followerReg   *seal.BarrierRegistry
	leaderBarrier *seal.StorageBarrier
	dist          *placement.Placement
}

func newRealTLSFixture(t *testing.T) *realTLSFixture {
	t.Helper()
	leaderReg, leaderAlloc := newTestRegistry(t)
	initTestSystemBarrier(t, leaderReg)
	leaderDataRoot := t.TempDir()
	leaderBarrier := initLeaderTenant(t, leaderReg, leaderAlloc, "tenant-tls")

	ca := newTestCA(t)
	leader := newTestNodeCert(t, ca, "cluster.local", "leader-node-1")
	follower := newTestNodeCert(t, ca, "cluster.local", "follower-node-1")
	followerDataRoot := t.TempDir()
	p := newTestPlacement("tenant-tls", "db-main", 1, 2, "follower-node-1", followerDataRoot)
	followerReg, followerAlloc := newTestRegistry(t)
	initTestSystemBarrier(t, followerReg)
	sealtest.ReserveVolumeTenant(t, followerAlloc, "tenant-tls")

	kd := newTestKDReceiver(t, follower.key, "follower-node-1")
	recv, err := clusterkeys.NewReceiver(
		kd, followerReg, &staticPlacementGetter{p: p},
		"cluster.local", "follower-node-1",
		ca.pool, nil, nil, follower.pem,
		newTestLogger(),
	)
	if err != nil {
		t.Fatalf("clusterkeys.NewReceiver: %v", err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/cluster/nodekey", recv.NodeKeyHandler())
	mux.HandleFunc("/v1/cluster/keydelivery", recv.Handler())
	srv := httptest.NewUnstartedServer(mux)
	srv.TLS = &tls.Config{
		MinVersion: tls.VersionTLS13,
		ClientAuth: tls.VerifyClientCertIfGiven,
		ClientCAs:  ca.pool,
		NextProtos: append([]string{"h2", "http/1.1"}, keydelivery.Protocols...),
	}
	keydelivery.ServeProtocols(srv.Config)
	srv.StartTLS()
	t.Cleanup(srv.Close)

	return &realTLSFixture{
		srv:           srv,
		ca:            ca,
		leader:        leader,
		followerReg:   followerReg,
		leaderBarrier: leaderBarrier,
		dist: &placement.Placement{
			TenantID:        "tenant-tls",
			Database:        "db-main",
			ShardID:         1,
			RF:              2,
			LeaderReplicaID: 1,
			Replicas: []placement.Replica{
				{ReplicaID: 1, NodeID: "leader-node-1", RaftAddr: "leader-node-1:9000", DataRoot: leaderDataRoot},
				{ReplicaID: 2, NodeID: "follower-node-1", RaftAddr: "follower-node-1:9000", DataRoot: followerDataRoot},
			},
		},
	}
}

// nodeClient returns a client presenting the leader's node certificate and
// offering protos by ALPN; forceH2 lets net/http offer h2 and http/1.1.
func (f *realTLSFixture) nodeClient(t *testing.T, protos []string, forceH2 bool) *http.Client {
	t.Helper()
	base, ok := f.srv.Client().Transport.(*http.Transport)
	if !ok {
		t.Fatalf("httptest client transport is %T", f.srv.Client().Transport)
	}
	tr := base.Clone()
	tr.ForceAttemptHTTP2 = forceH2
	tr.TLSClientConfig.NextProtos = append([]string(nil), protos...)
	tr.TLSClientConfig.Certificates = []tls.Certificate{{
		Certificate: [][]byte{f.leader.cert.Raw},
		PrivateKey:  f.leader.key,
	}}
	return &http.Client{Transport: tr}
}

func (f *realTLSFixture) sender(t *testing.T, client *http.Client) *clusterkeys.Sender {
	t.Helper()
	resolver := &staticURLResolver{raftAddr: "follower-node-1:9000", adminURL: f.srv.URL}
	sender, err := clusterkeys.NewSender(resolver, client, f.ca.pool, "cluster.local", nil, nil, newTestLogger())
	if err != nil {
		t.Fatalf("NewSender: %v", err)
	}
	return sender
}

// TestHandler_RealTLS_UnknownProtocolRefusedByHandshake pins SPEC rolling
// upgrades clauses (2) and (3) on key delivery: a peer offering only a
// key-delivery wire version this node does not speak is refused by the TLS
// handshake with the no_application_protocol alert (120), and the sender
// surfaces that as the same *clusterkeys.WireVersionError a 426 answer
// yields (no common wire version, whatever the releases), never a release
// gap, a transport or a decode error.
func TestHandler_RealTLS_UnknownProtocolRefusedByHandshake(t *testing.T) {
	f := newRealTLSFixture(t)
	offered := []string{"qrdb-keydelivery/0-test"}

	conn, err := tls.Dial("tcp", f.srv.Listener.Addr().String(), &tls.Config{
		MinVersion: tls.VersionTLS13,
		RootCAs:    f.srv.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs,
		NextProtos: offered,
	})
	if err == nil {
		_ = conn.Close()
		t.Fatal("handshake offering only an unknown key-delivery protocol succeeded, want the no_application_protocol alert")
	}
	if !strings.Contains(err.Error(), "no application protocol") {
		t.Fatalf("handshake error = %v, want the no_application_protocol alert", err)
	}

	t.Cleanup(releasetest.Set("0.58.0-alpha"))
	sender := f.sender(t, f.nodeClient(t, offered, false))
	replica := placement.Replica{ReplicaID: 2, NodeID: "follower-node-1", RaftAddr: "follower-node-1:9000"}
	err = sender.Deliver(context.Background(), replica, followerMeta(), []byte("key"))
	if !errors.Is(err, clusterkeys.ErrDelivery) {
		t.Fatalf("Deliver = %v, want ErrDelivery", err)
	}
	var wv *clusterkeys.WireVersionError
	if !errors.As(err, &wv) {
		t.Fatalf("Deliver = %v, want *clusterkeys.WireVersionError", err)
	}
	var gap *release.GapError
	if errors.As(err, &gap) {
		t.Fatalf("Deliver = %v, want no *release.GapError for a wire-version refusal", err)
	}
	if wv.Channel != "key-delivery" || wv.Local != "0.58.0-alpha" || wv.Peer != "" || len(wv.PeerProtocols) != 0 {
		t.Fatalf("WireVersionError = %+v, want channel key-delivery, local 0.58.0-alpha, peer release and protocols unknown", wv)
	}
	if !slices.Equal(wv.Offered, keydelivery.Protocols) {
		t.Fatalf("WireVersionError.Offered = %v, want %v", wv.Offered, keydelivery.Protocols)
	}
}

// TestHandler_RealTLS_PreviousWireVersionRefused pins that a node of an earlier
// build, which speaks key-delivery wire version 1 only, is refused over real
// TLS with the typed wire-version error and before its envelope is read: by the
// handshake when version 1 is all it offers, and by the handler (426, where a
// decoded "{}" would be 400) when only its request header says so.
func TestHandler_RealTLS_PreviousWireVersionRefused(t *testing.T) {
	const previous = "qrdb-keydelivery/1"
	f := newRealTLSFixture(t)
	replica := placement.Replica{ReplicaID: 2, NodeID: "follower-node-1", RaftAddr: "follower-node-1:9000"}

	err := f.sender(t, f.nodeClient(t, []string{previous}, false)).
		Deliver(context.Background(), replica, followerMeta(), []byte("key"))
	var wv *clusterkeys.WireVersionError
	if !errors.Is(err, clusterkeys.ErrDelivery) || !errors.As(err, &wv) {
		t.Fatalf("Deliver = %v, want ErrDelivery with *clusterkeys.WireVersionError", err)
	}
	if wv.Channel != "key-delivery" {
		t.Fatalf("WireVersionError.Channel = %q, want key-delivery", wv.Channel)
	}

	req, err := http.NewRequest(http.MethodPost, f.srv.URL+"/v1/cluster/keydelivery", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set(keydelivery.HeaderWireVersions, previous)
	resp, err := f.nodeClient(t, keydelivery.Protocols, false).Do(req)
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUpgradeRequired {
		t.Fatalf("a header naming %s only: status %d, want 426", previous, resp.StatusCode)
	}
}

// TestCheckTenantKeyDelivery_RealTLS pins what the check before a placement is
// stored refuses: a replica whose node shares no key-delivery wire version
// with this one, named in the error. It ships no key, and a replica the
// delivery has no address or nothing to ship for is no refusal.
func TestCheckTenantKeyDelivery_RealTLS(t *testing.T) {
	ctx := context.Background()
	f := newRealTLSFixture(t)
	current := f.nodeClient(t, keydelivery.Protocols, false)
	previous := f.nodeClient(t, []string{"qrdb-keydelivery/1"}, false)

	err := f.sender(t, previous).CheckTenantKeyDelivery(ctx, f.dist, f.leaderBarrier, "leader-node-1")
	var wv *clusterkeys.WireVersionError
	if !errors.As(err, &wv) {
		t.Fatalf("CheckTenantKeyDelivery = %v, want *clusterkeys.WireVersionError", err)
	}
	if wv.PeerNode != "follower-node-1" || !strings.Contains(err.Error(), "the peer node follower-node-1 (release") {
		t.Fatalf("CheckTenantKeyDelivery = %v (PeerNode %q), want the refused node named", err, wv.PeerNode)
	}

	uninitialized := newTestSystemBarrier(t)
	ownKey := newTestSystemBarrier(t)
	if err := ownKey.Initialize(ctx, seal.Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	unresolved := &placement.Placement{TenantID: "tenant-tls", Database: "db-main", ShardID: 1, RF: 1,
		Replicas: []placement.Replica{{ReplicaID: 2, NodeID: "follower-node-1", RaftAddr: "elsewhere:9000"}}}
	for name, tc := range map[string]struct {
		client  *http.Client
		p       *placement.Placement
		barrier *seal.StorageBarrier
	}{
		"common wire version":          {current, f.dist, f.leaderBarrier},
		"barrier without a key":        {previous, f.dist, uninitialized},
		"own key on every node":        {previous, f.dist, ownKey},
		"replica without an admin URL": {previous, unresolved, f.leaderBarrier},
		"only replica is the node's":   {previous, &placement.Placement{Replicas: f.dist.Replicas[:1]}, f.leaderBarrier},
	} {
		if err := f.sender(t, tc.client).CheckTenantKeyDelivery(ctx, tc.p, tc.barrier, "leader-node-1"); err != nil {
			t.Errorf("%s: CheckTenantKeyDelivery = %v, want nil", name, err)
		}
	}
	if _, err := f.followerReg.GetTenant("tenant-tls"); err == nil {
		t.Fatal("the check delivered the tenant's key")
	}
}

// TestCheckTenantKeyDelivery_NodeDoesNotAnswer pins that a replica whose node
// has an admin URL but gives no node key when asked -- nothing listens there,
// or it answers without one -- is refused with an error that matches
// ErrNodeKeyFetch and names the node and not its address, and that the same
// check passes once the node answers.
func TestCheckTenantKeyDelivery_NodeDoesNotAnswer(t *testing.T) {
	ctx := context.Background()
	f := newRealTLSFixture(t)
	client := f.nodeClient(t, keydelivery.Protocols, false)
	resolver := &staticURLResolver{raftAddr: "follower-node-1:9000"}
	sender, err := clusterkeys.NewSender(resolver, client, f.ca.pool, "cluster.local", nil, nil, newTestLogger())
	if err != nil {
		t.Fatalf("NewSender: %v", err)
	}
	stopped := httptest.NewServer(http.NotFoundHandler())
	stopped.Close()
	starting := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(starting.Close)

	for name, url := range map[string]string{"unreachable": stopped.URL, "no node key": starting.URL} {
		resolver.adminURL = url
		err := sender.CheckTenantKeyDelivery(ctx, f.dist, f.leaderBarrier, "leader-node-1")
		if !errors.Is(err, clusterkeys.ErrNodeKeyFetch) {
			t.Errorf("%s: CheckTenantKeyDelivery = %v, want ErrNodeKeyFetch", name, err)
			continue
		}
		if msg := err.Error(); !strings.Contains(msg, `node "follower-node-1" did not answer`) ||
			strings.Contains(msg, strings.TrimPrefix(url, "http://")) {
			t.Errorf("%s: message %q, want the node named and not its address", name, msg)
		}
	}

	resolver.adminURL = f.srv.URL
	if err := sender.CheckTenantKeyDelivery(ctx, f.dist, f.leaderBarrier, "leader-node-1"); err != nil {
		t.Fatalf("CheckTenantKeyDelivery once the node answers: %v", err)
	}
}

// TestHandler_RealTLS_ProtocolNotNegotiatedRefusedBeforeDecode pins the
// receiver's own check: an authenticated peer whose connection negotiated
// h2, http/1.1 or no ALPN protocol at all reaches the handler but speaks no
// key-delivery wire version, so it is refused (426) before the body is
// decoded: its "{}" would otherwise be a malformed envelope (400).
func TestHandler_RealTLS_ProtocolNotNegotiatedRefusedBeforeDecode(t *testing.T) {
	f := newRealTLSFixture(t)
	for _, tc := range []struct {
		name      string
		protos    []string
		forceH2   bool
		wantProto string
	}{
		{name: "no ALPN", wantProto: "HTTP/1.1"},
		{name: "http/1.1", protos: []string{"http/1.1"}, wantProto: "HTTP/1.1"},
		{name: "h2", forceH2: true, wantProto: "HTTP/2.0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := f.nodeClient(t, tc.protos, tc.forceH2)
			resp, err := client.Post(f.srv.URL+"/v1/cluster/keydelivery", "application/json", strings.NewReader("{}"))
			if err != nil {
				t.Fatalf("POST: %v", err)
			}
			_ = resp.Body.Close()
			if resp.Proto != tc.wantProto {
				t.Fatalf("negotiated %s, want %s", resp.Proto, tc.wantProto)
			}
			if resp.StatusCode != http.StatusUpgradeRequired {
				t.Fatalf("delivery without the key-delivery protocol: status %d, want 426", resp.StatusCode)
			}
			// HTTP/2 drops the connection-specific Upgrade header.
			if got := resp.Header.Get("Upgrade"); resp.ProtoMajor == 1 && got != keydelivery.ProtocolV2 {
				t.Fatalf("Upgrade = %q, want %q", got, keydelivery.ProtocolV2)
			}
		})
	}
}

// TestSender_RealTLS_ProtocolNotNegotiatedIsWireVersionError: a delivery
// over a connection that negotiated no key-delivery wire version is answered
// 426 by the real receiver, and the sender surfaces it as a
// *clusterkeys.WireVersionError naming the wire versions on both sides and
// the recipient's release, never as a *release.GapError: the two releases
// may be adjacent, the channel simply negotiated no common wire version.
func TestSender_RealTLS_ProtocolNotNegotiatedIsWireVersionError(t *testing.T) {
	t.Cleanup(releasetest.Set("0.58.0-alpha"))
	f := newRealTLSFixture(t)
	sender := f.sender(t, f.nodeClient(t, nil, false))
	replica := placement.Replica{ReplicaID: 2, NodeID: "follower-node-1", RaftAddr: "follower-node-1:9000"}

	err := sender.Deliver(context.Background(), replica, followerMeta(), []byte("key"))
	if !errors.Is(err, clusterkeys.ErrDelivery) {
		t.Fatalf("Deliver = %v, want ErrDelivery", err)
	}
	var gap *release.GapError
	if errors.As(err, &gap) {
		t.Fatalf("Deliver = %v, want no *release.GapError for an unnegotiated wire version", err)
	}
	var wv *clusterkeys.WireVersionError
	if !errors.As(err, &wv) {
		t.Fatalf("Deliver = %v, want *clusterkeys.WireVersionError", err)
	}
	if wv.Channel != "key-delivery" || wv.Local != "0.58.0-alpha" || wv.Peer != "0.58.0-alpha" {
		t.Fatalf("WireVersionError = %+v, want channel key-delivery, both releases 0.58.0-alpha", wv)
	}
	if !slices.Equal(wv.Offered, keydelivery.Protocols) || !slices.Equal(wv.PeerProtocols, keydelivery.Protocols) {
		t.Fatalf("WireVersionError = %+v, want offered and peer protocols %v", wv, keydelivery.Protocols)
	}
}
