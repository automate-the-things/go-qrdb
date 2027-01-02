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

package quic

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/quiclink"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward/replicaforwardtest"
)

// newLinkForwarder returns a forwarder that knows targets.
func newLinkForwarder(t *testing.T, ca *replicaforwardtest.CA, targets ...*quicTarget) *FrameForwarder {
	t.Helper()
	var members replicaforwardtest.Members
	for i, qt := range targets {
		members = append(members, cluster.Member{NodeID: uint64(i + 1), Address: qt.raftAddr,
			APIEndpoints: map[cluster.APIProtocol]string{cluster.APIProtocolQUIC: qt.addr}})
	}
	f := NewFrameForwarder(replicaforward.Config{
		Locator: replicaforward.NewLocator(members, replicaforward.NewLeaderCache(), "raft-a", nil),
		RootCAs: ca.Pool, Timeout: 20 * time.Second,
	}, ca.TLS(t, "node-a"))
	t.Cleanup(f.Close)
	return f
}

// forwardPutTo forwards a kv.Put to target and fails unless target answers it.
func forwardPutTo(t *testing.T, f *FrameForwarder, target *quicTarget) {
	t.Helper()
	st, body, ok := f.ForwardToLeader(context.Background(), &auth.Identity{Subject: "alice", TenantID: "acme"}, "kv.Put", "orders", putPayload(t), target.raftAddr)
	if !ok || st != wire.StatusOK || string(body) != "served by "+target.raftAddr {
		t.Fatalf("forward to %s = %s %q, forwarded %v; want its answer", target.raftAddr, wire.StatusName(st), body, ok)
	}
}

// TestFrameForwarder_OneSocketForEveryTarget: the socket is made at the first
// forward, and the forwards to every target leave from it.
func TestFrameForwarder_OneSocketForEveryTarget(t *testing.T) {
	ca := replicaforwardtest.NewCA(t)
	b := startQUICTarget(t, ca, "node-1", "raft-b")
	c := startQUICTarget(t, ca, "node-2", "raft-c")
	f := newLinkForwarder(t, ca, b, c)
	if f.link != nil || f.udp != nil {
		t.Fatal("the forwarder made its endpoint before the first forward")
	}

	forwardPutTo(t, f, b)
	forwardPutTo(t, f, c)
	forwardPutTo(t, f, b)
	fromB, fromC := b.lastSeen(t).from, c.lastSeen(t).from
	if fromB == "" || fromB != fromC {
		t.Fatalf("the targets were reached from %q and %q; want one socket", fromB, fromC)
	}
}

// TestFrameForwarder_HoldsNoConnectionOfItsOwn: the connection forwards run on
// is the one the endpoint keeps for the target. The endpoint hands out the same
// one without another handshake, a forward after it ended runs on the
// endpoint's next one, and closing the forwarder ends it as the endpoint's
// close.
func TestFrameForwarder_HoldsNoConnectionOfItsOwn(t *testing.T) {
	ca := replicaforwardtest.NewCA(t)
	cfg, handshakes := replicaforwardtest.RefuseHandshakes(ca.TLS(t, "node-1"), 0)
	b := startQUICTargetTLS(t, cfg, "raft-b")
	f := newLinkForwarder(t, ca, b)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	forwardPutTo(t, f, b)
	first := keptPeer(ctx, t, f, b.addr)
	forwardPutTo(t, f, b)
	if again := keptPeer(ctx, t, f, b.addr); again != first || handshakes.Load() != 1 {
		t.Fatalf("two forwards took %d handshakes, one connection %v; want the endpoint's one", handshakes.Load(), again == first)
	}

	_ = first.Close()
	forwardPutTo(t, f, b)
	second := keptPeer(ctx, t, f, b.addr)
	if second == first || handshakes.Load() != 2 {
		t.Fatalf("a forward after the connection ended: %d handshakes, a new connection %v; want the endpoint's next one", handshakes.Load(), second != first)
	}

	f.Close()
	select {
	case <-second.Context().Done():
	case <-ctx.Done():
		t.Fatal("the connection outlived the forwarder")
	}
	var closed *quiclink.EndpointClosedError
	if cause := context.Cause(second.Context()); !errors.As(cause, &closed) {
		t.Fatalf("the connection ended with %v; want the endpoint's close", cause)
	}
}

// TestFrameForwarder_ATargetOfAnotherCAIsSentNothing: a target whose
// certificate does not chain to the forwarder's CA pool fails the handshake on
// that check, and no request reaches it.
func TestFrameForwarder_ATargetOfAnotherCAIsSentNothing(t *testing.T) {
	b := startQUICTarget(t, replicaforwardtest.NewCA(t), "node-1", "raft-b")
	f := newLinkForwarder(t, replicaforwardtest.NewCA(t), b)
	f.cfg.Timeout = 8 * time.Second // half of it is spent repeating the handshake

	_, err := f.stream(context.Background(), b.addr)
	var unknown x509.UnknownAuthorityError
	if !errors.As(err, &unknown) {
		t.Fatalf("stream error = %v; want the target's certificate refused", err)
	}
	if n := b.calls.Load(); n != 0 {
		t.Fatalf("the target was sent %d requests; want none", n)
	}
}

// TestFrameForwarder_PresentsAReloadedCertificate: a node whose certificate
// comes from a callback, as one that reloads it does, presents what the
// callback returns.
func TestFrameForwarder_PresentsAReloadedCertificate(t *testing.T) {
	ca := replicaforwardtest.NewCA(t)
	b := startQUICTarget(t, ca, "node-1", "raft-b")
	f := newLinkForwarder(t, ca, b)
	var asked atomic.Int32
	cert := &f.nodeTLS.Certificates[0]
	f.nodeTLS.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
		asked.Add(1)
		return cert, nil
	}

	forwardPutTo(t, f, b)
	if asked.Load() == 0 {
		t.Fatal("the forwarder did not ask the callback for its certificate")
	}
}
