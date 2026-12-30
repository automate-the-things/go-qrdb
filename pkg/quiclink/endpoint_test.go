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

package quiclink

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	quicgo "github.com/quic-go/quic-go"

	"github.com/jeremyhahn/go-qrdb/pkg/tlsconfig"
)

// waitFor bounds every wait of a test that is expected to succeed.
const waitFor = 20 * time.Second

// testCA issues the certificates of one trust domain.
type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pool *x509.CertPool
}

func newTestCA(t *testing.T) *testCA {
	t.Helper()
	ca := &testCA{pool: x509.NewCertPool()}
	ca.cert, ca.key = sign(t, &x509.Certificate{
		Subject:               pkix.Name{CommonName: "test ca"},
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}, nil)
	ca.pool.AddCert(ca.cert)
	return ca
}

// sign signs tmpl with ca, or with its own key when ca is nil.
func sign(t *testing.T, tmpl *x509.Certificate, ca *testCA) (*x509.Certificate, *ecdsa.PrivateKey) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl.SerialNumber = big.NewInt(time.Now().UnixNano())
	tmpl.NotBefore, tmpl.NotAfter = time.Now().Add(-time.Hour), time.Now().Add(time.Hour)
	parent, signer := tmpl, key
	if ca != nil {
		parent, signer = ca.cert, ca.key
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, key.Public(), signer)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return cert, key
}

func (ca *testCA) leaf(t *testing.T, name string) *tls.Certificate {
	t.Helper()
	cert, key := sign(t, &x509.Certificate{
		Subject:     pkix.Name{CommonName: name},
		DNSNames:    []string{"localhost"},
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}, ca)
	return &tls.Certificate{Certificate: [][]byte{cert.Raw}, PrivateKey: key, Leaf: cert}
}

// tls returns the constructor's configuration of both roles: cert is presented
// and the other end is verified against ca.
func (ca *testCA) tls(t *testing.T, cert *tls.Certificate) *tlsconfig.QUICEndpoint {
	t.Helper()
	pair, err := tlsconfig.QUIC(tlsconfig.QUICOptions{
		Server: &tlsconfig.ServerOptions{
			Certificates: []tls.Certificate{*cert},
			ClientAuth:   tls.RequireAndVerifyClientCert,
			ClientCAs:    ca.pool,
			NextProtos:   []string{"test"},
		},
		Client: &tlsconfig.ClientOptions{
			RootCAs:     ca.pool,
			ServerName:  "localhost",
			Certificate: cert,
			NextProtos:  []string{"test"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return pair
}

func newSocket(t *testing.T) net.PacketConn {
	t.Helper()
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pc.Close() })
	return pc
}

// asked is one call of an endpoint's Authorize.
type asked struct {
	peer  *Peer
	chain []*x509.Certificate
}

// party is an endpoint that records what its Authorize was asked.
type party struct {
	*Endpoint
	asked chan asked
	// refuse, when set, is what Authorize answers.
	refuse error
}

// newParty opens an accepting endpoint that presents a certificate of ca named
// name. Each edit changes the configuration first.
func newParty(t *testing.T, ca *testCA, name string, refuse error, edits ...func(*Config)) *party {
	t.Helper()
	p := &party{asked: make(chan asked, 16), refuse: refuse}
	cfg := Config{
		PacketConn: newSocket(t),
		TLS:        ca.tls(t, ca.leaf(t, name)),
		Accept:     true,
		Logger:     slog.New(slog.DiscardHandler),
		Authorize: func(_ context.Context, peer *Peer, chain []*x509.Certificate) error {
			p.asked <- asked{peer: peer, chain: chain}
			return p.refuse
		},
	}
	for _, edit := range edits {
		edit(&cfg)
	}
	e, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.Close() })
	p.Endpoint = e
	return p
}

// next returns the next call of the party's Authorize.
func (p *party) next(t *testing.T) asked {
	t.Helper()
	select {
	case a := <-p.asked:
		return a
	case <-time.After(waitFor):
		t.Fatal("Authorize was not asked")
		return asked{}
	}
}

// notAsked fails when the party's Authorize was asked about anyone.
func (p *party) notAsked(t *testing.T) {
	t.Helper()
	select {
	case a := <-p.asked:
		t.Errorf("Authorize was asked about %s", a.peer.RemoteAddr())
	default:
	}
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	t.Cleanup(cancel)
	return ctx
}

func mustDial(t *testing.T, from, to *party) *Peer {
	t.Helper()
	peer, err := from.Dial(testContext(t), to.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	return peer
}

// ended waits for the peer's connection to end and returns its cause.
func ended(t *testing.T, peer *Peer) error {
	t.Helper()
	select {
	case <-peer.Context().Done():
		return context.Cause(peer.Context())
	case <-time.After(waitFor):
		t.Fatal("the connection did not end")
		return nil
	}
}

// wantRefused checks that err is a *PeerRefusedError about addr.
func wantRefused(t *testing.T, err error, addr net.Addr, remote bool) *PeerRefusedError {
	t.Helper()
	var refused *PeerRefusedError
	if !errors.As(err, &refused) {
		t.Fatalf("got %T %v, want a *PeerRefusedError", err, err)
	}
	if refused.Remote != remote || refused.Addr != addr.String() {
		t.Errorf("refused %+v, want remote %v and address %s", refused, remote, addr)
	}
	return refused
}

// dialRefused dials to, expecting the refusal either from Dial or, when the
// far end decides after Dial returned, from the peer's context.
func dialRefused(t *testing.T, from, to *party) error {
	t.Helper()
	peer, err := from.Dial(testContext(t), to.Addr().String())
	if err != nil {
		return err
	}
	return ended(t, peer)
}

func TestEndpoint_ListensAndDialsOnOneSocket(t *testing.T) {
	ca := newTestCA(t)
	middle, dialler, listener := newParty(t, ca, "middle", nil), newParty(t, ca, "dialler", nil), newParty(t, ca, "listener", nil)

	in := mustDial(t, dialler, middle)
	mustDial(t, middle, listener)

	want := middle.Addr().String()
	if got := in.RemoteAddr().String(); got != want {
		t.Errorf("the peer that dialled sees %s, want %s", got, want)
	}
	if got := listener.next(t).peer.RemoteAddr().String(); got != want {
		t.Errorf("the peer that was dialled sees %s, want %s", got, want)
	}
}

func TestEndpoint_BothEndsPresentAndVerifyACertificate(t *testing.T) {
	ca, other := newTestCA(t), newTestCA(t)
	good := newParty(t, ca, "good", nil)

	t.Run("each sees the other's certificate", func(t *testing.T) {
		far := newParty(t, ca, "far", nil)
		peer := mustDial(t, good, far)
		if got := peer.TLS().PeerCertificates[0].Subject.CommonName; got != "far" {
			t.Errorf("the dialler sees %q", got)
		}
		if got := far.next(t).peer.TLS().PeerCertificates[0].Subject.CommonName; got != "good" {
			t.Errorf("the acceptor sees %q", got)
		}
		good.next(t)
	})
	// A stranger trusts ca and holds a certificate of another CA, so only the
	// good end has a reason to refuse.
	newStranger := func(t *testing.T) *party {
		return newParty(t, ca, "stranger", nil, func(c *Config) { c.TLS = ca.tls(t, other.leaf(t, "stranger")) })
	}
	t.Run("another CA, inbound", func(t *testing.T) {
		wantRefused(t, dialRefused(t, newStranger(t), good), good.Addr(), true)
		good.notAsked(t)
	})
	t.Run("another CA, outbound", func(t *testing.T) {
		stranger := newStranger(t)
		wantRefused(t, dialRefused(t, good, stranger), stranger.Addr(), false)
		good.notAsked(t)
		stranger.notAsked(t)
	})
	t.Run("no certificate, inbound", func(t *testing.T) {
		bare, err := tlsconfig.QUIC(tlsconfig.QUICOptions{Client: &tlsconfig.ClientOptions{
			RootCAs: ca.pool, ServerName: "localhost", NextProtos: []string{"test"},
		}})
		if err != nil {
			t.Fatal(err)
		}
		conn, err := quicgo.DialAddr(testContext(t), good.Addr().String(), bare.Client, bare.Transport)
		if err == nil {
			err = ended(t, newPeer(conn, nil, nil))
		}
		if refused := refusal("", err); refused == nil || !refused.Remote {
			t.Errorf("a peer with no certificate got %v", err)
		}
		good.notAsked(t)
	})
	t.Run("no certificate, outbound", func(t *testing.T) {
		pair, err := tlsconfig.QUIC(tlsconfig.QUICOptions{Server: &tlsconfig.ServerOptions{
			GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) { return nil, errors.New("none") },
			ClientAuth:     tls.RequireAndVerifyClientCert,
			ClientCAs:      ca.pool,
			NextProtos:     []string{"test"},
		}})
		if err != nil {
			t.Fatal(err)
		}
		bare := newParty(t, ca, "", nil, func(c *Config) { c.TLS = pair })
		var unreachable *PeerUnreachableError
		if err := dialRefused(t, good, bare); !errors.As(err, &unreachable) {
			t.Errorf("got %T %v, want a *PeerUnreachableError", err, err)
		}
		good.notAsked(t)
	})
}

func TestEndpoint_DialOnlyAnswersNoHandshake(t *testing.T) {
	ca := newTestCA(t)
	quiet := newParty(t, ca, "quiet", nil, func(c *Config) { c.Accept = false })
	far := newParty(t, ca, "far", nil)

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	var unreachable *PeerUnreachableError
	if _, err := far.Dial(ctx, quiet.Addr().String()); !errors.As(err, &unreachable) {
		t.Errorf("an inbound dial got %T %v, want a *PeerUnreachableError", err, err)
	}
	quiet.notAsked(t)

	mustDial(t, quiet, far)
}

func TestEndpoint_AuthorizeRefusalIsTypedOnBothEnds(t *testing.T) {
	ca := newTestCA(t)
	reason := errors.New("no standing")

	t.Run("the acceptor refuses", func(t *testing.T) {
		dialler, acceptor := newParty(t, ca, "dialler", nil), newParty(t, ca, "acceptor", reason)
		wantRefused(t, dialRefused(t, dialler, acceptor), acceptor.Addr(), true)
		if refused := wantRefused(t, ended(t, acceptor.next(t).peer), dialler.Addr(), false); !errors.Is(refused, reason) {
			t.Errorf("the refusing end lost the reason: %v", refused)
		}
	})
	t.Run("the dialler refuses", func(t *testing.T) {
		dialler, acceptor := newParty(t, ca, "dialler", reason), newParty(t, ca, "acceptor", nil)
		peer, err := dialler.Dial(testContext(t), acceptor.Addr().String())
		if peer != nil {
			t.Error("Dial returned a refused peer")
		}
		if refused := wantRefused(t, err, acceptor.Addr(), false); !errors.Is(refused, reason) {
			t.Errorf("the refusing end lost the reason: %v", refused)
		}
		refused := wantRefused(t, ended(t, acceptor.next(t).peer), dialler.Addr(), true)
		if strings.Contains(refused.Error(), reason.Error()) {
			t.Errorf("the refused end was told the reason: %v", refused)
		}
	})
	t.Run("a refused peer delivers nothing", func(t *testing.T) {
		acceptor := newParty(t, ca, "acceptor", nil, func(c *Config) {
			c.Authorize = func(ctx context.Context, peer *Peer, _ []*x509.Certificate) error {
				// Refuse once the peer's data is here, waiting to be read.
				s, err := peer.conn.AcceptStream(ctx)
				if err != nil {
					return err
				}
				if _, err := io.ReadFull(s, make([]byte, 1)); err != nil {
					return err
				}
				return reason
			}
		})
		far := ca.tls(t, ca.leaf(t, "far"))
		conn, err := quicgo.DialAddr(testContext(t), acceptor.Addr().String(), far.Client, far.Transport)
		if err != nil {
			t.Fatal(err)
		}
		s, err := conn.OpenStreamSync(testContext(t))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Write([]byte("request")); err != nil {
			t.Fatal(err)
		}
		answer, err := io.ReadAll(s)
		if len(answer) != 0 {
			t.Errorf("a refused peer was answered %q", answer)
		}
		if refused := refusal("", err); refused == nil || !refused.Remote {
			t.Errorf("the refused peer's stream ended with %v", err)
		}
	})
}

func TestEndpoint_AuthorizeAskedAtEveryHandshake(t *testing.T) {
	ca := newTestCA(t)
	dialler, acceptor := newParty(t, ca, "dialler", nil), newParty(t, ca, "acceptor", nil)
	for range 2 {
		mustDial(t, dialler, acceptor)
		for _, side := range []struct {
			end  *party
			want string
		}{{dialler, "acceptor"}, {acceptor, "dialler"}} {
			got := side.end.next(t)
			if len(got.chain) != 2 || got.chain[0].Subject.CommonName != side.want || !got.chain[1].Equal(ca.cert) {
				t.Errorf("Authorize got a chain of %d, want %q and its CA", len(got.chain), side.want)
			}
		}
	}
	dialler.notAsked(t)
	acceptor.notAsked(t)
}

// ticketCache counts the tickets a client offers.
type ticketCache struct {
	tls.ClientSessionCache
	stored, offered atomic.Int32
}

func (c *ticketCache) Get(key string) (*tls.ClientSessionState, bool) {
	cs, ok := c.ClientSessionCache.Get(key)
	if ok && cs != nil {
		c.offered.Add(1)
	}
	return cs, ok
}

func (c *ticketCache) Put(key string, cs *tls.ClientSessionState) {
	if cs != nil {
		c.stored.Add(1)
	}
	c.ClientSessionCache.Put(key, cs)
}

func TestEndpoint_SessionTicketAndEarlyDataGetAFullHandshake(t *testing.T) {
	ca := newTestCA(t)
	acceptor := newParty(t, ca, "acceptor", nil)
	cache := &ticketCache{ClientSessionCache: tls.NewLRUClientSessionCache(4)}
	client := ca.tls(t, ca.leaf(t, "client"))
	client.Client.ClientSessionCache = cache

	// dial connects with early data allowed and checks the handshake was full.
	dial := func(t *testing.T) {
		t.Helper()
		conn, err := quicgo.DialAddrEarly(testContext(t), acceptor.Addr().String(), client.Client, client.Transport)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.CloseWithError(0, "") }()
		got := acceptor.next(t)
		<-conn.HandshakeComplete()
		for end, st := range map[string]quicgo.ConnectionState{"client": conn.ConnectionState(), "endpoint": got.peer.conn.ConnectionState()} {
			if st.TLS.DidResume || st.Used0RTT {
				t.Errorf("%s: resumed %v, early data %v", end, st.TLS.DidResume, st.Used0RTT)
			}
		}
		if len(got.chain) == 0 || got.chain[0].Subject.CommonName != "client" {
			t.Error("Authorize was not asked about the client's chain")
		}
	}

	t.Run("the endpoint gives no ticket", func(t *testing.T) {
		dial(t)
		dial(t)
		if n := cache.stored.Load(); n != 0 {
			t.Errorf("the endpoint issued %d session tickets", n)
		}
	})
	t.Run("a ticket and early data are not taken", func(t *testing.T) {
		// A server of the same name that issues tickets and takes early data.
		issuer := ca.tls(t, ca.leaf(t, "issuer"))
		issuer.Server.SessionTicketsDisabled = false
		issuer.Transport.Allow0RTT = true
		ln, err := quicgo.ListenAddrEarly("127.0.0.1:0", issuer.Server, issuer.Transport)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = ln.Close() }()
		conn, err := quicgo.DialAddr(testContext(t), ln.Addr().String(), client.Client, client.Transport)
		if err != nil {
			t.Fatal(err)
		}
		for deadline := time.Now().Add(waitFor); cache.stored.Load() == 0; time.Sleep(5 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatal("the issuer sent no session ticket")
			}
		}
		_ = conn.CloseWithError(0, "")

		dial(t)
		if cache.offered.Load() == 0 {
			t.Error("the client offered no ticket: the case proves nothing")
		}
	})
}

func TestPeer_CloseCutsThePeerOffTyped(t *testing.T) {
	ca := newTestCA(t)
	dialler, acceptor := newParty(t, ca, "dialler", nil), newParty(t, ca, "acceptor", nil)
	held := newHolder(t)
	mustHandle(t, acceptor, "hold", held.handle)
	near := mustDial(t, dialler, acceptor)
	far := acceptor.next(t).peer
	nearStream := mustOpen(t, near, "hold")
	farStream := receive(t, held.entered, "stream")

	if err := far.Close(); err != nil {
		t.Fatal(err)
	}
	wantRefused(t, ended(t, far), dialler.Addr(), false)
	wantRefused(t, ended(t, near), acceptor.Addr(), true)
	wantRefused(t, readError(t, nearStream), acceptor.Addr(), true)
	wantRefused(t, readError(t, farStream), dialler.Addr(), false)
	// A second close, from either end, changes nothing.
	if err := near.Close(); err != nil {
		t.Error(err)
	}
	wantRefused(t, ended(t, near), acceptor.Addr(), true)
}

// The end that dialled completes the handshake first. What it says at once must
// still find a peer at the far end.
func TestPeer_CloseRightAfterDialIsTypedOnBothEnds(t *testing.T) {
	ca := newTestCA(t)
	dialler, acceptor := newParty(t, ca, "dialler", nil), newParty(t, ca, "acceptor", nil)
	for range 20 {
		peer := mustDial(t, dialler, acceptor)
		if err := peer.Close(); err != nil {
			t.Fatal(err)
		}
		dialler.next(t)
		wantRefused(t, ended(t, peer), acceptor.Addr(), false)
		wantRefused(t, ended(t, acceptor.next(t).peer), dialler.Addr(), true)
	}
}

// A far end that never confirms the handshake does not hold a refusal back for
// good, and does not hold up the endpoint's Close.
func TestPeer_CloseDoesNotWaitForGood(t *testing.T) {
	ca := newTestCA(t)
	dialler, acceptor := newParty(t, ca, "dialler", nil), newParty(t, ca, "acceptor", nil)
	closeUnconfirmed := func(hurry <-chan struct{}) time.Duration {
		peer := newPeer(mustDial(t, dialler, acceptor).conn, make(chan struct{}), hurry)
		far := acceptor.next(t).peer
		start := time.Now()
		if err := peer.Close(); err != nil {
			t.Fatal(err)
		}
		took := time.Since(start)
		wantRefused(t, ended(t, far), dialler.Addr(), true)
		return took
	}
	if took := closeUnconfirmed(nil); took < confirmLimit {
		t.Errorf("the refusal waited %v, want %v", took, confirmLimit)
	}
	closing := make(chan struct{})
	close(closing)
	if took := closeUnconfirmed(closing); took >= confirmLimit {
		t.Errorf("a closing endpoint waited %v", took)
	}
}

func TestDial_UnreachableIsTyped(t *testing.T) {
	ca := newTestCA(t)
	dialler := newParty(t, ca, "dialler", nil)

	t.Run("nobody answers", func(t *testing.T) {
		silent := newSocket(t).LocalAddr().String()
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancel()
		_, err := dialler.Dial(ctx, silent)
		var unreachable *PeerUnreachableError
		if !errors.As(err, &unreachable) || unreachable.Addr != silent || !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("got %T %v, want a *PeerUnreachableError at the deadline", err, err)
		}
	})
	for _, addr := range []string{"no-port", "127.0.0.1:no-such-service", "host.invalid:1"} {
		t.Run(addr, func(t *testing.T) {
			_, err := dialler.Dial(testContext(t), addr)
			var unreachable *PeerUnreachableError
			if !errors.As(err, &unreachable) || unreachable.Addr != addr {
				t.Errorf("got %T %v, want a *PeerUnreachableError", err, err)
			}
		})
	}
	dialler.notAsked(t)
}

func TestDial_ResolvesAHostName(t *testing.T) {
	ca := newTestCA(t)
	dialler, acceptor := newParty(t, ca, "dialler", nil), newParty(t, ca, "acceptor", nil)
	_, port, err := net.SplitHostPort(acceptor.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dialler.Dial(testContext(t), net.JoinHostPort("localhost", port)); err != nil {
		t.Error(err)
	}
}

func TestDial_WhatHappensWhileAuthorizeRuns(t *testing.T) {
	ca := newTestCA(t)
	// dial dials acceptor and runs hook as the dialler's Authorize.
	dial := func(t *testing.T, acceptor *party, hook func(ctx context.Context, e *Endpoint, peer *Peer) error) error {
		t.Helper()
		var dialler *party
		dialler = newParty(t, ca, "dialler", nil, func(c *Config) {
			c.Authorize = func(ctx context.Context, peer *Peer, _ []*x509.Certificate) error {
				return hook(ctx, dialler.Endpoint, peer)
			}
		})
		peer, err := dialler.Dial(testContext(t), acceptor.Addr().String())
		if peer != nil {
			t.Error("Dial returned a peer whose connection ended")
		}
		return err
	}
	// farCloses ends the connection from the far end and waits until the
	// near end has seen it.
	farCloses := func(ctx context.Context, t *testing.T, acceptor *party, code quicgo.ApplicationErrorCode) {
		_ = acceptor.next(t).peer.conn.CloseWithError(code, "")
		<-ctx.Done()
	}

	t.Run("the hook closes the peer", func(t *testing.T) {
		acceptor := newParty(t, ca, "acceptor", nil)
		err := dial(t, acceptor, func(_ context.Context, _ *Endpoint, peer *Peer) error { return peer.Close() })
		wantRefused(t, err, acceptor.Addr(), false)
	})
	t.Run("the endpoint closes", func(t *testing.T) {
		acceptor := newParty(t, ca, "acceptor", nil)
		err := dial(t, acceptor, func(_ context.Context, e *Endpoint, _ *Peer) error { return e.Close() })
		var closed *EndpointClosedError
		if !errors.As(err, &closed) {
			t.Errorf("got %T %v, want an *EndpointClosedError", err, err)
		}
	})
	t.Run("the far end refuses", func(t *testing.T) {
		acceptor := newParty(t, ca, "acceptor", nil)
		err := dial(t, acceptor, func(ctx context.Context, _ *Endpoint, _ *Peer) error {
			farCloses(ctx, t, acceptor, refusedCode)
			return ctx.Err()
		})
		wantRefused(t, err, acceptor.Addr(), true)
	})
	t.Run("the connection is lost", func(t *testing.T) {
		acceptor := newParty(t, ca, "acceptor", nil)
		err := dial(t, acceptor, func(ctx context.Context, _ *Endpoint, _ *Peer) error {
			farCloses(ctx, t, acceptor, closedCode)
			return nil
		})
		var unreachable *PeerUnreachableError
		if !errors.As(err, &unreachable) {
			t.Errorf("got %T %v, want a *PeerUnreachableError", err, err)
		}
	})
	t.Run("the connection is lost and the hook refuses", func(t *testing.T) {
		acceptor := newParty(t, ca, "acceptor", nil)
		reason := errors.New("no standing")
		err := dial(t, acceptor, func(ctx context.Context, _ *Endpoint, _ *Peer) error {
			farCloses(ctx, t, acceptor, closedCode)
			return reason
		})
		if refused := wantRefused(t, err, acceptor.Addr(), false); !errors.Is(refused, reason) {
			t.Errorf("the reason is lost: %v", refused)
		}
	})
}

func TestEndpoint_Close(t *testing.T) {
	ca := newTestCA(t)
	far := newParty(t, ca, "far", nil)
	hookEnded := make(chan error, 1)
	entered := make(chan *Peer, 1)
	e := newParty(t, ca, "closing", nil, func(c *Config) {
		c.Authorize = func(ctx context.Context, peer *Peer, chain []*x509.Certificate) error {
			if chain[0].Subject.CommonName == "far" {
				return nil
			}
			entered <- peer
			<-ctx.Done()
			hookEnded <- context.Cause(ctx)
			return ctx.Err()
		}
	})
	open := mustDial(t, e, far)
	// late is still being decided on when the endpoint closes.
	late := mustDial(t, newParty(t, ca, "late", nil), e)
	pending := <-entered

	dialling := make(chan error, 1)
	silent := newSocket(t).LocalAddr().String()
	go func() {
		_, err := e.Dial(testContext(t), silent)
		dialling <- err
	}()
	time.Sleep(50 * time.Millisecond)

	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	var closed *EndpointClosedError
	for name, err := range map[string]error{
		"open peer":      ended(t, open),
		"pending peer":   ended(t, pending),
		"dial under way": <-dialling,
	} {
		if !errors.As(err, &closed) {
			t.Errorf("%s: got %T %v, want an *EndpointClosedError", name, err, err)
		}
	}
	if err := <-hookEnded; err == nil {
		t.Error("the context of a running Authorize did not end")
	}
	// The far ends are told at once: they do not wait for the idle bound.
	for name, peer := range map[string]*Peer{"far": far.next(t).peer, "late": late} {
		var app *quicgo.ApplicationError
		if err := ended(t, peer); !errors.As(err, &app) || app.ErrorCode != closedCode || !app.Remote {
			t.Errorf("%s: the connection ended with %v", name, err)
		}
	}
	if _, err := e.Dial(testContext(t), far.Addr().String()); !errors.As(err, &closed) {
		t.Errorf("Dial after Close got %T %v", err, err)
	}
	if err := e.Close(); err != nil {
		t.Errorf("a second Close: %v", err)
	}
	if _, err := e.cfg.PacketConn.WriteTo([]byte{0}, far.Addr()); err != nil {
		t.Errorf("Close closed the caller's socket: %v", err)
	}
}

// TestEndpoint_CloseEndsAConnectionItHadNotTracked covers a connection made
// while the endpoint was closing.
func TestEndpoint_CloseEndsAConnectionItHadNotTracked(t *testing.T) {
	ca := newTestCA(t)
	near, far := newParty(t, ca, "near", nil), newParty(t, ca, "far", nil)
	mustDial(t, near, far)
	peer := far.next(t).peer
	if err := near.Close(); err != nil {
		t.Fatal(err)
	}
	if near.track(peer) {
		t.Fatal("a closed endpoint took a connection")
	}
	var closed *EndpointClosedError
	if err := ended(t, peer); !errors.As(err, &closed) {
		// The far end's own close may be first.
		var app *quicgo.ApplicationError
		if !errors.As(err, &app) {
			t.Errorf("the connection ended with %v", err)
		}
	}
}

// lockedBuffer is a log sink several goroutines write.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) waitFor(t *testing.T, want string) {
	t.Helper()
	for deadline := time.Now().Add(waitFor); ; time.Sleep(5 * time.Millisecond) {
		b.mu.Lock()
		got := b.buf.String()
		b.mu.Unlock()
		if strings.Contains(got, want) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the log has no %q: %s", want, got)
		}
	}
}

func TestEndpoint_LogsWhatNoCallReports(t *testing.T) {
	ca := newTestCA(t)
	var log lockedBuffer
	acceptor := newParty(t, ca, "acceptor", errors.New("no standing"), func(c *Config) {
		c.Logger = slog.New(slog.NewTextHandler(&log, nil))
	})
	wantRefused(t, dialRefused(t, newParty(t, ca, "dialler", nil), acceptor), acceptor.Addr(), true)
	log.waitFor(t, "no standing")

	_ = acceptor.cfg.PacketConn.Close()
	log.waitFor(t, "stopped accepting")
}

func TestNew_RefusesAConfiguration(t *testing.T) {
	ca := newTestCA(t)
	cases := map[string]struct {
		field string
		edit  func(*Config)
	}{
		"no socket":                 {"PacketConn", func(c *Config) { c.PacketConn = nil }},
		"no Authorize":              {"Authorize", func(c *Config) { c.Authorize = nil }},
		"no TLS":                    {"TLS", func(c *Config) { c.TLS = nil }},
		"early data":                {"TLS.Transport", func(c *Config) { c.TLS.Transport.Allow0RTT = true }},
		"accepts, no server role":   {"TLS.Server", func(c *Config) { c.TLS.Server = nil }},
		"client certificate unread": {"TLS.Server", func(c *Config) { c.TLS.Server.ClientAuth = tls.RequireAnyClientCert }},
		"session tickets":           {"TLS.Server", func(c *Config) { c.TLS.Server.SessionTicketsDisabled = false }},
		"only dials, no client role": {"TLS.Client", func(c *Config) {
			c.Accept = false
			c.TLS.Client = nil
		}},
		"presents no certificate": {"TLS.Client", func(c *Config) { c.TLS.Client.GetClientCertificate = nil }},
		"session cache":           {"TLS.Client", func(c *Config) { c.TLS.Client.ClientSessionCache = tls.NewLRUClientSessionCache(1) }},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			cfg := Config{
				PacketConn: newSocket(t),
				TLS:        ca.tls(t, ca.leaf(t, "x")),
				Accept:     true,
				Authorize:  func(context.Context, *Peer, []*x509.Certificate) error { return nil },
			}
			tc.edit(&cfg)
			e, err := New(cfg)
			var refused *ConfigError
			if !errors.As(err, &refused) || refused.Field != tc.field {
				t.Errorf("got %v, want a *ConfigError for %s", err, tc.field)
			}
			if e != nil {
				t.Error("New returned an endpoint")
			}
		})
	}

	for _, skip := range []bool{false, true} {
		t.Run(fmt.Sprintf("skips the chain check: %t", skip), func(t *testing.T) {
			cfg := Config{
				PacketConn: newSocket(t),
				TLS:        ca.tls(t, ca.leaf(t, "x")),
				Accept:     true,
				Authorize:  func(context.Context, *Peer, []*x509.Certificate) error { return nil },
			}
			cfg.TLS.Client.InsecureSkipVerify = skip
			e, err := New(cfg)
			if !skip {
				if err != nil {
					t.Fatalf("New refused a configuration that checks the chain: %v", err)
				}
				if err := e.Close(); err != nil {
					t.Errorf("Close: %v", err)
				}
				return
			}
			var refused *ConfigError
			if !errors.As(err, &refused) || refused.Field != "TLS.Client" {
				t.Errorf("got %v, want a *ConfigError for TLS.Client", err)
			}
			if e != nil {
				t.Error("New returned an endpoint")
			}
		})
	}

	t.Run("a listening endpoint without a client role cannot dial", func(t *testing.T) {
		e := newParty(t, ca, "x", nil, func(c *Config) {
			c.TLS.Client = nil
			c.TLS.Transport = nil
			c.Logger = nil
		})
		_, err := e.Dial(testContext(t), "127.0.0.1:1")
		var refused *ConfigError
		if !errors.As(err, &refused) || refused.Field != "TLS.Client" {
			t.Errorf("got %v, want a *ConfigError for TLS.Client", err)
		}
	})
	t.Run("a closed socket", func(t *testing.T) {
		pc := newSocket(t)
		_ = pc.Close()
		e, err := New(Config{
			PacketConn: pc,
			TLS:        ca.tls(t, ca.leaf(t, "x")),
			Accept:     true,
			Authorize:  func(context.Context, *Peer, []*x509.Certificate) error { return nil },
		})
		if err == nil || e != nil {
			t.Errorf("New on a closed socket returned %v, %v", e, err)
		}
	})
}

func TestVerifiedChain_NeedsAFullHandshake(t *testing.T) {
	chain := []*x509.Certificate{{}}
	good := quicgo.ConnectionState{TLS: tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{chain}}}
	if got, err := verifiedChain(good); err != nil || len(got) != 1 {
		t.Errorf("got %v, %v", got, err)
	}
	resumed, early := good, good
	resumed.TLS.DidResume = true
	early.Used0RTT = true
	for name, st := range map[string]quicgo.ConnectionState{"resumed": resumed, "early data": early, "not verified": {}} {
		if got, err := verifiedChain(st); err == nil || got != nil {
			t.Errorf("%s: got %v, %v, want a refusal", name, got, err)
		}
	}
}

func TestErrors_SayWhatHappened(t *testing.T) {
	reason := errors.New("reason")
	for want, err := range map[string]error{
		"quiclink: Config.TLS: required":        &ConfigError{Field: "TLS", Reason: "required"},
		"quiclink: the endpoint is closed":      &EndpointClosedError{},
		"quiclink: a:1 is unreachable: reason":  &PeerUnreachableError{Addr: "a:1", Err: reason},
		"quiclink: refused peer a:1: reason":    &PeerRefusedError{Addr: "a:1", Err: reason},
		"quiclink: refused peer a:1":            &PeerRefusedError{Addr: "a:1"},
		"quiclink: refused by peer a:1: reason": &PeerRefusedError{Addr: "a:1", Remote: true, Err: reason},
	} {
		if err.Error() != want {
			t.Errorf("got %q, want %q", err, want)
		}
		if strings.HasSuffix(want, ": reason") != errors.Is(err, reason) {
			t.Errorf("%q: errors.Is finds the reason: %v", want, errors.Is(err, reason))
		}
	}
}
