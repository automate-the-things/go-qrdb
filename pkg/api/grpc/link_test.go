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

package grpc

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"

	"github.com/jeremyhahn/go-qrdb/internal/peerstanding"
	"github.com/jeremyhahn/go-qrdb/internal/tlstest"
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/quiclink"
	"github.com/jeremyhahn/go-qrdb/pkg/tlsconfig"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// linkWait bounds every wait of a link test that is expected to succeed.
const linkWait = 20 * time.Second

func linkContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), linkWait)
	t.Cleanup(cancel)
	return ctx
}

// linkKV records who called Put and with what.
type linkKV struct {
	*mockKVService
	mu      sync.Mutex
	callers []*auth.Identity
	values  [][]byte
}

func (k *linkKV) Put(ctx context.Context, _ string, value []byte) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.callers = append(k.callers, auth.IdentityFromContext(ctx))
	k.values = append(k.values, bytes.Clone(value))
	return nil
}

func (k *linkKV) PutWithMode(ctx context.Context, key string, value []byte, _ writemode.Mode) error {
	return k.Put(ctx, key, value)
}

func (k *linkKV) served() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return len(k.values)
}

// linkAsked is one call of the authorizer.
type linkAsked struct {
	ctx   context.Context
	peer  *quiclink.Peer
	party []*x509.Certificate
}

// linkNode is a gRPC server reached through a link peer, the carrier, that
// copies the sessions of parties behind it.
type linkNode struct {
	ca  *parityCA
	kv  *linkKV
	srv *Server
	// decide answers the authorizer; nil admits everyone.
	decide  func(linkAsked) error
	asked   chan linkAsked
	results chan error

	// carrier is the carrier's end of the link.
	carrier *quiclink.Peer
	// alter makes the carrier change the last byte of all it copies up.
	alter atomic.Bool
	mu    sync.Mutex
	// copied is all the carrier saw, up and down.
	copied []byte
}

func linkEndpoint(t *testing.T, opts tlsconfig.QUICOptions) *quiclink.Endpoint {
	t.Helper()
	pair, err := tlsconfig.QUIC(opts)
	if err != nil {
		t.Fatal(err)
	}
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pc.Close() })
	e, err := quiclink.New(quiclink.Config{
		PacketConn: pc,
		TLS:        pair,
		Accept:     opts.Server != nil,
		Authorize:  func(context.Context, *quiclink.Peer, []*x509.Certificate) error { return nil },
		Logger:     slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.Close() })
	return e
}

// newLinkNode builds the server, not started yet, whose listener has the
// options listen leaves, and links a carrier to it.
func newLinkNode(t *testing.T, listen func(*tlsconfig.ServerOptions), opts ...ServerOption) *linkNode {
	t.Helper()
	n := &linkNode{
		ca:      newParityCA(t),
		kv:      &linkKV{mockKVService: newMockKVService()},
		asked:   make(chan linkAsked, 64),
		results: make(chan error, 64),
	}
	serverCert := n.ca.issue(t, 2, pkix.Name{CommonName: "localhost"}, x509.ExtKeyUsageServerAuth)
	listener := tlsconfig.ServerOptions{
		Certificates: []tls.Certificate{serverCert},
		ClientCAs:    n.ca.pool,
		ClientAuth:   tls.VerifyClientCertIfGiven,
	}
	if listen != nil {
		listen(&listener)
	}
	n.srv = NewServer(n.kv, newMockAdminService(), "127.0.0.1:0", append([]ServerOption{WithTLS(tlstest.Listener(t, nil, listener))}, opts...)...)

	node := linkEndpoint(t, tlsconfig.QUICOptions{Server: &tlsconfig.ServerOptions{
		Certificates: []tls.Certificate{serverCert},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    n.ca.pool,
		NextProtos:   []string{"test"},
	}})
	if err := node.Handle(LinkProtocol, func(peer *quiclink.Peer, stream *quiclink.Stream) {
		n.results <- n.srv.ServeLinkSession(peer, stream, n.authorize)
	}); err != nil {
		t.Fatal(err)
	}
	carrierCert := n.party(t, "carrier")
	carrier := linkEndpoint(t, tlsconfig.QUICOptions{Client: &tlsconfig.ClientOptions{
		RootCAs:     n.ca.pool,
		ServerName:  "localhost",
		Certificate: &carrierCert,
		NextProtos:  []string{"test"},
	}})
	var err error
	if n.carrier, err = carrier.Dial(linkContext(t), node.Addr().String()); err != nil {
		t.Fatal(err)
	}
	return n
}

// startLinkNode is newLinkNode with the server started.
func startLinkNode(t *testing.T, listen func(*tlsconfig.ServerOptions), opts ...ServerOption) *linkNode {
	t.Helper()
	n := newLinkNode(t, listen, opts...)
	n.start(t)
	return n
}

func (n *linkNode) start(t *testing.T) {
	t.Helper()
	if err := n.srv.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.srv.Stop)
}

func (n *linkNode) authorize(ctx context.Context, peer *quiclink.Peer, party []*x509.Certificate) error {
	a := linkAsked{ctx: ctx, peer: peer, party: party}
	n.asked <- a
	if n.decide != nil {
		return n.decide(a)
	}
	return nil
}

// party issues a client certificate of the tenant authtest.BindingTenant.
func (n *linkNode) party(t *testing.T, name string) tls.Certificate {
	t.Helper()
	return n.ca.issue(t, time.Now().UnixNano(), pkix.Name{CommonName: name, OrganizationalUnit: []string{authtest.BindingTenant}}, x509.ExtKeyUsageClientAuth)
}

// partyTLS is what a party dials with: no certificate, or the one of certs.
func (n *linkNode) partyTLS(t *testing.T, certs ...tls.Certificate) *tls.Config {
	t.Helper()
	opts := tlsconfig.ClientOptions{RootCAs: n.ca.pool, ServerName: "localhost", NextProtos: []string{"h2"}}
	if len(certs) > 0 {
		opts.Certificate = &certs[0]
	}
	cfg, err := tlsconfig.Client(opts)
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

// dial returns the party's end of a connection the carrier copies onto a link
// stream and back.
func (n *linkNode) dial(ctx context.Context, _ string) (net.Conn, error) {
	stream, err := n.carrier.OpenStream(ctx, LinkProtocol)
	if err != nil {
		return nil, err
	}
	party, end := net.Pipe()
	go func() {
		defer func() { _ = stream.Close() }()
		n.copy(stream, end, true)
	}()
	go func() {
		defer func() { _ = end.Close() }()
		n.copy(end, stream, false)
	}()
	return party, nil
}

func (n *linkNode) copy(to io.Writer, from io.Reader, up bool) {
	buf := make([]byte, 32<<10)
	for {
		got, err := from.Read(buf)
		if got > 0 {
			if up && n.alter.Load() {
				buf[got-1] ^= 1
			}
			n.mu.Lock()
			n.copied = append(n.copied, buf[:got]...)
			n.mu.Unlock()
			if _, err := to.Write(buf[:got]); err != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// client returns an ordinary gRPC client of a party behind the carrier.
func (n *linkNode) client(t *testing.T, cfg *tls.Config) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient("passthrough:///localhost",
		grpc.WithTransportCredentials(credentials.NewTLS(cfg)), grpc.WithContextDialer(n.dial))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func linkPut(t *testing.T, conn *grpc.ClientConn, value string) error {
	t.Helper()
	_, err := pb.NewQRDBServiceClient(conn).Put(linkContext(t), &pb.PutRequest{Key: "k", Value: []byte(value)})
	return err
}

func mustLinkPut(t *testing.T, conn *grpc.ClientConn, value string) {
	t.Helper()
	if err := linkPut(t, conn, value); err != nil {
		t.Fatalf("Put: %v", err)
	}
}

// ready connects conn without a call.
func linkReady(t *testing.T, conn *grpc.ClientConn) {
	t.Helper()
	ctx := linkContext(t)
	conn.Connect()
	for state := conn.GetState(); state != connectivity.Ready; state = conn.GetState() {
		if !conn.WaitForStateChange(ctx, state) {
			t.Fatalf("the session is %v, want ready", state)
		}
	}
}

// handshake runs the party's handshake over the link and returns the
// connection once the server sent something on it.
func (n *linkNode) handshake(t *testing.T, cfg *tls.Config) (*tls.Conn, error) {
	t.Helper()
	raw, err := n.dial(linkContext(t), "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = raw.Close() })
	return firstByte(t, raw, cfg)
}

// firstByte handshakes raw and reads a byte: a TLS 1.3 client learns of a
// refused certificate only from what follows its handshake.
func firstByte(t *testing.T, raw net.Conn, cfg *tls.Config) (*tls.Conn, error) {
	t.Helper()
	conn := tls.Client(raw, cfg)
	// A server that refuses at once may have closed the pipe already.
	if err := raw.SetDeadline(time.Now().Add(linkWait)); err != nil {
		return conn, err
	}
	if err := conn.Handshake(); err != nil {
		return conn, err
	}
	_, err := io.ReadFull(conn, make([]byte, 1))
	return conn, err
}

func waitLink[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(linkWait):
		t.Fatalf("timed out waiting for %s", what)
		panic("unreachable")
	}
}

func (n *linkNode) result(t *testing.T) error {
	t.Helper()
	return waitLink(t, n.results, "the session to end")
}

func (n *linkNode) wantNotAsked(t *testing.T) {
	t.Helper()
	if len(n.asked) != 0 {
		t.Error("the authorizer was asked")
	}
	if got := n.kv.served(); got != 0 {
		t.Errorf("%d calls were served, want none", got)
	}
}

func TestServeLinkSession_CallerIsWhoEndsTheInnerTLS(t *testing.T) {
	const name = authtest.BindingTenantAdminName
	users := enroll(t, nil)
	mw := authmw.New(admissionAuthorizer{},
		authmw.WithRoleResolver(authtest.BindingRoles(t)),
		authmw.WithUserService(users),
		authmw.WithAuthenticator(auth.NewMTLSAuthenticator()))
	n := startLinkNode(t, nil, WithAuthMiddleware(mw))
	party := n.party(t, name)
	leaf, err := x509.ParseCertificate(party.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	users.thumbprints[name] = user.ComputeSPKIThumbprint(leaf)
	mustLinkPut(t, n.client(t, n.partyTLS(t, party)), "v")

	n.kv.mu.Lock()
	caller := n.kv.callers[0]
	n.kv.mu.Unlock()
	if caller == nil || caller.Username != name || caller.TenantID != authtest.BindingTenant {
		t.Errorf("caller %+v, want %s of %s", caller, name, authtest.BindingTenant)
	}
	asked := waitLink(t, n.asked, "the authorizer")
	if !asked.party[0].Equal(leaf) {
		t.Errorf("the authorizer got the party %q", asked.party[0].Subject)
	}
	if len(asked.party) != 2 || !asked.party[1].Equal(n.ca.cert) {
		t.Errorf("the authorizer got a chain of %d, want leaf and CA", len(asked.party))
	}
	if got := asked.peer.TLS().PeerCertificates[0].Subject.CommonName; got != "carrier" {
		t.Errorf("the authorizer got the link peer %q", got)
	}
}

// noClientCertificate is a listener that asks for no client certificate.
func noClientCertificate(opts *tlsconfig.ServerOptions) { opts.ClientAuth = tls.NoClientCert }

func TestServeLinkSession_NoClientCertificateRefused(t *testing.T) {
	for name, listen := range map[string]func(*tlsconfig.ServerOptions){
		"with a pool":    noClientCertificate,
		"without a pool": func(opts *tlsconfig.ServerOptions) { noClientCertificate(opts); opts.ClientCAs = nil },
		"from a hook": func(opts *tlsconfig.ServerOptions) {
			noClientCertificate(opts)
			chosen := *opts
			// One configuration for every handshake, as a hook may return.
			own := sync.OnceValues(func() (*tls.Config, error) { return tlsconfig.Server(chosen) })
			opts.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) { return own() }
		},
	} {
		t.Run(name, func(t *testing.T) {
			n := startLinkNode(t, listen)
			raw, err := net.Dial("tcp", n.srv.Addr())
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = raw.Close() }()
			if _, err := firstByte(t, raw, n.partyTLS(t)); err != nil {
				t.Fatalf("the listener refused the same party: %v", err)
			}
			if _, err := n.handshake(t, n.partyTLS(t)); err == nil {
				t.Error("a party with no certificate was served")
			}
			if err := n.result(t); err == nil {
				t.Error("ServeLinkSession reported no refusal")
			}
			n.wantNotAsked(t)
		})
	}
}

// TestServeLinkSession_UnverifiedCertificateRefused: a certificate nobody
// vouches for is no party, whatever the listener would have accepted.
func TestServeLinkSession_UnverifiedCertificateRefused(t *testing.T) {
	stranger := newParityCA(t).issue(t, 3, pkix.Name{CommonName: "stranger"}, x509.ExtKeyUsageClientAuth)
	for name, listen := range map[string]func(*tlsconfig.ServerOptions){
		"with a pool":    noClientCertificate,
		"without a pool": func(opts *tlsconfig.ServerOptions) { opts.ClientAuth, opts.ClientCAs = tls.RequireAnyClientCert, nil },
	} {
		t.Run(name, func(t *testing.T) {
			n := startLinkNode(t, listen)
			if _, err := n.handshake(t, n.partyTLS(t, stranger)); err == nil {
				t.Error("the stranger was served")
			}
			if err := n.result(t); err == nil {
				t.Error("ServeLinkSession reported no refusal")
			}
			n.wantNotAsked(t)
		})
	}
}

func TestServeLinkSession_ClientBelow13Refused(t *testing.T) {
	n := startLinkNode(t, noClientCertificate)
	cfg := n.partyTLS(t, n.party(t, "party"))
	cfg.MinVersion, cfg.MaxVersion = tls.VersionTLS12, tls.VersionTLS12
	if _, err := n.handshake(t, cfg); err == nil {
		t.Error("a TLS 1.2 client was served")
	}
	if err := n.result(t); err == nil {
		t.Error("ServeLinkSession reported no refusal")
	}
	n.wantNotAsked(t)
}

// ticketCache counts the tickets a client was given.
type ticketCache struct {
	tls.ClientSessionCache
	given atomic.Int32
}

func (c *ticketCache) Put(key string, cs *tls.ClientSessionState) {
	if cs != nil {
		c.given.Add(1)
	}
	c.ClientSessionCache.Put(key, cs)
}

func TestServeLinkSession_SessionTicketGetsAFullHandshake(t *testing.T) {
	n := startLinkNode(t, noClientCertificate)
	cache := &ticketCache{ClientSessionCache: tls.NewLRUClientSessionCache(4)}
	cfg := n.partyTLS(t, n.party(t, "party"))
	cfg.ClientSessionCache = cache

	// The listener gives tickets and takes them.
	for _, resumed := range []bool{false, true} {
		raw, err := net.Dial("tcp", n.srv.Addr())
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = raw.Close() }()
		conn, err := firstByte(t, raw, cfg)
		if err != nil {
			t.Fatal(err)
		}
		if got := conn.ConnectionState().DidResume; got != resumed {
			t.Fatalf("the listener resumed: %v, want %v", got, resumed)
		}
	}
	given := cache.given.Load()

	conn, err := n.handshake(t, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if conn.ConnectionState().DidResume {
		t.Error("the link session was resumed from a ticket")
	}
	if got := cache.given.Load(); got != given {
		t.Error("the link session gave a ticket")
	}
	if got := waitLink(t, n.asked, "the authorizer").party[0].Subject.CommonName; got != "party" {
		t.Errorf("the authorizer got the party %q", got)
	}
}

func TestServeLinkSession_AlteredByteEndsTheSession(t *testing.T) {
	t.Run("in the handshake", func(t *testing.T) {
		n := startLinkNode(t, nil)
		n.alter.Store(true)
		if err := linkPut(t, n.client(t, n.partyTLS(t, n.party(t, "party"))), "v"); err == nil {
			t.Error("a call over an altered session was answered")
		}
		if err := n.result(t); err == nil {
			t.Error("ServeLinkSession reported no refusal")
		}
		n.wantNotAsked(t)
	})
	t.Run("in the first call", func(t *testing.T) {
		n := startLinkNode(t, nil)
		conn := n.client(t, n.partyTLS(t, n.party(t, "party")))
		linkReady(t, conn)
		n.alter.Store(true)
		if err := linkPut(t, conn, "v"); err == nil {
			t.Error("a call over an altered session was answered")
		}
		if err := n.result(t); err != nil {
			t.Errorf("an admitted session ended with %v", err)
		}
		if got := n.kv.served(); got != 0 {
			t.Errorf("%d calls were served, want none", got)
		}
	})
}

func TestServeLinkSession_PeerHoldsNoRequestInTheClear(t *testing.T) {
	const secret = "a value only the party and the node may read"
	n := startLinkNode(t, nil)
	mustLinkPut(t, n.client(t, n.partyTLS(t, n.party(t, "party"))), secret)

	n.kv.mu.Lock()
	got := string(n.kv.values[0])
	n.kv.mu.Unlock()
	if got != secret {
		t.Fatalf("the node got %q", got)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if len(n.copied) < len(secret) {
		t.Fatalf("the carrier copied only %d bytes", len(n.copied))
	}
	for _, clear := range []string{secret, pb.QRDBService_Put_FullMethodName, "party"} {
		if bytes.Contains(n.copied, []byte(clear)) {
			t.Errorf("the carrier saw %q", clear)
		}
	}
}

// countingModule serves one server-streaming method that counts up to the
// length of the request's key.
type countingModule struct{ apimodule.BaseModule }

const countMethod = "/test.v1.Counting/Count"

func (countingModule) Name() string { return "counting" }

func (countingModule) RegisterGRPC(reg grpc.ServiceRegistrar) {
	reg.RegisterService(&grpc.ServiceDesc{
		ServiceName: "test.v1.Counting",
		HandlerType: (*any)(nil),
		Streams: []grpc.StreamDesc{{
			StreamName:    "Count",
			ServerStreams: true,
			Handler: func(_ any, stream grpc.ServerStream) error {
				var req pb.WatchRequest
				if err := stream.RecvMsg(&req); err != nil {
					return err
				}
				for i := range len(req.GetKey()) {
					if err := stream.SendMsg(&pb.WatchResponse{Revision: int64(i + 1)}); err != nil {
						return err
					}
				}
				return nil
			},
		}},
	}, struct{}{})
}

func TestServeLinkSession_ModuleServerStream(t *testing.T) {
	const messages = 50
	n := startLinkNode(t, nil, WithServiceModules([]apimodule.ServiceModule{countingModule{}}))
	stream, err := n.client(t, n.partyTLS(t, n.party(t, "party"))).
		NewStream(linkContext(t), &grpc.StreamDesc{ServerStreams: true}, countMethod)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.SendMsg(&pb.WatchRequest{Key: make([]byte, messages)}); err != nil {
		t.Fatal(err)
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatal(err)
	}
	for want := int64(1); want <= messages; want++ {
		var resp pb.WatchResponse
		if err := stream.RecvMsg(&resp); err != nil {
			t.Fatalf("message %d: %v", want, err)
		}
		if resp.GetRevision() != want {
			t.Fatalf("got message %d, want %d", resp.GetRevision(), want)
		}
	}
	if err := stream.RecvMsg(&pb.WatchResponse{}); !errors.Is(err, io.EOF) {
		t.Errorf("after the last message: %v, want io.EOF", err)
	}
}

func TestServeLinkSession_EndsWithTheLinkAndWithStop(t *testing.T) {
	stopped := func(n *linkNode) <-chan struct{} {
		done := make(chan struct{})
		go func() { defer close(done); n.srv.Stop() }()
		return done
	}
	t.Run("link", func(t *testing.T) {
		n := startLinkNode(t, nil)
		mustLinkPut(t, n.client(t, n.partyTLS(t, n.party(t, "party"))), "v")
		if err := n.carrier.Close(); err != nil {
			t.Fatal(err)
		}
		if err := n.result(t); err != nil {
			t.Errorf("a served session ended with %v", err)
		}
		waitLink(t, waitLink(t, n.asked, "the authorizer").ctx.Done(), "the authorizer's context")
	})
	t.Run("link while the authorizer runs", func(t *testing.T) {
		n := newLinkNode(t, nil)
		n.decide = func(a linkAsked) error {
			_ = n.carrier.Close()
			<-a.ctx.Done()
			return nil
		}
		n.start(t)
		if _, err := n.handshake(t, n.partyTLS(t, n.party(t, "party"))); err == nil {
			t.Error("the party was served")
		}
		if err := n.result(t); err == nil {
			t.Error("ServeLinkSession reported no refusal")
		}
	})
	t.Run("stop", func(t *testing.T) {
		n := startLinkNode(t, nil)
		conn := n.client(t, n.partyTLS(t, n.party(t, "party")))
		mustLinkPut(t, conn, "v")
		waitLink(t, stopped(n), "Stop")
		if err := n.result(t); err != nil {
			t.Errorf("a served session ended with %v", err)
		}
		if err := linkPut(t, conn, "v"); err == nil {
			t.Error("a call after Stop was answered")
		}
		if err := n.result(t); !errors.Is(err, errLinkNotServing) {
			t.Errorf("a session after Stop ended with %v", err)
		}
	})
	t.Run("stop while the authorizer runs", func(t *testing.T) {
		n := newLinkNode(t, nil)
		n.decide = func(a linkAsked) error { <-a.ctx.Done(); return nil }
		n.start(t)
		n.client(t, n.partyTLS(t, n.party(t, "party"))).Connect()
		waitLink(t, n.asked, "the authorizer")
		waitLink(t, stopped(n), "Stop")
		if err := n.result(t); !errors.Is(err, errLinkNotServing) {
			t.Errorf("the session ended with %v", err)
		}
	})
	t.Run("before start", func(t *testing.T) {
		n := newLinkNode(t, nil)
		if _, err := n.handshake(t, n.partyTLS(t, n.party(t, "party"))); err == nil {
			t.Error("a party was served before Start")
		}
		if err := n.result(t); !errors.Is(err, errLinkNotServing) {
			t.Errorf("a session before Start ended with %v", err)
		}
	})
}

func TestServeLinkSession_LostStandingCutsTheParty(t *testing.T) {
	lose := func(t *testing.T, reg *peerstanding.Registry, party tls.Certificate) {
		leaf, err := x509.ParseCertificate(party.Certificate[0])
		if err != nil {
			t.Error(err)
			return
		}
		if err := reg.Close(user.ComputeSPKIThumbprint(leaf), errors.New("lost its standing")); err != nil {
			t.Errorf("Close: %v", err)
		}
	}
	t.Run("served", func(t *testing.T) {
		reg := peerstanding.NewRegistry()
		n := startLinkNode(t, nil, WithPeerStanding(reg))
		party := n.party(t, "party")
		mustLinkPut(t, n.client(t, n.partyTLS(t, party)), "v")
		other := n.client(t, n.partyTLS(t, n.party(t, "other")))
		mustLinkPut(t, other, "v")

		lose(t, reg, party)
		if err := n.result(t); err != nil {
			t.Errorf("a served session ended with %v", err)
		}
		if err := context.Cause(n.carrier.Context()); err != nil {
			t.Errorf("the link ended too: %v", err)
		}
		mustLinkPut(t, other, "v")
		if len(n.results) != 0 {
			t.Error("the other party's session ended too")
		}
	})
	t.Run("while the authorizer runs", func(t *testing.T) {
		reg := peerstanding.NewRegistry()
		n := newLinkNode(t, nil, WithPeerStanding(reg))
		party := n.party(t, "party")
		n.decide = func(a linkAsked) error {
			lose(t, reg, party)
			<-a.ctx.Done()
			return nil
		}
		n.start(t)
		if _, err := n.handshake(t, n.partyTLS(t, party)); err == nil {
			t.Error("the party was served")
		}
		if err := n.result(t); err == nil {
			t.Error("ServeLinkSession reported no refusal")
		}
	})
}

func TestServeLinkSession_RefusedPartyIsNotServed(t *testing.T) {
	refusal := errors.New("not this party")
	n := newLinkNode(t, nil)
	n.decide = func(linkAsked) error { return refusal }
	n.start(t)
	if _, err := n.handshake(t, n.partyTLS(t, n.party(t, "party"))); err == nil {
		t.Error("the refused party was served")
	}
	if err := n.result(t); !errors.Is(err, refusal) {
		t.Errorf("the session ended with %v, want the authorizer's error", err)
	}
}

func TestServeLinkSession_NoAuthorizerRefused(t *testing.T) {
	n := startLinkNode(t, nil)
	if err := n.srv.ServeLinkSession(nil, nil, nil); !errors.Is(err, errLinkNoAuthorizer) {
		t.Errorf("got %v", err)
	}
}

func TestServeLinkSession_CountsAgainstTheConnectionsOfOnePeer(t *testing.T) {
	n := startLinkNode(t, nil, WithMaxConnsPerPeer(1))
	first := n.client(t, n.partyTLS(t, n.party(t, "first")))
	mustLinkPut(t, first, "v")
	second := n.partyTLS(t, n.party(t, "second"))
	if _, err := n.handshake(t, second); err == nil {
		t.Error("a second session was served")
	}
	if err := n.result(t); !errors.Is(err, errLinkPeerLimit) {
		t.Errorf("the second session ended with %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if err := n.result(t); err != nil {
		t.Errorf("the first session ended with %v", err)
	}
	if _, err := n.handshake(t, second); err != nil {
		t.Errorf("a session after the first ended: %v", err)
	}
}

// poolVerifier is a listener's trust pool outside its TLS configuration.
type poolVerifier struct {
	auth.IssuerVerifier
	pool *x509.CertPool
}

func (v poolVerifier) VerifyPeerChain(_ context.Context, leaf *x509.Certificate, _ []*x509.Certificate) ([]*x509.Certificate, error) {
	chains, err := leaf.Verify(x509.VerifyOptions{Roots: v.pool, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}})
	if err != nil {
		return nil, err
	}
	return chains[0], nil
}

// TestServeLinkSession_ListenersTrustPool: the listener's own verifier decides
// on a party whose issuer its TLS configuration does not hold.
func TestServeLinkSession_ListenersTrustPool(t *testing.T) {
	tenant := newParityCA(t)
	party := tenant.issue(t, 3, pkix.Name{CommonName: "party"}, x509.ExtKeyUsageClientAuth)
	requestOnly := func(opts *tlsconfig.ServerOptions) { opts.ClientAuth = tls.RequestClientCert }

	n := startLinkNode(t, requestOnly, WithPeerChainVerifier(poolVerifier{pool: tenant.pool}))
	mustLinkPut(t, n.client(t, n.partyTLS(t, party)), "v")
	if chain := waitLink(t, n.asked, "the authorizer").party; len(chain) != 2 || !chain[1].Equal(tenant.cert) {
		t.Errorf("the authorizer got a chain of %d, want the tenant's", len(chain))
	}

	n = startLinkNode(t, requestOnly, WithPeerChainVerifier(poolVerifier{pool: tenant.pool}))
	if _, err := n.handshake(t, n.partyTLS(t, n.party(t, "stranger"))); err == nil {
		t.Error("a party the verifier refuses was served")
	}
	if err := n.result(t); err == nil {
		t.Error("ServeLinkSession reported no refusal")
	}
	n.wantNotAsked(t)
}

// TestServeLinkSession_HookLeavesTheConfiguration: a hook that answers nil
// keeps the link's configuration, and one that fails ends the handshake.
func TestServeLinkSession_HookLeavesTheConfiguration(t *testing.T) {
	for _, fail := range []error{nil, errors.New("no configuration")} {
		n := startLinkNode(t, func(opts *tlsconfig.ServerOptions) {
			opts.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) { return nil, fail }
		})
		err := linkPut(t, n.client(t, n.partyTLS(t, n.party(t, "party"))), "v")
		if (err != nil) != (fail != nil) {
			t.Errorf("hook error %v: Put: %v", fail, err)
		}
	}
}

// TestServeLinkSession_NoServerCertificate gives the server the link listener
// of a configuration without a certificate. A started server has none such:
// tlsconfig.Server refuses the options its configuration is built from.
func TestServeLinkSession_NoServerCertificate(t *testing.T) {
	n := newLinkNode(t, nil)
	cfg := n.srv.tls.Clone()
	cfg.Certificates = nil
	ln := newLinkListener(&net.TCPAddr{}, cfg, n.srv.chainVerifier(), n.srv.maxConnsPerPeer)
	t.Cleanup(func() { _ = ln.Close() })
	n.srv.links.Store(ln)
	if _, err := n.handshake(t, n.partyTLS(t, n.party(t, "party"))); err == nil {
		t.Error("a session with no server certificate was served")
	}
	var option *tlsconfig.OptionError
	if err := n.result(t); !errors.As(err, &option) {
		t.Errorf("the session ended with %v, want a *tlsconfig.OptionError", err)
	}
}

// TestLinkCredentials_CloneKeepsTheWrappers: grpc-go may clone what it is
// given, and a clone that lost a wrapper would skip the authorizer.
func TestLinkCredentials_CloneKeepsTheWrappers(t *testing.T) {
	cfg, err := tlsconfig.Client(tlsconfig.ClientOptions{})
	if err != nil {
		t.Fatal(err)
	}
	plain := credentials.NewTLS(cfg)
	admission := &linkAdmission{TransportCredentials: &linkTLSCredentials{TransportCredentials: plain, link: plain}}
	clone, ok := admission.Clone().(*linkAdmission)
	if !ok {
		t.Fatalf("got %T", admission.Clone())
	}
	if _, ok := clone.TransportCredentials.(*linkTLSCredentials); !ok {
		t.Errorf("got %T beneath", clone.TransportCredentials)
	}
	if err := clone.admit(nil, nil); !errors.Is(err, errLinkNoTLS) {
		t.Errorf("a handshake with no TLS state gave %v", err)
	}
}
