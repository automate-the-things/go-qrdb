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
	"sync/atomic"
	"testing"
	"time"

	quicgo "github.com/quic-go/quic-go"
	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/quiclink"
	"github.com/jeremyhahn/go-qrdb/pkg/tlsconfig"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// linkWait bounds every wait of a link test that is expected to succeed.
const linkWait = 20 * time.Second

// linkCA issues the certificates of one trust domain.
type linkCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pool *x509.CertPool
}

func newLinkCA(t *testing.T) *linkCA {
	t.Helper()
	ca := &linkCA{pool: x509.NewCertPool()}
	issued := ca.sign(t, &x509.Certificate{
		Subject:               pkix.Name{CommonName: "link test ca"},
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	})
	ca.cert, ca.key = issued.Leaf, issued.PrivateKey.(*ecdsa.PrivateKey)
	ca.pool.AddCert(ca.cert)
	return ca
}

// sign issues tmpl, self-signed while the CA has no certificate of its own.
func (ca *linkCA) sign(t *testing.T, tmpl *x509.Certificate) *tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl.SerialNumber = big.NewInt(time.Now().UnixNano())
	tmpl.NotBefore, tmpl.NotAfter = time.Now().Add(-time.Hour), time.Now().Add(time.Hour)
	parent, signer := tmpl, key
	if ca.cert != nil {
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
	return &tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: cert}
}

// user issues the certificate of a user of linkTenant, for usages, or for both
// ends of a handshake when none is given.
func (ca *linkCA) user(t *testing.T, name string, usages ...x509.ExtKeyUsage) *tls.Certificate {
	t.Helper()
	if len(usages) == 0 {
		usages = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}
	}
	tmpl := &x509.Certificate{
		Subject:     pkix.Name{CommonName: name},
		DNSNames:    []string{"localhost"},
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: usages,
	}
	authtest.SetClientTenant(t, tmpl, linkTenant, name)
	return ca.sign(t, tmpl)
}

// linkTenant and linkUser name the one account linkUsers holds.
const (
	linkTenant = "tenant-link"
	linkUser   = "alice"
	linkUserID = 7
)

// linkUsers is a user store holding linkUser, bound to one certificate key.
type linkUsers struct {
	user.UserServicer
	thumbprint string
}

func (u linkUsers) GetUserByUsername(_ context.Context, tenantID, username string) (*user.User, error) {
	if tenantID != linkTenant || username != linkUser {
		return nil, &user.UserNotFoundError{Lookup: "username " + username}
	}
	return &user.User{
		ID:           linkUserID,
		Username:     linkUser,
		TenantID:     linkTenant,
		Lifecycle:    user.LifecycleActive,
		CertBindings: []user.CertBinding{{Thumbprint: u.thumbprint}},
	}, nil
}

// linkEndpoint opens an endpoint that presents cert and verifies the other end
// against pool. The peers its Authorize accepted arrive on the channel.
func linkEndpoint(t *testing.T, pool *x509.CertPool, cert *tls.Certificate, accept bool) (*quiclink.Endpoint, <-chan *quiclink.Peer) {
	t.Helper()
	pair, err := tlsconfig.QUIC(tlsconfig.QUICOptions{
		Server: &tlsconfig.ServerOptions{
			Certificates: []tls.Certificate{*cert},
			ClientAuth:   tls.RequireAndVerifyClientCert,
			ClientCAs:    pool,
			NextProtos:   []string{"link-test"},
		},
		Client: &tlsconfig.ClientOptions{
			RootCAs:     pool,
			ServerName:  "localhost",
			Certificate: cert,
			NextProtos:  []string{"link-test"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	socket, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = socket.Close() })
	peers := make(chan *quiclink.Peer, 1)
	endpoint, err := quiclink.New(quiclink.Config{
		PacketConn: socket,
		TLS:        pair,
		Accept:     accept,
		Logger:     slog.New(slog.DiscardHandler),
		Authorize: func(_ context.Context, peer *quiclink.Peer, _ []*x509.Certificate) error {
			peers <- peer
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = endpoint.Close() })
	return endpoint, peers
}

// linkToNode connects a far side presenting cert to a node that only dials and
// serves srv under wire.ProtocolV3, and returns the far side's view of the
// connection: the node, as the peer it opens streams to.
func linkToNode(t *testing.T, srv *Server, ca *linkCA, cert *tls.Certificate) *quiclink.Peer {
	t.Helper()
	node, _ := linkEndpoint(t, ca.pool, ca.user(t, "node"), false)
	if err := node.Handle(wire.ProtocolV3, srv.ServeLinkStream); err != nil {
		t.Fatal(err)
	}
	far, peers := linkEndpoint(t, ca.pool, cert, true)
	if _, err := node.Dial(linkContext(t), far.Addr().String()); err != nil {
		t.Fatal(err)
	}
	select {
	case peer := <-peers:
		return peer
	case <-time.After(linkWait):
		t.Fatal("the far side saw no connection")
		return nil
	}
}

func linkContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), linkWait)
	t.Cleanup(cancel)
	return ctx
}

// openAPIStream opens a stream to the node's API on the connection to node.
func openAPIStream(t *testing.T, node *quiclink.Peer) *quiclink.Stream {
	t.Helper()
	stream, err := node.OpenStream(linkContext(t), wire.ProtocolV3)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	if err := stream.SetReadDeadline(time.Now().Add(linkWait)); err != nil {
		t.Fatal(err)
	}
	return stream
}

// linkFrames reads the frames of an answer until the stream ends, then closes
// this side. The error is nil when the node ended the stream cleanly.
func linkFrames(stream *quiclink.Stream) ([]streamFrame, error) {
	defer func() { _ = stream.Close() }()
	var frames []streamFrame
	for {
		id, status, payload, err := wire.ReadResponse(stream)
		if errors.Is(err, io.EOF) {
			return frames, nil
		}
		if err != nil {
			return frames, err
		}
		frames = append(frames, streamFrame{id: id, status: status, payload: payload})
	}
}

// callOverLink sends one request to the node and returns its answer's frames.
func callOverLink(t *testing.T, node *quiclink.Peer, method string, requestID uint64, payload []byte) []streamFrame {
	t.Helper()
	stream := openAPIStream(t, node)
	if err := wire.WriteRequest(stream, method, "", requestID, payload); err != nil {
		t.Fatalf("write request: %v", err)
	}
	frames, err := linkFrames(stream)
	if err != nil {
		t.Fatalf("read frame %d: %v", len(frames), err)
	}
	return frames
}

// wantReset checks that the node reset a stream rather than answer on it.
func wantReset(t *testing.T, frames []streamFrame, err error) {
	t.Helper()
	var reset *quicgo.StreamError
	if len(frames) != 0 || !errors.As(err, &reset) || !reset.Remote {
		t.Fatalf("got %d frames and error %v, want a stream the node reset", len(frames), err)
	}
}

// TestServeLinkStream_ModuleServerStreamOnAStreamTheFarSideOpened is the row's
// acceptance: a node that only dials serves a module's server-streaming method
// on a stream the far side opened on that connection.
func TestServeLinkStream_ModuleServerStreamOnAStreamTheFarSideOpened(t *testing.T) {
	const count = 50
	var called atomic.Bool
	module := &grpcModule{desc: streamingDesc(count, nil, &called), impl: struct{}{}}
	env := startIntegrationServer(t, &mockKVService{}, &mockAdminService{},
		WithServiceModules([]apimodule.ServiceModule{module}))
	ca := newLinkCA(t)
	node := linkToNode(t, env.srv, ca, ca.user(t, linkUser))

	payload, err := proto.Marshal(&pb.WatchRequest{Key: []byte("widget")})
	if err != nil {
		t.Fatal(err)
	}
	frames := callOverLink(t, node, moduleWatchMethod, 7, payload)

	if !called.Load() {
		t.Fatal("the module's method was not invoked")
	}
	if len(frames) != count {
		t.Fatalf("got %d frames, want %d", len(frames), count)
	}
	for i, f := range frames {
		var resp pb.WatchResponse
		if err := proto.Unmarshal(f.payload, &resp); err != nil {
			t.Fatalf("unmarshal frame %d: %v", i, err)
		}
		if f.id != 7 || f.status != wire.StatusOK || resp.GetRevision() != int64(i+1) {
			t.Fatalf("frame %d = (id %d, %s, message %d), want (id 7, OK, message %d)",
				i, f.id, wire.StatusName(f.status), resp.GetRevision(), i+1)
		}
		if resp.GetWatchId() != int64(len("widget")) {
			t.Fatalf("frame %d: the request message did not reach the method", i)
		}
	}
}

// poolVerifier is the listener's dynamic trust pool: it verifies a chain
// against roots and lets every issuer name every tenant.
type poolVerifier struct {
	roots *x509.CertPool
	asked atomic.Int32
}

func (v *poolVerifier) VerifyPeerChain(_ context.Context, leaf *x509.Certificate, _ []*x509.Certificate) ([]*x509.Certificate, error) {
	v.asked.Add(1)
	chains, err := leaf.Verify(x509.VerifyOptions{Roots: v.roots, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}})
	if err != nil {
		return nil, err
	}
	return chains[0], nil
}

func (*poolVerifier) IsClusterCA(context.Context, *x509.Certificate) bool { return true }

func (*poolVerifier) VerifyIssuer(context.Context, string, []*x509.Certificate) error { return nil }

// TestServeLinkStream_CallerIsThePeersVerifiedCertificate: a link stream is
// served as the user the peer's certificate authenticates on the listener, and
// a certificate the listener refuses is refused with the same status, whatever
// the link's own trust made of it.
func TestServeLinkStream_CallerIsThePeersVerifiedCertificate(t *testing.T) {
	nodeCA := newLinkCA(t)
	alice := nodeCA.user(t, linkUser)

	// start serves an API that verifies client certificates as edit says and
	// answers kv.Put with the caller's account.
	start := func(t *testing.T, edit func(*tls.Config), verifier auth.IssuerVerifier) *integrationEnv {
		t.Helper()
		cfg := &tls.Config{
			Certificates: []tls.Certificate{*nodeCA.user(t, "node")},
			ClientAuth:   tls.RequireAndVerifyClientCert,
			ClientCAs:    nodeCA.pool,
			MinVersion:   tls.VersionTLS13,
		}
		if edit != nil {
			edit(cfg)
		}
		var authOpts []auth.MTLSOption
		mwOpts := []authmw.Option{
			authmw.WithRoleResolver(authtest.BuiltInRoles(t)),
			authmw.WithUserService(linkUsers{thumbprint: user.ComputeSPKIThumbprint(alice.Leaf)}),
		}
		if verifier != nil {
			authOpts = append(authOpts, auth.WithIssuerVerifier(verifier))
			mwOpts = append(mwOpts, authmw.WithIssuerVerifier(verifier))
		}
		mwOpts = append(mwOpts, authmw.WithAuthenticator(auth.NewMTLSAuthenticator(authOpts...)))
		srv := NewServer(&mockKVService{}, &mockAdminService{}, "127.0.0.1:0",
			WithTLS(cfg), WithAuthMiddleware(authmw.New(&noopAuthorizer{}, mwOpts...)))
		srv.handlers["kv.Put"] = func(ctx context.Context, _ []byte) ([]byte, error) {
			id := auth.IdentityFromContext(ctx)
			if id == nil {
				return nil, errors.New("no identity")
			}
			return []byte(id.TenantID + "/" + id.Subject), nil
		}
		if err := srv.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(srv.Stop)
		return &integrationEnv{srv: srv}
	}

	// The caller is the account the certificate is bound to, by its ID.
	caller := fmt.Sprintf("%s/%d", linkTenant, linkUserID)
	call := func(t *testing.T, srv *Server, link *linkCA, cert *tls.Certificate) streamFrame {
		t.Helper()
		frames := callOverLink(t, linkToNode(t, srv, link, cert), "kv.Put", 3, nil)
		if len(frames) != 1 || frames[0].id != 3 {
			t.Fatalf("frames = %+v, want one for request 3", frames)
		}
		return frames[0]
	}

	t.Run("the status and the identity are the listener's", func(t *testing.T) {
		env := start(t, nil, nil)
		for _, tc := range []struct {
			name   string
			cert   *tls.Certificate
			status uint16
		}{
			{"an enrolled certificate", alice, wire.StatusOK},
			{"another key under the user's name", nodeCA.user(t, linkUser), wire.StatusUnauthenticated},
			{"a certificate no user holds", nodeCA.user(t, "mallory"), wire.StatusUnauthenticated},
		} {
			t.Run(tc.name, func(t *testing.T) {
				env.clientCfg = &tls.Config{
					Certificates: []tls.Certificate{*tc.cert},
					RootCAs:      nodeCA.pool,
					ServerName:   "localhost",
					NextProtos:   []string{wire.ProtocolV3},
					MinVersion:   tls.VersionTLS13,
				}
				_, status, payload := roundTrip(t, env.dialServer(t), "kv.Put", 3, nil)
				got := call(t, env.srv, nodeCA, tc.cert)
				if status != tc.status || got.status != status || string(got.payload) != string(payload) {
					t.Fatalf("listener answered (%s, %q), link (%s, %q), want %s on both",
						wire.StatusName(status), payload, wire.StatusName(got.status), got.payload, wire.StatusName(tc.status))
				}
				if tc.status == wire.StatusOK && string(got.payload) != caller {
					t.Fatalf("caller = %q, want %q", got.payload, caller)
				}
			})
		}
	})

	t.Run("the link's trust is not the listener's", func(t *testing.T) {
		linkOnly := newLinkCA(t)
		// The enrolled user's name under an issuer only the link trusts.
		stranger := linkOnly.user(t, linkUser)
		serverOnly := func(c *tls.Config) { c.ClientAuth = tls.RequireAnyClientCert }
		noPool := func(c *tls.Config) { c.ClientAuth, c.ClientCAs = tls.RequireAnyClientCert, nil }
		for _, tc := range []struct {
			name string
			edit func(*tls.Config)
			link *linkCA
			cert *tls.Certificate
		}{
			{"an issuer the listener does not trust", nil, linkOnly, stranger},
			{"a certificate not for client use", nil, nodeCA, nodeCA.user(t, linkUser, x509.ExtKeyUsageServerAuth)},
			{"a listener that verifies no certificate", serverOnly, nodeCA, alice},
			{"a listener without a pool", noPool, nodeCA, alice},
		} {
			t.Run(tc.name, func(t *testing.T) {
				if got := call(t, start(t, tc.edit, nil).srv, tc.link, tc.cert); got.status != wire.StatusUnauthenticated {
					t.Fatalf("status = %s, payload %q, want Unauthenticated", wire.StatusName(got.status), got.payload)
				}
			})
		}
	})

	t.Run("a listener whose own hook decides authenticates no one", func(t *testing.T) {
		refused := errors.New("refused by the listener's hook")
		for _, tc := range []struct {
			name string
			edit func(*tls.Config)
		}{
			{"VerifyPeerCertificate", func(c *tls.Config) {
				c.VerifyPeerCertificate = func([][]byte, [][]*x509.Certificate) error { return refused }
			}},
			{"VerifyConnection", func(c *tls.Config) {
				c.VerifyConnection = func(tls.ConnectionState) error { return refused }
			}},
			{"GetConfigForClient", func(c *tls.Config) {
				c.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) { return nil, refused }
			}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				// The static pool alone would accept the certificate.
				if got := call(t, start(t, tc.edit, nil).srv, nodeCA, alice); got.status != wire.StatusUnauthenticated {
					t.Fatalf("status = %s, payload %q, want Unauthenticated", wire.StatusName(got.status), got.payload)
				}
			})
		}
	})

	t.Run("the listener's chain verifier decides when one is bound", func(t *testing.T) {
		trusting := &poolVerifier{roots: nodeCA.pool}
		if got := call(t, start(t, nil, trusting).srv, nodeCA, alice); got.status != wire.StatusOK || string(got.payload) != caller {
			t.Fatalf("answer = (%s, %q), want %q", wire.StatusName(got.status), got.payload, caller)
		}
		if trusting.asked.Load() == 0 {
			t.Fatal("the verifier was not asked")
		}
		// The static pool still trusts the issuer; the verifier no longer does.
		withdrawn := &poolVerifier{roots: x509.NewCertPool()}
		if got := call(t, start(t, nil, withdrawn).srv, nodeCA, alice); got.status != wire.StatusUnauthenticated {
			t.Fatalf("status = %s, want Unauthenticated", wire.StatusName(got.status))
		}
	})
}

// TestServeLinkStream_StopEndsLinkStreams: Stop waits for a link stream as for
// a listener's, bounded by the grace period, and no stream is served before
// Start or after Stop. The link's connection survives the server.
func TestServeLinkStream_StopEndsLinkStreams(t *testing.T) {
	ca := newLinkCA(t)
	far := ca.user(t, linkUser)

	stopAsync := func(srv *Server) <-chan struct{} {
		stopped := make(chan struct{})
		go func() {
			defer close(stopped)
			srv.Stop()
		}()
		return stopped
	}
	wantStopped := func(t *testing.T, stopped <-chan struct{}) {
		t.Helper()
		select {
		case <-stopped:
		case <-time.After(linkWait):
			t.Fatal("Stop did not return")
		}
	}
	// wantRefused opens one more stream: the node resets it and keeps the
	// connection.
	wantRefused := func(t *testing.T, node *quiclink.Peer) {
		t.Helper()
		frames, err := linkFrames(openAPIStream(t, node))
		wantReset(t, frames, err)
		if err := node.Context().Err(); err != nil {
			t.Fatalf("the link's connection ended: %v", context.Cause(node.Context()))
		}
	}

	t.Run("a request in progress is answered first", func(t *testing.T) {
		t.Parallel()
		running, release := make(chan struct{}), make(chan struct{})
		env := startIntegrationServerWithHandlers(t, &mockKVService{}, &mockAdminService{}, map[string]methodHandler{
			"kv.Put": func(context.Context, []byte) ([]byte, error) {
				close(running)
				<-release
				return []byte("done"), nil
			},
		})
		node := linkToNode(t, env.srv, ca, far)
		stream := openAPIStream(t, node)
		if err := wire.WriteRequest(stream, "kv.Put", "", 9, nil); err != nil {
			t.Fatal(err)
		}
		<-running
		stopped := stopAsync(env.srv)
		<-env.srv.stopping
		wantRefused(t, node)
		select {
		case <-stopped:
			t.Fatal("Stop returned with a link stream in progress")
		default:
		}
		close(release)
		frames, err := linkFrames(stream)
		if err != nil || len(frames) != 1 || string(frames[0].payload) != "done" {
			t.Fatalf("frames = %+v, error %v, want the handler's answer", frames, err)
		}
		wantStopped(t, stopped)
		wantRefused(t, node)
	})

	t.Run("a stream that never ends is reset", func(t *testing.T) {
		t.Parallel()
		env := startIntegrationServer(t, &mockKVService{}, &mockAdminService{})
		node := linkToNode(t, env.srv, ca, far)
		stream := openAPIStream(t, node)
		// A first byte of a request, so the node has the stream; no more.
		if _, err := stream.Write([]byte{0}); err != nil {
			t.Fatal(err)
		}
		for deadline := time.Now().Add(linkWait); ; time.Sleep(5 * time.Millisecond) {
			held := false
			env.srv.linkStreams.Range(func(any, any) bool { held = true; return false })
			if held {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("the node did not take the stream")
			}
		}
		wantStopped(t, stopAsync(env.srv))
		frames, err := linkFrames(stream)
		wantReset(t, frames, err)
		wantRefused(t, node)
	})

	t.Run("a server that has not started serves nothing", func(t *testing.T) {
		t.Parallel()
		srv := newTestServer(&mockKVService{}, &mockAdminService{})
		wantRefused(t, linkToNode(t, srv, ca, far))
	})
}
