package webtransport_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/webtransport"
	"github.com/jeremyhahn/go-qrdb/pkg/tlsconfig"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"

	"github.com/stretchr/testify/require"
)

// ticketCache reports each session ticket the client stores.
type ticketCache struct {
	tls.ClientSessionCache
	stored chan struct{}
}

func (c *ticketCache) Put(key string, state *tls.ClientSessionState) {
	c.ClientSessionCache.Put(key, state)
	if state != nil {
		select {
		case c.stored <- struct{}{}:
		default:
		}
	}
}

// serveWebTransport runs s on a loopback socket and returns its address.
func serveWebTransport(t *testing.T, s *webtransport.Server) string {
	t.Helper()
	udpConn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = s.Serve(udpConn)
	}()
	t.Cleanup(func() {
		_ = s.Close()
		<-served
		_ = udpConn.Close()
	})
	return udpConn.LocalAddr().String()
}

func h3QUICConfig() *quic.Config {
	return &quic.Config{EnableDatagrams: true, EnableStreamResetPartialDelivery: true}
}

func h3ClientTLS(cache tls.ClientSessionCache) *tls.Config {
	return &tls.Config{
		RootCAs:            certPool,
		ServerName:         "localhost",
		NextProtos:         []string{http3.NextProtoH3},
		ClientSessionCache: cache,
	}
}

// A client that resumes a session and offers early data gets a resumed
// connection without early data.
func TestServerAcceptsNoEarlyData(t *testing.T) {
	addr := serveWebTransport(t, &webtransport.Server{H3: &http3.Server{TLSConfig: tlsConf}})
	ctx, cancel := context.WithTimeout(t.Context(), scaleDuration(10*time.Second))
	defer cancel()

	cache := &ticketCache{ClientSessionCache: tls.NewLRUClientSessionCache(1), stored: make(chan struct{}, 1)}
	first, err := quic.DialAddr(ctx, addr, h3ClientTLS(cache), h3QUICConfig())
	require.NoError(t, err)
	select {
	case <-cache.stored:
	case <-ctx.Done():
		t.Fatal("the server issued no session ticket")
	}
	require.NoError(t, first.CloseWithError(0, ""))

	second, err := quic.DialAddrEarly(ctx, addr, h3ClientTLS(cache), h3QUICConfig())
	require.NoError(t, err)
	defer second.CloseWithError(0, "")
	select {
	case <-second.HandshakeComplete():
	case <-ctx.Done():
		t.Fatal("the resumed handshake did not complete")
	}
	state := second.ConnectionState()
	require.True(t, state.TLS.DidResume, "the second connection must resume, or it could not offer early data")
	require.False(t, state.Used0RTT, "the server accepted early data")
}

func TestServerRefusesEarlyDataSetting(t *testing.T) {
	s := &webtransport.Server{H3: &http3.Server{TLSConfig: tlsConf, QUICConfig: &quic.Config{Allow0RTT: true}}}
	defer s.Close()
	udpConn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	defer udpConn.Close()

	served := make(chan error, 1)
	go func() { served <- s.Serve(udpConn) }()
	select {
	case err := <-served:
		optErr, ok := errors.AsType[*tlsconfig.OptionError](err)
		require.True(t, ok, "Serve returned %v", err)
		require.Equal(t, "QUICConfig.Allow0RTT", optErr.Option)
	case <-time.After(scaleDuration(5 * time.Second)):
		t.Fatal("Serve listens with early data allowed")
	}
}

// A connection whose handshake fails on the client certificate is never
// served: the server does not start HTTP/3 ahead of the handshake's end.
func TestServerServesOnlyCompletedHandshakes(t *testing.T) {
	serverTLS, err := tlsconfig.Server(tlsconfig.ServerOptions{
		Certificates: tlsConf.Certificates,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    certPool,
		NextProtos:   []string{http3.NextProtoH3},
	})
	require.NoError(t, err)
	var served atomic.Int32
	addr := serveWebTransport(t, &webtransport.Server{H3: &http3.Server{
		TLSConfig: serverTLS,
		ConnContext: func(ctx context.Context, _ *quic.Conn) context.Context {
			served.Add(1)
			return ctx
		},
	}})
	ctx, cancel := context.WithTimeout(t.Context(), scaleDuration(10*time.Second))
	defer cancel()

	conn, err := quic.DialAddr(ctx, addr, h3ClientTLS(nil), h3QUICConfig())
	if err == nil {
		// The client's side of the handshake ends first; the refusal follows.
		select {
		case <-conn.Context().Done():
			err = context.Cause(conn.Context())
		case <-ctx.Done():
			t.Fatal("the server kept a connection without a client certificate")
		}
	}
	transportErr, ok := errors.AsType[*quic.TransportError](err)
	require.True(t, ok, "got %v", err)
	require.True(t, transportErr.ErrorCode.IsCryptoError(), "got %v", err)
	require.Zero(t, served.Load(), "the server served a connection whose handshake failed")
}

func TestListenAndServeTLSBuildsTLSConfig(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	cert := tlsConf.Certificates[0]
	var chain []byte
	for _, der := range cert.Certificate {
		chain = append(chain, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})...)
	}
	key, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(certFile, chain, 0o600))
	require.NoError(t, os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key}), 0o600))

	// Find a free port: ListenAndServeTLS binds H3.Addr itself.
	probe, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	addr := probe.LocalAddr().String()
	require.NoError(t, probe.Close())

	s := &webtransport.Server{H3: &http3.Server{Addr: addr}}
	served := make(chan error, 1)
	go func() { served <- s.ListenAndServeTLS(certFile, keyFile) }()

	ctx, cancel := context.WithTimeout(t.Context(), scaleDuration(10*time.Second))
	defer cancel()
	conn, err := quic.DialAddr(ctx, addr, h3ClientTLS(nil), h3QUICConfig())
	require.NoError(t, err)
	require.Equal(t, http3.NextProtoH3, conn.ConnectionState().TLS.NegotiatedProtocol)
	require.NoError(t, conn.CloseWithError(0, ""))

	require.NoError(t, s.Close())
	require.Error(t, <-served)
	require.Equal(t, uint16(tls.VersionTLS13), s.H3.TLSConfig.MinVersion)
}

func TestTransportBuildsTLSConfig(t *testing.T) {
	errDialed := errors.New("dialed")
	var got *tls.Config
	d := webtransport.Transport{
		DialAddr: func(_ context.Context, _ string, tlsCfg *tls.Config, _ *quic.Config) (*quic.Conn, error) {
			got = tlsCfg
			return nil, errDialed
		},
	}
	rsp, _, err := d.Dial(t.Context(), "https://localhost/webtransport", nil)
	defer d.Close()
	if rsp != nil && rsp.Body != nil {
		require.NoError(t, rsp.Body.Close())
	}
	require.ErrorIs(t, err, errDialed)
	require.Nil(t, rsp)
	require.Equal(t, uint16(tls.VersionTLS13), got.MinVersion)
	require.Equal(t, []string{http3.NextProtoH3}, got.NextProtos)
	require.False(t, got.InsecureSkipVerify)
}
