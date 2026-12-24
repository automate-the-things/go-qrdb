// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package tlsconfig

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"math/big"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
)

// identity returns a self-signed certificate for localhost, usable in both
// roles, and the pool that trusts it.
func identity(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	return identityNamed(t, "localhost")
}

// identityNamed is identity with a subject, and so an issuer, of its own.
func identityNamed(t *testing.T, name string) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: name},
		DNSNames:              []string{"localhost"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}, pool
}

func mustServer(t *testing.T, o ServerOptions) *tls.Config {
	t.Helper()
	cfg, err := Server(o)
	if err != nil {
		t.Fatalf("Server: %v", err)
	}
	return cfg
}

func mustClient(t *testing.T, o ClientOptions) *tls.Config {
	t.Helper()
	cfg, err := Client(o)
	if err != nil {
		t.Fatalf("Client: %v", err)
	}
	return cfg
}

// connect runs one TLS connection over TCP loopback. The server sends one byte
// after the handshake, so the client also reads any session ticket and any
// late refusal.
func connect(t *testing.T, server, client *tls.Config) (state tls.ConnectionState, clientErr, serverErr error) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	done := make(chan error, 1)
	go func() {
		raw, err := ln.Accept()
		if err != nil {
			done <- err
			return
		}
		defer func() { _ = raw.Close() }()
		_ = raw.SetDeadline(time.Now().Add(10 * time.Second))
		conn := tls.Server(raw, server)
		if err := conn.Handshake(); err != nil {
			done <- err
			return
		}
		_, err = conn.Write([]byte{1})
		done <- err
	}()
	raw, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = raw.Close() }()
	_ = raw.SetDeadline(time.Now().Add(10 * time.Second))
	conn := tls.Client(raw, client)
	if clientErr = conn.Handshake(); clientErr == nil {
		_, clientErr = io.ReadFull(conn, make([]byte, 1))
	}
	state = conn.ConnectionState()
	_ = raw.Close()
	return state, clientErr, <-done
}

func TestFloorRefusesTLS12InBothRoles(t *testing.T) {
	cert, pool := identity(t)
	server := mustServer(t, ServerOptions{Certificates: []tls.Certificate{cert}})
	client := mustClient(t, ClientOptions{RootCAs: pool, ServerName: "localhost"})

	state, cErr, sErr := connect(t, server, client)
	if cErr != nil || sErr != nil {
		t.Fatalf("constructor's own pair: client %v, server %v", cErr, sErr)
	}
	if state.Version != tls.VersionTLS13 {
		t.Errorf("negotiated %x, want TLS 1.3", state.Version)
	}

	oldClient := client.Clone()
	oldClient.MinVersion, oldClient.MaxVersion = tls.VersionTLS12, tls.VersionTLS12
	if _, _, sErr = connect(t, server, oldClient); sErr == nil || !strings.Contains(sErr.Error(), "unsupported versions") {
		t.Errorf("TLS 1.2 client: server error %v, want a version refusal", sErr)
	}
	oldServer := server.Clone()
	oldServer.MinVersion, oldServer.MaxVersion = tls.VersionTLS12, tls.VersionTLS12
	if _, cErr, _ = connect(t, oldServer, client); cErr == nil || !strings.Contains(cErr.Error(), "protocol version") {
		t.Errorf("TLS 1.2 server: client error %v, want a version refusal", cErr)
	}
}

// TestResumption drives a client that does keep a session cache, which the
// constructor never sets up, against each client-certificate policy.
func TestResumption(t *testing.T) {
	cert, pool := identity(t)
	for _, tc := range []struct {
		auth    tls.ClientAuthType
		resumed bool
	}{
		{tls.NoClientCert, true},
		{tls.RequestClientCert, false},
		{tls.RequireAnyClientCert, false},
		{tls.VerifyClientCertIfGiven, false},
		{tls.RequireAndVerifyClientCert, false},
	} {
		t.Run(tc.auth.String(), func(t *testing.T) {
			server := mustServer(t, ServerOptions{Certificates: []tls.Certificate{cert}, ClientAuth: tc.auth, ClientCAs: pool})
			client := mustClient(t, ClientOptions{RootCAs: pool, ServerName: "localhost", Certificate: &cert})
			if client.ClientSessionCache != nil {
				t.Error("the client keeps a session cache")
			}
			client.ClientSessionCache = tls.NewLRUClientSessionCache(4)
			var last tls.ConnectionState
			for range 2 {
				state, cErr, sErr := connect(t, server, client)
				if cErr != nil || sErr != nil {
					t.Fatalf("client %v, server %v", cErr, sErr)
				}
				last = state
			}
			if last.DidResume != tc.resumed {
				t.Errorf("DidResume = %v, want %v", last.DidResume, tc.resumed)
			}
		})
	}
}

func TestGroupLists(t *testing.T) {
	old := fipsEnabled
	t.Cleanup(func() { fipsEnabled = old })
	cert, _ := identity(t)
	for _, tc := range []struct {
		name string
		fips bool
		want []tls.CurveID
	}{
		{"standard", false, []tls.CurveID{tls.X25519MLKEM768, tls.SecP256r1MLKEM768, tls.X25519, tls.CurveP256, tls.CurveP384, tls.SecP384r1MLKEM1024, tls.CurveP521}},
		{"fips", true, []tls.CurveID{tls.SecP256r1MLKEM768, tls.SecP384r1MLKEM1024, tls.X25519MLKEM768, tls.CurveP256, tls.CurveP384, tls.CurveP521}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fipsEnabled = func() bool { return tc.fips }
			server := mustServer(t, ServerOptions{Certificates: []tls.Certificate{cert}})
			client := mustClient(t, ClientOptions{})
			if !slices.Equal(server.CurvePreferences, tc.want) || !slices.Equal(client.CurvePreferences, tc.want) {
				t.Errorf("server %v, client %v, want %v", server.CurvePreferences, client.CurvePreferences, tc.want)
			}
			server.CurvePreferences[0] = 0
			if groups()[0] == 0 {
				t.Error("a caller's write reached the package's list")
			}
		})
	}
}

// TestGroupsKeepEveryLibraryGroup compares the ClientHello of a constructed
// client with that of crypto/tls's defaults, in the mode this process runs in.
func TestGroupsKeepEveryLibraryGroup(t *testing.T) {
	cert, pool := identity(t)
	offered := func(client *tls.Config) (list []tls.CurveID, negotiated tls.CurveID) {
		server := mustServer(t, ServerOptions{
			Certificates: []tls.Certificate{cert},
			GetConfigForClient: func(h *tls.ClientHelloInfo) (*tls.Config, error) {
				list = slices.Clone(h.SupportedCurves)
				return nil, nil
			},
		})
		state, cErr, sErr := connect(t, server, client)
		if cErr != nil || sErr != nil {
			t.Fatalf("client %v, server %v", cErr, sErr)
		}
		return list, state.CurveID
	}
	library, _ := offered(&tls.Config{RootCAs: pool, ServerName: "localhost", MinVersion: tls.VersionTLS13})
	ours, negotiated := offered(mustClient(t, ClientOptions{RootCAs: pool, ServerName: "localhost"}))
	for _, id := range library {
		if !slices.Contains(ours, id) {
			t.Errorf("group %v is offered by crypto/tls and not by the constructor", id)
		}
	}
	if !slices.Contains([]tls.CurveID{tls.X25519MLKEM768, tls.SecP256r1MLKEM768, tls.SecP384r1MLKEM1024}, negotiated) {
		t.Errorf("negotiated %v, want a hybrid group", negotiated)
	}
}

func TestGetConfigForClientIsHeldToThePolicy(t *testing.T) {
	cert, pool := identity(t)
	weak := mustServer(t, ServerOptions{Certificates: []tls.Certificate{cert}, ClientAuth: tls.RequireAnyClientCert})
	weak.MinVersion, weak.MaxVersion = tls.VersionTLS12, tls.VersionTLS12
	weak.SessionTicketsDisabled = false
	give := weak
	var giveErr error
	server := mustServer(t, ServerOptions{GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
		return give, giveErr
	}})

	got, err := server.GetConfigForClient(nil)
	if err != nil || got.MinVersion != tls.VersionTLS13 || got.MaxVersion != 0 || !got.SessionTicketsDisabled {
		t.Fatalf("the hook's result is not held to the policy: %v", err)
	}
	if weak.MinVersion != tls.VersionTLS12 || weak.SessionTicketsDisabled {
		t.Error("the hook's shared configuration was changed")
	}
	client := mustClient(t, ClientOptions{RootCAs: pool, ServerName: "localhost", Certificate: &cert})
	if state, cErr, sErr := connect(t, server, client); cErr != nil || sErr != nil || state.Version != tls.VersionTLS13 {
		t.Errorf("version %x, client %v, server %v", state.Version, cErr, sErr)
	}

	give = mustServer(t, ServerOptions{Certificates: []tls.Certificate{cert}})
	if got, err := server.GetConfigForClient(nil); err != nil || got != give {
		t.Errorf("a configuration that meets the policy was copied: %v", err)
	}
	give, giveErr = nil, errors.New("refused")
	if got, err := server.GetConfigForClient(nil); got != nil || !errors.Is(err, giveErr) {
		t.Errorf("the hook's error was lost: %v", err)
	}
}

func TestClientCertificate(t *testing.T) {
	cert, pool := identity(t)
	_, otherPool := identityNamed(t, "another issuer")
	presented := make(chan int, 1)
	server := mustServer(t, ServerOptions{
		Certificates: []tls.Certificate{cert},
		ClientAuth:   tls.RequestClientCert,
		// The request names an issuer other than the client's: crypto/tls
		// alone would then send no certificate and report nothing.
		ClientCAs: otherPool,
		VerifyConnection: func(s tls.ConnectionState) error {
			presented <- len(s.PeerCertificates)
			return nil
		},
	})
	client := mustClient(t, ClientOptions{RootCAs: pool, ServerName: "localhost", Certificate: &cert})
	if _, cErr, sErr := connect(t, server, client); cErr != nil || sErr != nil {
		t.Fatalf("client %v, server %v", cErr, sErr)
	}
	if n := <-presented; n != 1 {
		t.Errorf("the client presented %d certificates, want 1", n)
	}

	hookErr := errors.New("no key")
	for name, tc := range map[string]struct {
		cert *tls.Certificate
		err  error
	}{
		"nil":   {},
		"empty": {cert: &tls.Certificate{}},
		"error": {err: hookErr},
	} {
		t.Run(name, func(t *testing.T) {
			client := mustClient(t, ClientOptions{
				RootCAs:    pool,
				ServerName: "localhost",
				GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
					return tc.cert, tc.err
				},
			})
			// This server takes a client that has no certificate.
			open := mustServer(t, ServerOptions{Certificates: []tls.Certificate{cert}, ClientAuth: tls.RequestClientCert})
			_, cErr, _ := connect(t, open, client)
			if tc.err != nil {
				if !errors.Is(cErr, tc.err) {
					t.Errorf("client error %v, want the hook's", cErr)
				}
				return
			}
			var none *NoClientCertificateError
			if !errors.As(cErr, &none) || none.Error() == "" {
				t.Errorf("client error %v, want *NoClientCertificateError", cErr)
			}
		})
	}
}

func TestSkipChainVerificationRunsTheCallersCheck(t *testing.T) {
	cert, _ := identity(t)
	server := mustServer(t, ServerOptions{Certificates: []tls.Certificate{cert}})
	pinErr := errors.New("wrong pin")
	client := mustClient(t, ClientOptions{
		SkipChainVerification: true,
		VerifyConnection:      func(tls.ConnectionState) error { return pinErr },
	})
	if _, cErr, _ := connect(t, server, client); !errors.Is(cErr, pinErr) {
		t.Errorf("client error %v, want the caller's", cErr)
	}
}

func TestRefusedOptions(t *testing.T) {
	cert, _ := identity(t)
	certs := []tls.Certificate{cert}
	hook := func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &cert, nil }
	srv := func(o ServerOptions) error { _, err := Server(o); return err }
	cli := func(o ClientOptions) error { _, err := Client(o); return err }
	end := func(o QUICOptions) error { _, err := QUIC(o); return err }
	for _, tc := range []struct {
		option string
		err    error
	}{
		{"Certificates", srv(ServerOptions{})},
		{"ClientCAs", srv(ServerOptions{Certificates: certs, ClientAuth: tls.VerifyClientCertIfGiven})},
		{"ClientCAs", srv(ServerOptions{Certificates: certs, ClientAuth: tls.RequireAndVerifyClientCert})},
		{"SkipChainVerification", cli(ClientOptions{SkipChainVerification: true})},
		{"Certificate", cli(ClientOptions{Certificate: &tls.Certificate{}})},
		{"Certificate", cli(ClientOptions{Certificate: &cert, GetClientCertificate: hook})},
		{"Server", end(QUICOptions{})},
		{"Transport.Allow0RTT", end(QUICOptions{Client: &ClientOptions{NextProtos: []string{"x"}}, Transport: &quic.Config{Allow0RTT: true}})},
		{"Server.NextProtos", end(QUICOptions{Server: &ServerOptions{Certificates: certs}})},
		{"Client.NextProtos", end(QUICOptions{Client: &ClientOptions{}})},
		{"Certificates", end(QUICOptions{Server: &ServerOptions{NextProtos: []string{"x"}}})},
		{"SkipChainVerification", end(QUICOptions{Client: &ClientOptions{NextProtos: []string{"x"}, SkipChainVerification: true}})},
	} {
		var refused *OptionError
		if !errors.As(tc.err, &refused) || refused.Option != tc.option {
			t.Errorf("got %v, want *OptionError for %s", tc.err, tc.option)
			continue
		}
		if msg := tc.err.Error(); !strings.Contains(msg, tc.option) || !strings.Contains(msg, refused.Reason) {
			t.Errorf("message %q does not name the option and the reason", msg)
		}
	}
}

// TestQUICEndpoint dials twice with a client that keeps a session cache: a
// listener that checks client certificates gives it no ticket to resume or to
// send early data with.
func TestQUICEndpoint(t *testing.T) {
	cert, pool := identity(t)
	limits := &quic.Config{MaxIdleTimeout: 7 * time.Second}
	ep, err := QUIC(QUICOptions{
		Server: &ServerOptions{
			Certificates: []tls.Certificate{cert},
			ClientAuth:   tls.RequireAndVerifyClientCert,
			ClientCAs:    pool,
			NextProtos:   []string{"x"},
		},
		Client:    &ClientOptions{RootCAs: pool, ServerName: "localhost", Certificate: &cert, NextProtos: []string{"x"}},
		Transport: limits,
	})
	if err != nil {
		t.Fatal(err)
	}
	if ep.Transport == limits || ep.Transport.MaxIdleTimeout != limits.MaxIdleTimeout || ep.Transport.Allow0RTT {
		t.Errorf("transport %+v", ep.Transport)
	}
	ln, err := quic.ListenAddr("127.0.0.1:0", ep.Server, ep.Transport)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	go func() {
		for {
			conn, err := ln.Accept(ctx)
			if err != nil {
				return
			}
			if s, err := conn.OpenUniStreamSync(ctx); err == nil {
				_, _ = s.Write([]byte{1})
				_ = s.Close()
			}
		}
	}()
	ep.Client.ClientSessionCache = tls.NewLRUClientSessionCache(4)
	for range 2 {
		conn, err := quic.DialAddrEarly(ctx, ln.Addr().String(), ep.Client, ep.Transport)
		if err != nil {
			t.Fatal(err)
		}
		s, err := conn.AcceptUniStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadAll(s); err != nil {
			t.Fatal(err)
		}
		if st := conn.ConnectionState(); st.TLS.DidResume || st.Used0RTT || st.TLS.Version != tls.VersionTLS13 {
			t.Errorf("resumed %v, early data %v, version %x", st.TLS.DidResume, st.Used0RTT, st.TLS.Version)
		}
		_ = conn.CloseWithError(0, "")
	}

	only, err := QUIC(QUICOptions{Client: &ClientOptions{NextProtos: []string{"x"}}})
	if err != nil {
		t.Fatal(err)
	}
	if only.Server != nil || only.Client == nil || only.Transport == nil {
		t.Errorf("client-only endpoint %+v", only)
	}
}
