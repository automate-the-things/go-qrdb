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

package remote

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"math/big"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

// serverCert issues a certificate for 127.0.0.1 from the CA pair.
func serverCert(t *testing.T, ca tls.Certificate) tls.Certificate {
	t.Helper()
	issuer, err := x509.ParseCertificate(ca.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
		SerialNumber: big.NewInt(2),
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
	}, issuer, &key.PublicKey, ca.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

// TestBuildDialOptions_ChecksItsPeer proves the client refuses a GPU server
// without TLS 1.3 or from another CA, and presents its certificate whichever
// issuer the server names.
func TestBuildDialOptions_ChecksItsPeer(t *testing.T) {
	newCA := func() (certPEM, keyPEM []byte, pair tls.Certificate) {
		certPEM, keyPEM = generateSelfSignedCert(t)
		pair, err := tls.X509KeyPair(certPEM, keyPEM)
		if err != nil {
			t.Fatal(err)
		}
		return certPEM, keyPEM, pair
	}
	certPEM, keyPEM, ca := newCA()
	_, _, otherCA := newCA()
	trusted, other := serverCert(t, ca), serverCert(t, otherCA)
	issuers := x509.NewCertPool()
	leaf, err := x509.ParseCertificate(other.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	issuers.AddCert(leaf)
	certFile, keyFile := t.TempDir()+"/cert.pem", t.TempDir()+"/key.pem"
	mustWriteFile(t, certFile, certPEM)
	mustWriteFile(t, keyFile, keyPEM)

	for _, tt := range []struct {
		name    string
		cert    tls.Certificate
		max     uint16
		refused string // in the error; empty when the server is accepted
	}{
		{"server that names another issuer", trusted, 0, ""},
		{"TLS 1.2 only", trusted, tls.VersionTLS12, "protocol version"},
		{"certificate from another CA", other, 0, "unknown authority"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var presented atomic.Value
			srv := grpc.NewServer(
				grpc.Creds(credentials.NewTLS(&tls.Config{
					Certificates: []tls.Certificate{tt.cert}, MinVersion: tls.VersionTLS12, MaxVersion: tt.max,
					ClientAuth: tls.RequireAnyClientCert, ClientCAs: issuers,
				})),
				grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
					if p, ok := peer.FromContext(stream.Context()); ok {
						if info, ok := p.AuthInfo.(credentials.TLSInfo); ok {
							presented.Store(info.State.PeerCertificates[0].Subject.CommonName)
						}
					}
					return status.Error(codes.Unimplemented, "test server")
				}))
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			go func() { _ = srv.Serve(ln) }()
			t.Cleanup(srv.Stop)

			opts, err := buildDialOptions(&Config{TLSCert: certFile, TLSKey: keyFile, TLSCA: certFile})
			if err != nil {
				t.Fatal(err)
			}
			conn, err := grpc.NewClient(ln.Addr().String(), opts...)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = conn.Close() }()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			err = conn.Invoke(ctx, "/test.Peer/Check", &emptypb.Empty{}, &emptypb.Empty{})
			if tt.refused != "" {
				if status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), tt.refused) || presented.Load() != nil {
					t.Fatalf("error = %v, presented %v; want a refusal naming %q", err, presented.Load(), tt.refused)
				}
				return
			}
			if status.Code(err) != codes.Unimplemented || presented.Load() != "test" {
				t.Fatalf("error = %v, presented %v; want the configured certificate", err, presented.Load())
			}
		})
	}
}

// TestBuildDialOptions_HalfAClientCertificate proves a certificate without
// its key, or a key without its certificate, is an error: the client never
// falls back to plaintext or to a connection without the certificate.
func TestBuildDialOptions_HalfAClientCertificate(t *testing.T) {
	certPEM, keyPEM := generateSelfSignedCert(t)
	certFile, keyFile := t.TempDir()+"/cert.pem", t.TempDir()+"/key.pem"
	mustWriteFile(t, certFile, certPEM)
	mustWriteFile(t, keyFile, keyPEM)
	for name, cfg := range map[string]*Config{
		"no key":            {TLSCert: certFile},
		"no certificate":    {TLSKey: keyFile},
		"no key, but a CA":  {TLSCert: certFile, TLSCA: certFile},
		"no cert, but a CA": {TLSKey: keyFile, TLSCA: certFile},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := buildDialOptions(cfg)
			var tlsErr *TLSConfigError
			if !errors.As(err, &tlsErr) {
				t.Fatalf("error = %v, want *TLSConfigError", err)
			}
		})
	}
}
