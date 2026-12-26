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

package clusterca

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cakey"
	"github.com/jeremyhahn/go-qrdb/pkg/keyalg"
)

const algTestNodeURI = "spiffe://qrdb.test/node/1"

func newAlgProvider(t *testing.T, alg keyalg.Algorithm) *cakey.SoftwareProvider {
	t.Helper()
	p := NewProvider(newGuardedMemoryStore(), newMockBarrier(), cakey.WithKeyAlgorithm(alg))
	if err := p.Initialize(context.Background()); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	return p
}

// TestIssueNodeLeafWithAlgorithm_MutualTLS completes a TLS 1.3 mutual
// handshake between two leaves of each algorithm under a CA of the same one,
// with the standard library's own certificate verification on both sides.
func TestIssueNodeLeafWithAlgorithm_MutualTLS(t *testing.T) {
	ctx := context.Background()
	for _, alg := range []keyalg.Algorithm{keyalg.ECDSAP256, keyalg.Ed25519, keyalg.MLDSA65, keyalg.MLDSA87} {
		t.Run(string(alg), func(t *testing.T) {
			provider := newAlgProvider(t, alg)
			caCert, err := provider.Certificate(ctx)
			if err != nil {
				t.Fatal(err)
			}
			pool := x509.NewCertPool()
			pool.AddCert(caCert)

			config := func() *tls.Config {
				certPEM, keyPEM, err := IssueNodeLeafWithAlgorithm(ctx, provider, alg, algTestNodeURI)
				if err != nil {
					t.Fatalf("IssueNodeLeafWithAlgorithm: %v", err)
				}
				pair, err := tls.X509KeyPair(certPEM, keyPEM)
				if err != nil {
					t.Fatalf("X509KeyPair: %v", err)
				}
				return &tls.Config{
					MinVersion:   tls.VersionTLS13,
					Certificates: []tls.Certificate{pair},
					RootCAs:      pool,
					ClientCAs:    pool,
					ClientAuth:   tls.RequireAndVerifyClientCert,
					ServerName:   "localhost",
				}
			}

			clientConn, serverConn := net.Pipe()
			defer func() { _ = clientConn.Close() }()
			defer func() { _ = serverConn.Close() }()
			deadline := time.Now().Add(30 * time.Second)
			if err := errors.Join(clientConn.SetDeadline(deadline), serverConn.SetDeadline(deadline)); err != nil {
				t.Fatal(err)
			}
			server := tls.Server(serverConn, config())
			client := tls.Client(clientConn, config())
			// The server's post-handshake session tickets need a reader on
			// the unbuffered pipe, so the client reads one byte it sends.
			serverErr := make(chan error, 1)
			go func() {
				_, err := server.Write([]byte{1})
				serverErr <- err
			}()
			if _, err := client.Read(make([]byte, 1)); err != nil {
				t.Fatalf("client: %v", err)
			}
			if err := <-serverErr; err != nil {
				t.Fatalf("server: %v", err)
			}
			for side, state := range map[string]tls.ConnectionState{"client": client.ConnectionState(), "server": server.ConnectionState()} {
				if got, err := keyalg.Of(state.PeerCertificates[0].PublicKey); err != nil || got != alg {
					t.Errorf("%s saw a %q peer (%v), want %q", side, got, err, alg)
				}
			}
		})
	}
}

// TestLeafKeyUsage checks both issuing paths: a signature-only key's leaf
// must not assert keyEncipherment, and an ECDSA leaf still does.
func TestLeafKeyUsage(t *testing.T) {
	ctx := context.Background()
	provider := newAlgProvider(t, keyalg.MLDSA65)
	const both = x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment
	for alg, want := range map[keyalg.Algorithm]x509.KeyUsage{
		keyalg.ECDSAP256: both,
		keyalg.Ed25519:   x509.KeyUsageDigitalSignature,
		keyalg.MLDSA65:   x509.KeyUsageDigitalSignature,
	} {
		own, _, err := IssueNodeLeafWithAlgorithm(ctx, provider, alg, algTestNodeURI)
		if err != nil {
			t.Fatalf("%s: IssueNodeLeafWithAlgorithm: %v", alg, err)
		}
		key, err := keyalg.Generate(alg)
		if err != nil {
			t.Fatal(err)
		}
		joiner, err := IssueLeafForKey(ctx, provider, key.Public(), algTestNodeURI)
		if err != nil {
			t.Fatalf("%s: IssueLeafForKey: %v", alg, err)
		}
		for path, certPEM := range map[string][]byte{"own": own, "joiner": joiner} {
			if got := decodeCert(t, certPEM).KeyUsage; got != want {
				t.Errorf("%s %s leaf KeyUsage = %b, want %b", alg, path, got, want)
			}
		}
	}
}

func TestIssueNodeLeafWithAlgorithm_UnsupportedIsRefused(t *testing.T) {
	certPEM, keyPEM, err := IssueNodeLeafWithAlgorithm(context.Background(), newRealProvider(t), "")
	var unsupported *keyalg.UnsupportedError
	if !errors.As(err, &unsupported) || certPEM != nil || keyPEM != nil {
		t.Fatalf("IssueNodeLeafWithAlgorithm(\"\") = %d, %d bytes, %v; want *keyalg.UnsupportedError and no material", len(certPEM), len(keyPEM), err)
	}
}
