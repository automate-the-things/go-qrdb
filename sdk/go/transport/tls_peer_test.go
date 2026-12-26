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

package transport

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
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

// TestBuildTLSConfig_ChecksItsPeer proves a file-based configuration refuses
// a server without TLS 1.3 or from another CA, and presents its client
// certificate whichever issuer the server names.
func TestBuildTLSConfig_ChecksItsPeer(t *testing.T) {
	load := func(m tlsTestMaterial) tls.Certificate {
		pair, err := tls.LoadX509KeyPair(m.certFile, m.keyFile)
		if err != nil {
			t.Fatal(err)
		}
		return pair
	}
	mat := newTLSTestMaterial(t)
	trusted, other := serverCert(t, load(mat)), serverCert(t, load(newTLSTestMaterial(t)))
	issuers := x509.NewCertPool()
	leaf, err := x509.ParseCertificate(other.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	issuers.AddCert(leaf)

	cfg, err := BuildTLSConfig(TLSBuildOptions{Enabled: true, CAFile: mat.caFile, CertFile: mat.certFile, KeyFile: mat.keyFile})
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: cfg}}
	t.Cleanup(client.CloseIdleConnections)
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
			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				presented.Store(r.TLS.PeerCertificates[0].Subject.CommonName)
			}))
			srv.TLS = &tls.Config{
				Certificates: []tls.Certificate{tt.cert}, MinVersion: tls.VersionTLS12, MaxVersion: tt.max,
				ClientAuth: tls.RequireAnyClientCert, ClientCAs: issuers,
			}
			srv.StartTLS()
			t.Cleanup(srv.Close)

			resp, err := client.Get(srv.URL)
			if err == nil {
				_ = resp.Body.Close()
			}
			if tt.refused != "" {
				if err == nil || !strings.Contains(err.Error(), tt.refused) || presented.Load() != nil {
					t.Fatalf("error = %v, presented %v; want a refusal naming %q", err, presented.Load(), tt.refused)
				}
				return
			}
			if err != nil || presented.Load() != "qrdb-tls-test" {
				t.Fatalf("error = %v, presented %v; want the configured certificate", err, presented.Load())
			}
		})
	}
}
