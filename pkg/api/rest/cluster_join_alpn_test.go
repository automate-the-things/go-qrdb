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

package rest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterenroll"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// clusterJoinTLSFixture is a started REST server signing joiners' CSRs on a
// real TLS listener.
type clusterJoinTLSFixture struct {
	addr  string
	pool  *x509.CertPool
	pin   string
	store kvstore.AtomicKVStore
}

// startClusterJoinTLS starts a REST server with WithClusterJoin on a TLS
// listener whose own ALPN list is nextProtos.
func startClusterJoinTLS(t *testing.T, nextProtos []string) *clusterJoinTLSFixture {
	t.Helper()
	tlsCfg, pool := generateTestTLSConfig(t)
	tlsCfg.NextProtos = nextProtos
	provider, store := newTestClusterCAProvider(t)
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
		WithTLS(tlsCfg), WithClusterJoin(provider, store, clusterJoinTestTrustDomain))
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)
	sum := sha256.Sum256(tlsCfg.Certificates[0].Leaf.RawSubjectPublicKeyInfo)
	return &clusterJoinTLSFixture{addr: srv.Addr(), pool: pool, pin: hex.EncodeToString(sum[:]), store: store}
}

// negotiate completes a TLS handshake offering protos and returns the
// negotiated protocol.
func (f *clusterJoinTLSFixture) negotiate(protos []string) (string, error) {
	conn, err := tls.Dial("tcp", f.addr, &tls.Config{
		MinVersion: tls.VersionTLS13,
		RootCAs:    f.pool,
		ServerName: "localhost",
		NextProtos: protos,
	})
	if err != nil {
		return "", err
	}
	defer func() { _ = conn.Close() }()
	return conn.ConnectionState().NegotiatedProtocol, nil
}

// enrol submits a fresh CSR for nodeID with token through JoinCSRHTTP.
func (f *clusterJoinTLSFixture) enrol(t *testing.T, nodeID, token string) ([]byte, error) {
	t.Helper()
	nodeURI := spiffe.NodeURI(clusterJoinTestTrustDomain, nodeID)
	return clusterenroll.JoinCSRHTTP(context.Background(), &clusterenroll.JoinHTTPClientOptions{
		ServerURL: "https://" + f.addr,
		SPKIPin:   f.pin,
		Token:     token,
	}, newTestJoinCSR(t, nodeURI), nodeURI)
}

// TestClusterJoinTLS_EnrolmentProtocolEnrols proves a joiner negotiates the
// enrolment wire version on the REST listener and enrols over it.
func TestClusterJoinTLS_EnrolmentProtocolEnrols(t *testing.T) {
	f := startClusterJoinTLS(t, nil)

	negotiated, err := f.negotiate([]string{clusterenroll.ProtocolV1})
	if err != nil {
		t.Fatalf("handshake offering %s: %v", clusterenroll.ProtocolV1, err)
	}
	if negotiated != clusterenroll.ProtocolV1 {
		t.Fatalf("negotiated %q, want %q", negotiated, clusterenroll.ProtocolV1)
	}

	certPEM, err := f.enrol(t, "member-1", mintTestJoinToken(t, f.store, "member-1"))
	if err != nil {
		t.Fatalf("JoinCSRHTTP: %v", err)
	}
	if len(certPEM) == 0 {
		t.Fatal("JoinCSRHTTP returned no certificate")
	}
}

// TestClusterJoinTLS_UnknownProtocolRefusedByHandshake proves a joiner that
// offers only an enrolment wire version this member does not speak is
// refused by the TLS handshake with the no_application_protocol alert.
func TestClusterJoinTLS_UnknownProtocolRefusedByHandshake(t *testing.T) {
	f := startClusterJoinTLS(t, nil)

	negotiated, err := f.negotiate([]string{"qrdb-enroll/0-test"})
	if err == nil {
		t.Fatalf("handshake offering only an unknown enrolment version succeeded (negotiated %q)", negotiated)
	}
	if !strings.Contains(err.Error(), "no application protocol") {
		t.Fatalf("handshake error = %v, want the no_application_protocol alert", err)
	}
}

// TestClusterJoinTLS_PlainHTTPRefusedWithWireVersion proves a connection
// that negotiates h2 or http/1.1 on the join route is refused with the
// enrolment wire-version refusal before the CSR is read: no certificate is
// issued and the token stays unspent.
func TestClusterJoinTLS_PlainHTTPRefusedWithWireVersion(t *testing.T) {
	for _, proto := range []string{"h2", "http/1.1"} {
		t.Run(proto, func(t *testing.T) {
			f := startClusterJoinTLS(t, []string{"h2", "http/1.1"})
			token := mintTestJoinToken(t, f.store, "member-1")
			nodeURI := spiffe.NodeURI(clusterJoinTestTrustDomain, "member-1")
			body, _ := json.Marshal(clusterenroll.JoinRequest{Token: token, CSRDER: newTestJoinCSR(t, nodeURI), NodeURI: nodeURI})

			client := &http.Client{Transport: &http.Transport{
				TLSClientConfig: &tls.Config{
					MinVersion: tls.VersionTLS13,
					RootCAs:    f.pool,
					ServerName: "localhost",
					NextProtos: []string{proto},
				},
				ForceAttemptHTTP2: proto == "h2",
			}}
			defer client.CloseIdleConnections()
			resp, err := client.Post("https://"+f.addr+clusterenroll.JoinHTTPPath, "application/json", bytes.NewReader(body))
			if err != nil {
				t.Fatalf("POST: %v", err)
			}
			defer func() { _ = resp.Body.Close() }()
			if resp.TLS == nil || resp.TLS.NegotiatedProtocol != proto {
				t.Fatalf("negotiated %v, want %q", resp.TLS, proto)
			}
			if resp.StatusCode != http.StatusUpgradeRequired {
				t.Fatalf("status %d, want %d", resp.StatusCode, http.StatusUpgradeRequired)
			}
			var refusal struct {
				Error     string   `json:"error"`
				Protocols []string `json:"protocols"`
				CertPEM   []byte   `json:"cert_pem"`
			}
			if err := json.NewDecoder(resp.Body).Decode(&refusal); err != nil {
				t.Fatalf("decode refusal: %v", err)
			}
			if len(refusal.CertPEM) != 0 {
				t.Fatal("the refusal carries a certificate")
			}
			if !slices.Equal(refusal.Protocols, clusterenroll.Protocols) {
				t.Fatalf("refusal protocols = %q, want %q", refusal.Protocols, clusterenroll.Protocols)
			}
			if !strings.Contains(refusal.Error, clusterenroll.ProtocolChannel) {
				t.Fatalf("refusal error = %q, want the %s channel", refusal.Error, clusterenroll.ProtocolChannel)
			}

			// The CSR was never read: the same token still enrols over the
			// enrolment protocol.
			if _, err := f.enrol(t, "member-1", token); err != nil {
				t.Fatalf("JoinCSRHTTP with the unspent token: %v", err)
			}
		})
	}
}
