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

package clusterenroll

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterkeys"
)

// pinnedOptions returns client options pinned to srv's certificate.
func pinnedOptions(srv *httptest.Server) *JoinHTTPClientOptions {
	sum := sha256.Sum256(srv.Certificate().RawSubjectPublicKeyInfo)
	return &JoinHTTPClientOptions{ServerURL: srv.URL, SPKIPin: hex.EncodeToString(sum[:]), Token: "t"}
}

// TestJoinCSRHTTP_OffersOnlyTheEnrolmentProtocols proves the joiner's
// ClientHello offers exactly Protocols, and the exchange runs over the
// negotiated enrolment protocol.
func TestJoinCSRHTTP_OffersOnlyTheEnrolmentProtocols(t *testing.T) {
	var (
		mu         sync.Mutex
		offered    []string
		negotiated string
	)
	mux := http.NewServeMux()
	mux.HandleFunc(JoinHTTPPath, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		negotiated = r.TLS.NegotiatedProtocol
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(JoinResponse{CertPEM: []byte("leaf")})
	})
	srv := httptest.NewUnstartedServer(mux)
	srv.TLS = &tls.Config{
		MinVersion: tls.VersionTLS12,
		NextProtos: append([]string{"http/1.1"}, Protocols...),
		GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			mu.Lock()
			offered = slices.Clone(hello.SupportedProtos)
			mu.Unlock()
			return nil, nil
		},
	}
	ServeProtocols(srv.Config)
	srv.StartTLS()
	t.Cleanup(srv.Close)

	_, csrDER := generateTestCSR(t)
	if _, err := JoinCSRHTTP(context.Background(), pinnedOptions(srv), csrDER, ""); err != nil {
		t.Fatalf("JoinCSRHTTP: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(offered, Protocols) {
		t.Fatalf("joiner offered %q, want %q", offered, Protocols)
	}
	if negotiated != ProtocolV1 {
		t.Fatalf("exchange negotiated %q, want %q", negotiated, ProtocolV1)
	}
}

// TestJoinCSRHTTP_MemberWithoutEnrolmentProtocolIsWireVersionError proves a
// member whose listener offers no enrolment protocol refuses the joiner's
// handshake, and the joiner reports it as a *clusterkeys.WireVersionError on
// the cluster-enrolment channel, not a decode failure. The member's handler
// is never reached.
func TestJoinCSRHTTP_MemberWithoutEnrolmentProtocolIsWireVersionError(t *testing.T) {
	var reached atomic.Bool
	mux := http.NewServeMux()
	mux.HandleFunc(JoinHTTPPath, func(w http.ResponseWriter, _ *http.Request) {
		reached.Store(true)
		_ = json.NewEncoder(w).Encode(JoinResponse{CertPEM: []byte("leaf")})
	})
	srv := httptest.NewTLSServer(mux) // offers http/1.1 only
	t.Cleanup(srv.Close)

	_, csrDER := generateTestCSR(t)
	_, err := JoinCSRHTTP(context.Background(), pinnedOptions(srv), csrDER, "")
	var werr *clusterkeys.WireVersionError
	if !errors.As(err, &werr) {
		t.Fatalf("JoinCSRHTTP = %v, want *clusterkeys.WireVersionError", err)
	}
	if werr.Channel != ProtocolChannel || !slices.Equal(werr.Offered, Protocols) {
		t.Fatalf("WireVersionError = %+v, want channel %q offering %q", werr, ProtocolChannel, Protocols)
	}
	if reached.Load() {
		t.Fatal("the member's join handler was reached")
	}
}

// A member with ALPN disabled completes the handshake with no protocol
// selected. The joiner refuses it in the handshake, so neither the CSR nor
// the token reaches the member's handler (Codex round 30 P1 at
// join_http.go:160).
func TestJoinCSRHTTP_MemberWithoutALPNIsWireVersionError(t *testing.T) {
	var reached atomic.Bool
	mux := http.NewServeMux()
	mux.HandleFunc(JoinHTTPPath, func(w http.ResponseWriter, _ *http.Request) {
		reached.Store(true)
		_ = json.NewEncoder(w).Encode(JoinResponse{CertPEM: []byte("leaf")})
	})
	srv := httptest.NewUnstartedServer(mux)
	srv.TLS = &tls.Config{NextProtos: []string{}} // no ALPN extension at all
	srv.StartTLS()
	t.Cleanup(srv.Close)

	_, csrDER := generateTestCSR(t)
	_, err := JoinCSRHTTP(context.Background(), pinnedOptions(srv), csrDER, "")
	var werr *clusterkeys.WireVersionError
	if !errors.As(err, &werr) {
		t.Fatalf("JoinCSRHTTP = %v, want *clusterkeys.WireVersionError", err)
	}
	if werr.Channel != ProtocolChannel {
		t.Fatalf("WireVersionError = %+v, want channel %q", werr, ProtocolChannel)
	}
	if reached.Load() {
		t.Fatal("the member's join handler was reached")
	}
}

// TestJoinCSRHTTP_UpgradeRequiredIsWireVersionError proves a member's 426
// refusal reaches the joiner as a *clusterkeys.WireVersionError naming the
// member's wire versions and release.
func TestJoinCSRHTTP_UpgradeRequiredIsWireVersionError(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc(JoinHTTPPath, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUpgradeRequired)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"error":           "no common wire version",
			"protocols":       []string{"qrdb-enroll/9"},
			"release_version": "v9.0.0",
		})
	})
	srv := newEnrolTLSServer(mux)
	t.Cleanup(srv.Close)

	_, csrDER := generateTestCSR(t)
	_, err := JoinCSRHTTP(context.Background(), pinnedOptions(srv), csrDER, "")
	var werr *clusterkeys.WireVersionError
	if !errors.As(err, &werr) {
		t.Fatalf("JoinCSRHTTP = %v, want *clusterkeys.WireVersionError", err)
	}
	if werr.Channel != ProtocolChannel || werr.Peer != "v9.0.0" || !slices.Equal(werr.PeerProtocols, []string{"qrdb-enroll/9"}) {
		t.Fatalf("WireVersionError = %+v, want the member's release and wire versions", werr)
	}
}
