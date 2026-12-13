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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/cakey"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterca"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterenroll"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
)

// clusterJoinTestTrustDomain is the SPIFFE trust domain every cluster-join
// REST test pins, mirroring pkg/clusterenroll's own test constant.
const clusterJoinTestTrustDomain = "test.cluster"

// clusterJoinTestBarrier is a trivial in-memory seal.EncryptionBarrier
// (no actual encryption -- this is a unit test of the REST binding, not of
// cakey.SoftwareProvider, which already has its own encrypted-round-trip
// coverage in pkg/cakey).
type clusterJoinTestBarrier struct{}

func (clusterJoinTestBarrier) Encrypt(p []byte) ([]byte, error) { return p, nil }
func (clusterJoinTestBarrier) Decrypt(c []byte) ([]byte, error) { return c, nil }
func (clusterJoinTestBarrier) IsSealed() bool                   { return false }

// newTestClusterCAProvider returns an initialized cluster-CA provider, and
// the replicated kvstore it (and join tokens) live in, for the cluster-join
// REST tests. It also resets the package-level join-attempt guard shared
// with pkg/clusterenroll's own Noise_NK tests: every request in this file
// arrives from httptest's fixed remote address, so without a fresh guard
// per test these would exhaust each other's rate-limit/lockout budget.
func newTestClusterCAProvider(t *testing.T) (*cakey.SoftwareProvider, kvstore.AtomicKVStore) {
	t.Helper()
	t.Cleanup(clusterenroll.ResetJoinAttemptGuardForTest())
	store := kvstoretest.NewGuardedMemoryStore()
	p := clusterca.NewProvider(store, clusterJoinTestBarrier{})
	if err := p.Initialize(context.Background()); err != nil {
		t.Fatalf("Initialize cluster CA: %v", err)
	}
	return p, store
}

// mintTestJoinToken mints a real, single-use join token bound to
// spiffe://clusterJoinTestTrustDomain/node/nodeID into store.
func mintTestJoinToken(t *testing.T, store kvstore.AtomicKVStore, nodeID string) string {
	t.Helper()
	token, _, err := clusterenroll.MintJoinToken(context.Background(), store, clusterJoinTestTrustDomain, nodeID, time.Hour)
	if err != nil {
		t.Fatalf("MintJoinToken: %v", err)
	}
	return token
}

// newTestJoinCSR builds a self-signed CSR for a fresh ECDSA P-256 key pair,
// for submitting to /v1/enroll/join.
func newTestJoinCSR(t *testing.T, nodeURI string) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	template := &x509.CertificateRequest{}
	if nodeURI != "" {
		u, err := url.Parse(nodeURI)
		if err != nil {
			t.Fatalf("url.Parse(%q): %v", nodeURI, err)
		}
		template.URIs = []*url.URL{u}
	}
	der, err := x509.CreateCertificateRequest(rand.Reader, template, key)
	if err != nil {
		t.Fatalf("CreateCertificateRequest: %v", err)
	}
	return der
}

func postClusterJoin(srv *Server, req clusterenroll.JoinRequest) *httptest.ResponseRecorder {
	body, _ := json.Marshal(req)
	rec := httptest.NewRecorder()
	srv.dispatch(rec, enrolRequest(bytes.NewReader(body)))
	return rec
}

// enrolRequest is a join POST carrying body on a TLS connection that
// negotiated the enrolment protocol, as a joiner's connection does.
func enrolRequest(body io.Reader) *http.Request {
	r := httptest.NewRequest(http.MethodPost, clusterenroll.JoinHTTPPath, body)
	r.TLS = &tls.ConnectionState{NegotiatedProtocol: clusterenroll.ProtocolV1}
	return r
}

func TestClusterJoin_SignsAValidCSR(t *testing.T) {
	provider, store := newTestClusterCAProvider(t)
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
		WithClusterJoin(provider, store, clusterJoinTestTrustDomain))
	token := mintTestJoinToken(t, store, "member-1")
	nodeURI := spiffe.NodeURI(clusterJoinTestTrustDomain, "member-1")

	csrDER := newTestJoinCSR(t, nodeURI)
	rec := postClusterJoin(srv, clusterenroll.JoinRequest{Token: token, CSRDER: csrDER, NodeURI: nodeURI})
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
	}

	var resp clusterenroll.JoinResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.Error != "" {
		t.Fatalf("response carries an error: %s", resp.Error)
	}
	block, _ := pem.Decode(resp.CertPEM)
	if block == nil {
		t.Fatal("response has no leaf certificate PEM")
	}
	leaf, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("ParseCertificate: %v", err)
	}
	caCert, err := provider.Certificate(context.Background())
	if err != nil {
		t.Fatalf("provider.Certificate: %v", err)
	}
	if err := leaf.CheckSignatureFrom(caCert); err != nil {
		t.Fatalf("issued leaf does not chain to the cluster CA: %v", err)
	}
}

func TestClusterJoin_WrongTokenRefused(t *testing.T) {
	provider, store := newTestClusterCAProvider(t)
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
		WithClusterJoin(provider, store, clusterJoinTestTrustDomain))
	mintTestJoinToken(t, store, "member-1")

	rec := postClusterJoin(srv, clusterenroll.JoinRequest{Token: "wrong-token", CSRDER: newTestJoinCSR(t, "")})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status %d, want 403: %s", rec.Code, rec.Body.String())
	}
	var resp clusterenroll.JoinResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.Error == "" {
		t.Fatal("response carries no error for a rejected token")
	}
}

// getClusterJoinRelease is the joiner's release read on a TLS connection that
// negotiated the enrolment protocol.
func getClusterJoinRelease(srv *Server) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodGet, clusterenroll.JoinReleaseHTTPPath, nil)
	r.TLS = &tls.ConnectionState{NegotiatedProtocol: clusterenroll.ProtocolV1}
	rec := httptest.NewRecorder()
	srv.dispatch(rec, r)
	return rec
}

// TestClusterJoinRelease_RateLimitedLikeTheJoinRoute: the unauthenticated
// release read answers within the join route's burst, is refused 429 past
// it, and is refused 429 for a source the join route locked out.
func TestClusterJoinRelease_RateLimitedLikeTheJoinRoute(t *testing.T) {
	provider, store := newTestClusterCAProvider(t)
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
		WithClusterJoin(provider, store, clusterJoinTestTrustDomain))

	// The join route's burst: every source gets it before the 429.
	allowed := 0
	for {
		rec := getClusterJoinRelease(srv)
		if rec.Code == http.StatusTooManyRequests {
			break
		}
		if rec.Code != http.StatusOK {
			t.Fatalf("release read %d: status %d: %s", allowed+1, rec.Code, rec.Body.String())
		}
		allowed++
		if allowed > 100 {
			t.Fatal("release read never refused: not rate-limited")
		}
	}
	if allowed == 0 {
		t.Fatal("first release read of a fresh source refused")
	}

	// A source locked out by bad join tokens reads nothing either.
	t.Cleanup(clusterenroll.ResetJoinAttemptGuardForTest())
	mintTestJoinToken(t, store, "member-1")
	for i := 0; ; i++ {
		rec := postClusterJoin(srv, clusterenroll.JoinRequest{Token: "wrong-token", CSRDER: newTestJoinCSR(t, "")})
		if rec.Code == http.StatusTooManyRequests {
			break
		}
		if i > 100 {
			t.Fatal("bad join tokens never locked the source out")
		}
	}
	if rec := getClusterJoinRelease(srv); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("release read from a locked-out source: status %d, want 429", rec.Code)
	}
}

func TestClusterJoin_InvalidCSRRefused(t *testing.T) {
	provider, store := newTestClusterCAProvider(t)
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
		WithClusterJoin(provider, store, clusterJoinTestTrustDomain))
	token := mintTestJoinToken(t, store, "member-1")

	rec := postClusterJoin(srv, clusterenroll.JoinRequest{Token: token, CSRDER: []byte("not a csr")})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status %d, want 403: %s", rec.Code, rec.Body.String())
	}
}

func TestClusterJoin_MalformedBody(t *testing.T) {
	provider, store := newTestClusterCAProvider(t)
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
		WithClusterJoin(provider, store, clusterJoinTestTrustDomain))

	rec := httptest.NewRecorder()
	srv.dispatch(rec, enrolRequest(bytes.NewReader([]byte("not json"))))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status %d, want 400: %s", rec.Code, rec.Body.String())
	}
}

// Unconfigured: the route is not registered at all, matching
// /v1/ca/bootstrap's own "leave the path free" rule.
func TestClusterJoin_UnconfiguredLeavesThePathFree(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")
	rec := postClusterJoin(srv, clusterenroll.JoinRequest{Token: "tok", CSRDER: newTestJoinCSR(t, "")})
	if rec.Code != http.StatusNotFound {
		t.Fatalf("unconfigured: status %d, want 404", rec.Code)
	}
}

// A provider with no token store (or no trust domain) is refused at Start,
// not served with no admission control.
func TestClusterJoin_MissingTokenStoreRefusedAtStart(t *testing.T) {
	provider, _ := newTestClusterCAProvider(t)
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
		WithClusterJoin(provider, nil, clusterJoinTestTrustDomain))
	var missingToken *ClusterJoinMissingTokenError
	if err := srv.Start(); !errors.As(err, &missingToken) {
		srv.Stop()
		t.Fatalf("Start err = %T (%v), want *ClusterJoinMissingTokenError", err, err)
	}
}

// A provider with a store but no trust domain is refused at Start for the
// same reason: the configuration is incomplete, not merely unconfigured.
func TestClusterJoin_MissingTrustDomainRefusedAtStart(t *testing.T) {
	provider, store := newTestClusterCAProvider(t)
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
		WithClusterJoin(provider, store, ""))
	var missingToken *ClusterJoinMissingTokenError
	if err := srv.Start(); !errors.As(err, &missingToken) {
		srv.Stop()
		t.Fatalf("Start err = %T (%v), want *ClusterJoinMissingTokenError", err, err)
	}
}
