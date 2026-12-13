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

package clusterkeys_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/cert"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterkeys"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
)

// followerReplica is the replica the sender tests deliver to.
func followerReplica() placement.Replica {
	return placement.Replica{ReplicaID: 2, NodeID: "follower", RaftAddr: "follower:9000"}
}

// nodeKeyServer serves nodeKey (status and body) on GET /v1/cluster/nodekey
// and answers every POST with postStatus. *posted records whether a POST
// arrived.
func nodeKeyServer(t *testing.T, status int, nodeKey []byte, postStatus int, posted *bool) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/v1/cluster/nodekey" {
			w.Header().Set("Content-Type", "application/x-pem-file")
			w.WriteHeader(status)
			_, _ = w.Write(nodeKey)
			return
		}
		if posted != nil {
			*posted = true
		}
		w.WriteHeader(postStatus)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// senderFor builds a Sender resolving the follower replica to srv and
// trusting ca.
func senderFor(t *testing.T, ca *testCABundle, srv *httptest.Server, checker auth.RevocationChecker) *clusterkeys.Sender {
	t.Helper()
	resolver := &staticURLResolver{raftAddr: "follower:9000", adminURL: srv.URL}
	sender, err := clusterkeys.NewSender(resolver, srv.Client(), ca.pool, "cluster.local", checker, newTestLogger())
	if err != nil {
		t.Fatalf("NewSender: %v", err)
	}
	return sender
}

// deliverTo serves nodeKey as the follower's delivery certificate and
// returns whether the envelope was POSTed and Deliver's error.
func deliverTo(t *testing.T, ca *testCABundle, status int, nodeKey []byte, checker auth.RevocationChecker) (bool, error) {
	t.Helper()
	posted := false
	srv := nodeKeyServer(t, status, nodeKey, http.StatusOK, &posted)
	sender := senderFor(t, ca, srv, checker)
	err := sender.Deliver(context.Background(), followerReplica(), followerMeta(), []byte("key"))
	return posted, err
}

func TestNewSender_NilResolver(t *testing.T) {
	ca := newTestCA(t)
	if _, err := clusterkeys.NewSender(nil, http.DefaultClient, ca.pool, "cluster.local", nil, newTestLogger()); !errors.Is(err, clusterkeys.ErrNilResolver) {
		t.Fatalf("NewSender(nil resolver) = %v, want ErrNilResolver", err)
	}
}

func TestNewSender_NilClient(t *testing.T) {
	ca := newTestCA(t)
	if _, err := clusterkeys.NewSender(&staticURLResolver{}, nil, ca.pool, "cluster.local", nil, newTestLogger()); !errors.Is(err, clusterkeys.ErrNilClient) {
		t.Fatalf("NewSender(nil client) = %v, want ErrNilClient", err)
	}
}

func TestNewSender_NilCAPool(t *testing.T) {
	if _, err := clusterkeys.NewSender(&staticURLResolver{}, http.DefaultClient, nil, "cluster.local", nil, newTestLogger()); !errors.Is(err, clusterkeys.ErrNilCAPool) {
		t.Fatalf("NewSender(nil CA pool) = %v, want ErrNilCAPool", err)
	}
}

func TestNewSender_EmptyTrustDomain(t *testing.T) {
	ca := newTestCA(t)
	if _, err := clusterkeys.NewSender(&staticURLResolver{}, http.DefaultClient, ca.pool, "", nil, newTestLogger()); !errors.Is(err, clusterkeys.ErrEmptyTrustDomain) {
		t.Fatalf("NewSender(empty trust domain) = %v, want ErrEmptyTrustDomain", err)
	}
}

func TestNewSender_NilLogger_UsesDefault(t *testing.T) {
	ca := newTestCA(t)
	sender, err := clusterkeys.NewSender(&staticURLResolver{}, http.DefaultClient, ca.pool, "cluster.local", nil, nil)
	if err != nil || sender == nil {
		t.Fatalf("NewSender(nil logger) = %v, %v; want a sender on the default logger", sender, err)
	}
}

// newTestNodeCertP384 issues a CA-signed delivery certificate for nodeID
// whose key is on P-384, not P-256.
func newTestNodeCertP384(t *testing.T, ca *testCABundle, nodeID string) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	if err != nil {
		t.Fatalf("generate P-384 key: %v", err)
	}
	spiffeURI, err := url.Parse("spiffe://cluster.local/node/" + nodeID)
	if err != nil {
		t.Fatalf("parse SPIFFE URI: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano() + 400),
		Subject:      pkix.Name{CommonName: nodeID},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		URIs:         []*url.URL{spiffeURI},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatalf("create P-384 certificate: %v", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

func TestSender_FetchNodeKey_NonP256(t *testing.T) {
	ca := newTestCA(t)
	posted, err := deliverTo(t, ca, http.StatusOK, newTestNodeCertP384(t, ca, "follower"), nil)
	if !errors.Is(err, clusterkeys.ErrNonP256NodeKey) {
		t.Fatalf("Deliver = %v, want ErrNonP256NodeKey", err)
	}
	if posted {
		t.Fatal("Deliver posted an envelope to a non-P-256 key")
	}
}

// TestSender_FetchNodeKey_MITMSelfSigned verifies that a self-signed
// certificate (an on-path attacker's key) is refused before sealing.
func TestSender_FetchNodeKey_MITMSelfSigned(t *testing.T) {
	ca := newTestCA(t)
	_, _, mitmPEM := simpleNodeCert(t)
	posted, err := deliverTo(t, ca, http.StatusOK, mitmPEM, nil)
	if !errors.Is(err, clusterkeys.ErrRecipientUntrusted) {
		t.Fatalf("Deliver = %v, want ErrRecipientUntrusted", err)
	}
	if posted {
		t.Fatal("Deliver posted an envelope sealed to a self-signed key")
	}
}

// TestSender_FetchNodeKey_WrongNodeSAN verifies that a genuine cluster node
// answering for another node is refused.
func TestSender_FetchNodeKey_WrongNodeSAN(t *testing.T) {
	ca := newTestCA(t)
	other := newTestNodeCert(t, ca, "cluster.local", "some-other-node")
	posted, err := deliverTo(t, ca, http.StatusOK, other.pem, nil)
	if !errors.Is(err, clusterkeys.ErrRecipientNodeMismatch) {
		t.Fatalf("Deliver = %v, want ErrRecipientNodeMismatch", err)
	}
	if posted {
		t.Fatal("Deliver posted an envelope to the wrong node")
	}
}

// TestSender_FetchNodeKey_WrongTrustDomain verifies that a certificate whose
// SPIFFE SAN names another trust domain is refused.
func TestSender_FetchNodeKey_WrongTrustDomain(t *testing.T) {
	ca := newTestCA(t)
	foreign := newTestNodeCertWrongDomain(t, ca, "follower")
	_, err := deliverTo(t, ca, http.StatusOK, foreign.pem, nil)
	if !errors.Is(err, clusterkeys.ErrRecipientUntrusted) {
		t.Fatalf("Deliver = %v, want ErrRecipientUntrusted", err)
	}
}

// newServerCertNoSAN issues a CA-signed server certificate with no SPIFFE
// SAN, so only the node-identity check can refuse it.
func newServerCertNoSAN(t *testing.T, ca *testCABundle) []byte {
	t.Helper()
	key := mustP256Key(t)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano() + 500),
		Subject:      pkix.Name{CommonName: "follower"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatalf("create no-SAN server certificate: %v", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

func TestSender_FetchNodeKey_NoSAN(t *testing.T) {
	ca := newTestCA(t)
	for name, pemBytes := range map[string][]byte{
		"client-only": newTestNodeCertNoSAN(t, ca).pem,
		"server":      newServerCertNoSAN(t, ca),
	} {
		t.Run(name, func(t *testing.T) {
			posted, err := deliverTo(t, ca, http.StatusOK, pemBytes, nil)
			if !errors.Is(err, clusterkeys.ErrRecipientUntrusted) {
				t.Fatalf("Deliver = %v, want ErrRecipientUntrusted", err)
			}
			if posted {
				t.Fatal("Deliver posted an envelope to a certificate without a node SAN")
			}
		})
	}
}

func TestSender_FetchNodeKey_NonOKStatus(t *testing.T) {
	ca := newTestCA(t)
	_, err := deliverTo(t, ca, http.StatusNotFound, nil, nil)
	if !errors.Is(err, clusterkeys.ErrNodeKeyFetch) {
		t.Fatalf("Deliver = %v, want ErrNodeKeyFetch", err)
	}
}

func TestSender_FetchNodeKey_InvalidPEM(t *testing.T) {
	ca := newTestCA(t)
	for name, body := range map[string][]byte{
		"not-pem":    []byte("not a PEM block"),
		"wrong-type": pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: []byte{1, 2, 3}}),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := deliverTo(t, ca, http.StatusOK, body, nil)
			if !errors.Is(err, clusterkeys.ErrDeliveryCert) {
				t.Fatalf("Deliver = %v, want ErrDeliveryCert", err)
			}
		})
	}
}

func TestSender_FetchNodeKey_BadCertDER(t *testing.T) {
	ca := newTestCA(t)
	body := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("not DER")})
	_, err := deliverTo(t, ca, http.StatusOK, body, nil)
	if !errors.Is(err, clusterkeys.ErrDeliveryCert) {
		t.Fatalf("Deliver = %v, want ErrDeliveryCert", err)
	}
}

// TestSender_FetchNodeKey_TruncatedBody verifies that a node-key answer cut
// short of its declared length is a fetch failure.
func TestSender_FetchNodeKey_TruncatedBody(t *testing.T) {
	ca := newTestCA(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "4096")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("-----BEGIN"))
	}))
	t.Cleanup(srv.Close)
	sender := senderFor(t, ca, srv, nil)
	err := sender.Deliver(context.Background(), followerReplica(), followerMeta(), []byte("key"))
	if !errors.Is(err, clusterkeys.ErrNodeKeyFetch) {
		t.Fatalf("Deliver = %v, want ErrNodeKeyFetch", err)
	}
}

// TestSender_FetchNodeKey_BadAdminURL verifies that an admin URL no request
// can be built from is a fetch failure.
func TestSender_FetchNodeKey_BadAdminURL(t *testing.T) {
	ca := newTestCA(t)
	resolver := &staticURLResolver{raftAddr: "follower:9000", adminURL: "http://bad\x7fhost"}
	sender, err := clusterkeys.NewSender(resolver, http.DefaultClient, ca.pool, "cluster.local", nil, newTestLogger())
	if err != nil {
		t.Fatalf("NewSender: %v", err)
	}
	if _, err := sender.SealFor(context.Background(), followerReplica(), followerMeta(), []byte("key")); !errors.Is(err, clusterkeys.ErrNodeKeyFetch) {
		t.Fatalf("SealFor = %v, want ErrNodeKeyFetch", err)
	}
}

// alertTransport fails every round trip with a TLS alert, as a QUIC
// connection surfaces the recipient's handshake alert.
type alertTransport struct{ alert tls.AlertError }

func (a alertTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, a.alert
}

// TestSender_FetchNodeKey_TypedAlert pins the typed-alert branch of the
// handshake refusal: alert 120 (no_application_protocol) is the wire-version
// refusal, any other alert a plain fetch failure.
func TestSender_FetchNodeKey_TypedAlert(t *testing.T) {
	ca := newTestCA(t)
	resolver := &staticURLResolver{raftAddr: "follower:9000", adminURL: "https://follower.invalid"}
	for name, tc := range map[string]struct {
		alert       tls.AlertError
		wireVersion bool
	}{
		"no_application_protocol": {alert: tls.AlertError(120), wireVersion: true},
		"handshake_failure":       {alert: tls.AlertError(40), wireVersion: false},
	} {
		t.Run(name, func(t *testing.T) {
			client := &http.Client{Transport: alertTransport{alert: tc.alert}}
			sender, err := clusterkeys.NewSender(resolver, client, ca.pool, "cluster.local", nil, newTestLogger())
			if err != nil {
				t.Fatalf("NewSender: %v", err)
			}
			err = sender.Deliver(context.Background(), followerReplica(), followerMeta(), []byte("key"))
			var werr *clusterkeys.WireVersionError
			if got := errors.As(err, &werr); got != tc.wireVersion {
				t.Fatalf("Deliver = %v, WireVersionError = %v, want %v", err, got, tc.wireVersion)
			}
			if tc.wireVersion && !errors.Is(err, clusterkeys.ErrDelivery) {
				t.Fatalf("Deliver = %v, want ErrDelivery", err)
			}
			if !tc.wireVersion && !errors.Is(err, clusterkeys.ErrNodeKeyFetch) {
				t.Fatalf("Deliver = %v, want ErrNodeKeyFetch", err)
			}
		})
	}
}

func TestSender_Deliver_ResolveURLFails(t *testing.T) {
	ca := newTestCA(t)
	resolver := &staticURLResolver{raftAddr: "other-addr", adminURL: "http://irrelevant"}
	sender, err := clusterkeys.NewSender(resolver, http.DefaultClient, ca.pool, "cluster.local", nil, newTestLogger())
	if err != nil {
		t.Fatalf("NewSender: %v", err)
	}
	if err := sender.Deliver(context.Background(), followerReplica(), followerMeta(), []byte("key")); !errors.Is(err, clusterkeys.ErrResolveURL) {
		t.Fatalf("Deliver = %v, want ErrResolveURL", err)
	}
}

func TestSender_Deliver_PostNonOK(t *testing.T) {
	ca := newTestCA(t)
	follower := newTestNodeCert(t, ca, "cluster.local", "follower")
	posted := false
	srv := nodeKeyServer(t, http.StatusOK, follower.pem, http.StatusInternalServerError, &posted)
	sender := senderFor(t, ca, srv, nil)
	err := sender.Deliver(context.Background(), followerReplica(), followerMeta(), []byte("key"))
	if !errors.Is(err, clusterkeys.ErrDelivery) {
		t.Fatalf("Deliver = %v, want ErrDelivery", err)
	}
	if !posted {
		t.Fatal("Deliver never posted the envelope")
	}
}

// TestSender_RevokedRecipient_RefusesToSeal verifies that the leader does not
// seal a tenant root key to a node whose certificate is revoked.
func TestSender_RevokedRecipient_RefusesToSeal(t *testing.T) {
	ca := newTestCA(t)
	follower := newTestNodeCert(t, ca, "cluster.local", "follower")
	checker, authority := revokedCheckerFor(t, follower.cert)
	posted, err := deliverTo(t, ca, http.StatusOK, follower.pem, checker)
	if !errors.Is(err, clusterkeys.ErrRecipientRevoked) {
		t.Fatalf("Deliver = %v, want ErrRecipientRevoked", err)
	}
	if posted {
		t.Fatal("Deliver posted an envelope to a revoked recipient")
	}
	if authority.lookups.Load() != 1 {
		t.Errorf("revocation lookups = %d, want 1", authority.lookups.Load())
	}
}

// TestSender_RecipientRevocationUnknown_FailsClosed verifies that a failed
// revocation lookup refuses the delivery.
func TestSender_RecipientRevocationUnknown_FailsClosed(t *testing.T) {
	ca := newTestCA(t)
	follower := newTestNodeCert(t, ca, "cluster.local", "follower")
	checker, _ := failingChecker(t, errors.New("read index timeout"))
	posted, err := deliverTo(t, ca, http.StatusOK, follower.pem, checker)
	if !errors.Is(err, clusterkeys.ErrRecipientRevocationUnknown) {
		t.Fatalf("Deliver = %v, want ErrRecipientRevocationUnknown", err)
	}
	if posted {
		t.Fatal("Deliver posted an envelope although revocation was unknown")
	}
}

// TestSender_RecipientRevocationStateUnavailable_Delivers verifies that a
// sealed barrier (no revocation state to read) is not a refusal.
func TestSender_RecipientRevocationStateUnavailable_Delivers(t *testing.T) {
	ca := newTestCA(t)
	follower := newTestNodeCert(t, ca, "cluster.local", "follower")
	checker, authority := failingChecker(t, &cert.BarrierSealedError{})
	posted, err := deliverTo(t, ca, http.StatusOK, follower.pem, checker)
	if err != nil {
		t.Fatalf("Deliver = %v, want delivery with no revocation state", err)
	}
	if !posted {
		t.Fatal("Deliver never posted the envelope")
	}
	if authority.lookups.Load() != 1 {
		t.Errorf("revocation lookups = %d, want 1", authority.lookups.Load())
	}
}

func TestSender_UnrevokedRecipient_Delivers(t *testing.T) {
	ca := newTestCA(t)
	follower := newTestNodeCert(t, ca, "cluster.local", "follower")
	other := newTestNodeCert(t, ca, "cluster.local", "other")
	checker, authority := revokedCheckerFor(t, other.cert)
	posted, err := deliverTo(t, ca, http.StatusOK, follower.pem, checker)
	if err != nil {
		t.Fatalf("Deliver = %v, want delivery to an unrevoked recipient", err)
	}
	if !posted {
		t.Fatal("Deliver never posted the envelope")
	}
	if authority.lookups.Load() != 1 {
		t.Errorf("revocation lookups = %d, want 1", authority.lookups.Load())
	}
}

// TestSender_RevocationCheckedAfterNodeIdentity verifies that the node
// identity check refuses a wrong node before any revocation lookup.
func TestSender_RevocationCheckedAfterNodeIdentity(t *testing.T) {
	ca := newTestCA(t)
	other := newTestNodeCert(t, ca, "cluster.local", "some-other-node")
	checker, authority := revokedCheckerFor(t, other.cert)
	_, err := deliverTo(t, ca, http.StatusOK, other.pem, checker)
	if !errors.Is(err, clusterkeys.ErrRecipientNodeMismatch) {
		t.Fatalf("Deliver = %v, want ErrRecipientNodeMismatch", err)
	}
	if authority.lookups.Load() != 0 {
		t.Errorf("revocation lookups = %d, want 0 (node identity refuses first)", authority.lookups.Load())
	}
}
