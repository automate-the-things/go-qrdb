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

package mcp

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/forward"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/release/releasetest"
)

// wireTestNodeID is the cluster node that forwards the MCP call.
const wireTestNodeID = "127.0.0.1:63011"

// wireTestNodeCert returns a self-signed cluster-node certificate (SPIFFE
// node SAN) and its key: the verified mTLS peer of a forwarded call.
func wireTestNodeCert(t *testing.T) (*x509.Certificate, *ecdsa.PrivateKey) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("keygen: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(11),
		Subject:      pkix.Name{CommonName: "qrdb-node"},
		URIs:         []*url.URL{{Scheme: "spiffe", Host: "qrdb.cluster", Path: "/node/" + wireTestNodeID}},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("createcert: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parsecert: %v", err)
	}
	return cert, key
}

// TestMCPOnBehalf_UnknownOrMissingWireVersionIs426 drives a forwarded MCP
// call whose signed assertion names a forwarding wire version this node does
// not speak, or none, through the MCP server's own authentication handler.
// The answer is 426 Upgrade Required with the WireVersionError (channel and
// both sides' versions) as the body and no bearer challenge: not the 401
// that blames the caller's credentials, and not an anonymous admission of
// the public tool the call names.
func TestMCPOnBehalf_UnknownOrMissingWireVersionIs426(t *testing.T) {
	t.Cleanup(releasetest.Set("0.59.0"))
	cert, key := wireTestNodeCert(t)
	body := []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"qrdb_health"}}`)

	perms := authmw.NewMCPToolRegistry()
	if err := perms.RegisterPublic("qrdb_health"); err != nil {
		t.Fatalf("RegisterPublic: %v", err)
	}
	s := &Server{
		authMW: authmw.New(&auth.NoopAuthorizer{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)),
			authmw.WithUserService(authtest.NewBindingUsers())),
		toolPerms:       perms,
		bearerChallenge: refusalTestChallenge,
	}

	for _, wire := range []string{"", "qrdb-forward/0-test"} {
		t.Run("wire="+wire, func(t *testing.T) {
			a := forward.NewCallerAssertion(auth.UserSubject(1), "acme", http.MethodPost, "/mcp",
				forward.BodyDigest(body), wireTestNodeID, time.Now(), forward.DefaultTTL)
			a.WireVersion = wire
			ab, sb, err := forward.Sign(a, key)
			if err != nil {
				t.Fatalf("sign: %v", err)
			}
			r := httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewReader(body))
			r.Header.Set("Content-Type", "application/json")
			r.Header.Set(forward.HeaderAssertion, ab)
			r.Header.Set(forward.HeaderSignature, sb)
			r.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{cert}}}

			ran := false
			rec := httptest.NewRecorder()
			s.authenticateHandler(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { ran = true })).ServeHTTP(rec, r)

			if ran {
				t.Fatal("the MCP handler ran for a forward with no common wire version")
			}
			if rec.Code != http.StatusUpgradeRequired {
				t.Fatalf("status = %d (%s); want 426 Upgrade Required", rec.Code, rec.Body.String())
			}
			got := refusalBody(t, rec)
			peer := "unknown"
			if wire != "" {
				peer = wire
			}
			for _, want := range []string{"replica-forwarding", forward.WireVersion, "speaks [" + peer + "]"} {
				if !strings.Contains(got, want) {
					t.Errorf("426 body = %q; want it to name %q", got, want)
				}
			}
			if h := rec.Header().Get("WWW-Authenticate"); h != "" {
				t.Errorf("WWW-Authenticate = %q on a wire-version refusal", h)
			}
		})
	}
}

// countingBody records every read of a request body.
type countingBody struct{ reads int }

func (b *countingBody) Read([]byte) (int, error) { b.reads++; return 0, io.EOF }
func (b *countingBody) Close() error             { return nil }

// TestMCPOnBehalf_UnspokenWireVersionRefusedBeforeBody proves SPEC row
// rolling-upgrades clause (2) on the real MCP handler: a signed assertion
// naming a wire version this node does not speak gets the 426 refusal
// without one read of the JSON-RPC body.
func TestMCPOnBehalf_UnspokenWireVersionRefusedBeforeBody(t *testing.T) {
	t.Cleanup(releasetest.Set("0.59.0"))
	cert, key := wireTestNodeCert(t)
	s := &Server{
		authMW: authmw.New(&auth.NoopAuthorizer{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)),
			authmw.WithUserService(authtest.NewBindingUsers())),
		toolPerms:       authmw.NewMCPToolRegistry(),
		bearerChallenge: refusalTestChallenge,
	}
	a := forward.NewCallerAssertion(auth.UserSubject(1), "acme", http.MethodPost, "/mcp",
		forward.BodyDigest([]byte("{}")), wireTestNodeID, time.Now(), forward.DefaultTTL)
	a.WireVersion = "qrdb-forward/0-test"
	ab, sb, err := forward.Sign(a, key)
	if err != nil {
		t.Fatalf("sign: %v", err)
	}
	body := &countingBody{}
	r := httptest.NewRequest(http.MethodPost, "/mcp", body)
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set(forward.HeaderAssertion, ab)
	r.Header.Set(forward.HeaderSignature, sb)
	r.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{cert}}}

	ran := false
	rec := httptest.NewRecorder()
	s.authenticateHandler(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { ran = true })).ServeHTTP(rec, r)
	if ran || rec.Code != http.StatusUpgradeRequired {
		t.Fatalf("ran=%v status=%d (%s); want 426 before the handler", ran, rec.Code, rec.Body.String())
	}
	if body.reads != 0 {
		t.Fatalf("the MCP handler read the body %d times before refusing the wire version", body.reads)
	}
}
