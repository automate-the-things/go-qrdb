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

package middleware

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/forward"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterkeys"
	"github.com/jeremyhahn/go-qrdb/pkg/release/releasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// readTrackingBody records whether anything read the request body.
type readTrackingBody struct {
	reads atomic.Int32
}

func (b *readTrackingBody) Read(p []byte) (int, error) {
	b.reads.Add(1)
	if len(p) == 0 {
		return 0, nil
	}
	p[0] = 'x'
	return 1, errors.New("EOF after one byte")
}

func (b *readTrackingBody) Close() error { return nil }

// TestOnBehalf_UnspokenWireVersionRefusedBeforeBody proves SPEC row
// rolling-upgrades clause (2) on the HTTP-carried forwarding channel: a
// signed assertion naming a wire version this node does not speak is refused
// with the typed *clusterkeys.WireVersionError through the real
// AuthenticateHTTP and REST middleware without one read of the request body.
func TestOnBehalf_UnspokenWireVersionRefusedBeforeBody(t *testing.T) {
	t.Cleanup(releasetest.Set("0.59.0"))
	cert, key := obNodeCert(t, obNodeID)
	alice := &user.User{ID: obAliceID, Username: "alice", TenantID: "acme", Lifecycle: user.LifecycleActive}
	for _, wire := range []string{"", "qrdb-forward/0-test"} {
		t.Run("wire="+wire, func(t *testing.T) {
			build := func(body *readTrackingBody) *http.Request {
				a := forward.NewCallerAssertion(obAliceSubject, "acme", http.MethodPut, "/kv/foo", forward.BodyDigest([]byte("x")), obNodeID, time.Now(), forward.DefaultTTL)
				ab, sb := signWithWireVersion(t, a, key, wire)
				r := httptest.NewRequest(http.MethodPut, "/kv/foo", body)
				r.Header.Set(forward.HeaderAssertion, ab)
				r.Header.Set(forward.HeaderSignature, sb)
				r.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{cert}}}
				return r
			}

			body := &readTrackingBody{}
			m := newTestMiddleware(&capturingAuthorizer{}, WithUserService(&mockUserServicer{user: alice}))
			_, id, err := m.AuthenticateHTTP(context.Background(), httptest.NewRecorder(), build(body))
			if id != nil {
				t.Fatalf("identity %+v admitted without a common wire version", id)
			}
			assertWireVersionRefusal(t, err, wire)
			if n := body.reads.Load(); n != 0 {
				t.Fatalf("AuthenticateHTTP read the body %d times before refusing the wire version", n)
			}

			restBody := &readTrackingBody{}
			rec, ran, _ := runOnBehalf(t, build(restBody), alice, &capturingAuthorizer{})
			if ran || rec.Code != http.StatusUpgradeRequired {
				t.Fatalf("REST: ran=%v status=%d (%s); want 426 before the handler", ran, rec.Code, rec.Body.String())
			}
			if n := restBody.reads.Load(); n != 0 {
				t.Fatalf("REST middleware read the body %d times before refusing the wire version", n)
			}
		})
	}
}

// TestOnBehalf_UnsignedWireVersionNotRefusedEarly is the control: when the
// assertion's signature does not verify, the early check names nothing and
// the request takes the full verification and its opaque refusal, so the
// version check is no oracle for an unsigned header.
func TestOnBehalf_UnsignedWireVersionNotRefusedEarly(t *testing.T) {
	t.Cleanup(releasetest.Set("0.59.0"))
	cert, key := obNodeCert(t, obNodeID)
	a := forward.NewCallerAssertion(obAliceSubject, "acme", http.MethodPut, "/kv/foo", forward.BodyDigest([]byte("x")), obNodeID, time.Now(), forward.DefaultTTL)
	ab, _ := signWithWireVersion(t, a, key, "qrdb-forward/0-test")
	_, otherSig := signWithWireVersion(t, a, key, forward.WireVersion)

	r := httptest.NewRequest(http.MethodPut, "/kv/foo", &readTrackingBody{})
	r.Header.Set(forward.HeaderAssertion, ab)
	r.Header.Set(forward.HeaderSignature, otherSig)
	r.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{cert}}}

	m := newTestMiddleware(&capturingAuthorizer{}, WithUserService(&mockUserServicer{
		user: &user.User{ID: obAliceID, Username: "alice", TenantID: "acme", Lifecycle: user.LifecycleActive},
	}))
	_, id, err := m.AuthenticateHTTP(context.Background(), httptest.NewRecorder(), r)
	if id != nil {
		t.Fatalf("identity %+v admitted on a mismatched signature", id)
	}
	var werr *clusterkeys.WireVersionError
	if errors.As(err, &werr) {
		t.Fatalf("unsigned wire version named in a refusal: %v", err)
	}
	var aerr *auth.AuthError
	if !errors.As(err, &aerr) || aerr.Code != "unauthorized" {
		t.Fatalf("err = %v (%T); want the opaque unauthorized refusal", err, err)
	}
}
