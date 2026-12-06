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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/release"
)

// memberReleaseCases are the members a released joiner must refuse before it
// sends its token: one that announces no release, one on a development build,
// and one on an older release outside the joiner's set.
var memberReleaseCases = []struct {
	name, member, joiner string
}{
	{"MemberOmitsRelease", "", "0.60.0-alpha"},
	{"DevMember", release.Dev, "0.60.0-alpha"},
	{"OlderMember", "0.58.0-alpha", "0.60.0-alpha"},
}

// assertMemberRefused checks the joiner refused with the typed gap naming both
// releases, and that the member never saw the token: it is still unconsumed.
func assertMemberRefused(t *testing.T, err error, store kvstore.AtomicKVStore, token, member, joiner string) {
	t.Helper()
	want := release.GapError{Channel: enrollmentChannel, Local: joiner, Peer: member}
	var gap *release.GapError
	if !errors.As(err, &gap) || *gap != want {
		t.Fatalf("join against member %q = %v, want %+v", member, err, want)
	}
	if _, err := ConsumeJoinToken(context.Background(), store, testTrustDomain, token); err != nil {
		t.Fatalf("the token reached a refused member: ConsumeJoinToken = %v", err)
	}
}

// TestJoinCSR_JoinerRefusesMemberRelease drives the Noise and P-256
// enrolment paths: the joiner probes the member's release on a connection of
// its own and refuses one outside its set before it sends the token.
func TestJoinCSR_JoinerRefusesMemberRelease(t *testing.T) {
	suites := []struct {
		name string
		opts func(js *JoinServer) JoinClientOptions
	}{
		{"noise", func(js *JoinServer) JoinClientOptions {
			return JoinClientOptions{ServerKey: js.PublicKey(), ServerP256Key: js.P256PublicKey()}
		}},
		{"p256", func(js *JoinServer) JoinClientOptions {
			return JoinClientOptions{ServerP256Key: js.P256PublicKey()}
		}},
	}
	for _, suite := range suites {
		for _, tc := range memberReleaseCases {
			t.Run(suite.name+"/"+tc.name, func(t *testing.T) {
				playJoinerRelease(t, tc.member, tc.joiner)
				provider := newTestClusterCAProvider(t)
				store := kvstore.NewMemoryKVStore()
				js, err := StartJoinServer(provider, JoinServerOptions{
					Host: testBindHost, Port: freePort(t), Store: store, TrustDomain: testTrustDomain,
				}, t.TempDir(), discardLogger())
				if err != nil {
					t.Fatalf("StartJoinServer: %v", err)
				}
				t.Cleanup(js.Stop)
				token := mintTestJoinToken(t, store, "127.0.0.1:9101")
				nodeKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
				csrDER, err := buildJoinCSR(nodeKey, "")
				if err != nil {
					t.Fatalf("buildJoinCSR: %v", err)
				}
				opts := suite.opts(js)
				opts.ServerAddr, opts.Token = js.Addr(), token
				_, err = JoinCSR(context.Background(), &opts, csrDER, "")
				assertMemberRefused(t, err, store, token, tc.member, tc.joiner)
			})
		}
	}
}

// TestJoinCSRHTTP_JoinerRefusesMemberRelease drives the HTTPS enrolment path:
// the joiner reads the member's release first and refuses one outside its set
// before it posts the token. A member that serves no release route announces
// none.
func TestJoinCSRHTTP_JoinerRefusesMemberRelease(t *testing.T) {
	for _, tc := range memberReleaseCases {
		t.Run(tc.name, func(t *testing.T) {
			playJoinerRelease(t, tc.member, tc.joiner)
			provider := newTestClusterCAProvider(t)
			store := kvstore.NewMemoryKVStore()
			serverURL, pin := joinHTTPServer(t, provider, store)
			token := mintTestJoinToken(t, store, "127.0.0.1:9101")
			_, csrDER := generateTestCSR(t)
			_, err := JoinCSRHTTP(context.Background(), &JoinHTTPClientOptions{
				ServerURL: serverURL, SPKIPin: pin, Token: token,
			}, csrDER, "")
			assertMemberRefused(t, err, store, token, tc.member, tc.joiner)
		})
	}

	t.Run("NoReleaseRoute", func(t *testing.T) {
		playJoinerRelease(t, "0.60.0-alpha", "0.60.0-alpha")
		provider := newTestClusterCAProvider(t)
		store := kvstore.NewMemoryKVStore()
		mux := http.NewServeMux()
		mux.HandleFunc(JoinHTTPPath, func(w http.ResponseWriter, r *http.Request) {
			var req JoinRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			_ = HandleJoinRequest(r.Context(), provider, store, testTrustDomain, &req, nil)
			w.WriteHeader(http.StatusForbidden)
		})
		srv := newEnrolTLSServer(mux)
		t.Cleanup(srv.Close)
		sum := sha256.Sum256(srv.Certificate().RawSubjectPublicKeyInfo)
		token := mintTestJoinToken(t, store, "127.0.0.1:9101")
		_, csrDER := generateTestCSR(t)
		_, err := JoinCSRHTTP(context.Background(), &JoinHTTPClientOptions{
			ServerURL: srv.URL, SPKIPin: hex.EncodeToString(sum[:]), Token: token,
		}, csrDER, "")
		assertMemberRefused(t, err, store, token, "", "0.60.0-alpha")
	})
}
