// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package rest

import (
	"context"
	"crypto/tls"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/quic-go/quic-go/http3"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

// dpopRecorder admits every caller and hands the DPoP metadata it read from
// the request context to the test.
type dpopRecorder struct {
	seen chan auth.DPoPRequest
}

func (a dpopRecorder) Authenticate(ctx context.Context) (*auth.Identity, error) {
	req, ok := auth.DPoPRequestFromContext(ctx)
	if !ok {
		return nil, auth.ErrUnauthenticated
	}
	a.seen <- req
	return &auth.Identity{Subject: "alice", TenantID: "acme", Roles: []string{"admin"}}, nil
}

func (dpopRecorder) Name() string { return "test-dpop" }

// TestDPoPURI_HoldsThePathAsSent sends requests through the server's whole
// handler chain over HTTP/1.1, HTTP/2 and HTTP/3. An authenticator reads the
// URI the client sent, without the query and with every escape as the client
// wrote it, while the handler is still routed on the decoded path.
func TestDPoPURI_HoldsThePathAsSent(t *testing.T) {
	keys := make(chan string, 1)
	kv := &mockKVService{getFn: func(_ context.Context, key string) ([]byte, error) {
		keys <- key
		return []byte("v"), nil
	}}
	kvGet := permission.KVGet
	authz := &permAuthorizer{granted: map[string]bool{permission.Resource(kvGet) + ":" + permission.Action(kvGet): true}}
	recorder := dpopRecorder{seen: make(chan auth.DPoPRequest, 1)}
	tlsCfg, pool := generateTestTLSConfig(t)
	srv := NewServer(kv, newDefaultAdminSvc(), dualStackAddrOn(t, "127.0.0.1"), WithTLS(tlsCfg),
		WithAuthMiddleware(authmw.New(authz, authmw.WithRoleResolver(authtest.BuiltInRoles(t)), authmw.WithAuthenticator(recorder))))
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)

	clientTLS := &tls.Config{RootCAs: pool, ServerName: "localhost", MinVersion: tls.VersionTLS13}
	tcp := func(set func(*http.Protocols)) http.RoundTripper {
		p := new(http.Protocols)
		set(p)
		tr := &http.Transport{TLSClientConfig: clientTLS.Clone(), Protocols: p}
		t.Cleanup(tr.CloseIdleConnections)
		return tr
	}
	h3 := &http3.Transport{TLSClientConfig: clientTLS.Clone()}
	t.Cleanup(func() { _ = h3.Close() })

	base := "https://" + srv.Addr()
	for name, tc := range map[string]struct {
		rt    http.RoundTripper
		major int
	}{
		"HTTP/1.1": {rt: tcp(func(p *http.Protocols) { p.SetHTTP1(true) }), major: 1},
		"HTTP/2":   {rt: tcp(func(p *http.Protocols) { p.SetHTTP2(true) }), major: 2},
		"HTTP/3":   {rt: h3, major: 3},
	} {
		for _, sent := range []struct{ path, key string }{
			{path: "/kv/a%2Fb", key: "a/b"},
			{path: "/kv/a%2fb", key: "a/b"},
			{path: "/kv/%61%2Fsp%20ace", key: "a/sp ace"},
			{path: "/kv/a%23b%3Fc", key: "a#b?c"},
			{path: "/kv/a/b", key: "a/b"},
		} {
			t.Run(name+sent.path, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+sent.path+"?q=1", nil)
				if err != nil {
					t.Fatalf("NewRequest: %v", err)
				}
				req.Header.Set("DPoP", "proof")
				resp, err := (&http.Client{Transport: tc.rt}).Do(req)
				if err != nil {
					t.Fatalf("Do: %v", err)
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode != http.StatusOK || resp.ProtoMajor != tc.major {
					t.Fatalf("status %d over HTTP/%d, want 200 over HTTP/%d", resp.StatusCode, resp.ProtoMajor, tc.major)
				}
				want := auth.DPoPRequest{Proof: "proof", Method: http.MethodGet, URI: base + sent.path}
				if got := <-recorder.seen; got != want {
					t.Errorf("DPoP request = %+v, want %+v", got, want)
				}
				if got := <-keys; got != sent.key {
					t.Errorf("handler key = %q, want the decoded %q", got, sent.key)
				}
			})
		}
	}
}
