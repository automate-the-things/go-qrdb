// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package rest

import (
	"context"
	"crypto/tls"
	"net/http"
	"testing"
	"time"

	"github.com/quic-go/quic-go/http3"

	"github.com/jeremyhahn/go-qrdb/internal/publicpath"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
)

// The verified erratum 7014 of RFC 9114 section 4.3.1 lets a :path begin with
// two slashes, as RFC 9110 and RFC 3986 do: "//v1/x" is a path, and not an
// authority "v1" with the path "/x". It is another path than "/v1/x", so it
// inherits nothing from it, the exemption from authentication included.

// anonymousOnly is an auth middleware no caller can authenticate to.
func anonymousOnly(t *testing.T) ServerOption {
	t.Helper()
	return WithAuthMiddleware(authmw.New(&permAuthorizer{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t))))
}

func TestREST_PathWithTwoSlashesIsNeverPublic(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", anonymousOnly(t))
	for _, path := range publicpath.Paths() {
		for _, method := range []string{http.MethodGet, http.MethodPost} {
			public := publicpath.Is(method, path)
			if got := serveRaw(srv, method, path).Code; (got != http.StatusUnauthorized) != public {
				t.Errorf("%s %s = %d, want it public: %t", method, path, got, public)
			}
			if got := serveRaw(srv, method, "/"+path).Code; got != http.StatusUnauthorized {
				t.Errorf("%s /%s = %d, want 401", method, path, got)
			}
		}
	}
}

func TestREST_PathWithTwoSlashesAnswersAlikeOnEveryHTTPVersion(t *testing.T) {
	tlsCfg, pool := generateTestTLSConfig(t)
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), dualStackAddrOn(t, "127.0.0.1"), WithTLS(tlsCfg), anonymousOnly(t))
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)

	clientTLS := &tls.Config{RootCAs: pool, ServerName: "localhost", MinVersion: tls.VersionTLS13}
	tcp := func(set func(*http.Protocols)) http.RoundTripper {
		p := new(http.Protocols)
		set(p)
		return &http.Transport{TLSClientConfig: clientTLS.Clone(), Protocols: p}
	}
	h3 := &http3.Transport{TLSClientConfig: clientTLS.Clone()}
	t.Cleanup(func() { _ = h3.Close() })

	for name, tc := range map[string]struct {
		rt    http.RoundTripper
		major int
	}{
		"HTTP/1.1": {rt: tcp(func(p *http.Protocols) { p.SetHTTP1(true) }), major: 1},
		"HTTP/2":   {rt: tcp(func(p *http.Protocols) { p.SetHTTP2(true) }), major: 2},
		"HTTP/3":   {rt: h3, major: 3},
	} {
		t.Run(name, func(t *testing.T) {
			for _, path := range []string{"//v1/config/initialized", "//v1/kv/k", "//health"} {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+srv.Addr()+path, nil)
				if err != nil {
					t.Fatal(err)
				}
				resp, err := tc.rt.RoundTrip(req)
				if err != nil {
					t.Fatalf("GET %s: %v", path, err)
				}
				_ = resp.Body.Close()
				if resp.ProtoMajor != tc.major {
					t.Fatalf("served over HTTP/%d, want HTTP/%d", resp.ProtoMajor, tc.major)
				}
				if resp.StatusCode != http.StatusUnauthorized {
					t.Errorf("GET %s = %d, want 401", path, resp.StatusCode)
				}
			}
		})
	}
}
