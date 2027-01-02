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

package mcphttp

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"

	mcpclient "github.com/mark3labs/mcp-go/client"
	"github.com/mark3labs/mcp-go/mcp"
)

// bearerTransport sets a bearer token on every request it sends.
type bearerTransport struct{ token string }

func (b bearerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.Header.Set("Authorization", "Bearer "+b.token)
	return http.DefaultTransport.RoundTrip(req)
}

// TestClient_NeverFollowsRedirectToAnotherOrigin covers GO-2026-6911
// (ported from go-xkms d8bf196dd3): an MCP server that answers with a
// Location header must not make an mcp-go client on this transport send a
// request, or its bearer token, to the origin the header names. The
// transport itself never reads Location: the client's refusing
// CheckRedirect stops the hop, and the 3xx is a failure.
func TestClient_NeverFollowsRedirectToAnotherOrigin(t *testing.T) {
	errRefused := errors.New("redirect refused")
	for _, code := range []int{
		http.StatusMovedPermanently,
		http.StatusFound,
		http.StatusSeeOther,
		http.StatusTemporaryRedirect,
		http.StatusPermanentRedirect,
	} {
		t.Run(strconv.Itoa(code), func(t *testing.T) {
			var mu sync.Mutex
			var reached int
			var leaked []string
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				reached++
				if auth := r.Header.Get("Authorization"); auth != "" {
					leaked = append(leaked, auth)
				}
				mu.Unlock()
				w.WriteHeader(http.StatusOK)
			}))
			defer target.Close()
			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Location", target.URL+"/mcp")
				w.WriteHeader(code)
			}))
			defer origin.Close()

			hc := &http.Client{
				Transport:     bearerTransport{token: "tok-redirect"},
				CheckRedirect: func(*http.Request, []*http.Request) error { return errRefused },
			}
			c := mcpclient.NewClient(New(origin.URL+"/mcp", hc))
			if err := c.Start(context.Background()); err != nil {
				t.Fatalf("Start: %v", err)
			}
			if _, err := c.Initialize(context.Background(), mcp.InitializeRequest{}); err == nil {
				t.Fatal("Initialize succeeded; a redirect is not an MCP response")
			}
			if err := c.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			mu.Lock()
			defer mu.Unlock()
			if reached != 0 || len(leaked) != 0 {
				t.Fatalf("the redirect target received %d requests, Authorization %q", reached, leaked)
			}
		})
	}
}
