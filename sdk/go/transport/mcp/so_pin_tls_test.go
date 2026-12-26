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

package mcp

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/mark3labs/mcp-go/mcp"
	mcpserver "github.com/mark3labs/mcp-go/server"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/sotest"
)

// ---------------------------------------------------------------------------
// The SO PIN travels only over TLS, and only to the configured host.
//
// pinProbe is an MCP server whose qrdb_barrier_rekey_start tool records the
// X-QRDB-SO-PIN header of the HTTP request that carried the call. It stands
// in for a server the client must not trust -- a plaintext or foreign
// listener -- so the property under test is what the CLIENT sends.
// ---------------------------------------------------------------------------

const soTLSTestPIN = "correct horse battery staple"

type pinCtxKey struct{}

type pinProbe struct {
	mu   sync.Mutex
	pins []string
}

func (p *pinProbe) sawPIN() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.pins) > 0
}

func (p *pinProbe) handler() http.Handler {
	srv := mcpserver.NewMCPServer("pin-probe", "1")
	srv.AddTool(mcp.NewTool("qrdb_barrier_rekey_start"), func(ctx context.Context, _ mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		if pin, _ := ctx.Value(pinCtxKey{}).(string); pin != "" {
			p.mu.Lock()
			p.pins = append(p.pins, pin)
			p.mu.Unlock()
		}
		return mcp.NewToolResultText(`{"domain":"unseal","op":"rekey","required":2,"submitted":0}`), nil
	})
	return mcpserver.NewStreamableHTTPServer(srv, mcpserver.WithHTTPContextFunc(
		func(ctx context.Context, r *http.Request) context.Context {
			return context.WithValue(ctx, pinCtxKey{}, r.Header.Get(transport.SOPINHeader))
		}))
}

func connectMCP(t *testing.T, address string, tlsCfg *tls.Config) *Transport {
	t.Helper()
	opts := []transport.Option{transport.WithAddress(address), transport.WithTimeout(sotest.RequestTimeout)}
	if tlsCfg != nil {
		opts = append(opts, transport.WithTLSConfig(tlsCfg))
	}
	tr, err := New(opts...)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := tr.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	return tr
}

func rekeyWithPIN(t *testing.T, tr *Transport) error {
	t.Helper()
	ctx, release := sotest.BindPIN(t, soTLSTestPIN)
	defer release()
	_, err := tr.BarrierRekeyStart(ctx, &transport.RekeyStartRequest{Domain: transport.DomainUnseal, Threshold: 2})
	return err
}

func TestSOPIN_PlaintextConnectionNeverCarriesThePIN(t *testing.T) {
	probe := &pinProbe{}
	srv := httptest.NewServer(probe.handler())
	defer srv.Close()

	err := rekeyWithPIN(t, connectMCP(t, srv.URL+"/mcp", nil))
	if probe.sawPIN() {
		t.Fatal("the SO PIN crossed a plaintext MCP connection")
	}
	var tlsErr *transport.SOPINRequiresTLSError
	if !errors.As(err, &tlsErr) {
		t.Fatalf("err = %v, want *transport.SOPINRequiresTLSError", err)
	}
}

func TestSOPIN_RedirectToAnotherHostNeverCarriesThePIN(t *testing.T) {
	probe := &pinProbe{}
	foreign := httptest.NewTLSServer(probe.handler())
	defer foreign.Close()
	origin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// #nosec G710 -- the open redirect is the fixture: it sends the client to this test's own second httptest server to prove the SO PIN does not follow.
		http.Redirect(w, r, foreign.URL+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	defer origin.Close()

	// One trust store for both: httptest servers share a certificate.
	pool := x509.NewCertPool()
	pool.AddCert(origin.Certificate())
	err := rekeyWithPIN(t, connectMCP(t, origin.URL+"/mcp", &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}))
	if probe.sawPIN() {
		t.Fatal("the SO PIN followed a redirect to another host")
	}
	var hostErr *transport.SOPINForeignHostError
	if !errors.As(err, &hostErr) {
		t.Fatalf("err = %v, want *transport.SOPINForeignHostError", err)
	}
}

// TestSOPIN_SameHostRedirectNeverCarriesThePIN: a redirect to the configured
// host itself is refused too (#1639); the redirect target never sees a request.
func TestSOPIN_SameHostRedirectNeverCarriesThePIN(t *testing.T) {
	for _, status := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			probe := &pinProbe{}
			session := probe.handler()
			var moved atomic.Int64
			mux := http.NewServeMux()
			mux.Handle("/moved/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				moved.Add(1)
				session.ServeHTTP(w, r)
			}))
			mux.Handle("/", redirectToolCalls(session, status, func(r *http.Request) string {
				return "/moved" + r.URL.Path
			}))
			srv := httptest.NewTLSServer(mux)
			defer srv.Close()

			err := rekeyWithPIN(t, connectMCP(t, srv.URL+"/mcp", trustingMCP(srv)))
			if probe.sawPIN() {
				t.Fatal("the SO PIN followed a same-host redirect")
			}
			if n := moved.Load(); n != 0 {
				t.Fatalf("the redirect target saw %d requests, want none", n)
			}
			var redirErr *transport.SOPINRedirectError
			if !errors.As(err, &redirErr) {
				t.Fatalf("err = %v, want *transport.SOPINRedirectError", err)
			}
			if want := (transport.SOPINRedirectError{Transport: "mcp", Status: status}); *redirErr != want {
				t.Fatalf("err = %+v, want %+v", *redirErr, want)
			}
		})
	}
}

func TestSOPIN_ConfiguredTLSHostCarriesThePIN(t *testing.T) {
	probe := &pinProbe{}
	srv := httptest.NewTLSServer(probe.handler())
	defer srv.Close()
	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	if err := rekeyWithPIN(t, connectMCP(t, srv.URL+"/mcp", &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12})); err != nil {
		t.Fatalf("rekey over TLS: %v", err)
	}
	if !probe.sawPIN() {
		t.Fatal("the configured TLS host did not receive the PIN")
	}
}
