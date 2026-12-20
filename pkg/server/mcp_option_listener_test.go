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

package server

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"strconv"
	"testing"
	"time"

	mcpapi "github.com/jeremyhahn/go-qrdb/pkg/api/mcp"
	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
)

// listenerPort is the TCP port ln is bound on.
func listenerPort(t *testing.T, ln net.Listener) int {
	t.Helper()
	_, portStr, err := net.SplitHostPort(ln.Addr().String())
	if err != nil {
		t.Fatalf("split %s: %v", ln.Addr(), err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		t.Fatalf("port %q: %v", portStr, err)
	}
	return port
}

// servesWithin reports whether the MCP listener on addr serves within wait:
// it must complete a TLS handshake with a client trusting the node CA.
// A refused or reset dial, a connection that is accepted and then closed or reset, a
// write error, an EOF or a timeout is not serving: a held Accept leaves the
// connection in the backlog, and a listener something else closes answers
// nothing (#2636).
func servesWithin(t *testing.T, addr string, wait time.Duration) bool {
	t.Helper()
	// The dial is this function's own, not mcpHandshake's: a listener that
	// resets an accepted connection can reset it before connect returns, and
	// that refused dial is "not serving", not a test failure.
	raw, err := net.DialTimeout("tcp", addr, wait)
	if err != nil {
		t.Logf("dial %s: %v", addr, err)
		return false
	}
	defer func() { _ = raw.Close() }()
	conn := tls.Client(raw, &tls.Config{
		RootCAs:    testServerCAPool(t),
		ServerName: "localhost",
		MinVersion: tls.VersionTLS13,
	})
	if err := conn.SetDeadline(time.Now().Add(wait)); err != nil {
		t.Logf("set deadline on %s: %v", addr, err)
		return false
	}
	if err := conn.Handshake(); err != nil {
		t.Logf("TLS handshake with %s: %v", addr, err)
		return false
	}
	return true
}

// TestServesWithin_RequiresACompletedHandshake: a listener that accepts and
// closes or resets every connection is not serving MCP, so the listener
// checks below cannot pass on a port that answers nothing (#2636).
func TestServesWithin_RequiresACompletedHandshake(t *testing.T) {
	cases := []struct {
		name   string
		handle func(net.Conn)
	}{
		{"closes", func(c net.Conn) { _ = c.Close() }},
		{"resets", func(c net.Conn) {
			if tc, ok := c.(*net.TCPConn); ok {
				_ = tc.SetLinger(0)
			}
			_ = c.Close()
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ln := mustListen(t)
			defer func() { _ = ln.Close() }()
			go func() {
				for {
					c, err := ln.Accept()
					if err != nil {
						return
					}
					tc.handle(c)
				}
			}()
			if servesWithin(t, ln.Addr().String(), 2*time.Second) {
				t.Fatal("servesWithin counted a listener that completes no TLS handshake as serving")
			}
		})
	}
}

// requirePortFree fails unless addr can be bound again at once.
func requirePortFree(t *testing.T, addr, what string) {
	t.Helper()
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("%s: %s is still bound: %v", what, addr, err)
	}
	_ = ln.Close()
}

// TestStart_MCPOptionListenerOnTheConfiguredPort: a listener a
// WithMCPServerOptions option supplies on the configured MCP address is the
// one the node serves on; the node binds nothing of its own there (#2636).
func TestStart_MCPOptionListenerOnTheConfiguredPort(t *testing.T) {
	ln := mustListen(t)
	cfg := testConfigFull(t, protocolFlags{rest: true, mcp: true}, "")
	cfg.MCP.Port = listenerPort(t, ln)

	srv := New(cfg, newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA),
		WithMCPServerOptions(mcpapi.WithListener(ln)))
	if err := srv.Start(); err != nil {
		_ = ln.Close()
		t.Fatalf("Start with an MCP listener supplied on the configured port: %v", err)
	}
	defer srv.Stop()
	if got := srv.MCPAddr(); got != ln.Addr().String() {
		t.Fatalf("MCP serves on %s, want the supplied %s", got, ln.Addr())
	}
}

// TestStart_MCPSOGateRefusalReleasesThePort: a start MCP's SO gate refuses (an
// unrecognised audit failure policy) leaves the MCP port unbound (#2636).
func TestStart_MCPSOGateRefusalReleasesThePort(t *testing.T) {
	probe := mustListen(t)
	port := listenerPort(t, probe)
	addr := probe.Addr().String()
	_ = probe.Close()

	roles := authtest.BuiltInRoles(t, "t1")
	cfg := testConfigFull(t, protocolFlags{mcp: true}, "")
	cfg.MCP.Port = port
	cfg.Auth.SODualFactor = true
	cfg.Auth.AuditFailurePolicy = "sometimes"
	srv := New(cfg, newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA),
		WithSOAuthenticator(authtest.SOVerifier(t, "pin", "t1")),
		WithAuthMiddleware(authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles))))
	if err := srv.Start(); err == nil {
		srv.Stop()
		t.Fatal("Start with an unrecognised audit failure policy succeeded")
	}
	requirePortFree(t, addr, "MCP after its SO gate refused the start")
}

// TestStart_MCPOptionListenerSuppliedTwiceServes: the same listener supplied
// twice -- by two WithMCPServerOptions calls, each appending -- is the one MCP
// serves on, and is not closed under it (#2636).
func TestStart_MCPOptionListenerSuppliedTwiceServes(t *testing.T) {
	ln := mustListen(t)
	cfg := testConfigFull(t, protocolFlags{rest: true, mcp: true}, "")
	cfg.MCP.Port = listenerPort(t, ln)

	srv := New(cfg, newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA),
		WithMCPServerOptions(mcpapi.WithListener(ln)),
		WithMCPServerOptions(mcpapi.WithListener(ln)))
	if err := srv.Start(); err != nil {
		_ = ln.Close()
		t.Fatalf("Start with one MCP listener supplied twice: %v", err)
	}
	defer srv.Stop()
	if got := srv.MCPAddr(); got != ln.Addr().String() {
		t.Fatalf("MCP serves on %s, want the supplied %s", got, ln.Addr())
	}
	if !servesWithin(t, ln.Addr().String(), 5*time.Second) {
		t.Fatal("the MCP listener supplied twice serves nothing after Start")
	}
}

// probeMCPThenFailModule fails its Start, which the server runs after every
// transport serves -- MCP last among them -- and records first whether the
// MCP listener on addr served a request: a Start that fails after MCP serves.
type probeMCPThenFailModule struct {
	apimodule.BaseModule
	t      *testing.T
	addr   string
	served bool
}

var errFailAfterMCPServes = errors.New("module start failure after MCP serves")

func (*probeMCPThenFailModule) Name() string { return "probe-mcp-then-fail" }

func (m *probeMCPThenFailModule) Start(context.Context) error {
	m.served = servesWithin(m.t, m.addr, 5*time.Second)
	return errFailAfterMCPServes
}

// TestStart_FailureAfterMCPServesReleasesMCP: a Start that fails after its
// MCP listener is bound and serving -- a module's Start, which runs after
// every transport -- releases the MCP port and server before it returns, so
// a later Start serves on the same MCP port (#2636).
func TestStart_FailureAfterMCPServesReleasesMCP(t *testing.T) {
	probe := mustListen(t)
	port := listenerPort(t, probe)
	addr := probe.Addr().String()
	_ = probe.Close()

	cfg := testConfigFull(t, protocolFlags{rest: true, mcp: true}, "")
	cfg.MCP.Port = port
	mod := &probeMCPThenFailModule{t: t, addr: addr}
	srv := New(cfg, newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA),
		WithModule(mod))
	err := srv.Start()
	if err == nil {
		srv.Stop()
	}
	if !errors.Is(err, errFailAfterMCPServes) {
		t.Fatalf("Start = %v, want the module's failure after MCP serves", err)
	}
	if !mod.served {
		t.Fatal("the MCP listener served nothing before the failure, so the release under test frees nothing")
	}
	if got := srv.MCPAddr(); got != "" {
		t.Fatalf("MCPAddr after the failed Start = %q, want none", got)
	}
	requirePortFree(t, addr, "MCP after a Start that failed once MCP served")

	retryCfg := testConfigFull(t, protocolFlags{rest: true, mcp: true}, "")
	retryCfg.MCP.Port = port
	retry := New(retryCfg, newMockKVService(), &mockAdminService{}, WithCeremonyCA(testServerCA))
	if err := retry.Start(); err != nil {
		t.Fatalf("Start again on MCP port %d after the failed Start: %v", port, err)
	}
	defer retry.Stop()
	if !servesWithin(t, addr, 5*time.Second) {
		t.Fatal("the restarted MCP listener serves nothing")
	}
}
