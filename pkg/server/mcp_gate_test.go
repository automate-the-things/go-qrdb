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
	"errors"
	"net"
	"net/http"
	"strconv"
	"testing"
	"time"

	mcpapi "github.com/jeremyhahn/go-qrdb/pkg/api/mcp"
	"github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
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

// servesWithin reports whether a server on addr answers a request within
// wait: any reply, a close or a reset is an answer; a read that times out is
// not. A held Accept leaves the connection in the backlog, unread.
func servesWithin(t *testing.T, addr string, wait time.Duration) bool {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	defer func() { _ = conn.Close() }()
	if err := conn.SetDeadline(time.Now().Add(wait)); err != nil {
		t.Fatalf("deadline: %v", err)
	}
	if _, err := conn.Write([]byte("POST /mcp HTTP/1.1\r\nHost: x\r\n\r\n")); err != nil {
		return true
	}
	_, err = conn.Read(make([]byte, 1))
	var ne net.Error
	return !errors.As(err, &ne) || !ne.Timeout()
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

// TestStartMCP_OptionListenerHeldUntilOpen: a listener a WithMCPServerOptions
// option supplies on another address is held shut like the node's own until
// MCP's startup slot (openMCP), so no MCP call is served while a later
// transport can still fail the boot (#2636).
func TestStartMCP_OptionListenerHeldUntilOpen(t *testing.T) {
	ln := mustListen(t)
	cfg := testConfigFull(t, protocolFlags{mcp: true}, "")
	srv := New(cfg, newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA),
		WithMCPServerOptions(mcpapi.WithListener(ln)))
	if err := srv.startMCP(); err != nil {
		_ = ln.Close()
		t.Fatalf("startMCP: %v", err)
	}
	defer srv.stopMCP()
	addr := ln.Addr().String()
	if got := srv.MCPAddr(); got != addr {
		t.Fatalf("MCP serves on %s, want the supplied %s", got, addr)
	}
	if servesWithin(t, addr, 300*time.Millisecond) {
		t.Fatal("the supplied MCP listener served a request before openMCP")
	}
	srv.openMCP()
	if !servesWithin(t, addr, 5*time.Second) {
		t.Fatal("the supplied MCP listener serves nothing after openMCP")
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

// TestStopMCP_ReleasesThePortAtOnce: stopMCP, the rollback of a boot a later
// transport fails, releases the MCP port before it returns, even when the
// server's serve goroutine has not yet taken the listener (#2636).
func TestStopMCP_ReleasesThePortAtOnce(t *testing.T) {
	for i := 0; i < 50; i++ {
		srv := New(testConfigFull(t, protocolFlags{mcp: true}, ""), newMockKVService(), &mockAdminService{},
			WithCeremonyCA(testServerCA))
		if err := srv.startMCP(); err != nil {
			t.Fatalf("startMCP: %v", err)
		}
		addr := srv.MCPAddr()
		srv.stopMCP()
		requirePortFree(t, addr, "MCP after stopMCP (iteration "+strconv.Itoa(i)+")")
	}
}

// TestStart_MCPOptionListenerSuppliedTwiceServes: the same listener supplied
// twice -- by two WithMCPServerOptions calls, each appending -- is the one MCP
// serves on, and is not closed under it; a listener a later option supersedes
// is closed (#2636).
func TestStart_MCPOptionListenerSuppliedTwiceServes(t *testing.T) {
	superseded := mustListen(t)
	ln := mustListen(t)
	cfg := testConfigFull(t, protocolFlags{rest: true, mcp: true}, "")
	cfg.MCP.Port = listenerPort(t, ln)

	srv := New(cfg, newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA),
		WithMCPServerOptions(mcpapi.WithListener(superseded), mcpapi.WithListener(ln)),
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
	requirePortFree(t, superseded.Addr().String(), "a superseded MCP listener")
}

// shadowStatusModule registers a REST route over the built-in GET /status,
// so building the REST server panics with *rest.RouteCollisionError.
type shadowStatusModule struct{ apimodule.BaseModule }

func (shadowStatusModule) Name() string { return "shadow-status" }

func (shadowStatusModule) RegisterHTTP(r *apimodule.HTTPRegistrar) {
	r.Handle(http.MethodGet, "/status", permission.KVGet, func(http.ResponseWriter, *http.Request) {})
}

// TestStart_RESTConstructionPanicReleasesMCP: a REST construction panic, which
// comes after MCP has started, releases the MCP port and server before it
// propagates, so a process that recovers it starts again on the same MCP port
// (#2636).
func TestStart_RESTConstructionPanicReleasesMCP(t *testing.T) {
	probe := mustListen(t)
	port := listenerPort(t, probe)
	addr := probe.Addr().String()
	_ = probe.Close()

	cfg := testConfigFull(t, protocolFlags{rest: true, mcp: true}, "")
	cfg.MCP.Port = port
	srv := New(cfg, newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA),
		WithModule(shadowStatusModule{}))
	recovered := func() (r any) {
		defer func() { r = recover() }()
		if err := srv.Start(); err == nil {
			srv.Stop()
		}
		return nil
	}()
	err, _ := recovered.(error)
	var collision *rest.RouteCollisionError
	if !errors.As(err, &collision) {
		t.Fatalf("Start panicked with %#v, want *rest.RouteCollisionError", recovered)
	}
	requirePortFree(t, addr, "MCP after a REST construction panic")

	retryCfg := testConfigFull(t, protocolFlags{rest: true, mcp: true}, "")
	retryCfg.MCP.Port = port
	retry := New(retryCfg, newMockKVService(), &mockAdminService{}, WithCeremonyCA(testServerCA))
	if err := retry.Start(); err != nil {
		t.Fatalf("Start again on MCP port %d after a recovered panic: %v", port, err)
	}
	defer retry.Stop()
	if !servesWithin(t, addr, 5*time.Second) {
		t.Fatal("the restarted MCP listener serves nothing")
	}
}
