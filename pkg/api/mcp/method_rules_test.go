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

package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	mcpgo "github.com/mark3labs/mcp-go/mcp"
	mcpserver "github.com/mark3labs/mcp-go/server"

	"github.com/jeremyhahn/go-qrdb/internal/mcpstart"
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/sealedwindow"
	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
)

// TestStart_RefusesMethodRuleOnItsMiddleware: Start refuses a method rule on
// the middleware the listener admits through, naming the first rule in order
// and the MCP listener, before it binds, and freezes the rules; a middleware
// with permission rules alone, or none, passes the check (#2632).
func TestStart_RefusesMethodRuleOnItsMiddleware(t *testing.T) {
	if err := unenforcedMethodRuleError(nil); err != nil {
		t.Fatalf("no middleware: %v", err)
	}
	policies := ratelimit.NewRegistry()
	if err := unenforcedMethodRuleError(authmw.New(&auth.NoopAuthorizer{}, authmw.WithRateLimitPolicies(policies))); err != nil {
		t.Fatalf("no method rule: %v", err)
	}
	policies = ratelimit.NewRegistry()
	policies.RegisterMethod("/acme.v1.Widgets/Put", ratelimit.Policy{RatePerSecond: 1, Burst: 1})
	policies.RegisterMethod("/acme.v1.Widgets/Get", ratelimit.Policy{RatePerSecond: 1, Burst: 1})
	mw := authmw.New(&auth.NoopAuthorizer{}, authmw.WithRateLimitPolicies(policies))

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	srv := NewServer(nil, nil, addr, WithListener(ln), WithAuthMiddleware(mw))
	err = srv.Start()
	var e *ratelimit.UnenforcedMethodRuleError
	if !errors.As(err, &e) || e.Method != "/acme.v1.Widgets/Get" || e.Transport != string(authmw.TransportMCP) {
		t.Fatalf("Start = %T(%v), want *ratelimit.UnenforcedMethodRuleError naming /acme.v1.Widgets/Get on mcp", err, err)
	}
	again, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("listener not released after the refusal: %v", err)
	}
	_ = again.Close()
	defer func() {
		if recover() == nil {
			t.Fatal("RegisterMethod after the refused Start did not panic: the rules were not frozen")
		}
	}()
	policies.RegisterMethod("/acme.v1.Widgets/List", ratelimit.Policy{RatePerSecond: 1, Burst: 1})
}

// TestStart_FreezesEmptyMethodRules: a server that starts on a middleware
// whose registry declares no method rule freezes that registry's method
// rules, so a rule registered on it while the server runs panics instead of
// joining rules MCP never charges (#2632).
func TestStart_FreezesEmptyMethodRules(t *testing.T) {
	policies := ratelimit.NewRegistry()
	mw := authmw.New(&auth.NoopAuthorizer{}, authmw.WithRateLimitPolicies(policies))
	srv := NewServer(nil, nil, "127.0.0.1:0", WithTLS(testTLSConfig(t)), WithAuthMiddleware(mw))
	if err := srv.Start(); err != nil {
		t.Fatalf("Start with no method rule: %v", err)
	}
	defer srv.Stop()
	defer func() {
		if recover() == nil {
			t.Fatal("RegisterMethod on the running server's registry did not panic: the rules were not frozen")
		}
	}()
	policies.RegisterMethod("/acme.v1.Widgets/List", ratelimit.Policy{RatePerSecond: 1, Burst: 1})
}

// TestNewServer_MethodRuleRefusesDispatchWithoutStart: a server whose
// middleware carries a method rule decides the refusal as it is built, not at
// Start: its rules are frozen at once, and a tool call dispatched through
// MCPServer -- as an embedder mounting it on its own listener would, never
// calling Start -- is refused with the method-rule refusal before any handler
// runs (#2632).
func TestNewServer_MethodRuleRefusesDispatchWithoutStart(t *testing.T) {
	const method = "/acme.v1.Widgets/Get"
	policies := ratelimit.NewRegistry()
	policies.RegisterMethod(method, ratelimit.Policy{RatePerSecond: 1, Burst: 1})
	mw := authmw.New(&auth.NoopAuthorizer{}, authmw.WithRateLimitPolicies(policies))
	mod := &erroringToolModule{errs: map[string]error{"mod_tool": errors.New("the tool handler ran")}}
	srv := NewServer(newMockKVService(), newMockAdminService(), ":0",
		WithAuthMiddleware(mw), WithServiceModules([]apimodule.ServiceModule{mod}))

	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("RegisterMethod after NewServer did not panic: the rules were not frozen as the server was built")
			}
		}()
		policies.RegisterMethod("/acme.v1.Widgets/List", ratelimit.Policy{RatePerSecond: 1, Burst: 1})
	}()

	res := callToolThroughServer(t, srv, "mod_tool")
	want := (&ratelimit.UnenforcedMethodRuleError{Method: method, Transport: string(authmw.TransportMCP)}).Error()
	if !res.IsError || !strings.Contains(resultText(t, res), want) {
		t.Fatalf("tools/call through MCPServer = %+v, want the refusal %q", res, want)
	}
}

// resourcePromptModule registers a resource and a prompt by hand through
// RegisterMCP, counting every run of either handler.
type resourcePromptModule struct {
	apimodule.BaseModule
	ran atomic.Int32
}

func (m *resourcePromptModule) Name() string { return "resource-prompt-module" }

func (m *resourcePromptModule) RegisterMCP(s *mcpserver.MCPServer) {
	s.AddResource(mcpgo.NewResource("acme://widgets", "widgets"), func(context.Context, mcpgo.ReadResourceRequest) ([]mcpgo.ResourceContents, error) {
		m.ran.Add(1)
		return []mcpgo.ResourceContents{mcpgo.TextResourceContents{URI: "acme://widgets", Text: "w"}}, nil
	})
	s.AddPrompt(mcpgo.NewPrompt("widgets"), func(context.Context, mcpgo.GetPromptRequest) (*mcpgo.GetPromptResult, error) {
		m.ran.Add(1)
		return &mcpgo.GetPromptResult{}, nil
	})
}

// dispatchThroughServer sends one JSON-RPC request through the real mcp-go
// server MCPServer returns, as an embedder mounting it would, and returns the
// JSON-RPC error message, or "" when the request was answered with a result.
func dispatchThroughServer(t *testing.T, s *Server, method string, params map[string]any) string {
	t.Helper()
	msg, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	raw, err := json.Marshal(s.MCPServer().HandleMessage(context.Background(), msg))
	if err != nil {
		t.Fatalf("marshal reply: %v", err)
	}
	var envelope struct {
		Result json.RawMessage `json:"result"`
		Error  *struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		t.Fatalf("unmarshal reply %s: %v", raw, err)
	}
	if envelope.Error != nil {
		return envelope.Error.Message
	}
	if len(envelope.Result) == 0 {
		t.Fatalf("%s answered neither a result nor an error: %s", method, raw)
	}
	return ""
}

// TestNewServer_MethodRuleRefusesModuleResourcesAndPrompts: a server refused
// for a method rule, mounted directly through MCPServer without Start,
// refuses a resource read and a prompt a module registered with the
// method-rule refusal, and neither handler runs. No tool middleware covers a
// resource or a prompt, so the refusal is decided before mcp-go branches on
// the request type. The same module on a server without a method rule serves
// both, so the silence is the refusal (#2636).
func TestNewServer_MethodRuleRefusesModuleResourcesAndPrompts(t *testing.T) {
	const method = "/acme.v1.Widgets/Get"
	requests := []struct {
		method string
		params map[string]any
	}{
		{"resources/read", map[string]any{"uri": "acme://widgets"}},
		{"prompts/get", map[string]any{"name": "widgets"}},
		{"resources/list", map[string]any{}},
		{"prompts/list", map[string]any{}},
	}

	served := &resourcePromptModule{}
	plain := NewServer(nil, nil, ":0",
		WithAuthMiddleware(authmw.New(&auth.NoopAuthorizer{}, authmw.WithRateLimitPolicies(ratelimit.NewRegistry()))),
		WithServiceModules([]apimodule.ServiceModule{served}))
	for _, req := range requests[:2] {
		if msg := dispatchThroughServer(t, plain, req.method, req.params); msg != "" {
			t.Fatalf("%s on a server with no method rule = error %q, want it served", req.method, msg)
		}
	}
	if got := served.ran.Load(); got != 2 {
		t.Fatalf("module handlers ran %d times on a server with no method rule, want 2", got)
	}

	policies := ratelimit.NewRegistry()
	policies.RegisterMethod(method, ratelimit.Policy{RatePerSecond: 1, Burst: 1})
	mod := &resourcePromptModule{}
	srv := NewServer(nil, nil, ":0",
		WithAuthMiddleware(authmw.New(&auth.NoopAuthorizer{}, authmw.WithRateLimitPolicies(policies))),
		WithServiceModules([]apimodule.ServiceModule{mod}))
	want := (&ratelimit.UnenforcedMethodRuleError{Method: method, Transport: string(authmw.TransportMCP)}).Error()
	for _, req := range requests {
		if msg := dispatchThroughServer(t, srv, req.method, req.params); !strings.Contains(msg, want) {
			t.Fatalf("%s through MCPServer = error %q, want the refusal %q", req.method, msg, want)
		}
	}
	if got := mod.ran.Load(); got != 0 {
		t.Fatalf("a module resource or prompt handler ran %d times on a server refused for a method rule", got)
	}
}

// TestStart_FreezesMethodRulesWhenItServes: a Start that passes the check --
// its middleware declares no method rule -- serves and freezes the rules
// too, as the refused Start above does: a RegisterMethod on the registry
// after a successful Start panics, so no rule joins after the check and is
// then ignored by every call (#2632).
func TestStart_FreezesMethodRulesWhenItServes(t *testing.T) {
	policies := ratelimit.NewRegistry()
	mw := authmw.New(&auth.NoopAuthorizer{}, authmw.WithRateLimitPolicies(policies))
	srv := NewServer(newMockKVService(), newMockAdminService(), "127.0.0.1:0",
		WithTLS(testTLSConfig(t)), WithAuthMiddleware(mw))
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)
	conn, err := net.DialTimeout("tcp", srv.Addr(), 10*time.Second)
	if err != nil {
		t.Fatalf("dial the started server: %v", err)
	}
	_ = conn.Close()

	defer func() {
		if recover() == nil {
			t.Fatal("RegisterMethod after a successful Start did not panic: the rules were not frozen")
		}
		if got := policies.MethodEntries(); len(got) != 0 {
			t.Fatalf("method rules after the panicking RegisterMethod = %v, want none", got)
		}
	}()
	policies.RegisterMethod("/acme.v1.Widgets/Get", ratelimit.Policy{RatePerSecond: 1, Burst: 1})
}

// TestStart_BuiltinMethodRuleNamesItsThrottle: a standalone MCP server -- no
// pkg/server linked, as here -- refuses a method rule on
// /qrdb.v1.QRDBService/RedeemInvitation in its middleware as a rule on a
// built-in, saying that its service throttles it, rather than with the
// transport error whose remedy, a permission rule, does not exist for
// invitation redemption; it says so even when a module method's rule sorts
// first, and releases its listener (plan 2357, #2640 review).
func TestStart_BuiltinMethodRuleNamesItsThrottle(t *testing.T) {
	policies := ratelimit.NewRegistry()
	policies.RegisterMethod("/acme.v1.Widgets/Get", ratelimit.Policy{RatePerSecond: 1, Burst: 1})
	policies.RegisterMethod(pb.QRDBService_RedeemInvitation_FullMethodName, ratelimit.Policy{RatePerSecond: 1, Burst: 1})
	mw := authmw.New(&auth.NoopAuthorizer{}, authmw.WithRateLimitPolicies(policies))
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	srv := NewServer(nil, nil, ln.Addr().String(), WithListener(ln), WithAuthMiddleware(mw))
	err = srv.Start()
	if err == nil {
		srv.Stop()
	}
	var e *ratelimit.BuiltinMethodRuleError
	if !errors.As(err, &e) || e.Method != pb.QRDBService_RedeemInvitation_FullMethodName || !e.ServiceThrottled || e.Permission != "" {
		t.Fatalf("Start = %T(%+v), want *ratelimit.BuiltinMethodRuleError for %s saying its service throttles it", err, err, pb.QRDBService_RedeemInvitation_FullMethodName)
	}
	rebound, rebindErr := net.Listen("tcp", ln.Addr().String())
	if rebindErr != nil {
		t.Fatalf("the refusal left the listener on %s open: %v", ln.Addr(), rebindErr)
	}
	_ = rebound.Close()
}

// TestMethodRuleRefusal_ReleasesTheServersListener: the refusal the node runs
// through internal/mcpstart on the MCP server it built, before any listener
// opens, names the rule and the MCP listener and releases the listener the
// server was handed; a server with no method rule passes, and a value that
// is not a server is refused rather than skipped (#2632).
func TestMethodRuleRefusal_ReleasesTheServersListener(t *testing.T) {
	if err := mcpstart.MethodRuleRefusal(NewServer(nil, nil, "127.0.0.1:0")); err != nil {
		t.Fatalf("no middleware: %v", err)
	}
	if err := mcpstart.MethodRuleRefusal("not a server"); err == nil {
		t.Fatal("a value that is not a server passed the check")
	}

	policies := ratelimit.NewRegistry()
	policies.RegisterMethod("/acme.v1.Widgets/Get", ratelimit.Policy{RatePerSecond: 1, Burst: 1})
	mw := authmw.New(&auth.NoopAuthorizer{}, authmw.WithRateLimitPolicies(policies))
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	err = mcpstart.MethodRuleRefusal(NewServer(nil, nil, ln.Addr().String(), WithListener(ln), WithAuthMiddleware(mw)))
	var e *ratelimit.UnenforcedMethodRuleError
	if !errors.As(err, &e) || e.Method != "/acme.v1.Widgets/Get" || e.Transport != string(authmw.TransportMCP) {
		t.Fatalf("MethodRuleRefusal = %T(%v), want *ratelimit.UnenforcedMethodRuleError naming /acme.v1.Widgets/Get on mcp", err, err)
	}
	// Rebinding the address, not Accept, so a leaked listener fails the
	// test at once instead of blocking it.
	rebound, rebindErr := net.Listen("tcp", ln.Addr().String())
	if rebindErr != nil {
		t.Fatalf("the refusal left the listener on %s open: %v", ln.Addr(), rebindErr)
	}
	_ = rebound.Close()
}

// TestStop_UnstartedServerLeavesTheCallersListener: Stop on a server never
// started does not close the listener it was handed. The server owns that
// listener only from Start on, so until then it is the caller's, and it still
// accepts after the Stop (#2632).
func TestStop_UnstartedServerLeavesTheCallersListener(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	NewServer(nil, nil, ln.Addr().String(), WithListener(ln)).Stop()

	if err := ln.(*net.TCPListener).SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatalf("SetDeadline: %v", err)
	}
	dialed := make(chan error, 1)
	go func() {
		conn, dialErr := net.Dial("tcp", ln.Addr().String())
		if dialErr == nil {
			_ = conn.Close()
		}
		dialed <- dialErr
	}()
	conn, acceptErr := ln.Accept()
	if acceptErr != nil {
		t.Fatalf("Accept after Stop on an unstarted server = %v, want a connection", acceptErr)
	}
	_ = conn.Close()
	if dialErr := <-dialed; dialErr != nil {
		t.Fatalf("dial: %v", dialErr)
	}
}


// methodRuleAwaitingProbe reports the node awaiting its admin credential.
type methodRuleAwaitingProbe struct{}

func (methodRuleAwaitingProbe) AwaitingAdminCredential() bool { return true }

// methodRuleMiddleware returns a middleware carrying one method rule, on
// method, that MCP never charges.
func methodRuleMiddleware(method string) *authmw.AuthMiddleware {
	policies := ratelimit.NewRegistry()
	policies.RegisterMethod(method, ratelimit.Policy{RatePerSecond: 1, Burst: 1})
	return authmw.New(&auth.NoopAuthorizer{}, authmw.WithRateLimitPolicies(policies))
}

// callToolWithContext sends one tools/call through MCPServer with ctx, as an
// embedder mounting the server would, and returns the tool result.
func callToolWithContext(ctx context.Context, t *testing.T, s *Server, tool string) *mcpgo.CallToolResult {
	t.Helper()
	msg, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "tools/call",
		"params": map[string]any{"name": tool, "arguments": map[string]any{}},
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	raw, err := json.Marshal(s.MCPServer().HandleMessage(ctx, msg))
	if err != nil {
		t.Fatalf("marshal reply: %v", err)
	}
	var envelope struct {
		Result *mcpgo.CallToolResult `json:"result"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil || envelope.Result == nil {
		t.Fatalf("tools/call %s answered no tool result: %s (%v)", tool, raw, err)
	}
	return envelope.Result
}

// TestStart_RefusesMethodRuleOnAMiddlewareAppliedAfterNewServer: a
// ServerOption is a plain function, so WithAuthMiddleware can be applied to a
// server NewServer already built and checked. Start refuses a replacement
// carrying a method rule, releasing its listener, and a call dispatched
// through MCPServer is refused with the same refusal (#2636).
func TestStart_RefusesMethodRuleOnAMiddlewareAppliedAfterNewServer(t *testing.T) {
	const method = "/acme.v1.Widgets/Get"
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	mod := &erroringToolModule{errs: map[string]error{"mod_tool": errors.New("the tool handler ran")}}
	srv := NewServer(nil, nil, addr, WithListener(ln), WithTLS(testTLSConfig(t)),
		WithAuthMiddleware(authmw.New(&auth.NoopAuthorizer{}, authmw.WithRateLimitPolicies(ratelimit.NewRegistry()))),
		WithServiceModules([]apimodule.ServiceModule{mod}))
	WithAuthMiddleware(methodRuleMiddleware(method))(srv)

	err = srv.Start()
	if err == nil {
		srv.Stop()
		t.Fatal("Start served a middleware applied after NewServer that carries a method rule")
	}
	var e *ratelimit.UnenforcedMethodRuleError
	if !errors.As(err, &e) || e.Method != method {
		t.Fatalf("Start = %T(%v), want *ratelimit.UnenforcedMethodRuleError naming %s", err, err, method)
	}
	again, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("listener not released after the refusal: %v", err)
	}
	_ = again.Close()
	want := (&ratelimit.UnenforcedMethodRuleError{Method: method, Transport: string(authmw.TransportMCP)}).Error()
	if res := callToolThroughServer(t, srv, "mod_tool"); !res.IsError || !strings.Contains(resultText(t, res), want) {
		t.Fatalf("tools/call through MCPServer = %+v, want the refusal %q", res, want)
	}
}

// TestMethodRuleRefusal_WipesTheSOFactor: a tool call refused for a method
// rule destroys the SO PIN bound for the request, as every other path out of
// the tool middlewares does (#2636).
func TestMethodRuleRefusal_WipesTheSOFactor(t *testing.T) {
	ctx := context.Background()
	factor := authmw.NewSOFactor(ctx, []byte("so-pin-123456"), true, "127.0.0.1:1")
	if factor.PIN == nil {
		t.Fatal("the SO factor sealed no PIN")
	}
	defer factor.Destroy()
	mod := &erroringToolModule{errs: map[string]error{"mod_tool": errors.New("the tool handler ran")}}
	srv := NewServer(nil, nil, ":0", WithAuthMiddleware(methodRuleMiddleware("/acme.v1.Widgets/Get")),
		WithServiceModules([]apimodule.ServiceModule{mod}))

	res := callToolWithContext(authmw.WithSOFactor(ctx, factor), t, srv, "mod_tool")
	if !res.IsError || !strings.Contains(resultText(t, res), "/acme.v1.Widgets/Get") {
		t.Fatalf("tools/call = %+v, want the method-rule refusal", res)
	}
	if buf, err := factor.PIN.Open(ctx); err == nil {
		buf.Destroy()
		t.Fatal("the SO PIN is still live after the refused call")
	}
}

// TestNewServer_MethodRuleRefusalPrecedesAwaitingAdminGate: while the node is
// awaiting its admin credential, a tool outside that gate's allowlist on a
// server refused for a method rule gets the permanent method-rule refusal, not
// the gate's retryable unavailable, through MCPServer as through the listener
// (#2636).
func TestNewServer_MethodRuleRefusalPrecedesAwaitingAdminGate(t *testing.T) {
	const method = "/acme.v1.Widgets/Get"
	mod := &erroringToolModule{errs: map[string]error{"mod_tool": errors.New("the tool handler ran")}}
	srv := NewServer(nil, nil, ":0", WithAuthMiddleware(methodRuleMiddleware(method)),
		WithAwaitingAdminCredentialProbe(methodRuleAwaitingProbe{}),
		WithServiceModules([]apimodule.ServiceModule{mod}))

	res := callToolThroughServer(t, srv, "mod_tool")
	text := resultText(t, res)
	want := (&ratelimit.UnenforcedMethodRuleError{Method: method, Transport: string(authmw.TransportMCP)}).Error()
	if !res.IsError || !strings.Contains(text, want) {
		t.Fatalf("tools/call while awaiting the admin credential = %q, want the refusal %q", text, want)
	}
	if strings.Contains(text, sealedwindow.AwaitingAdminCredentialClosedMessage) {
		t.Fatalf("tools/call answered the awaiting-admin gate's retryable refusal: %q", text)
	}
}
