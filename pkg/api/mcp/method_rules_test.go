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

	mcpgo "github.com/mark3labs/mcp-go/mcp"
	mcpserver "github.com/mark3labs/mcp-go/server"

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
