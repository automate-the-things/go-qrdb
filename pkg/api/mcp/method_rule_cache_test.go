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

	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

const cachedVerdictMethod = "/acme.v1.Widgets/Get"

// cachedVerdictRefusal is the text of the refusal of a method rule on
// cachedVerdictMethod.
func cachedVerdictRefusal() string {
	return (&ratelimit.UnenforcedMethodRuleError{Method: cachedVerdictMethod, Transport: string(authmw.TransportMCP)}).Error()
}

// loopbackListener is a listener on a free loopback port, closed at the end
// of the test whatever the server did with it.
func loopbackListener(t *testing.T) (net.Listener, string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	return ln, ln.Addr().String()
}

// dispatcherOf is the mcp-go server s's endpoint hands a message to: the
// refusing server while s is refused, its own server otherwise.
func dispatcherOf(s *Server) *mcpserver.MCPServer {
	if s.methodRuleVerdict() != nil {
		return s.refusedSrv
	}
	return s.mcpSrv
}

// dispatchWithContext is dispatchThroughServer with the request context ctx.
func dispatchWithContext(ctx context.Context, t *testing.T, s *Server, method string, params map[string]any) string {
	t.Helper()
	msg, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	raw, err := json.Marshal(dispatcherOf(s).HandleMessage(ctx, msg))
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

// soPINLive reports whether factor's sealed PIN is still alive, that is, not
// destroyed. It asks the secret itself: a failed Open is no proof of
// destruction, since Open can fail on a PIN that is still live (#2636).
func soPINLive(factor authmw.SOFactor) bool {
	return factor.PIN.IsAlive()
}

// soPINOpens reports whether factor's sealed PIN can be opened now, as an
// SOGate.Enforce in a handler would open it.
func soPINOpens(factor authmw.SOFactor) bool {
	buf, err := factor.PIN.Open(context.Background())
	if err != nil {
		return false
	}
	buf.Destroy()
	return true
}

// toolCallRefusal sends one tools/call of tool through MCPServer with ctx and
// returns the JSON-RPC error message it was answered with; it fails the test
// when the call was answered with a result.
func toolCallRefusal(ctx context.Context, t *testing.T, s *Server, tool string, args map[string]any) string {
	t.Helper()
	if args == nil {
		args = map[string]any{}
	}
	msg := dispatchWithContext(ctx, t, s, "tools/call", map[string]any{"name": tool, "arguments": args})
	if msg == "" {
		t.Fatalf("tools/call %s was answered with a result, want a refusal", tool)
	}
	return msg
}

// boundSOFactor is a factor carrying a sealed SO PIN, destroyed at the end of
// the test.
func boundSOFactor(t *testing.T) authmw.SOFactor {
	t.Helper()
	factor := authmw.NewSOFactor(context.Background(), []byte("so-pin-123456"), true, "127.0.0.1:1")
	if factor.PIN == nil {
		t.Fatal("the SO factor sealed no PIN")
	}
	t.Cleanup(factor.Destroy)
	return factor
}

// TestMethodRuleVerdict_RefusesAMethodRuleAppliedToItsMiddlewareAfterNewServer:
// NewServer marks its middleware checked, so a registry carrying a method rule
// that WithRateLimitPolicies would install afterwards panics instead of
// turning an allowed server -- and every MCPServer handle already out --
// refused after the fact. The server keeps serving as it was built: a tool
// call through MCPServer is dispatched and Start binds (#2636).
func TestMethodRuleVerdict_RefusesAMethodRuleAppliedToItsMiddlewareAfterNewServer(t *testing.T) {
	ln, addr := loopbackListener(t)
	mw := authmw.New(&auth.NoopAuthorizer{}, authmw.WithRateLimitPolicies(ratelimit.NewRegistry()))
	mod := &resourcePromptModule{}
	srv := NewServer(nil, nil, addr, WithListener(ln), WithTLS(testTLSConfig(t)),
		WithAuthMiddleware(mw), WithServiceModules([]apimodule.ServiceModule{mod}))
	policies := ratelimit.NewRegistry()
	policies.RegisterMethod(cachedVerdictMethod, ratelimit.Policy{RatePerSecond: 1, Burst: 1})
	mustPanic(t, "a method rule applied to the middleware after NewServer", func() {
		authmw.WithRateLimitPolicies(policies)(mw)
	})

	if msg := dispatchThroughServer(t, srv, "resources/read", map[string]any{"uri": "acme://widgets"}); msg != "" || mod.ran.Load() != 1 {
		t.Fatalf("resources/read through MCPServer = error %q, handler runs %d; want it served once", msg, mod.ran.Load())
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("Start after the refused method rule: %v", err)
	}
	t.Cleanup(srv.Stop)
}

// TestMethodRuleVerdict_LiftsARefusalARuleFreeConfigReplaces: NewServer's
// refusal of a method rule answers only for the registry it was computed for.
// Replaced before Start by a rule-free registry on the same middleware, the
// server serves: Start binds and a request through MCPServer is dispatched
// (#2636). A replaced middleware is refused instead
// (TestReplacedMiddleware_RefusesATenantScopedToolCall).
func TestMethodRuleVerdict_LiftsARefusalARuleFreeConfigReplaces(t *testing.T) {
	cases := []struct {
		name    string
		replace func(srv *Server, mw *authmw.AuthMiddleware)
	}{
		{"policies", func(_ *Server, mw *authmw.AuthMiddleware) {
			authmw.WithRateLimitPolicies(ratelimit.NewRegistry())(mw)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ln, addr := loopbackListener(t)
			mw := methodRuleMiddleware(cachedVerdictMethod)
			mod := &resourcePromptModule{}
			srv := NewServer(nil, nil, addr, WithListener(ln), WithTLS(testTLSConfig(t)),
				WithAuthMiddleware(mw), WithServiceModules([]apimodule.ServiceModule{mod}))
			tc.replace(srv, mw)
			replacement := mw.RateLimitPolicies()
			for range 2 {
				if err := srv.methodRuleVerdict(); err != nil {
					t.Fatalf("verdict after a rule-free registry replaced the rule = %v, want none", err)
				}
			}
			if srv.methodRuleLimits != replacement {
				t.Fatal("the verdict for the replacement registry is not cached")
			}
			mustPanic(t, "a rule registered on the replacement registry the verdict cached", func() {
				replacement.RegisterMethod(cachedVerdictMethod, ratelimit.Policy{RatePerSecond: 1, Burst: 1})
			})

			if msg := dispatchThroughServer(t, srv, "resources/read", map[string]any{"uri": "acme://widgets"}); msg != "" {
				t.Fatalf("resources/read after the rule was replaced = error %q, want it served", msg)
			}
			if got := mod.ran.Load(); got != 1 {
				t.Fatalf("the module's resource handler ran %d times, want 1", got)
			}
			if err := srv.Start(); err != nil {
				t.Fatalf("Start after the rule was replaced: %v", err)
			}
			t.Cleanup(srv.Stop)
			conn, err := net.DialTimeout("tcp", srv.Addr(), 10*time.Second)
			if err != nil {
				t.Fatalf("dial the started server: %v", err)
			}
			_ = conn.Close()
		})
	}
}

// TestMethodRuleRefusal_WipesTheSOFactorOfANonToolRequest: a resource read or
// a prompt the request hook refuses for a method rule -- before any tool
// middleware could wipe it -- destroys the SO PIN bound for the request, through
// MCPServer as an embedder serves it (#2636).
func TestMethodRuleRefusal_WipesTheSOFactorOfANonToolRequest(t *testing.T) {
	requests := []struct {
		method string
		params map[string]any
	}{
		{"resources/read", map[string]any{"uri": "acme://widgets"}},
		{"prompts/get", map[string]any{"name": "widgets"}},
	}
	for _, req := range requests {
		t.Run(req.method, func(t *testing.T) {
			mod := &resourcePromptModule{}
			srv := NewServer(nil, nil, ":0", WithAuthMiddleware(methodRuleMiddleware(cachedVerdictMethod)),
				WithServiceModules([]apimodule.ServiceModule{mod}))
			factor := boundSOFactor(t)

			msg := dispatchWithContext(authmw.WithSOFactor(context.Background(), factor), t, srv, req.method, req.params)
			if !strings.Contains(msg, cachedVerdictRefusal()) {
				t.Fatalf("%s = error %q, want the refusal %q", req.method, msg, cachedVerdictRefusal())
			}
			if soPINLive(factor) {
				t.Fatalf("the SO PIN is still live after the refused %s", req.method)
			}
		})
	}
}

// TestNonToolRequest_WipesTheSOFactor: a request that is not a tools/call
// never reads the SO factor, so the request hook wipes it whether or not the
// request is served (#2636).
func TestNonToolRequest_WipesTheSOFactor(t *testing.T) {
	mod := &resourcePromptModule{}
	srv := NewServer(nil, nil, ":0",
		WithAuthMiddleware(authmw.New(&auth.NoopAuthorizer{}, authmw.WithRateLimitPolicies(ratelimit.NewRegistry()))),
		WithServiceModules([]apimodule.ServiceModule{mod}))
	factor := boundSOFactor(t)

	if msg := dispatchWithContext(authmw.WithSOFactor(context.Background(), factor), t, srv, "prompts/get", map[string]any{"name": "widgets"}); msg != "" {
		t.Fatalf("prompts/get = error %q, want it served", msg)
	}
	if soPINLive(factor) {
		t.Fatal("the SO PIN is still live after a served prompts/get")
	}
}

// TestRefusedToolCall_WipesTheSOFactor: a tools/call mcp-go refuses before the
// tool middlewares run -- here an unknown tool -- destroys the SO PIN bound
// for the request (#2636).
func TestRefusedToolCall_WipesTheSOFactor(t *testing.T) {
	srv := NewServer(nil, nil, ":0",
		WithAuthMiddleware(authmw.New(&auth.NoopAuthorizer{}, authmw.WithRateLimitPolicies(ratelimit.NewRegistry()))))
	factor := boundSOFactor(t)

	msg := dispatchWithContext(authmw.WithSOFactor(context.Background(), factor), t, srv, "tools/call",
		map[string]any{"name": "no_such_tool", "arguments": map[string]any{}})
	if msg == "" {
		t.Fatal("tools/call of an unknown tool was answered with a result")
	}
	if soPINLive(factor) {
		t.Fatal("the SO PIN is still live after mcp-go refused the tools/call")
	}
}

// deleteCountingTenants is a tenant service counting DeleteTenant calls.
type deleteCountingTenants struct {
	tenant.TenantServicer
	deleted atomic.Int32
}

func (d *deleteCountingTenants) DeleteTenant(ctx context.Context, tenantID string) error {
	d.deleted.Add(1)
	return d.TenantServicer.DeleteTenant(ctx, tenantID)
}

// TestReplacedMiddleware_RefusesATenantScopedToolCall: NewServer hands the
// middleware it was built with to the tenant tools, which authorize a call's
// target through it. A middleware WithAuthMiddleware would apply after
// NewServer -- here a rule-free one replacing a refused one -- would authorize
// the caller through the replacement and the target through the original, so
// it panics and the server keeps the verdict it was built with:
// qrdb_tenant_delete through MCPServer never reaches the tenant service, and
// Start refuses and releases its listener. A Server NewServer never built is
// refused for its middleware (#2636).
func TestReplacedMiddleware_RefusesATenantScopedToolCall(t *testing.T) {
	ln, addr := loopbackListener(t)
	tenants := &deleteCountingTenants{TenantServicer: authtest.NewTenants(t, "acme")}
	srv := NewServer(nil, nil, addr, WithListener(ln), WithTLS(testTLSConfig(t)),
		WithAuthMiddleware(methodRuleMiddleware(cachedVerdictMethod)), WithTenantService(tenants))
	ruleFree := authmw.New(&auth.NoopAuthorizer{}, authmw.WithRateLimitPolicies(ratelimit.NewRegistry()))
	mustPanic(t, "WithAuthMiddleware on a built server", func() { WithAuthMiddleware(ruleFree)(srv) })

	ctx := auth.WithIdentity(context.Background(), authtest.AdminIdentity("acme", "acme-admin"))
	if msg := toolCallRefusal(ctx, t, srv, "qrdb_tenant_delete", map[string]any{"id": "acme"}); !strings.Contains(msg, cachedVerdictRefusal()) {
		t.Fatalf("qrdb_tenant_delete after the refused replacement = error %q, want the refusal %q", msg, cachedVerdictRefusal())
	}
	if got := tenants.deleted.Load(); got != 0 {
		t.Fatalf("the tenant service deleted %d tenants after the refused replacement, want 0", got)
	}
	err := srv.Start()
	if err == nil {
		srv.Stop()
		t.Fatal("Start served a server refused for a method rule")
	}
	if !errors.As(err, new(*ratelimit.UnenforcedMethodRuleError)) {
		t.Fatalf("Start = %T(%v), want *ratelimit.UnenforcedMethodRuleError", err, err)
	}
	again, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("listener not released after the refusal: %v", err)
	}
	_ = again.Close()

	unbuilt := &Server{}
	WithAuthMiddleware(ruleFree)(unbuilt)
	if !errors.As(unbuilt.methodRuleVerdict(), new(replacedMiddlewareError)) {
		t.Fatalf("verdict of a Server NewServer never built = %v, want replacedMiddlewareError", unbuilt.methodRuleVerdict())
	}
}

// soFactorProbeModule registers a resource and a prompt whose handlers record
// whether factor's SO PIN opens while they run.
type soFactorProbeModule struct {
	apimodule.BaseModule
	factor authmw.SOFactor
	opened []bool
}

func (m *soFactorProbeModule) Name() string { return "so-factor-probe-module" }

func (m *soFactorProbeModule) RegisterMCP(s *mcpserver.MCPServer) {
	s.AddResource(mcpgo.NewResource("acme://widgets", "widgets"), func(context.Context, mcpgo.ReadResourceRequest) ([]mcpgo.ResourceContents, error) {
		m.opened = append(m.opened, soPINOpens(m.factor))
		return []mcpgo.ResourceContents{mcpgo.TextResourceContents{URI: "acme://widgets", Text: "w"}}, nil
	})
	s.AddPrompt(mcpgo.NewPrompt("widgets"), func(context.Context, mcpgo.GetPromptRequest) (*mcpgo.GetPromptResult, error) {
		m.opened = append(m.opened, soPINOpens(m.factor))
		return &mcpgo.GetPromptResult{}, nil
	})
}

// TestAdmittedNonToolRequest_KeepsTheSOFactorForItsHandler: a resource read or
// a prompt the request hook admits reaches its handler with the SO PIN bound
// for it still usable -- the handler may call SOGate.Enforce -- and has it
// destroyed once the handler has returned (#2636).
func TestAdmittedNonToolRequest_KeepsTheSOFactorForItsHandler(t *testing.T) {
	requests := []struct {
		method string
		params map[string]any
	}{
		{"resources/read", map[string]any{"uri": "acme://widgets"}},
		{"prompts/get", map[string]any{"name": "widgets"}},
	}
	for _, req := range requests {
		t.Run(req.method, func(t *testing.T) {
			factor := boundSOFactor(t)
			mod := &soFactorProbeModule{factor: factor}
			srv := NewServer(nil, nil, ":0",
				WithAuthMiddleware(authmw.New(&auth.NoopAuthorizer{}, authmw.WithRateLimitPolicies(ratelimit.NewRegistry()))),
				WithServiceModules([]apimodule.ServiceModule{mod}))

			if msg := dispatchWithContext(authmw.WithSOFactor(context.Background(), factor), t, srv, req.method, req.params); msg != "" {
				t.Fatalf("%s = error %q, want it served", req.method, msg)
			}
			if len(mod.opened) != 1 || !mod.opened[0] {
				t.Fatalf("the SO PIN opened in the %s handler: %v, want [true]", req.method, mod.opened)
			}
			if soPINLive(factor) {
				t.Fatalf("the SO PIN is still live after the served %s returned", req.method)
			}
		})
	}
}

// TestMethodRuleRefusal_AnswersRegisteredAndUnknownToolsAlike: on a server
// refused for a method rule, a tools/call naming a registered tool and one
// naming no tool get the same method-rule refusal: the refusal is decided
// before mcp-go looks the tool up, so the answer tells a caller nothing of
// which tools exist. Both destroy the SO PIN bound for the request (#2636).
func TestMethodRuleRefusal_AnswersRegisteredAndUnknownToolsAlike(t *testing.T) {
	mod := &erroringToolModule{errs: map[string]error{"mod_tool": errors.New("the tool handler ran")}}
	srv := NewServer(nil, nil, ":0", WithAuthMiddleware(methodRuleMiddleware(cachedVerdictMethod)),
		WithServiceModules([]apimodule.ServiceModule{mod}))

	answers := map[string]string{}
	for _, tool := range []string{"mod_tool", "no_such_tool"} {
		factor := boundSOFactor(t)
		msg := toolCallRefusal(authmw.WithSOFactor(context.Background(), factor), t, srv, tool, nil)
		if !strings.Contains(msg, cachedVerdictRefusal()) {
			t.Fatalf("tools/call %s on a refused server = error %q, want the refusal %q", tool, msg, cachedVerdictRefusal())
		}
		if soPINLive(factor) {
			t.Fatalf("the SO PIN is still live after the refused tools/call %s", tool)
		}
		answers[tool] = msg
	}
	if answers["mod_tool"] != answers["no_such_tool"] {
		t.Fatalf("a registered and an unknown tool were refused differently: %q vs %q", answers["mod_tool"], answers["no_such_tool"])
	}
}
