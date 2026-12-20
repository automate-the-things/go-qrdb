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
	"net/http"
	"net/http/httptest"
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
)

const widgetsNotification = "notifications/acme.widgets"

// notificationModule registers a notification handler by hand through
// RegisterMCP, counting every run of it.
type notificationModule struct {
	apimodule.BaseModule
	ran atomic.Int32
}

func (m *notificationModule) Name() string { return "notification-module" }

func (m *notificationModule) RegisterMCP(s *mcpserver.MCPServer) {
	s.AddNotificationHandler(widgetsNotification, func(context.Context, mcpgo.JSONRPCNotification) {
		m.ran.Add(1)
	})
}

// notifyThroughServer sends the module's notification through the mcp-go
// server MCPServer returns, as an embedder mounting it would.
func notifyThroughServer(t *testing.T, s *Server) {
	t.Helper()
	msg, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "method": widgetsNotification, "params": map[string]any{}})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if reply := s.MCPServer().HandleMessage(context.Background(), msg); reply != nil {
		t.Fatalf("a notification was answered: %+v", reply)
	}
}

// TestNewServer_MethodRuleRefusesModuleNotifications: mcp-go dispatches a
// notification before any request hook, so a server refused for a method rule
// must not hand one to the handler a module registered. The handler runs on a
// server with no method rule, so the test can fail; it stays at zero on a
// server built with a method rule, and a request on the refused server -- an unknown tool
// among them -- still gets the refusal (#2636).
func TestNewServer_MethodRuleRefusesModuleNotifications(t *testing.T) {
	const method = "/acme.v1.Widgets/Get"
	plainMW := func() *authmw.AuthMiddleware {
		return authmw.New(&auth.NoopAuthorizer{}, authmw.WithRateLimitPolicies(ratelimit.NewRegistry()))
	}

	served := &notificationModule{}
	plain := NewServer(nil, nil, ":0", WithAuthMiddleware(plainMW()),
		WithServiceModules([]apimodule.ServiceModule{served}))
	notifyThroughServer(t, plain)
	if got := served.ran.Load(); got != 1 {
		t.Fatalf("the module notification handler ran %d times on a server with no method rule, want 1", got)
	}

	want := (&ratelimit.UnenforcedMethodRuleError{Method: method, Transport: string(authmw.TransportMCP)}).Error()
	refused := &notificationModule{}
	srv := NewServer(nil, nil, ":0", WithAuthMiddleware(methodRuleMiddleware(method)),
		WithServiceModules([]apimodule.ServiceModule{refused}))
	notifyThroughServer(t, srv)
	if got := refused.ran.Load(); got != 0 {
		t.Fatalf("the module notification handler ran %d times on a server refused for a method rule", got)
	}
	for _, tool := range []string{"qrdb_health", "no_such_tool"} {
		if msg := toolCallRefusal(context.Background(), t, srv, tool, nil); !strings.Contains(msg, want) {
			t.Fatalf("tools/call %s on the refused server = error %q, want the refusal %q", tool, msg, want)
		}
	}

}

// mustPanic runs f and fails the test unless f panics.
func mustPanic(t *testing.T, what string, f func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatalf("%s did not panic", what)
		}
	}()
	f()
}

// TestMCPServer_RetainedHandleIsNeverRefusedLater: a handle MCPServer returns
// while the server is allowed dispatches a module notification before any
// check, so nothing may make the server refused afterwards. A method rule
// installed on its middleware, and a ruled middleware applied to the built
// server, both panic; the handle obtained before them still dispatches as it
// did, and the server stays allowed (#2636).
func TestMCPServer_RetainedHandleIsNeverRefusedLater(t *testing.T) {
	const method = "/acme.v1.Widgets/Get"
	mw := authmw.New(&auth.NoopAuthorizer{}, authmw.WithRateLimitPolicies(ratelimit.NewRegistry()))
	mod := &notificationModule{}
	srv := NewServer(nil, nil, ":0", WithAuthMiddleware(mw),
		WithServiceModules([]apimodule.ServiceModule{mod}))
	handle := srv.MCPServer()

	ruled := ratelimit.NewRegistry()
	ruled.RegisterMethod(method, ratelimit.Policy{RatePerSecond: 1, Burst: 1})
	mustPanic(t, "installing a method rule on a checked middleware", func() {
		authmw.WithRateLimitPolicies(ruled)(mw)
	})
	mustPanic(t, "WithAuthMiddleware on a built server", func() {
		WithAuthMiddleware(methodRuleMiddleware(method))(srv)
	})

	msg, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "method": widgetsNotification, "params": map[string]any{}})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	_ = handle.HandleMessage(context.Background(), msg)
	if got := mod.ran.Load(); got != 1 {
		t.Fatalf("the retained handle ran the module notification handler %d times, want 1", got)
	}
	if err := srv.methodRuleVerdict(); err != nil {
		t.Fatalf("the server became refused after the refused changes: %v", err)
	}
	if srv.MCPServer() != handle {
		t.Fatal("MCPServer no longer returns the server's own mcp-go server")
	}
}

// TestMCPServer_RefusedHandleKeepsWhatAnEmbedderAddsToItself: while refused,
// MCPServer hands out a fresh refusing server on each call, never the one the
// listener dispatches to. A notification handler an embedder adds to one
// handle is not run through a later handle nor through the HTTP endpoint
// (#2636).
func TestMCPServer_RefusedHandleKeepsWhatAnEmbedderAddsToItself(t *testing.T) {
	const method = "/acme.v1.Widgets/Get"
	srv := NewServer(nil, nil, ":0", WithAuthMiddleware(methodRuleMiddleware(method)))
	var ran atomic.Int32
	first := srv.MCPServer()
	first.AddNotificationHandler(widgetsNotification, func(context.Context, mcpgo.JSONRPCNotification) {
		ran.Add(1)
	})
	if srv.MCPServer() == first {
		t.Fatal("MCPServer returned the same refusing server twice")
	}
	notifyThroughServer(t, srv)

	body := `{"jsonrpc":"2.0","method":"` + widgetsNotification + `","params":{}}`
	req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	srv.endpoint().ServeHTTP(httptest.NewRecorder(), req)

	if got := ran.Load(); got != 0 {
		t.Fatalf("a notification handler an embedder added to one refused handle ran %d times through another handle or the endpoint", got)
	}
}

// TestEndpoint_SealedWindowRequestHonoursTheParentMethodRule: the sealed path
// is a server of its own with no auth middleware. While the parent is
// refused for a method rule, a sealed-window request through the HTTP
// endpoint must be refused too, before the unseal reaches the barrier; on an
// allowed parent the same request reaches it, so the test can fail (#2636).
func TestEndpoint_SealedWindowRequestHonoursTheParentMethodRule(t *testing.T) {
	const method = "/acme.v1.Widgets/Get"
	const unsealBody = `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"qrdb_barrier_unseal","arguments":{"secret":"s3cret"}}}`
	unseal := func(t *testing.T, policies *ratelimit.Registry) (*mcpDispatchBarrier, int, string) {
		barrier := &mcpDispatchBarrier{}
		srv := NewServer(newMockKVService(), newMockAdminService(), "127.0.0.1:0",
			WithAuthMiddleware(authmw.New(denyAllAuthorizer{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)),
				authmw.WithAuthenticator(&mcpDispatchAuthenticator{}), authmw.WithRateLimitPolicies(policies))),
			WithBarrierService(barrier),
			WithSealedWindowProbe(&fakeMCPSealedProbe{sealed: true}),
			WithSealedWindowDispatch(&fakeMCPSealedProbe{sealed: true}))
		h := srv.endpoint()
		var session string
		_, _ = postMCP(t, h, &session, initializeBody)
		status, body := postMCP(t, h, &session, unsealBody)
		return barrier, status, body
	}

	allowed, status, body := unseal(t, ratelimit.NewRegistry())
	if !allowed.served.Load() {
		t.Fatalf("a sealed-window unseal did not reach the barrier on an allowed parent: status %d, body %q", status, body)
	}

	ruled := ratelimit.NewRegistry()
	ruled.RegisterMethod(method, ratelimit.Policy{RatePerSecond: 1, Burst: 1})
	refused, status, body := unseal(t, ruled)
	if refused.served.Load() {
		t.Fatalf("a sealed-window unseal reached the barrier on a parent refused for a method rule: status %d, body %q", status, body)
	}
	if status == http.StatusOK && !strings.Contains(body, `"error":`) && !strings.Contains(body, `"isError":true`) {
		t.Fatalf("a sealed-window unseal on a refused parent succeeded: body %q", body)
	}
}

// TestStart_RetryAfterRefusalNeedsAFreshListener: a Start refused for a
// method rule closes the listener it was handed. Once a rule-free registry
// lifts the refusal, a retry on the same listener -- also when WithListener
// hands that same listener over again -- refuses at once with a *StartError
// wrapping net.ErrClosed instead of returning nil and serving on the closed
// socket; a different listener is served (#2636).
func TestStart_RetryAfterRefusalNeedsAFreshListener(t *testing.T) {
	const method = "/acme.v1.Widgets/Get"
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	mw := methodRuleMiddleware(method)
	srv := NewServer(nil, nil, ln.Addr().String(), WithListener(ln), WithTLS(testTLSConfig(t)),
		WithAuthMiddleware(mw))

	err = srv.Start()
	var ruleErr *ratelimit.UnenforcedMethodRuleError
	if !errors.As(err, &ruleErr) {
		if err == nil {
			srv.Stop()
		}
		t.Fatalf("Start with a method rule = %T(%v), want *ratelimit.UnenforcedMethodRuleError", err, err)
	}

	authmw.WithRateLimitPolicies(ratelimit.NewRegistry())(mw)
	retry := func(what string) {
		t.Helper()
		err := srv.Start()
		var startErr *StartError
		if !errors.As(err, &startErr) || !errors.Is(err, net.ErrClosed) {
			if err == nil {
				srv.Stop()
			}
			t.Fatalf("%s = %T(%v), want a *StartError wrapping net.ErrClosed", what, err, err)
		}
	}
	retry("a retry of Start on the closed listener")
	retry("a second retry of Start on the closed listener")
	WithListener(ln)(srv)
	retry("Start on the closed listener handed over again")

	fresh, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = fresh.Close() })
	WithListener(fresh)(srv)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start on a fresh listener: %v", err)
	}
	t.Cleanup(srv.Stop)
	conn, err := net.DialTimeout("tcp", fresh.Addr().String(), 10*time.Second)
	if err != nil {
		t.Fatalf("dial the server started on the fresh listener: %v", err)
	}
	_ = conn.Close()
}
