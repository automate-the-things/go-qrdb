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
	"sync"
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

// notifyThroughServer sends the module's notification to the mcp-go server
// the endpoint of s dispatches to.
func notifyThroughServer(t *testing.T, s *Server) {
	t.Helper()
	msg, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "method": widgetsNotification, "params": map[string]any{}})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if reply := dispatcherOf(s).HandleMessage(context.Background(), msg); reply != nil {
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
// did, and the server stays allowed. Reapplying the middleware the server
// already has -- nil on a server built without one -- is a no-op (#2636).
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
	WithAuthMiddleware(mw)(srv)
	unauthenticated := NewServer(nil, nil, ":0")
	WithAuthMiddleware(nil)(unauthenticated)
	if unauthenticated.authMW != nil {
		t.Fatal("reapplying a nil middleware installed one")
	}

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

// bearerMiddleware is a middleware that authenticates the bearer token
// "Bearer good" and carries policies.
func bearerMiddleware(t *testing.T, policies *ratelimit.Registry) *authmw.AuthMiddleware {
	t.Helper()
	return authmw.New(&auth.NoopAuthorizer{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)),
		authmw.WithAuthenticator(&bearerStubAuthenticator{token: "Bearer good"}),
		authmw.WithRateLimitPolicies(policies))
}

// postAuthenticated posts body to h with the bearer token bearerMiddleware
// accepts, carrying *session and keeping the session id the server assigns.
func postAuthenticated(t *testing.T, h http.Handler, session *string, body string) int {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("Authorization", "Bearer good")
	if *session != "" {
		req.Header.Set("Mcp-Session-Id", *session)
	}
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if id := rr.Header().Get("Mcp-Session-Id"); id != "" {
		*session = id
	}
	return rr.Code
}

const widgetsNotificationBody = `{"jsonrpc":"2.0","method":"` + widgetsNotification + `","params":{}}`

// notifyThroughEndpoint opens a session on h and sends the module's
// notification through it, both as an authenticated caller; it fails the
// test unless authentication let both through.
func notifyThroughEndpoint(t *testing.T, h http.Handler) {
	t.Helper()
	var session string
	if status := postAuthenticated(t, h, &session, initializeBody); status == http.StatusUnauthorized {
		t.Fatal("an authenticated initialize was refused by authentication")
	}
	if status := postAuthenticated(t, h, &session, widgetsNotificationBody); status == http.StatusUnauthorized {
		t.Fatal("an authenticated notification was refused by authentication")
	}
}

// TestEndpoint_AuthenticatedNotificationReachesOnlyTheAllowedServer: an
// authenticated notification posted to the HTTP endpoint gets past
// authentication on both servers. On a server with no method rule it runs the
// handler a module registered, so the test can fail; on a server refused for
// a method rule the handler's count stays at zero (#2636).
func TestEndpoint_AuthenticatedNotificationReachesOnlyTheAllowedServer(t *testing.T) {
	const method = "/acme.v1.Widgets/Get"
	served := &notificationModule{}
	plain := NewServer(nil, nil, ":0", WithAuthMiddleware(bearerMiddleware(t, ratelimit.NewRegistry())),
		WithServiceModules([]apimodule.ServiceModule{served}))
	notifyThroughEndpoint(t, plain.endpoint())
	if got := served.ran.Load(); got != 1 {
		t.Fatalf("an authenticated notification ran the module handler %d times on a server with no method rule, want 1", got)
	}

	ruled := ratelimit.NewRegistry()
	ruled.RegisterMethod(method, ratelimit.Policy{RatePerSecond: 1, Burst: 1})
	refused := &notificationModule{}
	srv := NewServer(nil, nil, ":0", WithAuthMiddleware(bearerMiddleware(t, ruled)),
		WithServiceModules([]apimodule.ServiceModule{refused}))
	notifyThroughEndpoint(t, srv.endpoint())
	if got := refused.ran.Load(); got != 0 {
		t.Fatalf("an authenticated notification ran the module handler %d times on a server refused for a method rule", got)
	}
}

// TestMCPServer_RefusedServerHandsOutNoHandle: mcp-go dispatches a
// notification before any check, so a refused server hands out no mcp-go
// server an embedder could add a handler to and mount: MCPServer is nil. The
// endpoint, the handle the listener actually mounts, refuses the module's
// notification before a rule-free registry replaces the ruled one and serves
// it after; MCPServer is then the server's own mcp-go server, whose tool
// calls still go through the parent's authorization (#2636).
func TestMCPServer_RefusedServerHandsOutNoHandle(t *testing.T) {
	const method = "/acme.v1.Widgets/Get"
	ruled := ratelimit.NewRegistry()
	ruled.RegisterMethod(method, ratelimit.Policy{RatePerSecond: 1, Burst: 1})
	mw := bearerMiddleware(t, ruled)
	mod := &notificationModule{}
	srv := NewServer(nil, nil, ":0", WithAuthMiddleware(mw),
		WithServiceModules([]apimodule.ServiceModule{mod}))
	mounted := srv.endpoint()

	if h := srv.MCPServer(); h != nil {
		t.Fatal("MCPServer handed out an mcp-go server while the server is refused")
	}
	notifyThroughEndpoint(t, mounted)
	if got := mod.ran.Load(); got != 0 {
		t.Fatalf("the mounted endpoint ran the module notification handler %d times while refused", got)
	}

	authmw.WithRateLimitPolicies(ratelimit.NewRegistry())(mw)
	notifyThroughEndpoint(t, mounted)
	if got := mod.ran.Load(); got != 1 {
		t.Fatalf("the mounted endpoint ran the module notification handler %d times after the refusal lifted, want 1", got)
	}
	handle := srv.MCPServer()
	if handle == nil || handle != srv.mcpSrv {
		t.Fatal("MCPServer is not the server's own mcp-go server after the refusal lifted")
	}
	refusal := (&ratelimit.UnenforcedMethodRuleError{Method: method, Transport: string(authmw.TransportMCP)}).Error()
	msg := toolCallRefusal(context.Background(), t, srv, "qrdb_health", nil)
	if msg == "" || strings.Contains(msg, refusal) {
		t.Fatalf("an unauthenticated tools/call through the lifted handle = error %q, want an authorization refusal", msg)
	}
}

// TestNewServer_PolicyReplacementRacesWithConstruction: rule-free registries
// replace a ruled one on the middleware while NewServer builds a server on it
// and requests read its verdict. Replacement is synchronized with the check
// and the mark (the race detector fails the test otherwise), and once the
// last rule-free registry is in place the server is allowed, its verdict
// computed from that registry rather than from the ruled one it was built on
// (#2636).
func TestNewServer_PolicyReplacementRacesWithConstruction(t *testing.T) {
	const method = "/acme.v1.Widgets/Get"
	mw := methodRuleMiddleware(method)
	built := make(chan *Server, 1)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for range 32 {
			authmw.WithRateLimitPolicies(ratelimit.NewRegistry())(mw)
		}
	}()
	go func() {
		defer wg.Done()
		srv := NewServer(nil, nil, ":0", WithAuthMiddleware(mw))
		for range 32 {
			_ = srv.methodRuleVerdict()
			_ = srv.MCPServer()
		}
		built <- srv
	}()
	wg.Wait()
	srv := <-built
	if err := srv.methodRuleVerdict(); err != nil {
		t.Fatalf("the server is refused after a rule-free registry replaced the ruled one: %v", err)
	}
	if srv.MCPServer() == nil {
		t.Fatal("MCPServer is nil after a rule-free registry replaced the ruled one")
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

// funcWrappedListener wraps a listener in a value type holding a func, so two
// copies of it cannot be compared with ==.
type funcWrappedListener struct {
	net.Listener
	onAccept func()
}

// TestStart_RetryAfterRefusalNeedsAFreshListener: a Start refused for a
// method rule closes the listener it was handed. Once a rule-free registry
// lifts the refusal, a retry on the same listener -- also when WithListener
// hands that same listener over again, bare or inside a wrapper -- refuses at once with a *StartError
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
	WithListener(funcWrappedListener{Listener: ln, onAccept: func() {}})(srv)
	retry("Start on the closed listener inside a non-comparable wrapper")
	WithListener(&funcWrappedListener{Listener: ln})(srv)
	retry("Start on the closed listener inside a pointer wrapper")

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

// TestStart_EveryRefusedListenerStaysRefused: a server refused at Start on
// listener A and then on listener B remembers both as closed. Once a
// rule-free registry lifts the refusal, a retry handed A again refuses with a
// *StartError wrapping net.ErrClosed, and so does one handed B; a fresh
// listener is served, so the check can fail (#2636).
func TestStart_EveryRefusedListenerStaysRefused(t *testing.T) {
	const method = "/acme.v1.Widgets/Get"
	listen := func() net.Listener {
		t.Helper()
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		t.Cleanup(func() { _ = ln.Close() })
		return ln
	}
	lnA, lnB := listen(), listen()
	mw := methodRuleMiddleware(method)
	srv := NewServer(nil, nil, lnA.Addr().String(), WithListener(lnA), WithTLS(testTLSConfig(t)),
		WithAuthMiddleware(mw))
	for _, ln := range []net.Listener{lnA, lnB} {
		WithListener(ln)(srv)
		err := srv.Start()
		var ruleErr *ratelimit.UnenforcedMethodRuleError
		if !errors.As(err, &ruleErr) {
			if err == nil {
				srv.Stop()
			}
			t.Fatalf("Start on %s with a method rule = %T(%v), want *ratelimit.UnenforcedMethodRuleError", ln.Addr(), err, err)
		}
	}

	authmw.WithRateLimitPolicies(ratelimit.NewRegistry())(mw)
	for _, c := range []struct {
		name string
		ln   net.Listener
	}{{"A, refused first", lnA}, {"B, refused second", lnB}} {
		WithListener(c.ln)(srv)
		err := srv.Start()
		var startErr *StartError
		if !errors.As(err, &startErr) || !errors.Is(err, net.ErrClosed) {
			if err == nil {
				srv.Stop()
			}
			t.Fatalf("a retry of Start on listener %s = %T(%v), want a *StartError wrapping net.ErrClosed", c.name, err, err)
		}
	}

	fresh := listen()
	WithListener(fresh)(srv)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start on a fresh listener: %v", err)
	}
	t.Cleanup(srv.Stop)
}
