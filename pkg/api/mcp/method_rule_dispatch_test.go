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
// server built with a method rule and on one whose middleware was replaced
// after NewServer, and a request on the refused server -- an unknown tool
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

	replaced := &notificationModule{}
	late := NewServer(nil, nil, ":0", WithAuthMiddleware(plainMW()),
		WithServiceModules([]apimodule.ServiceModule{replaced}))
	WithAuthMiddleware(methodRuleMiddleware(method))(late)
	notifyThroughServer(t, late)
	if got := replaced.ran.Load(); got != 0 {
		t.Fatalf("the module notification handler ran %d times on a server whose middleware was replaced with a method rule", got)
	}
}

// TestStart_RetryAfterRefusalNeedsAFreshListener: a Start refused for a
// middleware replaced after NewServer closes the listener it was handed. A
// retry on the same server once the original middleware is back refuses at
// once with *PreboundListenerClosedError instead of returning nil and
// serving on the closed socket, and keeps refusing until WithListener hands
// over a fresh listener, on which Start serves (#2636).
func TestStart_RetryAfterRefusalNeedsAFreshListener(t *testing.T) {
	const method = "/acme.v1.Widgets/Get"
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	original := authmw.New(&auth.NoopAuthorizer{}, authmw.WithRateLimitPolicies(ratelimit.NewRegistry()))
	srv := NewServer(nil, nil, ln.Addr().String(), WithListener(ln), WithTLS(testTLSConfig(t)),
		WithAuthMiddleware(original))
	WithAuthMiddleware(methodRuleMiddleware(method))(srv)

	err = srv.Start()
	var ruleErr *ratelimit.UnenforcedMethodRuleError
	if !errors.As(err, &ruleErr) {
		if err == nil {
			srv.Stop()
		}
		t.Fatalf("Start with the replaced middleware = %T(%v), want *ratelimit.UnenforcedMethodRuleError", err, err)
	}

	WithAuthMiddleware(original)(srv)
	for attempt := 1; attempt <= 2; attempt++ {
		err = srv.Start()
		var closedErr *PreboundListenerClosedError
		if !errors.As(err, &closedErr) {
			if err == nil {
				srv.Stop()
			}
			t.Fatalf("retry %d of Start on the closed listener = %T(%v), want *PreboundListenerClosedError", attempt, err, err)
		}
	}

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
