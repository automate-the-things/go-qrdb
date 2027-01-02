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

package server

import (
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	_ "google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	mcpapi "github.com/jeremyhahn/go-qrdb/pkg/api/mcp"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
	"github.com/jeremyhahn/go-qrdb/pkg/testutil/moduletest"
)

// methodRulePolicy admits one call and does not measurably refill within a
// test.
var methodRulePolicy = ratelimit.Policy{RatePerSecond: 1.0 / 3600, Burst: 1}

// startWithMethodRule starts a REST and gRPC node serving healthModule, with
// one rate-limit rule naming method, and returns the server and Start's error.
func startWithMethodRule(t *testing.T, method string) (*Server, error) {
	t.Helper()
	srv, _, err := startMethodRuleNode(t, testConfig(t, true, true), method, healthModule{})
	return srv, err
}

// startMethodRuleNode starts a node on cfg serving modules, with one
// rate-limit rule naming method, and returns the server, its rule registry
// and Start's error.
func startMethodRuleNode(t *testing.T, cfg *config.Config, method string, modules ...apimodule.ServiceModule) (*Server, *ratelimit.Registry, error) {
	t.Helper()
	policies := ratelimit.NewRegistry()
	policies.RegisterMethod(method, methodRulePolicy)
	limiter := ratelimit.NewTokenBucketLimiter()
	t.Cleanup(func() { _ = limiter.Close() })
	mw := authmw.New(allowAll{}, authmw.WithRateLimiter(limiter), authmw.WithRateLimitPolicies(policies))
	opts := []ServerOption{WithCeremonyCA(testServerCA), WithAuthMiddleware(mw)}
	for _, m := range modules {
		opts = append(opts, WithModule(m))
	}
	srv := New(cfg, newMockKVService(), &mockAdminService{}, opts...)
	err := srv.Start()
	if err == nil {
		t.Cleanup(srv.Stop)
	}
	return srv, policies, err
}

// noListenerConfig is a node configuration with every listener disabled: a
// method rule on a module method is accepted only where no enabled listener
// would ignore it.
func noListenerConfig(t *testing.T) *config.Config {
	t.Helper()
	return testConfigFull(t, protocolFlags{}, "")
}

func requireNoListener(t *testing.T, srv *Server) {
	t.Helper()
	if srv.RESTAddr() != "" || srv.GRPCAddr() != "" {
		t.Fatalf("a listener opened (REST %q, gRPC %q) before the rules were refused", srv.RESTAddr(), srv.GRPCAddr())
	}
}

// TestStart_UnknownMethodRuleRefused: a rule naming a method no module serves
// stops the node before any listener opens, and a rule naming a module's
// method starts a node with no listener that would ignore it.
func TestStart_UnknownMethodRuleRefused(t *testing.T) {
	const unknown = "/acme.widgets.v1.WidgetService/GetWidgt"
	srv, err := startWithMethodRule(t, unknown)
	var e *ratelimit.UnknownMethodError
	if !errors.As(err, &e) || e.Method != unknown {
		t.Fatalf("Start = %T(%v), want *ratelimit.UnknownMethodError naming %s", err, err, unknown)
	}
	requireNoListener(t, srv)

	if _, _, err := startMethodRuleNode(t, noListenerConfig(t), healthpb.Health_Check_FullMethodName, healthModule{}); err != nil {
		t.Fatalf("Start with a rule on the module method %s: %v", healthpb.Health_Check_FullMethodName, err)
	}
}

// withoutMethodRules takes transport out of methodRuleTransports for the rest
// of the test, as a listener whose adapter does not enforce method rules is.
// Its caller must not run in parallel with a test that starts a node.
func withoutMethodRules(t *testing.T, transport authmw.Transport) {
	t.Helper()
	if !methodRuleTransports[transport] {
		t.Fatalf("%s is not among the transports that enforce method rules", transport)
	}
	delete(methodRuleTransports, transport)
	t.Cleanup(func() { methodRuleTransports[transport] = true })
}

// TestStart_MethodRuleRefusedOnListenerThatIgnoresIt: a valid rule on a
// module method stops a node whose enabled listener is not among
// methodRuleTransports, naming that listener, before any listener opens: the
// rule is never accepted and then ignored (#2612). Every listener enforces
// method rules, so each is taken out of the set in turn, and refused both
// alone and beside all the others.
func TestStart_MethodRuleRefusedOnListenerThatIgnoresIt(t *testing.T) {
	all := protocolFlags{rest: true, grpc: true, quic: true, unix: true, mcp: true}
	for _, tc := range []struct {
		transport authmw.Transport
		alone     protocolFlags
	}{
		{authmw.TransportREST, protocolFlags{rest: true}},
		{authmw.TransportGRPC, protocolFlags{grpc: true}},
		{authmw.TransportQUIC, protocolFlags{quic: true}},
		{authmw.TransportUnix, protocolFlags{unix: true}},
		{authmw.TransportMCP, protocolFlags{mcp: true}},
	} {
		for name, flags := range map[string]protocolFlags{"alone": tc.alone, "beside the others": all} {
			t.Run(string(tc.transport)+" "+name, func(t *testing.T) {
				withoutMethodRules(t, tc.transport)
				cfg := testConfigFull(t, flags, filepath.Join(t.TempDir(), "qrdb.sock"))
				srv, _, err := startMethodRuleNode(t, cfg, healthpb.Health_Check_FullMethodName, healthModule{})
				var e *ratelimit.UnenforcedMethodRuleError
				if !errors.As(err, &e) || e.Method != healthpb.Health_Check_FullMethodName || e.Transport != string(tc.transport) {
					t.Fatalf("Start = %T(%v), want *ratelimit.UnenforcedMethodRuleError naming %s on %s", err, err, healthpb.Health_Check_FullMethodName, tc.transport)
				}
				requireNoListener(t, srv)
				if srv.QUICAddr() != "" || srv.UnixAddr() != "" || srv.MCPAddr() != "" {
					t.Fatalf("a listener opened (QUIC %q, Unix %q, MCP %q) before the rules were refused", srv.QUICAddr(), srv.UnixAddr(), srv.MCPAddr())
				}
			})
		}
	}
}

// TestStart_MethodRuleThrottlesRESTListener: a node whose REST listener is
// the only one starts with a rule on a module method, and the second call
// through the real listener is throttled (#2357).
func TestStart_MethodRuleThrottlesRESTListener(t *testing.T) {
	srv, _, err := startMethodRuleNode(t, testConfigFull(t, protocolFlags{rest: true}, ""), healthpb.Health_Check_FullMethodName, healthModule{})
	if err != nil {
		t.Fatalf("Start with a rule the REST listener enforces: %v", err)
	}
	hc := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{
		RootCAs: testServerCAPool(t), ServerName: "localhost", MinVersion: tls.VersionTLS13,
	}}}
	t.Cleanup(hc.CloseIdleConnections)
	check := func() (int, string) {
		t.Helper()
		resp, err := hc.Post("https://"+srv.RESTAddr()+healthpb.Health_Check_FullMethodName, "application/json", strings.NewReader("{}"))
		if err != nil {
			t.Fatalf("POST %s: %v", healthpb.Health_Check_FullMethodName, err)
		}
		if err := resp.Body.Close(); err != nil {
			t.Fatalf("close the response body: %v", err)
		}
		return resp.StatusCode, resp.Header.Get("Retry-After")
	}
	if code, _ := check(); code != http.StatusOK {
		t.Fatalf("first call = %d, want 200", code)
	}
	// methodRulePolicy refills one call an hour, so the wait is an hour less the
	// time since the first call.
	code, retryAfter := check()
	if seconds, err := strconv.Atoi(retryAfter); code != http.StatusTooManyRequests || err != nil || seconds > 3600 || seconds < 3540 {
		t.Fatalf("second call = %d, Retry-After %q, want 429 and about 3600", code, retryAfter)
	}
}

// TestStart_MethodRuleAcceptedOnMCP: the MCP listener admits through
// AuthMiddleware.Admit, so a node serving it starts with a rule on a module
// method.
func TestStart_MethodRuleAcceptedOnMCP(t *testing.T) {
	srv, _, err := startMethodRuleNode(t, testConfigFull(t, protocolFlags{mcp: true}, ""), healthpb.Health_Check_FullMethodName, healthModule{})
	if err != nil {
		t.Fatalf("Start with a rule on the module method %s: %v", healthpb.Health_Check_FullMethodName, err)
	}
	if srv.MCPAddr() == "" {
		t.Fatal("the MCP listener did not open")
	}
}

// publicHealthModule is healthModule with every method declared public, its
// stream included: they carry no permission option, and QUIC registers no module method that is
// neither permission-mapped nor public.
type publicHealthModule struct{ healthModule }

func (publicHealthModule) PublicGRPCMethods() []string {
	return []string{
		healthpb.Health_Check_FullMethodName,
		healthpb.Health_List_FullMethodName,
		healthpb.Health_Watch_FullMethodName,
	}
}

// TestStart_MethodRuleAcceptedOnQUIC: QUIC admits every call through
// AuthMiddleware.Admit, so a node whose only listener is QUIC starts with a
// valid method rule.
func TestStart_MethodRuleAcceptedOnQUIC(t *testing.T) {
	srv, _, err := startMethodRuleNode(t, testConfigFull(t, protocolFlags{quic: true}, ""), healthpb.Health_Check_FullMethodName, publicHealthModule{})
	if err != nil {
		t.Fatalf("Start with a rule on %s and only QUIC enabled: %v", healthpb.Health_Check_FullMethodName, err)
	}
	if srv.QUICAddr() == "" {
		t.Fatal("the QUIC listener did not open")
	}
}

// TestMethodRule_ThrottlesOverListener: a node serving gRPC or Unix accepts a
// rule on a module's method, and the second call through the real listener is
// refused ResourceExhausted while the module's other method is still served.
func TestMethodRule_ThrottlesOverListener(t *testing.T) {
	for _, tc := range []struct {
		name   string
		flags  protocolFlags
		target func(*Server) string
	}{
		{"grpc", protocolFlags{grpc: true}, (*Server).GRPCAddr},
		{"unix", protocolFlags{unix: true}, func(s *Server) string { return "unix:" + s.UnixAddr() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testConfigFull(t, tc.flags, filepath.Join(t.TempDir(), "qrdb.sock"))
			srv, _, err := startMethodRuleNode(t, cfg, healthpb.Health_Check_FullMethodName, healthModule{})
			if err != nil {
				t.Fatalf("Start: %v", err)
			}
			conn, err := grpc.NewClient(tc.target(srv), grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
				RootCAs:    testServerCAPool(t),
				ServerName: "localhost",
				MinVersion: tls.VersionTLS13,
			})))
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			t.Cleanup(func() { _ = conn.Close() })
			client := healthpb.NewHealthClient(conn)

			if _, err := client.Check(t.Context(), &healthpb.HealthCheckRequest{}); err != nil {
				t.Fatalf("first call: %v", err)
			}
			if _, err := client.Check(t.Context(), &healthpb.HealthCheckRequest{}); status.Code(err) != codes.ResourceExhausted {
				t.Fatalf("second call: err = %v, want ResourceExhausted", err)
			}
			if _, err := client.List(t.Context(), &healthpb.HealthListRequest{}); err != nil {
				t.Fatalf("the module's method with no rule: %v", err)
			}
			if tc.name != "grpc" {
				return
			}
			// A public call is throttled by its source address: a second
			// connection has a port of its own and the same bucket.
			again := dialDescriptorNode(t, tc.target(srv), &tls.Config{
				RootCAs:    testServerCAPool(t),
				ServerName: "localhost",
				MinVersion: tls.VersionTLS13,
			})
			if _, err := healthpb.NewHealthClient(again).Check(t.Context(), &healthpb.HealthCheckRequest{}); status.Code(err) != codes.ResourceExhausted {
				t.Fatalf("call on a second connection from the same host: err = %v, want ResourceExhausted", err)
			}
		})
	}
}

// ruledMiddleware is an auth middleware that authenticates a caller by its
// certificate name, grants descriptorReader kv:get, and throttles method to
// one call.
func ruledMiddleware(t *testing.T, method string) *authmw.AuthMiddleware {
	t.Helper()
	limiter := ratelimit.NewTokenBucketLimiter()
	t.Cleanup(func() { _ = limiter.Close() })
	return authmw.New(
		authtest.NewGrantAuthorizer(map[string][]string{descriptorReader: {string(permission.KVGet)}}),
		authmw.WithRoleResolver(authtest.BuiltInRoles(t)),
		authmw.WithAuthenticator(certNameIdentity{}),
		authmw.WithRateLimiter(limiter),
		authmw.WithRateLimitPolicies(methodRules(method)))
}

// methodRules is a registry with a one-call rule on each of methods.
func methodRules(methods ...string) *ratelimit.Registry {
	r := ratelimit.NewRegistry()
	for _, m := range methods {
		r.RegisterMethod(m, methodRulePolicy)
	}
	return r
}

// newRuledNode is a node on cfg that serves the shared test module through
// mw. It is not started.
func newRuledNode(t *testing.T, cfg *config.Config, mw *authmw.AuthMiddleware) *descriptorNode {
	t.Helper()
	serverTLS, clientTLS := selfSignedMTLS(t)
	clientTLS.ServerName = "127.0.0.1"
	module := moduletest.New()
	srv := New(cfg, newMockKVService(), &mockAdminService{},
		WithTLS(serverTLS), WithAuthMiddleware(mw), WithModule(module))
	return &descriptorNode{srv: srv, module: module, reader: clientTLSNamed(t, clientTLS, descriptorReader)}
}

func startRuledNode(t *testing.T, flags protocolFlags, mw *authmw.AuthMiddleware) *descriptorNode {
	t.Helper()
	n := newRuledNode(t, testConfigFull(t, flags, filepath.Join(t.TempDir(), "qrdb.sock")), mw)
	if err := n.srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(n.srv.Stop)
	return n
}

// quicListNames is listNames over QUIC.
func (n *descriptorNode) quicListNames(t *testing.T, cfg *tls.Config) ([]string, callOutcome) {
	t.Helper()
	payload, err := proto.Marshal(moduletest.NewRequest("w1"))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	quicTLS := cfg.Clone()
	quicTLS.NextProtos = []string{wire.ProtocolV3}
	ctx := callContext(t)
	conn, err := quic.DialAddr(ctx, n.srv.QUICAddr(), quicTLS, &quic.Config{})
	if err != nil {
		t.Fatalf("quic dial: %v", err)
	}
	defer func() { _ = conn.CloseWithError(0, "") }()
	stream, err := conn.OpenStreamSync(ctx)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	defer func() { _ = stream.Close() }()
	if err := wire.WriteRequest(stream, moduletest.ListMethod, "", 1, payload); err != nil {
		t.Fatalf("write request: %v", err)
	}
	var names []string
	for {
		_, st, body, err := wire.ReadResponse(stream)
		switch {
		case errors.Is(err, io.EOF):
			return names, callServed
		case err != nil:
			t.Fatalf("read frame %d: %v", len(names), err)
		case st == wire.StatusResourceExhausted:
			return names, callThrottled
		case st != wire.StatusOK:
			return names, callOutcome(wire.StatusName(st))
		}
		out := moduletest.NewResponse()
		if err := proto.Unmarshal(body, out); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		names = append(names, moduletest.WidgetOf(out).Name)
	}
}

// TestMethodRule_ThrottlesModuleMethodsOverListener: on a node whose only
// listener is gRPC, Unix or QUIC, a one-call rule on a module's own method
// with a permission, unary or server-streaming, serves the first call and
// refuses the second, on a connection of its own, before the module's handler
// runs. The module's other method is served.
func TestMethodRule_ThrottlesModuleMethodsOverListener(t *testing.T) {
	type list func(*descriptorNode, *testing.T) ([]string, callOutcome)
	for _, tc := range []struct {
		name  string
		flags protocolFlags
		list  list
	}{
		{"gRPC", protocolFlags{grpc: true}, func(n *descriptorNode, t *testing.T) ([]string, callOutcome) {
			return n.listNames(t, n.srv.GRPCAddr(), n.reader)
		}},
		{"unix", protocolFlags{unix: true}, func(n *descriptorNode, t *testing.T) ([]string, callOutcome) {
			return n.listNames(t, n.unixTarget(), n.reader)
		}},
		{"QUIC", protocolFlags{quic: true}, func(n *descriptorNode, t *testing.T) ([]string, callOutcome) {
			return n.quicListNames(t, n.reader)
		}},
	} {
		t.Run(tc.name+" unary", func(t *testing.T) {
			n := startRuledNode(t, tc.flags, ruledMiddleware(t, moduletest.GetMethod))
			call := n.unaryCalls()[tc.name]
			if w, got := call(t, n.reader, moduletest.GetMethod); got != callServed || w.Subject != descriptorReader {
				t.Fatalf("first call = %+v, %s, want served as %s", w, got, descriptorReader)
			}
			if _, got := call(t, n.reader, moduletest.GetMethod); got != callThrottled {
				t.Fatalf("second call: %s, want throttled", got)
			}
			if runs := n.module.Calls(moduletest.GetMethod); runs != 1 {
				t.Fatalf("the handler ran %d times, want once", runs)
			}
			if names, got := tc.list(n, t); got != callServed || len(names) != moduletest.ListLen {
				t.Fatalf("the method with no rule = %v, %s, want served", names, got)
			}
		})
		t.Run(tc.name+" stream", func(t *testing.T) {
			n := startRuledNode(t, tc.flags, ruledMiddleware(t, moduletest.ListMethod))
			// One admission for the whole stream: its messages draw nothing.
			if names, got := tc.list(n, t); got != callServed || len(names) != moduletest.ListLen {
				t.Fatalf("first stream = %v, %s, want %d widgets", names, got, moduletest.ListLen)
			}
			if names, got := tc.list(n, t); got != callThrottled || len(names) != 0 {
				t.Fatalf("second stream = %v, %s, want throttled with no message", names, got)
			}
			if runs := n.module.Calls(moduletest.ListMethod); runs != 1 {
				t.Fatalf("the handler ran %d times, want once", runs)
			}
			if _, got := n.unaryCalls()[tc.name](t, n.reader, moduletest.GetMethod); got != callServed {
				t.Fatalf("the method with no rule: %s, want served", got)
			}
		})
	}
}

// TestStart_MethodRuleRefusedWithoutLimiter: a middleware with a method rule
// and no rate limiter charges nothing, so the rule stops the node before any
// listener opens. The same middleware with no method rule starts it.
func TestStart_MethodRuleRefusedWithoutLimiter(t *testing.T) {
	flags := protocolFlags{grpc: true, quic: true}
	mw := authmw.New(allowAll{}, authmw.WithRateLimitPolicies(methodRules(moduletest.GetMethod)))
	n := newRuledNode(t, testConfigFull(t, flags, ""), mw)
	err := n.srv.Start()
	if err == nil {
		n.srv.Stop()
	}
	var e *ratelimit.UnenforcedMethodRuleError
	if !errors.As(err, &e) || e.Method != moduletest.GetMethod || e.Transport != "" {
		t.Fatalf("Start = %T(%v), want *ratelimit.UnenforcedMethodRuleError naming %s and no listener", err, err, moduletest.GetMethod)
	}
	if !strings.Contains(err.Error(), moduletest.GetMethod) || !strings.Contains(err.Error(), "no rate limiter") {
		t.Fatalf("refusal %q does not name the method and the missing rate limiter", err)
	}
	if n.srv.grpcSrv != nil || n.srv.QUICAddr() != "" {
		t.Fatal("a listener opened before the rule was refused")
	}

	policies := ratelimit.NewRegistry()
	policies.Register(permission.KVGet, methodRulePolicy)
	startRuledNode(t, flags, authmw.New(allowAll{}, authmw.WithRateLimitPolicies(policies)))
}

// requireReplacementRefused fails unless replacing mw's registry with next
// panics and leaves the registry mw had.
func requireReplacementRefused(t *testing.T, mw *authmw.AuthMiddleware, next *ratelimit.Registry, what string) {
	t.Helper()
	before := mw.RateLimitPolicies()
	defer func() {
		t.Helper()
		if recover() == nil {
			t.Fatalf("a registry that %s was installed", what)
		}
		if mw.RateLimitPolicies() != before {
			t.Fatalf("a refused registry that %s replaced the checked one", what)
		}
	}()
	authmw.WithRateLimitPolicies(next)(mw)
}

// TestMethodRule_ReplacementOnARunningNode: a registry applied to the
// middleware of a running node may change the permission policies, which take
// effect, but neither drop, change nor add a method rule: the checked rule is
// enforced throughout.
func TestMethodRule_ReplacementOnARunningNode(t *testing.T) {
	mw := ruledMiddleware(t, moduletest.GetMethod)
	n := startRuledNode(t, protocolFlags{grpc: true}, mw)
	call := n.grpcCall(n.srv.GRPCAddr())
	if _, got := call(t, n.reader, moduletest.GetMethod); got != callServed {
		t.Fatalf("first call: %s, want served", got)
	}

	changed := ratelimit.NewRegistry()
	changed.RegisterMethod(moduletest.GetMethod, ratelimit.Policy{RatePerSecond: 1000, Burst: 1000})
	requireReplacementRefused(t, mw, nil, "is nil")
	requireReplacementRefused(t, mw, ratelimit.NewRegistry(), "drops the rule")
	requireReplacementRefused(t, mw, changed, "changes the rule")
	requireReplacementRefused(t, mw, methodRules(moduletest.GetMethod, moduletest.ListMethod), "adds a rule")
	if _, got := call(t, n.reader, moduletest.GetMethod); got != callThrottled {
		t.Fatalf("second call after the refused replacements: %s, want throttled", got)
	}

	next := methodRules(moduletest.GetMethod)
	next.Register(permission.KVGet, methodRulePolicy)
	authmw.WithRateLimitPolicies(next)(mw)
	if _, got := call(t, n.reader, moduletest.GetMethod); got != callThrottled {
		t.Fatalf("a call after the permission policies changed: %s, want throttled", got)
	}
	// List has no method rule: the new kv:get policy alone throttles it.
	if _, got := n.listNames(t, n.srv.GRPCAddr(), n.reader); got != callServed {
		t.Fatalf("first List: %s, want served", got)
	}
	if _, got := n.listNames(t, n.srv.GRPCAddr(), n.reader); got != callThrottled {
		t.Fatalf("second List: %s, want throttled by the new permission policy", got)
	}
}

// TestMethodRule_ThrottlesOnARunningMCPNode: on a node whose only listener is
// MCP, a one-call rule on a module's method serves the first call and refuses
// the second. The node and its MCP listener both checked the rule, so no
// registry replaces it, not even one with the same rule.
func TestMethodRule_ThrottlesOnARunningMCPNode(t *testing.T) {
	mw := ruledMiddleware(t, moduletest.GetMethod)
	n := startRuledNode(t, protocolFlags{mcp: true}, mw)
	if w, got := n.mcpCall(t, n.reader, moduletest.GetMethod); got != callServed || w.Subject != descriptorReader {
		t.Fatalf("first call = %+v, %s, want served as %s", w, got, descriptorReader)
	}

	requireReplacementRefused(t, mw, nil, "is nil")
	requireReplacementRefused(t, mw, ratelimit.NewRegistry(), "drops the rule")
	requireReplacementRefused(t, mw, methodRules(moduletest.GetMethod), "has the same rule")
	if _, got := n.mcpCall(t, n.reader, moduletest.GetMethod); !strings.Contains(string(got), "rate limit exceeded") || !strings.Contains(string(got), moduletest.GetMethod) {
		t.Fatalf("second call after the refused replacements: %s, want throttled by the rule on %s", got, moduletest.GetMethod)
	}
	if runs := n.module.Calls(moduletest.GetMethod); runs != 1 {
		t.Fatalf("the handler ran %d times, want once", runs)
	}
}

// TestStart_RefusedMethodRulesCanBeCorrected: a node that refuses the rules
// themselves does not pin them, so the same middleware takes corrected ones
// and starts a node.
func TestStart_RefusedMethodRulesCanBeCorrected(t *testing.T) {
	const unknown = "/" + moduletest.ServiceName + "/Gte"
	mw := ruledMiddleware(t, unknown)
	err := newRuledNode(t, testConfigFull(t, protocolFlags{grpc: true}, ""), mw).srv.Start()
	var e *ratelimit.UnknownMethodError
	if !errors.As(err, &e) || e.Method != unknown {
		t.Fatalf("Start = %T(%v), want *ratelimit.UnknownMethodError naming %s", err, err, unknown)
	}
	authmw.WithRateLimitPolicies(methodRules(moduletest.GetMethod))(mw)
	startRuledNode(t, protocolFlags{grpc: true}, mw)
	requireReplacementRefused(t, mw, ratelimit.NewRegistry(), "drops the rule")
}

// TestStart_FailedAfterTheCheckKeepsMethodRules: a node that accepts the
// rules and then fails to bind leaves them pinned: the middleware takes no
// other rules, and a node started with it next enforces the same ones.
func TestStart_FailedAfterTheCheckKeepsMethodRules(t *testing.T) {
	occupied := mustListen(t)
	defer func() { _ = occupied.Close() }()
	mw := ruledMiddleware(t, moduletest.GetMethod)
	cfg := testConfigFull(t, protocolFlags{grpc: true}, "")
	cfg.Server.GRPCPort = listenerPort(t, occupied)
	n := newRuledNode(t, cfg, mw)
	if err := n.srv.Start(); err == nil {
		n.srv.Stop()
		t.Fatal("Start on an occupied port succeeded")
	}
	requireReplacementRefused(t, mw, ratelimit.NewRegistry(), "drops the rule")

	n = startRuledNode(t, protocolFlags{grpc: true}, mw)
	call := n.grpcCall(n.srv.GRPCAddr())
	if _, got := call(t, n.reader, moduletest.GetMethod); got != callServed {
		t.Fatalf("first call: %s, want served", got)
	}
	if _, got := call(t, n.reader, moduletest.GetMethod); got != callThrottled {
		t.Fatalf("second call: %s, want throttled", got)
	}
}

// TestStart_TwoNodesShareMethodRules: two nodes on one middleware check and
// enforce the same rules, on one bucket. A node that refuses them, as it
// serves no such method, does not unpin them from the one that runs, nor
// does the stop of the other.
func TestStart_TwoNodesShareMethodRules(t *testing.T) {
	mw := ruledMiddleware(t, moduletest.GetMethod)
	first := startRuledNode(t, protocolFlags{grpc: true}, mw)
	second := startRuledNode(t, protocolFlags{grpc: true}, mw)
	if _, got := first.grpcCall(first.srv.GRPCAddr())(t, first.reader, moduletest.GetMethod); got != callServed {
		t.Fatalf("call on the first node: %s, want served", got)
	}
	if _, got := second.grpcCall(second.srv.GRPCAddr())(t, second.reader, moduletest.GetMethod); got != callThrottled {
		t.Fatalf("call on the second node: %s, want throttled", got)
	}

	err := New(testConfigFull(t, protocolFlags{grpc: true}, ""), newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA), WithAuthMiddleware(mw)).Start()
	var e *ratelimit.UnknownMethodError
	if !errors.As(err, &e) {
		t.Fatalf("Start of a node without the module = %T(%v), want *ratelimit.UnknownMethodError", err, err)
	}
	second.srv.Stop()
	requireReplacementRefused(t, mw, ratelimit.NewRegistry(), "drops the rule")
	if _, got := first.grpcCall(first.srv.GRPCAddr())(t, first.reader, moduletest.GetMethod); got != callThrottled {
		t.Fatalf("second call on the first node: %s, want throttled", got)
	}
}

// TestStart_PublicBuiltinMethodRuleNamesItsThrottle: a rule naming a public
// built-in names the permission its transports charge by source address, not
// its identity:public option, or says its service throttles it (#2612).
func TestStart_PublicBuiltinMethodRuleNamesItsThrottle(t *testing.T) {
	service := "/" + pb.QRDBService_ServiceDesc.ServiceName + "/"
	for _, tc := range []struct {
		method   string
		perm     permission.Permission
		throttle bool
	}{
		{service + "Health", permission.AdminHealth, false},
		{service + "Register", permission.UsersCreate, false},
		{service + "RedeemInvitation", "", true},
	} {
		_, err := startWithMethodRule(t, tc.method)
		var e *ratelimit.BuiltinMethodRuleError
		if !errors.As(err, &e) || e.Method != tc.method || e.Permission != tc.perm || e.ServiceThrottled != tc.throttle {
			t.Fatalf("Start = %T(%+v), want *ratelimit.BuiltinMethodRuleError{%s %q %v}", err, err, tc.method, tc.perm, tc.throttle)
		}
		if tc.throttle && !strings.Contains(e.Error(), "its own service throttles") {
			t.Fatalf("refusal %q does not say the service throttles it", e.Error())
		}
	}
}

// quicOnlyModule registers desc through RegisterQUIC alone.
type quicOnlyModule struct {
	apimodule.BaseModule
	desc *grpc.ServiceDesc
}

func (quicOnlyModule) Name() string { return "quic-only" }

func (m quicOnlyModule) RegisterQUIC(reg grpc.ServiceRegistrar) { reg.RegisterService(m.desc, nil) }

// TestStart_ModuleCannotMakeBuiltinMethodRulePass: a module that registers a
// built-in's full method name does not turn a rule on it into a module rule
// (#2612).
func TestStart_ModuleCannotMakeBuiltinMethodRulePass(t *testing.T) {
	mod := quicOnlyModule{desc: &grpc.ServiceDesc{
		ServiceName: pb.QRDBService_ServiceDesc.ServiceName,
		Methods:     []grpc.MethodDesc{{MethodName: "Put"}},
	}}
	_, _, err := startMethodRuleNode(t, noListenerConfig(t), pb.QRDBService_Put_FullMethodName, mod)
	var e *ratelimit.BuiltinMethodRuleError
	if !errors.As(err, &e) || e.Method != pb.QRDBService_Put_FullMethodName {
		t.Fatalf("Start = %T(%v), want *ratelimit.BuiltinMethodRuleError naming %s", err, err, pb.QRDBService_Put_FullMethodName)
	}
}

// TestStart_QUICOnlyStreamQUICDoesNotServe: a client-streaming or
// bidirectional stream a module declares through RegisterQUIC alone is served
// by no transport, so a rule on it is an unknown method; a server-streaming
// one QUIC projects is accepted (#2612).
func TestStart_QUICOnlyStreamQUICDoesNotServe(t *testing.T) {
	const service = "acme.widgets.v1.WidgetService"
	mod := quicOnlyModule{desc: &grpc.ServiceDesc{
		ServiceName: service,
		Streams: []grpc.StreamDesc{
			{StreamName: "UploadWidgets", ClientStreams: true},
			{StreamName: "ChatWidgets", ClientStreams: true, ServerStreams: true},
			{StreamName: "WatchWidgets", ServerStreams: true},
		},
	}}
	for _, name := range []string{"UploadWidgets", "ChatWidgets"} {
		method := "/" + service + "/" + name
		_, _, err := startMethodRuleNode(t, noListenerConfig(t), method, mod)
		var e *ratelimit.UnknownMethodError
		if !errors.As(err, &e) || e.Method != method {
			t.Fatalf("Start = %T(%v), want *ratelimit.UnknownMethodError naming %s", err, err, method)
		}
	}
	if _, _, err := startMethodRuleNode(t, noListenerConfig(t), "/"+service+"/WatchWidgets", mod); err != nil {
		t.Fatalf("Start with a rule on a server-streaming QUIC method: %v", err)
	}
}

// TestStart_MethodRulesFrozen: once the node has validated its method rules,
// a rule added to the registry is refused, so admission never reads a rule
// the start check did not see (#2612).
func TestStart_MethodRulesFrozen(t *testing.T) {
	_, policies, err := startMethodRuleNode(t, noListenerConfig(t), healthpb.Health_Check_FullMethodName, healthModule{})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() {
		if recover() == nil {
			t.Fatal("RegisterMethod after Start did not panic")
		}
		if _, ok := policies.LookupMethod("/acme.v1.S/Misspelt"); ok {
			t.Fatal("a rule added after Start reached admission")
		}
	}()
	policies.RegisterMethod("/acme.v1.S/Misspelt", methodRulePolicy)
}

// TestStart_BuiltinMethodRuleNamesPermission: a rule naming a built-in
// operation's method stops the node, and the refusal names the permission a
// rule for that operation takes.
func TestStart_BuiltinMethodRuleNamesPermission(t *testing.T) {
	want, ok := authmw.LookupGRPCFromDescriptor(pb.QRDBService_Put_FullMethodName)
	if !ok || want == "" {
		t.Fatalf("no permission declared for %s", pb.QRDBService_Put_FullMethodName)
	}
	srv, err := startWithMethodRule(t, pb.QRDBService_Put_FullMethodName)
	var e *ratelimit.BuiltinMethodRuleError
	if !errors.As(err, &e) {
		t.Fatalf("Start = %T(%v), want *ratelimit.BuiltinMethodRuleError", err, err)
	}
	if e.Method != pb.QRDBService_Put_FullMethodName || e.Permission != want {
		t.Fatalf("refusal names method %q, permission %q; want %q, %q", e.Method, e.Permission, pb.QRDBService_Put_FullMethodName, want)
	}
	requireNoListener(t, srv)
}

// grpcModule registers desc through RegisterGRPC.
type grpcModule struct {
	apimodule.BaseModule
	desc *grpc.ServiceDesc
}

func (grpcModule) Name() string { return "grpc-module" }

func (m grpcModule) RegisterGRPC(reg grpc.ServiceRegistrar) { reg.RegisterService(m.desc, nil) }

// sameProtoPackageService is a module-owned service the module declares in
// the built-ins' protobuf package, in a file of its own.
var sameProtoPackageService = string(pb.File_pkg_api_grpc_proto_qrdbv1_qrdb_proto.Package()) + ".ModuleWidgetService"

var sameProtoPackageOnce sync.Once

// registerSameProtoPackageDescriptor registers, once per process, the file
// declaring sameProtoPackageService in the global protobuf registry, as a
// module's generated code would.
func registerSameProtoPackageDescriptor(t *testing.T) {
	t.Helper()
	sameProtoPackageOnce.Do(func() {
		fd, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
			Name:       proto.String("testmodule/qrdbv1/module_widgets_test.proto"),
			Package:    proto.String(string(pb.File_pkg_api_grpc_proto_qrdbv1_qrdb_proto.Package())),
			Syntax:     proto.String("proto3"),
			Dependency: []string{"google/protobuf/empty.proto"},
			Service: []*descriptorpb.ServiceDescriptorProto{{
				Name: proto.String("ModuleWidgetService"),
				Method: []*descriptorpb.MethodDescriptorProto{{
					Name:       proto.String("GetWidget"),
					InputType:  proto.String(".google.protobuf.Empty"),
					OutputType: proto.String(".google.protobuf.Empty"),
				}},
			}},
		}, protoregistry.GlobalFiles)
		if err == nil {
			err = protoregistry.GlobalFiles.RegisterFile(fd)
		}
		if err != nil {
			t.Fatalf("register %s: %v", sameProtoPackageService, err)
		}
	})
}

// TestStart_ModuleServiceInBuiltinProtoPackageAccepted: a module may declare
// its own service in the built-ins' protobuf package; a rule on its method is
// a module rule, not a built-in refusal, while a rule on a built-in's method
// is still refused (#2632).
func TestStart_ModuleServiceInBuiltinProtoPackageAccepted(t *testing.T) {
	registerSameProtoPackageDescriptor(t)
	method := "/" + sameProtoPackageService + "/GetWidget"
	if _, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(sameProtoPackageService + ".GetWidget")); err != nil {
		t.Fatalf("the module's method descriptor is not in the global registry: %v", err)
	}
	mod := grpcModule{desc: &grpc.ServiceDesc{
		ServiceName: sameProtoPackageService,
		Methods:     []grpc.MethodDesc{{MethodName: "GetWidget"}},
	}}
	if _, _, err := startMethodRuleNode(t, noListenerConfig(t), method, mod); err != nil {
		t.Fatalf("Start with a rule on the module method %s: %v", method, err)
	}
	_, _, err := startMethodRuleNode(t, noListenerConfig(t), pb.QRDBService_Get_FullMethodName, mod)
	var e *ratelimit.BuiltinMethodRuleError
	if !errors.As(err, &e) || e.Method != pb.QRDBService_Get_FullMethodName {
		t.Fatalf("Start = %T(%v), want *ratelimit.BuiltinMethodRuleError naming %s", err, err, pb.QRDBService_Get_FullMethodName)
	}
}

// TestStart_MCPOptionMiddlewareMethodRuleRefused: a middleware an embedder
// installs on the MCP listener through WithMCPServerOptions is checked too: a
// method rule on it naming a method of a module that listener does not serve
// stops the node, naming the MCP listener, though the node's own middleware
// declares none (#2632).
func TestStart_MCPOptionMiddlewareMethodRuleRefused(t *testing.T) {
	policies := ratelimit.NewRegistry()
	policies.RegisterMethod(healthpb.Health_Check_FullMethodName, methodRulePolicy)
	limiter := ratelimit.NewTokenBucketLimiter()
	t.Cleanup(func() { _ = limiter.Close() })
	mcpMW := authmw.New(allowAll{}, authmw.WithRateLimiter(limiter), authmw.WithRateLimitPolicies(policies))

	srv := New(testConfigFull(t, protocolFlags{mcp: true}, ""), newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA),
		WithAuthMiddleware(authmw.New(allowAll{})),
		WithModule(healthModule{}),
		WithMCPServerOptions(mcpapi.WithServiceModules(nil), mcpapi.WithAuthMiddleware(mcpMW)))
	err := srv.Start()
	if err == nil {
		srv.Stop()
	}
	var e *ratelimit.UnenforcedMethodRuleError
	if !errors.As(err, &e) || e.Method != healthpb.Health_Check_FullMethodName || e.Transport != string(authmw.TransportMCP) {
		t.Fatalf("Start = %T(%v), want *ratelimit.UnenforcedMethodRuleError naming %s on mcp", err, err, healthpb.Health_Check_FullMethodName)
	}
}

// TestStart_MCPOptionMiddlewareMethodRuleRefusedBeforeAnyListener: the
// refusal of a method rule on the MCP listener's own middleware comes before
// any listener is built: neither REST nor gRPC, enabled beside it, is ever
// opened, even briefly, and the listener an MCP option supplied is released
// (#2632).
func TestStart_MCPOptionMiddlewareMethodRuleRefusedBeforeAnyListener(t *testing.T) {
	policies := ratelimit.NewRegistry()
	policies.RegisterMethod(healthpb.Health_Check_FullMethodName, methodRulePolicy)
	limiter := ratelimit.NewTokenBucketLimiter()
	t.Cleanup(func() { _ = limiter.Close() })
	mcpMW := authmw.New(allowAll{}, authmw.WithRateLimiter(limiter), authmw.WithRateLimitPolicies(policies))

	// The embedder hands the MCP listener a socket of its own, through the
	// same options that carry the ruled middleware.
	mcpLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = mcpLn.Close() })

	cfg := testConfigFull(t, protocolFlags{rest: true, grpc: true, mcp: true}, "")
	srv := New(cfg, newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA),
		WithAuthMiddleware(authmw.New(allowAll{})),
		WithModule(healthModule{}),
		WithMCPServerOptions(mcpapi.WithServiceModules(nil), mcpapi.WithListener(mcpLn), mcpapi.WithAuthMiddleware(mcpMW)))
	err = srv.Start()
	if err == nil {
		srv.Stop()
	}
	var e *ratelimit.UnenforcedMethodRuleError
	if !errors.As(err, &e) || e.Transport != string(authmw.TransportMCP) {
		t.Fatalf("Start = %T(%v), want *ratelimit.UnenforcedMethodRuleError on mcp", err, err)
	}
	// No listener was ever built, let alone opened and then rolled back: a
	// transport's server is recorded as it is built, before it binds, and a
	// rollback stops it without clearing it.
	if srv.restSrv != nil || srv.grpcSrv != nil {
		t.Fatalf("the refused Start built a listener before the MCP refusal (REST %v, gRPC %v)", srv.restSrv != nil, srv.grpcSrv != nil)
	}
	addr := net.JoinHostPort(cfg.Server.Host, strconv.Itoa(cfg.Server.AdminPort))
	if conn, dialErr := net.Dial("tcp", addr); dialErr == nil {
		_ = conn.Close()
		t.Fatalf("the refused Start bound the REST port %s", addr)
	}
	// The socket the options supplied is released, not left bound: its
	// address rebinds at once (a rebind, not Accept, so a leak fails the test
	// instead of blocking it).
	rebound, rebindErr := net.Listen("tcp", mcpLn.Addr().String())
	if rebindErr != nil {
		t.Fatalf("the refused Start left the MCP option's listener on %s open: %v", mcpLn.Addr(), rebindErr)
	}
	_ = rebound.Close()
}

// TestStart_MCPServerOptionsRunOnce: the node builds its MCP server once per
// Start, so each WithMCPServerOptions option runs exactly once, whether the
// method-rule check passes or refuses (#2632).
func TestStart_MCPServerOptionsRunOnce(t *testing.T) {
	t.Run("started", func(t *testing.T) {
		var runs atomic.Int32
		srv := New(testConfigFull(t, protocolFlags{mcp: true}, ""), newMockKVService(), &mockAdminService{},
			WithCeremonyCA(testServerCA),
			WithMCPServerOptions(func(*mcpapi.Server) { runs.Add(1) }))
		if err := srv.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		srv.Stop()
		if got := runs.Load(); got != 1 {
			t.Fatalf("the MCP option ran %d times, want once", got)
		}
	})
	t.Run("refused", func(t *testing.T) {
		policies := ratelimit.NewRegistry()
		policies.RegisterMethod(healthpb.Health_Check_FullMethodName, methodRulePolicy)
		mcpMW := authmw.New(allowAll{}, authmw.WithRateLimitPolicies(policies))
		var runs atomic.Int32
		srv := New(testConfigFull(t, protocolFlags{mcp: true}, ""), newMockKVService(), &mockAdminService{},
			WithCeremonyCA(testServerCA),
			WithAuthMiddleware(authmw.New(allowAll{})),
			WithModule(healthModule{}),
			WithMCPServerOptions(mcpapi.WithServiceModules(nil), mcpapi.WithAuthMiddleware(mcpMW), func(*mcpapi.Server) { runs.Add(1) }))
		err := srv.Start()
		if err == nil {
			srv.Stop()
		}
		var e *ratelimit.UnenforcedMethodRuleError
		if !errors.As(err, &e) {
			t.Fatalf("Start = %T(%v), want *ratelimit.UnenforcedMethodRuleError", err, err)
		}
		if got := runs.Load(); got != 1 {
			t.Fatalf("the MCP option ran %d times, want once", got)
		}
	})
}

// TestStart_MCPMethodRuleRefusedOnAnOccupiedPort: a method rule MCP refuses
// is refused before the node binds the MCP port, so a start on an occupied
// port still returns the typed refusal, never the bind failure (#2636).
func TestStart_MCPMethodRuleRefusedOnAnOccupiedPort(t *testing.T) {
	occupied := mustListen(t)
	defer func() { _ = occupied.Close() }()
	policies := ratelimit.NewRegistry()
	policies.RegisterMethod(healthpb.Health_Check_FullMethodName, methodRulePolicy)
	limiter := ratelimit.NewTokenBucketLimiter()
	t.Cleanup(func() { _ = limiter.Close() })
	mcpMW := authmw.New(allowAll{}, authmw.WithRateLimiter(limiter), authmw.WithRateLimitPolicies(policies))

	cfg := testConfigFull(t, protocolFlags{mcp: true}, "")
	cfg.MCP.Port = listenerPort(t, occupied)
	srv := New(cfg, newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA),
		WithAuthMiddleware(authmw.New(allowAll{})),
		WithModule(healthModule{}),
		WithMCPServerOptions(mcpapi.WithServiceModules(nil), mcpapi.WithAuthMiddleware(mcpMW)))
	err := srv.Start()
	if err == nil {
		srv.Stop()
	}
	var e *ratelimit.UnenforcedMethodRuleError
	if !errors.As(err, &e) || e.Method != healthpb.Health_Check_FullMethodName || e.Transport != string(authmw.TransportMCP) {
		t.Fatalf("Start on an occupied MCP port = %T(%v), want *ratelimit.UnenforcedMethodRuleError naming %s on mcp", err, err, healthpb.Health_Check_FullMethodName)
	}
}

func mustListen(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	return ln
}
