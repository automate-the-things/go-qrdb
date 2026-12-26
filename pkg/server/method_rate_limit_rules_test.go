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
	"net"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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
	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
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

// TestStart_MethodRuleRefusedOnListenerThatIgnoresIt: a valid rule on a
// module method stops a node whose enabled listener does not admit through
// the method-keyed pipeline, naming that listener, before any listener opens:
// the rule is never accepted and then ignored (#2612).
func TestStart_MethodRuleRefusedOnListenerThatIgnoresIt(t *testing.T) {
	for _, tc := range []struct {
		name  string
		flags protocolFlags
		want  authmw.Transport
	}{
		{"quic beside rest and grpc", protocolFlags{rest: true, grpc: true, quic: true}, authmw.TransportQUIC},
		{"quic", protocolFlags{quic: true}, authmw.TransportQUIC},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, _, err := startMethodRuleNode(t, testConfigFull(t, tc.flags, ""), healthpb.Health_Check_FullMethodName, healthModule{})
			var e *ratelimit.UnenforcedMethodRuleError
			if !errors.As(err, &e) || e.Method != healthpb.Health_Check_FullMethodName || e.Transport != string(tc.want) {
				t.Fatalf("Start = %T(%v), want *ratelimit.UnenforcedMethodRuleError naming %s on %s", err, err, healthpb.Health_Check_FullMethodName, tc.want)
			}
			requireNoListener(t, srv)
		})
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
		})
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
