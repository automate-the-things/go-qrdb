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

package moduletest_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic"
	"github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/testutil/moduletest"
)

var _ apimodule.ServiceModule = (*moduletest.Module)(nil)

// The module must stay gRPC-only: an optional extension on it would let a
// transport test pass on something other than the descriptor.
func TestModule_HasNoOptionalExtension(t *testing.T) {
	var m any = moduletest.New()
	if _, ok := m.(apimodule.ModuleAuthFallback); ok {
		t.Error("the module supplies its own authentication")
	}
	if _, ok := m.(apimodule.GRPCPublicMethodLister); ok {
		t.Error("the module declares public methods")
	}
	if _, ok := m.(apimodule.MCPPublicToolLister); ok {
		t.Error("the module declares public MCP tools")
	}
}

func TestDescriptor_CarriesEachMethodsPermission(t *testing.T) {
	for method, want := range map[string]permission.Permission{
		moduletest.PingMethod: permission.Public,
		moduletest.GetMethod:  permission.KVGet,
		moduletest.PutMethod:  permission.KVPut,
		moduletest.ListMethod: permission.KVGet,
	} {
		if got, ok := authmw.LookupGRPCFromDescriptor(method); !ok || got != want {
			t.Errorf("%s permission = %q (found %v), want %q", method, got, ok, want)
		}
	}
}

// dialModule serves m on an in-memory gRPC server and returns a client of it.
func dialModule(t *testing.T, m *moduletest.Module, opts ...grpc.ServerOption) *grpc.ClientConn {
	t.Helper()
	srv := grpc.NewServer(opts...)
	m.RegisterGRPC(srv)
	lis := bufconn.Listen(1 << 16)
	served := make(chan error, 1)
	go func() { served <- srv.Serve(lis) }()
	conn, err := grpc.NewClient("passthrough:///moduletest",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close client: %v", err)
		}
		srv.Stop()
		if err := <-served; err != nil {
			t.Errorf("serve: %v", err)
		}
	})
	return conn
}

func TestGRPC_AnswersAndCountsPerMethod(t *testing.T) {
	m := moduletest.New()
	conn := dialModule(t, m)
	for i, method := range []string{moduletest.PutMethod, moduletest.GetMethod, moduletest.GetMethod} {
		out := moduletest.NewResponse()
		if err := conn.Invoke(t.Context(), method, moduletest.NewRequest("w1"), out); err != nil {
			t.Fatalf("call %d %s: %v", i, method, err)
		}
		if got := moduletest.WidgetOf(out); got != (moduletest.Widget{Name: "w1"}) {
			t.Fatalf("call %d %s = %+v, want name w1 and no caller", i, method, got)
		}
	}
	if get, put := m.Calls(moduletest.GetMethod), m.Calls(moduletest.PutMethod); get != 2 || put != 1 {
		t.Errorf("calls = Get %d, Put %d; want 2 and 1", get, put)
	}
	if n := m.Calls("/other.v1.Service/Get"); n != 0 {
		t.Errorf("calls of a method the module does not serve = %d, want 0", n)
	}
	if n := m.Registrations(); n != 1 {
		t.Errorf("registrations = %d, want 1", n)
	}
}

func TestGRPC_EmptyNameIsInvalidArgument(t *testing.T) {
	conn := dialModule(t, moduletest.New())
	err := conn.Invoke(t.Context(), moduletest.GetMethod, moduletest.NewRequest(""), moduletest.NewResponse())
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("empty name = %v, want InvalidArgument", err)
	}
}

// openList calls List for name and returns the stream to read it from.
func openList(t *testing.T, conn *grpc.ClientConn, name string) grpc.ClientStream {
	t.Helper()
	stream, err := conn.NewStream(t.Context(), &grpc.StreamDesc{ServerStreams: true}, moduletest.ListMethod)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.SendMsg(moduletest.NewRequest(name)); err != nil {
		t.Fatal(err)
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatal(err)
	}
	return stream
}

func TestGRPC_ListStreamsInOrder(t *testing.T) {
	m := moduletest.New()
	stream := openList(t, dialModule(t, m), "w1")
	for i := range moduletest.ListLen {
		out := moduletest.NewResponse()
		if err := stream.RecvMsg(out); err != nil {
			t.Fatalf("message %d: %v", i, err)
		}
		if got, want := moduletest.WidgetOf(out).Name, moduletest.ListName("w1", i); got != want {
			t.Errorf("message %d = %q, want %q", i, got, want)
		}
	}
	if err := stream.RecvMsg(moduletest.NewResponse()); !errors.Is(err, io.EOF) {
		t.Errorf("after the last message = %v, want io.EOF", err)
	}
	if n := m.Calls(moduletest.ListMethod); n != 1 {
		t.Errorf("calls of List = %d, want 1", n)
	}
}

func TestGRPC_ListEmptyNameIsInvalidArgument(t *testing.T) {
	stream := openList(t, dialModule(t, moduletest.New()), "")
	if err := stream.RecvMsg(moduletest.NewResponse()); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("empty name = %v, want InvalidArgument", err)
	}
}

// The handler runs the server's interceptor, with the method it serves, and
// answers the identity the interceptor put on the context. A handler that
// skipped it would serve callers the host's authorization refuses.
func TestGRPC_InterceptorGuardsTheHandler(t *testing.T) {
	m := moduletest.New()
	conn := dialModule(t, m, grpc.UnaryInterceptor(
		func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
			if info.FullMethod == moduletest.PutMethod {
				return nil, status.Error(codes.PermissionDenied, "refused by the interceptor")
			}
			return next(auth.WithIdentity(ctx, &auth.Identity{Subject: "alice", TenantID: "acme"}), req)
		}))

	err := conn.Invoke(t.Context(), moduletest.PutMethod, moduletest.NewRequest("w1"), moduletest.NewResponse())
	if status.Code(err) != codes.PermissionDenied || m.Calls(moduletest.PutMethod) != 0 {
		t.Fatalf("Put = %v (calls %d), want PermissionDenied and no call", err, m.Calls(moduletest.PutMethod))
	}
	out := moduletest.NewResponse()
	if err := conn.Invoke(t.Context(), moduletest.GetMethod, moduletest.NewRequest("w1"), out); err != nil {
		t.Fatal(err)
	}
	want := moduletest.Widget{Name: "w1", Subject: "alice", TenantID: "acme"}
	if got := moduletest.WidgetOf(out); got != want {
		t.Fatalf("Get = %+v, want %+v", got, want)
	}
}

// REST derives a route per method from the descriptor alone, authorized by
// the permission it carries.
func TestREST_DerivedRouteAnswers(t *testing.T) {
	m := moduletest.New()
	caller := authtest.NewFixedAuthenticator(&auth.Identity{Subject: "alice", TenantID: authtest.BindingTenant})
	mw := authmw.New(authtest.NewGrantAuthorizer(map[string][]string{"alice": {string(permission.KVGet)}}),
		authmw.WithRoleResolver(authtest.BuiltInRoles(t)),
		authmw.WithAuthenticator(caller))
	srv := rest.NewServer(nil, nil, "127.0.0.1:0", rest.WithAuthMiddleware(mw),
		rest.WithServiceModules([]apimodule.ServiceModule{m}))
	post := func(method string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, method, strings.NewReader(`{"name":"w1"}`)))
		return rec
	}

	rec := post(moduletest.GetMethod)
	if rec.Code != http.StatusOK {
		t.Fatalf("Get = %d %s, want 200", rec.Code, rec.Body)
	}
	out := moduletest.NewResponse()
	if err := protojson.Unmarshal(rec.Body.Bytes(), out); err != nil {
		t.Fatal(err)
	}
	want := moduletest.Widget{Name: "w1", Subject: "alice", TenantID: authtest.BindingTenant}
	if got := moduletest.WidgetOf(out); got != want {
		t.Errorf("Get = %+v, want %+v", got, want)
	}
	if rec := post(moduletest.PutMethod); rec.Code != http.StatusForbidden || m.Calls(moduletest.PutMethod) != 0 {
		t.Errorf("Put without kv:put = %d (calls %d), want 403 and no call", rec.Code, m.Calls(moduletest.PutMethod))
	}
}

// MCP derives a tool per method from the descriptor alone.
func TestMCP_DerivedToolAnswers(t *testing.T) {
	m := moduletest.New()
	srv := mcp.NewServer(nil, nil, "127.0.0.1:0", mcp.WithServiceModules([]apimodule.ServiceModule{m}))
	raw, err := json.Marshal(srv.MCPServer().HandleMessage(t.Context(), json.RawMessage(
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"moduletest_v1_WidgetService_Get","arguments":{"name":"w1"}}}`)))
	if err != nil {
		t.Fatal(err)
	}
	var reply struct {
		Result struct {
			IsError bool `json:"isError"`
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"result"`
	}
	if err := json.Unmarshal(raw, &reply); err != nil {
		t.Fatal(err)
	}
	if reply.Result.IsError || len(reply.Result.Content) != 1 {
		t.Fatalf("tools/call answered %s, want one text result", raw)
	}
	out := moduletest.NewResponse()
	if err := protojson.Unmarshal([]byte(reply.Result.Content[0].Text), out); err != nil {
		t.Fatal(err)
	}
	if got := moduletest.WidgetOf(out); got.Name != "w1" || m.Calls(moduletest.GetMethod) != 1 {
		t.Errorf("Get = %+v (calls %d), want name w1 and one call", got, m.Calls(moduletest.GetMethod))
	}
}

// QUIC refuses at construction a module method it cannot authorize or frame,
// so building the server proves the descriptor is one it derives from.
func TestQUIC_DerivesAtConstruction(t *testing.T) {
	m := moduletest.New()
	srv := quic.NewServer(nil, nil, "127.0.0.1:0", quic.WithServiceModules([]apimodule.ServiceModule{m}))
	t.Cleanup(srv.Stop)
	if m.Registrations() == 0 {
		t.Fatal("the QUIC server never read the module's gRPC registration")
	}
}
