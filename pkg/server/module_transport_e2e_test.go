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

// module_transport_e2e_test.go is SPEC row module-transport-e2e (#2358):
// one capability module, registered once on one running node, is called by
// one identity on every network transport the node serves -- unix, gRPC,
// native QUIC, REST and MCP -- and every transport answers with the same
// result; with the module's permission withdrawn from that identity every
// transport answers with the same typed denial and the module's handler
// never runs.
//
// The module's one permission is the (qrdb.v1.permission) option of its
// proto method descriptor. The module registers its gRPC service and
// nothing else for REST and MCP: the host derives the REST route and the
// MCP tool, and the permission of each, from that descriptor.

package server

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	mcpclient "github.com/mark3labs/mcp-go/client"
	"github.com/mark3labs/mcp-go/mcp"
	"github.com/quic-go/quic-go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	mcpwire "github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	quicwire "github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	qrdbv1 "github.com/jeremyhahn/go-qrdb/sdk/go/proto/qrdb/v1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/mcp/mcphttp"
)

const (
	// echoService is the module's gRPC service, echoMethod its one method.
	echoService = "e2emodule.v1.EchoService"
	echoMethod  = "/" + echoService + "/Echo"

	// echoPermission is the method's (qrdb.v1.permission) option.
	echoPermission permission.Permission = "e2emodule:echo"

	// echoRESTPath and echoMCPTool are the REST route and the MCP tool the
	// host derives from the method's descriptor.
	echoRESTPath = echoMethod
	echoMCPTool  = "e2emodule_v1_EchoService_Echo"

	// echoInput is what every transport sends.
	echoInput = "hello"
)

// The module's proto file is compiled into the global registry the way a
// module's generated package registers its own, so its permission option
// resolves through the same descriptor lookup every gRPC-shaped transport
// uses.
func init() {
	opts := &descriptorpb.MethodOptions{}
	proto.SetExtension(opts, qrdbv1.E_Permission, string(echoPermission))
	fdp := &descriptorpb.FileDescriptorProto{
		Name:       proto.String("e2emodule/v1/echo.proto"),
		Package:    proto.String("e2emodule.v1"),
		Syntax:     proto.String("proto3"),
		Dependency: []string{"google/protobuf/wrappers.proto"},
		Service: []*descriptorpb.ServiceDescriptorProto{{
			Name: proto.String("EchoService"),
			Method: []*descriptorpb.MethodDescriptorProto{{
				Name:       proto.String("Echo"),
				InputType:  proto.String(".google.protobuf.StringValue"),
				OutputType: proto.String(".google.protobuf.StringValue"),
				Options:    opts,
			}},
		}},
	}
	fd, err := protodesc.NewFile(fdp, protoregistry.GlobalFiles)
	if err != nil {
		panic(fmt.Sprintf("e2e module descriptor: %v", err))
	}
	if err := protoregistry.GlobalFiles.RegisterFile(fd); err != nil {
		panic(fmt.Sprintf("register e2e module descriptor: %v", err))
	}
	permission.Register(echoPermission)
}

// echoResult is the module's one implementation, shared by every
// transport's handler: it answers with the input and the identity the
// handler was given, so equal results also prove one identity reached it.
func echoResult(ctx context.Context, in string) (string, error) {
	id := auth.IdentityFromContext(ctx)
	if id == nil {
		return "", errors.New("e2e module: handler reached with no identity")
	}
	return in + " from " + id.Subject + "@" + id.TenantID, nil
}

// echoModule is the capability module under test. calls counts handler
// invocations across all transports.
type echoModule struct {
	apimodule.BaseModule
	calls *atomic.Int32
}

func (echoModule) Name() string { return "e2e-echo" }

func (m echoModule) RegisterGRPC(reg grpc.ServiceRegistrar) { reg.RegisterService(m.desc(), nil) }

func (m echoModule) RegisterQUIC(reg grpc.ServiceRegistrar) { reg.RegisterService(m.desc(), nil) }

// desc is the module's service with its one unary method. Its handler runs
// the server's interceptor chain the way generated code does.
func (m echoModule) desc() *grpc.ServiceDesc {
	return &grpc.ServiceDesc{
		ServiceName: echoService,
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{{
			MethodName: "Echo",
			Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
				in := &wrapperspb.StringValue{}
				if err := dec(in); err != nil {
					return nil, err
				}
				handler := func(ctx context.Context, req any) (any, error) {
					m.calls.Add(1)
					out, err := echoResult(ctx, req.(*wrapperspb.StringValue).GetValue())
					if err != nil {
						return nil, status.Error(codes.Internal, err.Error())
					}
					return wrapperspb.String(out), nil
				}
				if interceptor == nil {
					return handler(ctx, in)
				}
				return interceptor(ctx, in, &grpc.UnaryServerInfo{Server: srv, FullMethod: echoMethod}, handler)
			},
		}},
	}
}

// toggledGrant is the node's authorizer: it grants echoPermission only
// while granted is set and every other permission always, so the same
// identity is called with and without the module's permission.
type toggledGrant struct{ granted *atomic.Bool }

func (g toggledGrant) Authorize(_ context.Context, _ *auth.Identity, resource, action string) error {
	if resource == permission.Resource(echoPermission) && action == permission.Action(echoPermission) && !g.granted.Load() {
		return auth.ErrUnauthorized
	}
	return nil
}

// outcome is one transport's answer, normalised: the result on success or
// the kind of refusal.
type outcome struct {
	Result string
	Denial string
}

const (
	denialNone             = ""
	denialPermissionDenied = "permission denied"
)

// echoNode is a running node serving every transport with the module.
type echoNode struct {
	srv     *Server
	calls   *atomic.Int32
	granted *atomic.Bool
	client  *tls.Config
}

func startEchoNode(t *testing.T) *echoNode {
	t.Helper()
	serverTLS, clientTLS := selfSignedMTLS(t)
	calls := &atomic.Int32{}
	granted := &atomic.Bool{}

	mw := authmw.New(toggledGrant{granted: granted}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)),
		authmw.WithAuthenticator(peerCertIdentity{}))
	cfg := testConfigFull(t, protocolFlags{rest: true, grpc: true, quic: true, unix: true, mcp: true},
		filepath.Join(t.TempDir(), "qrdb.sock"))
	srv := New(cfg, newMockKVService(), &mockAdminService{},
		WithTLS(serverTLS), WithAuthMiddleware(mw), WithModule(echoModule{calls: calls}))
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)
	return &echoNode{srv: srv, calls: calls, granted: granted, client: clientTLS}
}

// callAll calls the module's method once on every transport.
func (n *echoNode) callAll(t *testing.T) map[string]outcome {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return map[string]outcome{
		"grpc": n.callGRPC(ctx, t, n.srv.GRPCAddr()),
		"unix": n.callGRPC(ctx, t, "unix://"+n.srv.UnixAddr()),
		"quic": n.callQUIC(ctx, t),
		"rest": n.callREST(ctx, t),
		"mcp":  n.callMCP(ctx, t),
	}
}

func (n *echoNode) callGRPC(ctx context.Context, t *testing.T, target string) outcome {
	t.Helper()
	cfg := n.client.Clone()
	cfg.ServerName = "127.0.0.1"
	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(credentials.NewTLS(cfg)))
	if err != nil {
		t.Fatalf("%s: grpc.NewClient: %v", target, err)
	}
	defer func() { _ = conn.Close() }()
	out := &wrapperspb.StringValue{}
	err = conn.Invoke(ctx, echoMethod, wrapperspb.String(echoInput), out)
	switch status.Code(err) {
	case codes.OK:
		return outcome{Result: out.GetValue()}
	case codes.PermissionDenied:
		return outcome{Denial: denialPermissionDenied}
	default:
		return outcome{Denial: fmt.Sprintf("grpc %v", err)}
	}
}

func (n *echoNode) callQUIC(ctx context.Context, t *testing.T) outcome {
	t.Helper()
	payload, err := proto.Marshal(wrapperspb.String(echoInput))
	if err != nil {
		t.Fatalf("quic: marshal: %v", err)
	}
	cfg := n.client.Clone()
	cfg.NextProtos = []string{quicwire.ProtocolV3}
	conn, err := quic.DialAddr(ctx, n.srv.QUICAddr(), cfg, &quic.Config{})
	if err != nil {
		t.Fatalf("quic: dial: %v", err)
	}
	defer func() { _ = conn.CloseWithError(0, "") }()
	stream, err := conn.OpenStreamSync(ctx)
	if err != nil {
		t.Fatalf("quic: open stream: %v", err)
	}
	defer func() { _ = stream.Close() }()
	if err := quicwire.WriteRequest(stream, echoMethod, "", 1, payload); err != nil {
		t.Fatalf("quic: write request: %v", err)
	}
	_, st, body, err := quicwire.ReadResponse(stream)
	if err != nil {
		t.Fatalf("quic: read response: %v", err)
	}
	switch st {
	case quicwire.StatusOK:
		out := &wrapperspb.StringValue{}
		if err := proto.Unmarshal(body, out); err != nil {
			t.Fatalf("quic: unmarshal: %v", err)
		}
		return outcome{Result: out.GetValue()}
	case quicwire.StatusPermissionDenied:
		return outcome{Denial: denialPermissionDenied}
	default:
		return outcome{Denial: fmt.Sprintf("quic status %d: %s", st, body)}
	}
}

func (n *echoNode) callREST(ctx context.Context, t *testing.T) outcome {
	t.Helper()
	hc := &http.Client{Transport: &http.Transport{TLSClientConfig: n.client.Clone()}}
	defer hc.CloseIdleConnections()
	body, err := json.Marshal(echoInput) // the proto JSON form of a StringValue
	if err != nil {
		t.Fatalf("rest: marshal: %v", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+n.srv.RESTAddr()+echoRESTPath, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("rest: request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := hc.Do(req)
	if err != nil {
		t.Fatalf("rest: POST %s: %v", echoRESTPath, err)
	}
	defer func() { _ = resp.Body.Close() }()
	switch resp.StatusCode {
	case http.StatusOK:
		var out string
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			t.Fatalf("rest: decode: %v", err)
		}
		return outcome{Result: out}
	case http.StatusForbidden:
		return outcome{Denial: denialPermissionDenied}
	default:
		return outcome{Denial: fmt.Sprintf("rest status %d", resp.StatusCode)}
	}
}

func (n *echoNode) callMCP(ctx context.Context, t *testing.T) outcome {
	t.Helper()
	httpTransport := &http.Transport{TLSClientConfig: n.client.Clone()}
	defer httpTransport.CloseIdleConnections()
	client := mcpclient.NewClient(mcphttp.New("https://"+n.srv.MCPAddr()+"/mcp", &http.Client{Transport: httpTransport}))
	if err := client.Start(ctx); err != nil {
		t.Fatalf("mcp: start: %v", err)
	}
	defer func() { _ = client.Close() }()
	initReq := mcp.InitializeRequest{}
	initReq.Params.ProtocolVersion = mcp.LATEST_PROTOCOL_VERSION
	initReq.Params.ClientInfo = mcp.Implementation{Name: "e2e-module-test", Version: "1.0.0"}
	if _, err := client.Initialize(ctx, initReq); err != nil {
		t.Fatalf("mcp: initialize: %v", err)
	}
	req := mcp.CallToolRequest{}
	req.Params.Name = echoMCPTool
	req.Params.Arguments = map[string]any{"value": echoInput}
	res, err := client.CallTool(ctx, req)
	if err != nil {
		return outcome{Denial: fmt.Sprintf("mcp call error: %v", err)}
	}
	if res.IsError {
		if p, ok := mcpwire.DecodeErrorPayload(res.StructuredContent); ok && p.Code == mcpwire.CodePermissionDenied {
			return outcome{Denial: denialPermissionDenied}
		}
		return outcome{Denial: fmt.Sprintf("mcp tool error: %+v", res.Content)}
	}
	for _, c := range res.Content {
		if text, ok := c.(mcp.TextContent); ok {
			var out string
			if err := json.Unmarshal([]byte(text.Text), &out); err != nil {
				t.Fatalf("mcp: decode %q: %v", text.Text, err)
			}
			return outcome{Result: out}
		}
	}
	return outcome{Denial: fmt.Sprintf("mcp: no text content: %+v", res.Content)}
}

// assertSameOutcome asserts every transport answered want.
func assertSameOutcome(t *testing.T, got map[string]outcome, want outcome) {
	t.Helper()
	for _, tr := range []string{"unix", "grpc", "quic", "rest", "mcp"} {
		t.Run(tr, func(t *testing.T) {
			if got[tr] != want {
				t.Errorf("answered %+v, want %+v", got[tr], want)
			}
		})
	}
}

// TestModuleTransportE2E_SameResult: with the
// permission, one identity calling the module once per transport gets the
// same result from each, and each call ran the module's handler.
func TestModuleTransportE2E_SameResult(t *testing.T) {
	n := startEchoNode(t)
	n.granted.Store(true)

	got := n.callAll(t)

	assertSameOutcome(t, got, outcome{Result: echoInput + " from alice@acme"})
	if c := n.calls.Load(); c != int32(len(got)) {
		t.Errorf("module handler ran %d times, want %d (once per transport)", c, len(got))
	}
}

// TestModuleTransportE2E_SameDenial: the same
// identity without the permission is refused with the same typed denial on
// every transport, and the module's handler never runs.
func TestModuleTransportE2E_SameDenial(t *testing.T) {
	n := startEchoNode(t)
	n.granted.Store(false)

	got := n.callAll(t)

	assertSameOutcome(t, got, outcome{Denial: denialPermissionDenied})
	if c := n.calls.Load(); c != 0 {
		t.Errorf("module handler ran %d times on a denied caller, want 0", c)
	}
}
