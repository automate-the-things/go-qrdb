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

// module_single_descriptor_test.go is the acceptance of SPEC row
// module-single-descriptor (#2353): a module that implements only the gRPC
// registration answers on all five transports. moduletest.Module embeds
// apimodule.BaseModule and declares Name and RegisterGRPC only; its one
// method's permission is its (qrdb.v1.permission) option. One running node
// serves the same call with the same answer over gRPC, unix, REST, QUIC and
// MCP to a caller granted that permission, and refuses it on each to a
// caller who is not.

package server

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	mcpclient "github.com/mark3labs/mcp-go/client"
	mcpgo "github.com/mark3labs/mcp-go/mcp"
	"github.com/quic-go/quic-go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/testutil/moduletest"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/mcp/mcphttp"
)

// grantOnly grants one permission and refuses every other with
// auth.ErrUnauthorized, as a role authorizer does.
type grantOnly struct{ allow permission.Permission }

func (g grantOnly) Authorize(_ context.Context, _ *auth.Identity, resource, action string) error {
	if permission.Permission(resource+":"+action) == g.allow {
		return nil
	}
	return fmt.Errorf("%s:%s: %w", resource, action, auth.ErrUnauthorized)
}

// singleDescriptorNode is a running node serving all five transports with
// the gRPC-only test module, authenticating callers by client certificate.
type singleDescriptorNode struct {
	srv    *Server
	module *moduletest.Module
	client *tls.Config
}

func startSingleDescriptorNode(t *testing.T, grant permission.Permission) *singleDescriptorNode {
	t.Helper()
	serverTLS, clientTLS := selfSignedMTLS(t)
	mod := moduletest.New()
	mw := authmw.New(grantOnly{allow: grant}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)),
		authmw.WithAuthenticator(peerCertIdentity{}))
	cfg := testConfigFull(t, protocolFlags{rest: true, grpc: true, quic: true, unix: true, mcp: true},
		filepath.Join(t.TempDir(), "qrdb.sock"))
	srv := New(cfg, newMockKVService(), &mockAdminService{},
		WithTLS(serverTLS), WithAuthMiddleware(mw), WithModule(mod))
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)
	clientTLS.ServerName = "127.0.0.1"
	return &singleDescriptorNode{srv: srv, module: mod, client: clientTLS}
}

// transportAnswer is one transport's answer to WidgetService.Get: the
// response value when served, or refused with what the transport said.
type transportAnswer struct {
	value   string
	refused bool
	detail  string
}

func (n *singleDescriptorNode) callGRPCWire(t *testing.T, target string, key string) transportAnswer {
	t.Helper()
	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(credentials.NewTLS(n.client.Clone())))
	if err != nil {
		t.Fatalf("grpc.NewClient %s: %v", target, err)
	}
	defer func() { _ = conn.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	out := moduletest.NewGetResponse()
	if err := conn.Invoke(ctx, moduletest.GetMethod, moduletest.NewGetRequest(key), out); err != nil {
		code := status.Code(err)
		return transportAnswer{refused: code == codes.PermissionDenied, detail: err.Error()}
	}
	return transportAnswer{value: moduletest.ResponseValue(out)}
}

func (n *singleDescriptorNode) callGRPC(t *testing.T, key string) transportAnswer {
	t.Helper()
	return n.callGRPCWire(t, n.srv.GRPCAddr(), key)
}

func (n *singleDescriptorNode) callUnix(t *testing.T, key string) transportAnswer {
	t.Helper()
	return n.callGRPCWire(t, "unix://"+n.srv.UnixAddr(), key)
}

func (n *singleDescriptorNode) callREST(t *testing.T, key string) transportAnswer {
	t.Helper()
	hc := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{TLSClientConfig: n.client.Clone()}}
	defer hc.CloseIdleConnections()
	body, err := json.Marshal(map[string]string{"key": key})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := hc.Post("https://"+n.srv.RESTAddr()+moduletest.GetRESTPath, "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("REST POST: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("REST read body: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		return transportAnswer{refused: resp.StatusCode == http.StatusForbidden, detail: resp.Status + " " + string(raw)}
	}
	var got struct {
		Value string `json:"value"`
	}
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("REST body %q: %v", raw, err)
	}
	return transportAnswer{value: got.Value}
}

func (n *singleDescriptorNode) callQUIC(t *testing.T, key string) transportAnswer {
	t.Helper()
	payload, err := proto.Marshal(moduletest.NewGetRequest(key))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	quicTLS := n.client.Clone()
	quicTLS.NextProtos = []string{wire.ProtocolV3}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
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
	if err := wire.WriteRequest(stream, moduletest.GetMethod, "", 1, payload); err != nil {
		t.Fatalf("write request: %v", err)
	}
	_, st, resp, err := wire.ReadResponse(stream)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	if st != wire.StatusOK {
		return transportAnswer{refused: st == wire.StatusPermissionDenied, detail: "wire status " + strconv.Itoa(int(st)) + " " + string(resp)}
	}
	out := moduletest.NewGetResponse()
	if err := proto.Unmarshal(resp, out); err != nil {
		t.Fatalf("unmarshal QUIC response: %v", err)
	}
	return transportAnswer{value: moduletest.ResponseValue(out)}
}

func (n *singleDescriptorNode) callMCP(t *testing.T, key string) transportAnswer {
	t.Helper()
	hc := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{TLSClientConfig: n.client.Clone()}}
	defer hc.CloseIdleConnections()
	client := mcpclient.NewClient(mcphttp.New("https://"+n.srv.MCPAddr()+"/mcp", hc))
	defer func() { _ = client.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := client.Start(ctx); err != nil {
		t.Fatalf("MCP start: %v", err)
	}
	init := mcpgo.InitializeRequest{}
	init.Params.ProtocolVersion = mcpgo.LATEST_PROTOCOL_VERSION
	init.Params.ClientInfo = mcpgo.Implementation{Name: "module-single-descriptor-test", Version: "1"}
	if _, err := client.Initialize(ctx, init); err != nil {
		t.Fatalf("MCP initialize: %v", err)
	}
	req := mcpgo.CallToolRequest{}
	req.Params.Name = moduletest.GetTool
	req.Params.Arguments = map[string]any{"key": key}
	res, err := client.CallTool(ctx, req)
	if err != nil {
		return transportAnswer{refused: true, detail: err.Error()}
	}
	text := ""
	for _, c := range res.Content {
		if tc, ok := c.(mcpgo.TextContent); ok {
			text += tc.Text
		}
	}
	if res.IsError {
		return transportAnswer{refused: true, detail: text}
	}
	var got struct {
		Value string `json:"value"`
	}
	if err := json.Unmarshal([]byte(text), &got); err != nil {
		t.Fatalf("MCP tool text %q: %v", text, err)
	}
	return transportAnswer{value: got.Value}
}

// callEvery calls WidgetService.Get for key on each of the five transports.
func (n *singleDescriptorNode) callEvery(t *testing.T, key string) map[string]transportAnswer {
	t.Helper()
	return map[string]transportAnswer{
		"gRPC": n.callGRPC(t, key),
		"unix": n.callUnix(t, key),
		"REST": n.callREST(t, key),
		"QUIC": n.callQUIC(t, key),
		"MCP":  n.callMCP(t, key),
	}
}

// assertGRPCOnly fails unless m declares nothing beyond Name and
// RegisterGRPC: no public set, no Go permission table, no auth fallback.
func assertGRPCOnly(t *testing.T, m apimodule.ServiceModule) {
	t.Helper()
	if _, ok := m.(apimodule.GRPCPublicMethodLister); ok {
		t.Fatal("test module declares a public gRPC method set; it must declare nothing beyond RegisterGRPC")
	}
	if _, ok := m.(apimodule.MCPPublicToolLister); ok {
		t.Fatal("test module declares public MCP tools; it must declare nothing beyond RegisterGRPC")
	}
	if _, ok := m.(apimodule.ModuleAuthFallback); ok {
		t.Fatal("test module declares an auth fallback; it must declare nothing beyond RegisterGRPC")
	}
}

// TestModuleSingleDescriptor_AnswersOnAllFiveTransports: a caller granted
// the method's proto-option permission gets the same answer over gRPC,
// unix, REST, QUIC and MCP, and every call reached the module's handler.
func TestModuleSingleDescriptor_AnswersOnAllFiveTransports(t *testing.T) {
	n := startSingleDescriptorNode(t, moduletest.GetPermission)
	assertGRPCOnly(t, n.module)

	const key = "w1"
	answers := n.callEvery(t, key)
	for name, a := range answers {
		if a.value != moduletest.Answer(key) {
			t.Errorf("%s: answer %+v, want value %q", name, a, moduletest.Answer(key))
		}
	}
	if got, want := n.module.Calls(), int32(len(answers)); got != want {
		t.Errorf("module handler ran %d times, want %d (one per transport)", got, want)
	}
}

// TestModuleSingleDescriptor_UnauthorizedRefusedOnEveryTransport: a caller
// authenticated but not granted the method's proto-option permission is
// refused as forbidden on every transport, and the handler never runs.
func TestModuleSingleDescriptor_UnauthorizedRefusedOnEveryTransport(t *testing.T) {
	n := startSingleDescriptorNode(t, permission.KVPut)

	for name, a := range n.callEvery(t, "w1") {
		if !a.refused {
			t.Errorf("%s: a caller without %s got %+v, want a permission refusal", name, moduletest.GetPermission, a)
		} else if a.value != "" {
			t.Errorf("%s: refused call carried a value %q", name, a.value)
		}
		if strings.Contains(a.detail, moduletest.Answer("w1")) {
			t.Errorf("%s: refusal leaked the answer: %s", name, a.detail)
		}
	}
	if got := n.module.Calls(); got != 0 {
		t.Errorf("module handler ran %d times for an unauthorized caller, want 0", got)
	}
}
