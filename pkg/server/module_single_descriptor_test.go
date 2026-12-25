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

// module_single_descriptor_test.go asserts SPEC row module-single-descriptor
// on one running node: a module that registers one protobuf service
// descriptor, and has no code for any transport, is served on unix, gRPC,
// QUIC, REST and MCP with the permissions its descriptor declares.

package server

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	crand "crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	mcpwire "github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/testutil/moduletest"
)

const (
	// descriptorReader holds kv:get, the permission of Get and List.
	descriptorReader = "reader"
	// descriptorStranger is authenticated and holds no permission.
	descriptorStranger = "stranger"
	// descriptorTenant is the tenant of both callers.
	descriptorTenant = "acme"
)

// publicPingModule is the shared module with its Ping method declared public:
// the one thing a descriptor cannot declare.
type publicPingModule struct{ *moduletest.Module }

func (publicPingModule) PublicGRPCMethods() []string { return []string{moduletest.PingMethod} }

// certNameIdentity authenticates a caller as the common name of the client
// certificate it presented, and refuses one that presented none.
type certNameIdentity struct{}

func (certNameIdentity) Authenticate(ctx context.Context) (*auth.Identity, error) {
	st := auth.TLSStateFromContext(ctx)
	if st == nil || len(st.PeerCertificates) == 0 {
		return nil, auth.ErrNoPeerCertificate
	}
	return &auth.Identity{Subject: st.PeerCertificates[0].Subject.CommonName, TenantID: descriptorTenant}, nil
}

func (certNameIdentity) Name() string { return "test-cert-name" }

// callOutcome is what a caller learns of a unary call, in the one vocabulary
// the five transports' own answers are mapped to.
type callOutcome string

const (
	callServed          callOutcome = "served"
	callUnauthenticated callOutcome = "unauthenticated"
	callDenied          callOutcome = "permission denied"
	callThrottled       callOutcome = "throttled"
)

// descriptorNode is a running node that serves the shared module on unix,
// gRPC, QUIC, REST and MCP.
type descriptorNode struct {
	srv      *Server
	module   *moduletest.Module
	reader   *tls.Config
	stranger *tls.Config
	certless *tls.Config
}

func startDescriptorNode(t *testing.T) *descriptorNode {
	t.Helper()
	serverTLS, clientTLS := selfSignedMTLS(t)
	clientTLS.ServerName = "127.0.0.1" // a unix socket address names no host
	module := moduletest.New()
	mw := authmw.New(
		authtest.NewGrantAuthorizer(map[string][]string{descriptorReader: {string(permission.KVGet)}}),
		authmw.WithRoleResolver(authtest.BuiltInRoles(t)),
		authmw.WithAuthenticator(certNameIdentity{}))
	cfg := testConfigFull(t, protocolFlags{rest: true, grpc: true, quic: true, unix: true, mcp: true},
		filepath.Join(t.TempDir(), "qrdb.sock"))
	srv := New(cfg, newMockKVService(), &mockAdminService{},
		WithTLS(serverTLS), WithAuthMiddleware(mw), WithModule(publicPingModule{module}))
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)

	certless := clientTLS.Clone()
	certless.Certificates = nil
	return &descriptorNode{
		srv:      srv,
		module:   module,
		reader:   clientTLSNamed(t, clientTLS, descriptorReader),
		stranger: clientTLSNamed(t, clientTLS, descriptorStranger),
		certless: certless,
	}
}

// clientTLSNamed is base with a client certificate whose common name is name,
// issued by base's own self-signed certificate, which the node trusts.
func clientTLSNamed(t *testing.T, base *tls.Config, name string) *tls.Config {
	t.Helper()
	issuer := base.Certificates[0]
	parent, err := x509.ParseCertificate(issuer.Certificate[0])
	if err != nil {
		t.Fatalf("parse issuer: %v", err)
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), crand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	der, err := x509.CreateCertificate(crand.Reader, &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: name},
		NotBefore:    parent.NotBefore,
		NotAfter:     parent.NotAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}, parent, &key.PublicKey, issuer.PrivateKey)
	if err != nil {
		t.Fatalf("CreateCertificate for %s: %v", name, err)
	}
	cfg := base.Clone()
	cfg.Certificates = []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}
	return cfg
}

// unaryCall calls a unary method of the module for widget "w1" as the caller
// cfg names. The widget is zero unless the call was served.
type unaryCall func(t *testing.T, cfg *tls.Config, fullMethod string) (moduletest.Widget, callOutcome)

// unaryCalls is the unary call of each transport.
func (n *descriptorNode) unaryCalls() map[string]unaryCall {
	return map[string]unaryCall{
		"unix": n.grpcCall(n.unixTarget()),
		"gRPC": n.grpcCall(n.srv.GRPCAddr()),
		"QUIC": n.quicCall,
		"REST": n.restCall,
		"MCP":  n.mcpCall,
	}
}

func (n *descriptorNode) unixTarget() string { return "unix://" + n.srv.UnixAddr() }

func dialDescriptorNode(t *testing.T, target string, cfg *tls.Config) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(credentials.NewTLS(cfg.Clone())))
	if err != nil {
		t.Fatalf("grpc.NewClient %s: %v", target, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func callContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func (n *descriptorNode) grpcCall(target string) unaryCall {
	return func(t *testing.T, cfg *tls.Config, fullMethod string) (moduletest.Widget, callOutcome) {
		t.Helper()
		out := moduletest.NewResponse()
		err := dialDescriptorNode(t, target, cfg).Invoke(callContext(t), fullMethod, moduletest.NewRequest("w1"), out)
		return moduletest.WidgetOf(out), grpcOutcome(err)
	}
}

func grpcOutcome(err error) callOutcome {
	switch status.Code(err) {
	case codes.OK:
		return callServed
	case codes.Unauthenticated:
		return callUnauthenticated
	case codes.PermissionDenied:
		return callDenied
	case codes.ResourceExhausted:
		return callThrottled
	default:
		return callOutcome(err.Error())
	}
}

func (n *descriptorNode) quicCall(t *testing.T, cfg *tls.Config, fullMethod string) (moduletest.Widget, callOutcome) {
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
	if err := wire.WriteRequest(stream, fullMethod, "", 1, payload); err != nil {
		t.Fatalf("write request: %v", err)
	}
	_, st, body, err := wire.ReadResponse(stream)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	switch st {
	case wire.StatusOK:
		out := moduletest.NewResponse()
		if err := proto.Unmarshal(body, out); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		return moduletest.WidgetOf(out), callServed
	case wire.StatusUnauthenticated:
		return moduletest.Widget{}, callUnauthenticated
	case wire.StatusPermissionDenied:
		return moduletest.Widget{}, callDenied
	case wire.StatusResourceExhausted:
		return moduletest.Widget{}, callThrottled
	default:
		return moduletest.Widget{}, callOutcome(fmt.Sprintf("QUIC status %d", st))
	}
}

// post sends body to url with header added, and returns the response's
// status, headers and body.
func post(t *testing.T, cfg *tls.Config, url, body string, header http.Header) (int, http.Header, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(callContext(t), http.MethodPost, url, strings.NewReader(body))
	if err != nil {
		t.Fatalf("request %s: %v", url, err)
	}
	for name, values := range header {
		req.Header[name] = values
	}
	req.Header.Set("Content-Type", "application/json")
	hc := &http.Client{Transport: &http.Transport{TLSClientConfig: cfg.Clone()}}
	defer hc.CloseIdleConnections()
	resp, err := hc.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	got, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s: %v", url, err)
	}
	return resp.StatusCode, resp.Header, got
}

func widgetFromJSON(t *testing.T, body []byte) moduletest.Widget {
	t.Helper()
	out := moduletest.NewResponse()
	if err := protojson.Unmarshal(body, out); err != nil {
		t.Fatalf("decode %q: %v", body, err)
	}
	return moduletest.WidgetOf(out)
}

// restPost sends the derived REST request of fullMethod: a POST on its name.
func (n *descriptorNode) restPost(t *testing.T, cfg *tls.Config, fullMethod string) (int, []byte) {
	t.Helper()
	code, _, body := post(t, cfg, "https://"+n.srv.RESTAddr()+fullMethod, `{"name":"w1"}`, nil)
	return code, body
}

func (n *descriptorNode) restCall(t *testing.T, cfg *tls.Config, fullMethod string) (moduletest.Widget, callOutcome) {
	t.Helper()
	switch code, body := n.restPost(t, cfg, fullMethod); code {
	case http.StatusOK:
		return widgetFromJSON(t, body), callServed
	case http.StatusUnauthorized:
		return moduletest.Widget{}, callUnauthenticated
	case http.StatusForbidden:
		return moduletest.Widget{}, callDenied
	default:
		return moduletest.Widget{}, callOutcome(fmt.Sprintf("REST %d %s", code, body))
	}
}

// mcpReply is the part of a JSON-RPC reply the test reads.
type mcpReply struct {
	Error *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
	Result struct {
		IsError bool `json:"isError"`
		Content []struct {
			Text string `json:"text"`
		} `json:"content"`
		Tools []struct {
			Name string `json:"name"`
		} `json:"tools"`
		// StructuredContent carries the code of a tool error.
		StructuredContent any `json:"structuredContent"`
	} `json:"result"`
}

// mcpRequest opens an MCP session and sends one request in it. ok is false
// when the endpoint refused the caller with 401, at either step.
func (n *descriptorNode) mcpRequest(t *testing.T, cfg *tls.Config, method, params string) (reply mcpReply, ok bool) {
	t.Helper()
	url := "https://" + n.srv.MCPAddr() + "/mcp"
	header := http.Header{"Accept": {"application/json, text/event-stream"}}
	code, got, body := post(t, cfg, url, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"t","version":"1"}}}`, header)
	if code == http.StatusUnauthorized {
		return mcpReply{}, false
	}
	if code != http.StatusOK {
		t.Fatalf("MCP initialize = %d %s", code, body)
	}
	if id := got.Get("Mcp-Session-Id"); id != "" {
		header.Set("Mcp-Session-Id", id)
	}
	code, _, body = post(t, cfg, url, `{"jsonrpc":"2.0","id":2,"method":"`+method+`","params":`+params+`}`, header)
	if code == http.StatusUnauthorized {
		return mcpReply{}, false
	}
	if code != http.StatusOK {
		t.Fatalf("MCP %s = %d %s", method, code, body)
	}
	if err := json.Unmarshal(body, &reply); err != nil {
		t.Fatalf("MCP %s: decode %q: %v", method, body, err)
	}
	return reply, true
}

// mcpTool is the name of the MCP tool derived for fullMethod.
func mcpTool(fullMethod string) string {
	return strings.NewReplacer("/", "_", ".", "_").Replace(strings.TrimPrefix(fullMethod, "/"))
}

func (n *descriptorNode) mcpCall(t *testing.T, cfg *tls.Config, fullMethod string) (moduletest.Widget, callOutcome) {
	t.Helper()
	reply, ok := n.mcpRequest(t, cfg, "tools/call", `{"name":"`+mcpTool(fullMethod)+`","arguments":{"name":"w1"}}`)
	switch {
	case !ok:
		return moduletest.Widget{}, callUnauthenticated
	case reply.Error != nil:
		return moduletest.Widget{}, callOutcome(fmt.Sprintf("MCP error %d %s", reply.Error.Code, reply.Error.Message))
	case len(reply.Result.Content) != 1:
		return moduletest.Widget{}, callOutcome(fmt.Sprintf("MCP result with %d contents", len(reply.Result.Content)))
	case reply.Result.IsError:
		if p, coded := mcpwire.DecodeErrorPayload(reply.Result.StructuredContent); coded && p.Code == mcpwire.CodePermissionDenied {
			return moduletest.Widget{}, callDenied
		}
		return moduletest.Widget{}, callOutcome("MCP tool error " + reply.Result.Content[0].Text)
	}
	return widgetFromJSON(t, []byte(reply.Result.Content[0].Text)), callServed
}

// listNames calls List for "w1" at target and returns the names it sent and
// how the stream ended.
func (n *descriptorNode) listNames(t *testing.T, target string, cfg *tls.Config) ([]string, callOutcome) {
	t.Helper()
	stream, err := dialDescriptorNode(t, target, cfg).NewStream(callContext(t),
		&grpc.StreamDesc{ServerStreams: true}, moduletest.ListMethod)
	if err != nil {
		t.Fatalf("open List: %v", err)
	}
	// A send to a call the server already refused fails with io.EOF; RecvMsg
	// then returns the refusal.
	if err := stream.SendMsg(moduletest.NewRequest("w1")); err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("send List request: %v", err)
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("close List request: %v", err)
	}
	var names []string
	for {
		out := moduletest.NewResponse()
		err := stream.RecvMsg(out)
		if errors.Is(err, io.EOF) {
			return names, callServed
		}
		if err != nil {
			return names, grpcOutcome(err)
		}
		names = append(names, moduletest.WidgetOf(out).Name)
	}
}

// TestModuleSingleDescriptor_FiveTransports is the acceptance of the shared
// module: its public and its permission-gated unary method on every
// transport, its server stream on unix and gRPC, and no trace of the stream
// on REST and MCP, which carry none.
func TestModuleSingleDescriptor_FiveTransports(t *testing.T) {
	n := startDescriptorNode(t)

	for transport, call := range n.unaryCalls() {
		t.Run(transport, func(t *testing.T) {
			// The public method needs no certificate. MCP is the exception: a
			// tool is anonymous only when the module lists it in
			// PublicMCPTools, so there it needs a caller, but no permission.
			certlessPing := callServed
			if transport == "MCP" {
				certlessPing = callUnauthenticated
			}
			for _, tc := range []struct {
				caller string
				cfg    *tls.Config
				method string
				want   callOutcome
			}{
				{"certless", n.certless, moduletest.PingMethod, certlessPing},
				{descriptorStranger, n.stranger, moduletest.PingMethod, callServed},
				{descriptorReader, n.reader, moduletest.PingMethod, callServed},
				{"certless", n.certless, moduletest.GetMethod, callUnauthenticated},
				{descriptorStranger, n.stranger, moduletest.GetMethod, callDenied},
				{descriptorReader, n.reader, moduletest.GetMethod, callServed},
			} {
				before := n.module.Calls(tc.method)
				got, outcome := call(t, tc.cfg, tc.method)
				if outcome != tc.want {
					t.Errorf("%s by %s = %s, want %s", tc.method, tc.caller, outcome, tc.want)
					continue
				}
				wantCalls := int64(0)
				if tc.want == callServed {
					wantCalls = 1
					if got.Name != "w1" {
						t.Errorf("%s by %s answered %+v, want name w1", tc.method, tc.caller, got)
					}
					// A public method is served without looking at the caller,
					// so only the gated one must name it.
					if tc.method == moduletest.GetMethod && (got.Subject != tc.caller || got.TenantID != descriptorTenant) {
						t.Errorf("%s by %s ran as %+v", tc.method, tc.caller, got)
					}
				}
				if ran := n.module.Calls(tc.method) - before; ran != wantCalls {
					t.Errorf("%s by %s ran the implementation %d times, want %d", tc.method, tc.caller, ran, wantCalls)
				}
			}
		})
	}

	for transport, target := range map[string]string{"unix": n.unixTarget(), "gRPC": n.srv.GRPCAddr()} {
		t.Run(transport+" stream", func(t *testing.T) {
			names, outcome := n.listNames(t, target, n.reader)
			if outcome != callServed || len(names) != moduletest.ListLen {
				t.Fatalf("List by %s = %v, %s; want %d widgets", descriptorReader, names, outcome, moduletest.ListLen)
			}
			for i, name := range names {
				if want := moduletest.ListName("w1", i); name != want {
					t.Errorf("widget %d = %q, want %q", i, name, want)
				}
			}
			before := n.module.Calls(moduletest.ListMethod)
			if names, outcome := n.listNames(t, target, n.stranger); outcome != callDenied || len(names) != 0 {
				t.Errorf("List by %s = %v, %s; want %s", descriptorStranger, names, outcome, callDenied)
			}
			if n.module.Calls(moduletest.ListMethod) != before {
				t.Error("a refused List ran the implementation")
			}
		})
	}

	// The reader holds List's permission, so nothing but its absence can
	// keep the stream from it below.
	t.Run("REST has no stream route", func(t *testing.T) {
		if code, body := n.restPost(t, n.reader, moduletest.ListMethod); code != http.StatusNotFound {
			t.Errorf("POST %s = %d %s, want 404", moduletest.ListMethod, code, body)
		}
	})
	t.Run("MCP has no stream tool", func(t *testing.T) {
		reply, ok := n.mcpRequest(t, n.reader, "tools/list", `{}`)
		if !ok || reply.Error != nil {
			t.Fatalf("tools/list by %s refused: %+v", descriptorReader, reply.Error)
		}
		listed := map[string]bool{}
		for _, tool := range reply.Result.Tools {
			listed[tool.Name] = true
		}
		if !listed[mcpTool(moduletest.GetMethod)] || !listed[mcpTool(moduletest.PingMethod)] {
			t.Errorf("tools/list lacks a unary method's tool: %v", listed)
		}
		if listed[mcpTool(moduletest.ListMethod)] {
			t.Errorf("tools/list has %s", mcpTool(moduletest.ListMethod))
		}
	})
}
