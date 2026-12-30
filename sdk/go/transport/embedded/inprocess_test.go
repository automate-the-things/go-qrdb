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

package embedded_test

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/jeremyhahn/go-qrdb/pkg/api/sealedwindow"
	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/testutil/moduletest"
	qrdbv1 "github.com/jeremyhahn/go-qrdb/sdk/go/proto/qrdb/v1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

const (
	inprocReader   = "reader"
	inprocStranger = "stranger"
	inprocTenant   = "acme"
	inprocWait     = 10 * time.Second
	// inprocSubjectKey carries the caller's subject to the gRPC listener of
	// these tests, whose authenticator reads it back.
	inprocSubjectKey = "x-test-subject"
)

// publicPing is the test module with Ping declared public.
type publicPing struct{ *moduletest.Module }

func (publicPing) PublicGRPCMethods() []string { return []string{moduletest.PingMethod} }

// probeModule serves handlers a test supplies, under a service name whose
// methods carry a permission.
type probeModule struct {
	apimodule.BaseModule
	name    string
	service string
	unary   map[string]func(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error)
	streams []grpc.StreamDesc
	public  []string
}

func (m *probeModule) Name() string                { return m.name }
func (m *probeModule) PublicGRPCMethods() []string { return m.public }

func (m *probeModule) RegisterGRPC(reg grpc.ServiceRegistrar) {
	desc := &grpc.ServiceDesc{ServiceName: m.service, HandlerType: (*any)(nil), Streams: m.streams}
	for name, handle := range m.unary {
		desc.Methods = append(desc.Methods, grpc.MethodDesc{
			MethodName: name,
			Handler: func(_ any, ctx context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
				in := &wrapperspb.StringValue{}
				if err := dec(in); err != nil {
					return nil, err
				}
				return handle(ctx, in)
			},
		})
	}
	reg.RegisterService(desc, m)
}

// probeGet is a module whose Get runs handle.
func probeGet(handle func(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error)) *probeModule {
	return &probeModule{
		name:    "probe",
		service: moduletest.ServiceName,
		unary: map[string]func(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error){
			"Get": handle,
		},
	}
}

// probeList is a module whose List, streaming as desc says, runs desc's handler.
func probeList(desc grpc.StreamDesc) *probeModule {
	desc.StreamName = "List"
	return &probeModule{name: "probe", service: moduletest.ServiceName, streams: []grpc.StreamDesc{desc}}
}

// subjectAuthenticator reads the caller the test's gRPC client names.
type subjectAuthenticator struct{}

func (subjectAuthenticator) Name() string { return "test-subject" }

func (subjectAuthenticator) Authenticate(ctx context.Context) (*auth.Identity, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	if v := md.Get(inprocSubjectKey); len(v) == 1 {
		return &auth.Identity{Subject: v[0], TenantID: inprocTenant}, nil
	}
	return nil, nil
}

// inprocMiddleware grants inprocReader the read permission and nobody else
// anything.
func inprocMiddleware(t *testing.T) *authmw.AuthMiddleware {
	t.Helper()
	return authmw.New(
		authtest.NewGrantAuthorizer(map[string][]string{inprocReader: {string(permission.KVGet)}}),
		authmw.WithRoleResolver(authtest.BuiltInRoles(t)),
		authmw.WithAuthenticator(subjectAuthenticator{}),
	)
}

func newInprocTransport(t *testing.T, opts ...embedded.Option) *embedded.Transport {
	t.Helper()
	eng, err := engine.NewMVCCEngine(memory.NewStorage())
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	host := backend.NewLocalBackend(eng)
	t.Cleanup(func() { _ = host.Close() })
	tr, err := embedded.New(&stubKV{}, service.NewAdminService(host), opts...)
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	return tr
}

func newModuleConn(t *testing.T, tr *embedded.Transport, soDualFactor bool, modules ...apimodule.ServiceModule) *embedded.ModuleConn {
	t.Helper()
	conn, err := embedded.NewModuleConn(tr, modules, soDualFactor)
	if err != nil {
		t.Fatalf("NewModuleConn: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// readerConn is a connection to modules on a transport that admits
// inprocReader for reads.
func readerConn(t *testing.T, modules ...apimodule.ServiceModule) *embedded.ModuleConn {
	t.Helper()
	return newModuleConn(t, newInprocTransport(t, embedded.WithAuthMiddleware(inprocMiddleware(t))), false, modules...)
}

// as is the context of an in-process call subject makes; empty is anonymous.
func as(ctx context.Context, subject string) context.Context {
	if subject == "" {
		return ctx
	}
	return auth.WithIdentity(ctx, &auth.Identity{Subject: subject, TenantID: inprocTenant})
}

// listWidgets opens List and reads it to its end. The error is the stream's,
// wherever the connection reports it.
func listWidgets(ctx context.Context, conn grpc.ClientConnInterface, name string) ([]moduletest.Widget, error) {
	stream, err := conn.NewStream(ctx, &grpc.StreamDesc{StreamName: "List", ServerStreams: true}, moduletest.ListMethod)
	if err != nil {
		return nil, err
	}
	if err := stream.SendMsg(moduletest.NewRequest(name)); err != nil {
		return nil, err
	}
	if err := stream.CloseSend(); err != nil {
		return nil, err
	}
	var got []moduletest.Widget
	for {
		msg := moduletest.NewResponse()
		err := stream.RecvMsg(msg)
		if errors.Is(err, io.EOF) {
			return got, nil
		}
		if err != nil {
			return got, err
		}
		got = append(got, moduletest.WidgetOf(msg))
	}
}

func wantCode(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if got := status.Code(err); got != want {
		t.Fatalf("code = %s (%v), want %s", got, err, want)
	}
}

func await(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(inprocWait):
		t.Fatalf("timed out waiting for %s", what)
	}
}

// TestInProcess_ModuleUnary: the test module, which has no embedded code,
// answers in process as the caller its context names.
func TestInProcess_ModuleUnary(t *testing.T) {
	mod := moduletest.New()
	conn := readerConn(t, mod)

	resp := moduletest.NewResponse()
	if err := conn.Invoke(as(t.Context(), inprocReader), moduletest.GetMethod, moduletest.NewRequest("w"), resp); err != nil {
		t.Fatalf("Get: %v", err)
	}
	want := moduletest.Widget{Name: "w", Subject: inprocReader, TenantID: inprocTenant}
	if got := moduletest.WidgetOf(resp); got != want {
		t.Errorf("Get = %+v, want %+v", got, want)
	}
	if got := mod.Calls(moduletest.GetMethod); got != 1 {
		t.Errorf("handler ran %d times, want 1", got)
	}
	if got := mod.Registrations(); got != 1 {
		t.Errorf("RegisterGRPC ran %d times, want 1", got)
	}
}

// TestInProcess_ModuleServerStream: List sends its messages in order and then
// ends.
func TestInProcess_ModuleServerStream(t *testing.T) {
	conn := readerConn(t, moduletest.New())

	got, err := listWidgets(as(t.Context(), inprocReader), conn, "w")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(got) != moduletest.ListLen {
		t.Fatalf("List sent %d widgets, want %d", len(got), moduletest.ListLen)
	}
	for i, w := range got {
		want := moduletest.Widget{Name: moduletest.ListName("w", i), Subject: inprocReader, TenantID: inprocTenant}
		if w != want {
			t.Errorf("widget %d = %+v, want %+v", i, w, want)
		}
	}
}

// dialGRPC serves mod over a gRPC listener behind mw's interceptors.
func dialGRPC(t *testing.T, mw *authmw.AuthMiddleware, mod apimodule.ServiceModule) *grpc.ClientConn {
	t.Helper()
	srv := grpc.NewServer(
		grpc.ChainUnaryInterceptor(mw.UnaryInterceptor()),
		grpc.ChainStreamInterceptor(mw.StreamInterceptor()))
	mod.RegisterGRPC(srv)
	lis := bufconn.Listen(1 << 16)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///inprocess",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// TestInProcess_DeniedLikeGRPC: every refusal has the status the same call
// gets from a gRPC listener behind the same middleware, and no refused call
// reaches the module.
func TestInProcess_DeniedLikeGRPC(t *testing.T) {
	invoke := func(method, name string) func(context.Context, grpc.ClientConnInterface) error {
		return func(ctx context.Context, conn grpc.ClientConnInterface) error {
			return conn.Invoke(ctx, method, moduletest.NewRequest(name), moduletest.NewResponse())
		}
	}
	list := func(ctx context.Context, conn grpc.ClientConnInterface) error {
		_, err := listWidgets(ctx, conn, "w")
		return err
	}
	for _, tc := range []struct {
		name    string
		subject string
		call    func(context.Context, grpc.ClientConnInterface) error
		want    codes.Code
		// codeOnly is set where the message names the transport.
		codeOnly bool
	}{
		{name: "unary without the permission", subject: inprocReader, call: invoke(moduletest.PutMethod, "w"), want: codes.PermissionDenied},
		{name: "unary without any grant", subject: inprocStranger, call: invoke(moduletest.GetMethod, "w"), want: codes.PermissionDenied},
		{name: "stream without the permission", subject: inprocStranger, call: list, want: codes.PermissionDenied},
		{name: "unary without a caller", call: invoke(moduletest.GetMethod, "w"), want: codes.Unauthenticated, codeOnly: true},
		{name: "stream without a caller", call: list, want: codes.Unauthenticated, codeOnly: true},
		{name: "public permission not declared public", call: invoke(moduletest.PingMethod, "w"), want: codes.Unauthenticated, codeOnly: true},
		{name: "unknown method", subject: inprocReader, call: invoke("/"+moduletest.ServiceName+"/Nope", "w"), want: codes.Unimplemented},
		{name: "unknown service", subject: inprocReader, call: invoke("/no.Such/Get", "w"), want: codes.Unimplemented},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mw := inprocMiddleware(t)
			mod := moduletest.New()
			conn := newModuleConn(t, newInprocTransport(t, embedded.WithAuthMiddleware(mw)), false, mod)
			inproc := tc.call(as(t.Context(), tc.subject), conn)

			gctx := t.Context()
			if tc.subject != "" {
				gctx = metadata.AppendToOutgoingContext(gctx, inprocSubjectKey, tc.subject)
			}
			overGRPC := tc.call(gctx, dialGRPC(t, mw, mod))

			wantCode(t, overGRPC, tc.want)
			wantCode(t, inproc, tc.want)
			if got, want := status.Convert(inproc).Message(), status.Convert(overGRPC).Message(); !tc.codeOnly && got != want {
				t.Errorf("in process: %q, over gRPC: %q", got, want)
			}
			for _, m := range []string{moduletest.PingMethod, moduletest.GetMethod, moduletest.PutMethod, moduletest.ListMethod} {
				if n := mod.Calls(m); n != 0 {
					t.Errorf("a refused call reached %s %d times", m, n)
				}
			}
		})
	}
}

// TestInProcess_HandlerErrorLikeGRPC: the module's own error arrives with the
// status it has over gRPC.
func TestInProcess_HandlerErrorLikeGRPC(t *testing.T) {
	mw := inprocMiddleware(t)
	mod := moduletest.New()
	inproc := newModuleConn(t, newInprocTransport(t, embedded.WithAuthMiddleware(mw)), false, mod)
	overGRPC := dialGRPC(t, mw, mod)
	gctx := metadata.AppendToOutgoingContext(t.Context(), inprocSubjectKey, inprocReader)

	for name, call := range map[string]func(context.Context, grpc.ClientConnInterface) error{
		"unary": func(ctx context.Context, c grpc.ClientConnInterface) error {
			return c.Invoke(ctx, moduletest.GetMethod, moduletest.NewRequest(""), moduletest.NewResponse())
		},
		"stream": func(ctx context.Context, c grpc.ClientConnInterface) error {
			_, err := listWidgets(ctx, c, "")
			return err
		},
	} {
		got, want := call(as(t.Context(), inprocReader), inproc), call(gctx, overGRPC)
		wantCode(t, got, codes.InvalidArgument)
		if g, w := status.Convert(got).Message(), status.Convert(want).Message(); g != w {
			t.Errorf("%s: in process %q, over gRPC %q", name, g, w)
		}
	}
}

// TestInProcess_PublicMethod: a method declared public answers a caller with
// no identity, and does not see one that has.
func TestInProcess_PublicMethod(t *testing.T) {
	conn := readerConn(t, publicPing{moduletest.New()})
	for _, subject := range []string{"", inprocReader} {
		resp := moduletest.NewResponse()
		if err := conn.Invoke(as(t.Context(), subject), moduletest.PingMethod, moduletest.NewRequest("w"), resp); err != nil {
			t.Fatalf("Ping as %q: %v", subject, err)
		}
		if got, want := moduletest.WidgetOf(resp), (moduletest.Widget{Name: "w"}); got != want {
			t.Errorf("Ping as %q = %+v, want %+v", subject, got, want)
		}
	}
	// The declaration covers Ping alone.
	wantCode(t, conn.Invoke(t.Context(), moduletest.GetMethod, moduletest.NewRequest("w"), moduletest.NewResponse()), codes.Unauthenticated)
}

// TestInProcess_StreamingMismatch: a method is called only the way it is
// declared.
func TestInProcess_StreamingMismatch(t *testing.T) {
	conn := readerConn(t, moduletest.New())
	ctx := as(t.Context(), inprocReader)
	wantCode(t, conn.Invoke(ctx, moduletest.ListMethod, moduletest.NewRequest("w"), moduletest.NewResponse()), codes.Unimplemented)
	_, err := conn.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true}, moduletest.GetMethod)
	wantCode(t, err, codes.Unimplemented)
}

// TestInProcess_TenantIsTheCallers: a handler acts for its caller's tenant,
// not for one the context of the call names.
func TestInProcess_TenantIsTheCallers(t *testing.T) {
	var seen string
	conn := readerConn(t, probeGet(func(ctx context.Context, in *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
		seen = tenant.FromContext(ctx)
		return in, nil
	}))
	ctx := tenant.WithTenantID(as(t.Context(), inprocReader), "someone-else")
	if err := conn.Invoke(ctx, moduletest.GetMethod, wrapperspb.String("w"), &wrapperspb.StringValue{}); err != nil {
		t.Fatalf("Get: %v", err)
	}
	if seen != inprocTenant {
		t.Errorf("handler acted for tenant %q, want %q", seen, inprocTenant)
	}
}

// TestInProcess_CopiesMessages: neither side sees what the other does to a
// message after the call.
func TestInProcess_CopiesMessages(t *testing.T) {
	kept := &wrapperspb.StringValue{Value: "kept"}
	conn := readerConn(t, probeGet(func(_ context.Context, in *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
		in.Value = "changed by the handler"
		return kept, nil
	}))
	req, resp := wrapperspb.String("request"), wrapperspb.String("stale")
	if err := conn.Invoke(as(t.Context(), inprocReader), moduletest.GetMethod, req, resp); err != nil {
		t.Fatalf("Get: %v", err)
	}
	if req.GetValue() != "request" {
		t.Errorf("the handler changed the caller's request to %q", req.GetValue())
	}
	if resp.GetValue() != "kept" {
		t.Errorf("response = %q, want %q", resp.GetValue(), "kept")
	}
	resp.Value = "changed by the caller"
	if kept.GetValue() != "kept" {
		t.Errorf("the caller changed the handler's message to %q", kept.GetValue())
	}
	// A message of another type is refused, not half copied.
	err := conn.Invoke(as(t.Context(), inprocReader), moduletest.GetMethod, wrapperspb.Bool(true), resp)
	wantCode(t, err, codes.Internal)
}

// TestInProcess_Metadata: outgoing metadata, header, trailer, peer and
// database arrive as over gRPC, and a handler does not inherit the metadata of
// a call its caller is itself serving.
func TestInProcess_Metadata(t *testing.T) {
	conn := readerConn(t, probeGet(func(ctx context.Context, _ *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
		in, _ := metadata.FromIncomingContext(ctx)
		if out, _ := metadata.FromOutgoingContext(ctx); len(out) != 0 {
			return nil, status.Error(codes.Internal, "the caller's outgoing metadata leaked into the handler's")
		}
		if err := grpc.SetHeader(ctx, metadata.Pairs("h", "1")); err != nil {
			return nil, err
		}
		if err := grpc.SetTrailer(ctx, metadata.Pairs("t", "2")); err != nil {
			return nil, err
		}
		return wrapperspb.String(strings.Join(in.Get("k"), ",") + "|" + strings.Join(in.Get("outer"), ",") + "|" + tenant.DatabaseFromContext(ctx)), nil
	}))
	ctx := metadata.NewIncomingContext(as(t.Context(), inprocReader), metadata.Pairs("outer", "x"))
	ctx = metadata.AppendToOutgoingContext(ctx, "k", "v", "x-qrdb-database", "orders")
	var (
		header, trailer metadata.MD
		p               peer.Peer
		resp            wrapperspb.StringValue
	)
	if err := conn.Invoke(ctx, moduletest.GetMethod, wrapperspb.String(""), &resp, grpc.Header(&header), grpc.Trailer(&trailer), grpc.Peer(&p)); err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got := resp.GetValue(); got != "v||orders" {
		t.Errorf("handler saw %q, want %q", got, "v||orders")
	}
	if got := header.Get("h"); len(got) != 1 || got[0] != "1" {
		t.Errorf("header = %v", header)
	}
	if got := trailer.Get("t"); len(got) != 1 || got[0] != "2" {
		t.Errorf("trailer = %v", trailer)
	}
	if p.Addr == nil || p.Addr.String() != "in-process" {
		t.Errorf("peer = %v, want in-process", p.Addr)
	}
}

// staticCreds are per-RPC credentials.
type staticCreds struct{}

func (staticCreds) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer x"}, nil
}
func (staticCreds) RequireTransportSecurity() bool { return false }

// TestInProcess_PerRPCCredentialsRefused: dropping them silently would run the
// call as the caller of the context.
func TestInProcess_PerRPCCredentialsRefused(t *testing.T) {
	mod := moduletest.New()
	conn := readerConn(t, mod)
	err := conn.Invoke(as(t.Context(), inprocReader), moduletest.GetMethod, moduletest.NewRequest("w"), moduletest.NewResponse(), grpc.PerRPCCredentials(staticCreds{}))
	wantCode(t, err, codes.InvalidArgument)
	if n := mod.Calls(moduletest.GetMethod); n != 0 {
		t.Errorf("the refused call reached the module %d times", n)
	}
}

// TestInProcess_HandlerPanic: a panic is an Internal error that does not
// repeat the panic's text, and the connection keeps serving.
func TestInProcess_HandlerPanic(t *testing.T) {
	for name, tc := range map[string]struct {
		mod  *probeModule
		call func(context.Context, *embedded.ModuleConn) error
	}{
		"unary": {
			mod: probeGet(func(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error) { panic("secret") }),
			call: func(ctx context.Context, c *embedded.ModuleConn) error {
				return c.Invoke(ctx, moduletest.GetMethod, wrapperspb.String(""), &wrapperspb.StringValue{})
			},
		},
		"stream": {
			mod: probeList(grpc.StreamDesc{ServerStreams: true, Handler: func(any, grpc.ServerStream) error { panic("secret") }}),
			call: func(ctx context.Context, c *embedded.ModuleConn) error {
				_, err := listWidgets(ctx, c, "w")
				return err
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			conn := readerConn(t, tc.mod)
			for range 2 {
				err := tc.call(as(t.Context(), inprocReader), conn)
				wantCode(t, err, codes.Internal)
				if strings.Contains(err.Error(), "secret") {
					t.Errorf("the panic's text reached the caller: %v", err)
				}
			}
		})
	}
}

// TestInProcess_Cancel: a call that is already cancelled does not start, and
// cancelling a running one reaches its handler and its caller.
func TestInProcess_Cancel(t *testing.T) {
	t.Run("before the call", func(t *testing.T) {
		mod := moduletest.New()
		conn := readerConn(t, mod)
		ctx, cancel := context.WithCancel(as(t.Context(), inprocReader))
		cancel()
		wantCode(t, conn.Invoke(ctx, moduletest.GetMethod, moduletest.NewRequest("w"), moduletest.NewResponse()), codes.Canceled)
		if n := mod.Calls(moduletest.GetMethod); n != 0 {
			t.Errorf("the cancelled call reached the module %d times", n)
		}
	})
	t.Run("unary", func(t *testing.T) {
		ctx, cancel := context.WithCancel(as(t.Context(), inprocReader))
		defer cancel()
		conn := readerConn(t, probeGet(func(ctx context.Context, _ *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
			cancel()
			<-ctx.Done()
			return nil, ctx.Err()
		}))
		wantCode(t, conn.Invoke(ctx, moduletest.GetMethod, wrapperspb.String(""), &wrapperspb.StringValue{}), codes.Canceled)
	})
	t.Run("stream", func(t *testing.T) {
		ended := make(chan struct{})
		conn := readerConn(t, blockingList(ended))
		ctx, cancel := context.WithCancel(as(t.Context(), inprocReader))
		defer cancel()
		stream := openList(t, ctx, conn)
		cancel()
		wantCode(t, stream.RecvMsg(&wrapperspb.StringValue{}), codes.Canceled)
		await(t, ended, "the handler to end")
	})
}

// blockingList is a module whose List sends one message, waits for its
// context to end, and closes ended.
func blockingList(ended chan struct{}) *probeModule {
	return probeList(grpc.StreamDesc{ServerStreams: true, Handler: func(_ any, s grpc.ServerStream) error {
		defer close(ended)
		if err := s.SendMsg(wrapperspb.String("first")); err != nil {
			return err
		}
		<-s.Context().Done()
		return s.Context().Err()
	}})
}

// openList opens a blockingList stream and reads its first message.
func openList(t *testing.T, ctx context.Context, conn *embedded.ModuleConn) grpc.ClientStream {
	t.Helper()
	stream, err := conn.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true}, moduletest.ListMethod)
	if err != nil {
		t.Fatalf("NewStream: %v", err)
	}
	var msg wrapperspb.StringValue
	if err := stream.RecvMsg(&msg); err != nil || msg.GetValue() != "first" {
		t.Fatalf("first message = %q, %v", msg.GetValue(), err)
	}
	return stream
}

// TestInProcess_ClientAndBidiStreams: the two other streaming shapes are
// carried the same way.
func TestInProcess_ClientAndBidiStreams(t *testing.T) {
	const messages = 40 // more than a stream buffers
	t.Run("client streaming", func(t *testing.T) {
		conn := readerConn(t, probeList(grpc.StreamDesc{ClientStreams: true, Handler: func(_ any, s grpc.ServerStream) error {
			var n int64
			for {
				err := s.RecvMsg(&wrapperspb.Int64Value{})
				if errors.Is(err, io.EOF) {
					return s.SendMsg(wrapperspb.Int64(n))
				}
				if err != nil {
					return err
				}
				n++
			}
		}}))
		stream, err := conn.NewStream(as(t.Context(), inprocReader), &grpc.StreamDesc{ClientStreams: true}, moduletest.ListMethod)
		if err != nil {
			t.Fatalf("NewStream: %v", err)
		}
		for i := range messages {
			if err := stream.SendMsg(wrapperspb.Int64(int64(i))); err != nil {
				t.Fatalf("send %d: %v", i, err)
			}
		}
		if err := stream.CloseSend(); err != nil {
			t.Fatalf("CloseSend: %v", err)
		}
		var got wrapperspb.Int64Value
		if err := stream.RecvMsg(&got); err != nil || got.GetValue() != messages {
			t.Fatalf("answer = %d, %v, want %d", got.GetValue(), err, messages)
		}
		if err := stream.RecvMsg(&got); !errors.Is(err, io.EOF) {
			t.Errorf("after the answer: %v, want io.EOF", err)
		}
		wantCode(t, stream.SendMsg(wrapperspb.Int64(1)), codes.Internal)
	})
	t.Run("bidirectional", func(t *testing.T) {
		conn := readerConn(t, probeList(grpc.StreamDesc{ClientStreams: true, ServerStreams: true, Handler: func(_ any, s grpc.ServerStream) error {
			s.SetTrailer(metadata.Pairs("t", "end"))
			if err := s.SendHeader(metadata.Pairs("h", "start")); err != nil {
				return err
			}
			for {
				var in wrapperspb.Int64Value
				err := s.RecvMsg(&in)
				if errors.Is(err, io.EOF) {
					return nil
				}
				if err != nil {
					return err
				}
				if err := s.SendMsg(wrapperspb.Int64(-in.GetValue())); err != nil {
					return err
				}
			}
		}}))
		stream, err := conn.NewStream(as(t.Context(), inprocReader), &grpc.StreamDesc{ClientStreams: true, ServerStreams: true}, moduletest.ListMethod)
		if err != nil {
			t.Fatalf("NewStream: %v", err)
		}
		if header, err := stream.Header(); err != nil || len(header.Get("h")) != 1 {
			t.Fatalf("header = %v, %v", header, err)
		}
		var got wrapperspb.Int64Value
		for i := range int64(messages) {
			if err := stream.SendMsg(wrapperspb.Int64(i)); err != nil {
				t.Fatalf("send %d: %v", i, err)
			}
			if err := stream.RecvMsg(&got); err != nil || got.GetValue() != -i {
				t.Fatalf("answer %d = %d, %v", i, got.GetValue(), err)
			}
		}
		if err := stream.CloseSend(); err != nil {
			t.Fatalf("CloseSend: %v", err)
		}
		if err := stream.RecvMsg(&got); !errors.Is(err, io.EOF) {
			t.Fatalf("after CloseSend: %v, want io.EOF", err)
		}
		if got := stream.Trailer().Get("t"); len(got) != 1 || got[0] != "end" {
			t.Errorf("trailer = %v", stream.Trailer())
		}
	})
}

// TestInProcess_Closed: a closed connection and a closed transport refuse
// every call, public or not.
func TestInProcess_Closed(t *testing.T) {
	for name, closeIt := range map[string]func(*embedded.ModuleConn, *embedded.Transport) error{
		"connection": func(c *embedded.ModuleConn, _ *embedded.Transport) error { return c.Close() },
		"transport":  func(_ *embedded.ModuleConn, tr *embedded.Transport) error { return tr.Close() },
	} {
		t.Run(name, func(t *testing.T) {
			tr := newInprocTransport(t, embedded.WithAuthMiddleware(inprocMiddleware(t)))
			conn := newModuleConn(t, tr, false, publicPing{moduletest.New()})
			if err := closeIt(conn, tr); err != nil {
				t.Fatalf("close: %v", err)
			}
			ctx := as(t.Context(), inprocReader)
			_, listErr := listWidgets(ctx, conn, "w")
			for method, err := range map[string]error{
				"Get":  conn.Invoke(ctx, moduletest.GetMethod, moduletest.NewRequest("w"), moduletest.NewResponse()),
				"Ping": conn.Invoke(ctx, moduletest.PingMethod, moduletest.NewRequest("w"), moduletest.NewResponse()),
				"List": listErr,
			} {
				var closed *transport.ClosedError
				if !errors.As(err, &closed) || status.Code(err) != codes.Unavailable {
					t.Errorf("%s: %v, want Unavailable over *transport.ClosedError", method, err)
				}
			}
		})
	}
}

// TestInProcess_CloseEndsCalls: Close ends the calls in progress and returns
// after their handlers have.
func TestInProcess_CloseEndsCalls(t *testing.T) {
	t.Run("stream", func(t *testing.T) {
		ended := make(chan struct{})
		conn := readerConn(t, blockingList(ended))
		stream := openList(t, as(t.Context(), inprocReader), conn)
		if err := conn.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		select {
		case <-ended:
		default:
			t.Error("Close returned while the handler was running")
		}
		var closed *transport.ClosedError
		if err := stream.RecvMsg(&wrapperspb.StringValue{}); !errors.As(err, &closed) {
			t.Errorf("RecvMsg = %v, want *transport.ClosedError", err)
		}
	})
	t.Run("unary", func(t *testing.T) {
		started := make(chan struct{})
		var ended atomic.Bool
		conn := readerConn(t, probeGet(func(ctx context.Context, _ *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
			close(started)
			<-ctx.Done()
			ended.Store(true)
			return nil, ctx.Err()
		}))
		ctx := as(t.Context(), inprocReader)
		result := make(chan error, 1)
		go func() {
			result <- conn.Invoke(ctx, moduletest.GetMethod, wrapperspb.String(""), &wrapperspb.StringValue{})
		}()
		await(t, started, "the handler to start")
		if err := conn.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if !ended.Load() {
			t.Error("Close returned while the handler was running")
		}
		var closed *transport.ClosedError
		if err := <-result; !errors.As(err, &closed) || status.Code(err) != codes.Unavailable {
			t.Errorf("Invoke = %v, want Unavailable over *transport.ClosedError", err)
		}
	})
}

// TestInProcess_UnaryAnswerAfterTheCallEnded: a call that ended while its
// handler ran fails as it does over a listener, also when the handler then
// answers without an error, and the caller's reply stays as it was.
func TestInProcess_UnaryAnswerAfterTheCallEnded(t *testing.T) {
	for name, tc := range map[string]struct {
		withContext func(context.Context) (context.Context, context.CancelFunc)
		end         func(*embedded.ModuleConn, context.CancelFunc)
		want        codes.Code
		closed      bool
	}{
		"canceled": {
			withContext: context.WithCancel,
			end:         func(_ *embedded.ModuleConn, cancel context.CancelFunc) { cancel() },
			want:        codes.Canceled,
		},
		"deadline exceeded": {
			withContext: func(ctx context.Context) (context.Context, context.CancelFunc) {
				return context.WithTimeout(ctx, 50*time.Millisecond)
			},
			end:  func(*embedded.ModuleConn, context.CancelFunc) {},
			want: codes.DeadlineExceeded,
		},
		"connection closed": {
			withContext: context.WithCancel,
			end:         func(c *embedded.ModuleConn, _ context.CancelFunc) { _ = c.Close() },
			want:        codes.Unavailable,
			closed:      true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			started := make(chan struct{})
			conn := readerConn(t, probeGet(func(ctx context.Context, _ *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
				close(started)
				<-ctx.Done()
				return wrapperspb.String("late"), nil
			}))
			ctx, cancel := tc.withContext(as(t.Context(), inprocReader))
			defer cancel()
			reply := wrapperspb.String("before")
			result := make(chan error, 1)
			go func() {
				result <- conn.Invoke(ctx, moduletest.GetMethod, wrapperspb.String(""), reply)
			}()
			await(t, started, "the handler to start")
			tc.end(conn, cancel)

			err := <-result
			wantCode(t, err, tc.want)
			var closed *transport.ClosedError
			if errors.As(err, &closed) != tc.closed {
				t.Errorf("Invoke = %v, over *transport.ClosedError: want %t", err, tc.closed)
			}
			if got := reply.GetValue(); got != "before" {
				t.Errorf("reply = %q after a failed call, want it unchanged", got)
			}
		})
	}
}

// sealedProbe is a node whose barrier is sealed.
type sealedProbe struct{}

func (sealedProbe) IsSealed() bool { return true }

func wantSealedStatus(t *testing.T, err error) {
	t.Helper()
	wantCode(t, err, codes.Unavailable)
	st := status.Convert(err)
	if st.Message() != sealedwindow.SealedMessage {
		t.Errorf("message = %q, want %q", st.Message(), sealedwindow.SealedMessage)
	}
	for _, d := range st.Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok && info.GetReason() == sealedwindow.ReasonSealed {
			return
		}
	}
	t.Errorf("details %v name no %s reason", st.Details(), sealedwindow.ReasonSealed)
}

// TestInProcess_Sealed: a sealed node refuses its modules' methods, public
// ones included, with the status its listeners give.
func TestInProcess_Sealed(t *testing.T) {
	mod := moduletest.New()
	tr := newInprocTransport(t, embedded.WithAuthMiddleware(inprocMiddleware(t)), embedded.WithSealProbe(sealedProbe{}))
	conn := newModuleConn(t, tr, false, publicPing{mod})
	ctx := as(t.Context(), inprocReader)
	for _, method := range []string{moduletest.GetMethod, moduletest.PingMethod} {
		err := conn.Invoke(ctx, method, moduletest.NewRequest("w"), moduletest.NewResponse())
		wantSealedStatus(t, err)
		var sealed *embedded.BarrierSealedError
		if !errors.As(err, &sealed) {
			t.Errorf("%s: %v does not unwrap to *BarrierSealedError", method, err)
		}
		if n := mod.Calls(method); n != 0 {
			t.Errorf("%s reached the module %d times on a sealed node", method, n)
		}
	}
	_, err := listWidgets(ctx, conn, "w")
	wantSealedStatus(t, err)
}

// TestInProcess_SealEndsStream: a seal ends the streams that are open.
func TestInProcess_SealEndsStream(t *testing.T) {
	streams := clusterseal.NewStreams()
	ended := make(chan struct{})
	tr := newInprocTransport(t, embedded.WithAuthMiddleware(inprocMiddleware(t)), embedded.WithSealStreams(streams))
	conn := newModuleConn(t, tr, false, blockingList(ended))
	stream := openList(t, as(t.Context(), inprocReader), conn)
	if streams.Len() != 1 {
		t.Fatalf("%d seal subscriptions, want 1", streams.Len())
	}

	streams.EndAll(&embedded.BarrierSealedError{})
	wantSealedStatus(t, stream.RecvMsg(&wrapperspb.StringValue{}))
	await(t, ended, "the handler to end")
	if err := conn.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if streams.Len() != 0 {
		t.Errorf("%d seal subscriptions left after the stream", streams.Len())
	}
}

// soMethod is a method of the node's own API whose permission needs the
// Security Officer.
func soMethod(t *testing.T) (method string, perm permission.Permission) {
	t.Helper()
	desc, err := protoregistry.GlobalFiles.FindDescriptorByName("qrdb.v1.QRDBService")
	if err != nil {
		t.Fatalf("find QRDBService: %v", err)
	}
	methods := desc.(protoreflect.ServiceDescriptor).Methods()
	for i := range methods.Len() {
		p, _ := proto.GetExtension(methods.Get(i).Options(), qrdbv1.E_Permission).(string)
		if _, ok := authmw.SOPermissions[permission.Permission(p)]; ok {
			return string(methods.Get(i).Name()), permission.Permission(p)
		}
	}
	t.Fatal("no QRDBService method carries a Security Officer permission")
	return "", ""
}

// TestInProcess_SOGatedMethod: with dual factor on, a Security Officer method
// is refused even to a caller who holds its permission, because an in-process
// call cannot carry the PIN; with it off, the permission decides.
func TestInProcess_SOGatedMethod(t *testing.T) {
	name, perm := soMethod(t)
	mw := authmw.New(
		authtest.NewGrantAuthorizer(map[string][]string{inprocReader: {string(perm)}}),
		authmw.WithRoleResolver(authtest.BuiltInRoles(t)))
	for _, dualFactor := range []bool{true, false} {
		var calls int
		mod := &probeModule{
			name:    "so",
			service: "qrdb.v1.QRDBService",
			unary: map[string]func(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error){
				name: func(_ context.Context, in *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
					calls++
					return in, nil
				},
			},
		}
		conn := newModuleConn(t, newInprocTransport(t, embedded.WithAuthMiddleware(mw)), dualFactor, mod)
		err := conn.Invoke(as(t.Context(), inprocReader), "/qrdb.v1.QRDBService/"+name, wrapperspb.String(""), &wrapperspb.StringValue{})
		if !dualFactor {
			if err != nil || calls != 1 {
				t.Errorf("without dual factor: %v after %d calls, want one served", err, calls)
			}
			continue
		}
		var factor *authmw.SOFactorError
		if !errors.As(err, &factor) || factor.Reason != authmw.SOReasonInsecureTransport {
			t.Errorf("with dual factor: %v, want *SOFactorError %v", err, authmw.SOReasonInsecureTransport)
		}
		if calls != 0 {
			t.Errorf("the refused call reached the module")
		}
	}
}

// hookAuthorizer admits every caller and runs during first, inside Admit.
type hookAuthorizer struct {
	auth.NoopAuthorizer
	during func()
}

func (a *hookAuthorizer) Authorize(ctx context.Context, id *auth.Identity, resource, action string) error {
	a.during()
	return a.NoopAuthorizer.Authorize(ctx, id, resource, action)
}

// switchProbe is a node a test seals.
type switchProbe struct{ sealed atomic.Bool }

func (p *switchProbe) IsSealed() bool { return p.sealed.Load() }

// awaitingProbe is a node that awaits its admin credential.
type awaitingProbe struct{}

func (awaitingProbe) AwaitingAdminCredential() bool { return true }

// callUnaryAndStream calls Get and List and returns the error of each.
func callUnaryAndStream(ctx context.Context, conn grpc.ClientConnInterface) map[string]error {
	_, listErr := listWidgets(ctx, conn, "w")
	return map[string]error{
		moduletest.GetMethod:  conn.Invoke(ctx, moduletest.GetMethod, moduletest.NewRequest("w"), moduletest.NewResponse()),
		moduletest.ListMethod: listErr,
	}
}

// TestInProcess_ClosedDuringAdmission: a call admitted while the connection
// closes is refused, and leaves no seal subscription.
func TestInProcess_ClosedDuringAdmission(t *testing.T) {
	for _, method := range []string{moduletest.GetMethod, moduletest.ListMethod} {
		t.Run(method, func(t *testing.T) {
			var conn *embedded.ModuleConn
			mw := authmw.New(&hookAuthorizer{during: func() { _ = conn.Close() }}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)))
			streams := clusterseal.NewStreams()
			mod := moduletest.New()
			conn = newModuleConn(t, newInprocTransport(t, embedded.WithAuthMiddleware(mw), embedded.WithSealStreams(streams)), false, mod)
			ctx := as(t.Context(), inprocReader)
			var err error
			if method == moduletest.GetMethod {
				err = conn.Invoke(ctx, method, moduletest.NewRequest("w"), moduletest.NewResponse())
			} else {
				_, err = conn.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true}, method)
			}
			var closed *transport.ClosedError
			if !errors.As(err, &closed) || status.Code(err) != codes.Unavailable {
				t.Errorf("error = %v, want Unavailable over *transport.ClosedError", err)
			}
			if n := mod.Calls(method); n != 0 {
				t.Errorf("the refused call reached the module %d times", n)
			}
			if n := streams.Len(); n != 0 {
				t.Errorf("%d seal subscriptions left", n)
			}
		})
	}
}

// TestInProcess_SealedDuringAdmission: a seal that lands after a stream was
// admitted refuses the stream before its handler starts.
func TestInProcess_SealedDuringAdmission(t *testing.T) {
	probe := &switchProbe{}
	mw := authmw.New(&hookAuthorizer{during: func() { probe.sealed.Store(true) }}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)))
	streams := clusterseal.NewStreams()
	mod := moduletest.New()
	conn := newModuleConn(t, newInprocTransport(t, embedded.WithAuthMiddleware(mw), embedded.WithSealStreams(streams), embedded.WithSealProbe(probe)), false, mod)
	_, err := conn.NewStream(as(t.Context(), inprocReader), &grpc.StreamDesc{ServerStreams: true}, moduletest.ListMethod)
	wantSealedStatus(t, err)
	if n := mod.Calls(moduletest.ListMethod); n != 0 {
		t.Errorf("the refused stream reached the module %d times", n)
	}
	if n := streams.Len(); n != 0 {
		t.Errorf("%d seal subscriptions left", n)
	}
}

// scopeAuthorizer admits every caller and keeps the scope of each decision.
type scopeAuthorizer struct {
	auth.NoopAuthorizer
	seen []string
}

func (a *scopeAuthorizer) Authorize(ctx context.Context, id *auth.Identity, resource, action string) error {
	in, _ := metadata.FromIncomingContext(ctx)
	a.seen = append(a.seen, tenant.FromContext(ctx)+"/"+tenant.DatabaseFromContext(ctx)+"/"+strings.Join(in.Get("k"), ","))
	return a.NoopAuthorizer.Authorize(ctx, id, resource, action)
}

// TestInProcess_AdmittedUnderTheHandlersScope: admission decides on the
// tenant, the database and the metadata the handler runs with, not on the
// scope of a call the caller is itself serving.
func TestInProcess_AdmittedUnderTheHandlersScope(t *testing.T) {
	authz := &scopeAuthorizer{}
	mw := authmw.New(authz, authmw.WithRoleResolver(authtest.BuiltInRoles(t)))
	conn := newModuleConn(t, newInprocTransport(t, embedded.WithAuthMiddleware(mw)), false, moduletest.New())
	ctx := tenant.WithDatabase(as(t.Context(), inprocReader), "outer")
	ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("k", "outer"))
	ctx = metadata.AppendToOutgoingContext(ctx, "k", "v", "x-qrdb-database", "orders")
	for method, err := range callUnaryAndStream(ctx, conn) {
		if err != nil {
			t.Errorf("%s: %v", method, err)
		}
	}
	if len(authz.seen) < 2 {
		t.Fatalf("%d decisions, want one for each of the two calls", len(authz.seen))
	}
	for _, got := range authz.seen {
		if want := inprocTenant + "/orders/v"; got != want {
			t.Errorf("admission saw %q, want %q", got, want)
		}
	}
}

// TestInProcess_BinderSeesNoOutgoingMetadata: a context binder, which may
// authenticate the caller, is not shown the call's outgoing metadata as if a
// client had sent it.
func TestInProcess_BinderSeesNoOutgoingMetadata(t *testing.T) {
	bound := 0
	tr := newInprocTransport(t, embedded.WithAuthMiddleware(inprocMiddleware(t)),
		embedded.WithContextBinder(func(ctx context.Context) (context.Context, error) {
			bound++
			if in, _ := metadata.FromIncomingContext(ctx); len(in) != 0 {
				t.Errorf("the binder saw incoming metadata %v", in)
			}
			return ctx, nil
		}))
	ctx := metadata.AppendToOutgoingContext(as(t.Context(), inprocReader), "k", "v")
	for method, err := range callUnaryAndStream(ctx, newModuleConn(t, tr, false, moduletest.New())) {
		if err != nil {
			t.Errorf("%s: %v", method, err)
		}
	}
	if bound != 2 {
		t.Errorf("the binder ran %d times, want 2", bound)
	}
}

// refusalRegistry is a service registry that refuses as refuse says.
type refusalRegistry struct {
	service.Registry
	refuse func(tenantID, db string) error
}

func (r *refusalRegistry) StreamRefusal(tenantID, db string) error { return r.refuse(tenantID, db) }

// sealedDatabase refuses the database db of every tenant.
func sealedDatabase(db string) *refusalRegistry {
	return &refusalRegistry{refuse: func(tenantID, got string) error {
		if got == db {
			return &service.BarrierSealedError{TenantID: tenantID}
		}
		return nil
	}}
}

// TestInProcess_SealedDatabaseFromMetadata: a call that selects a sealed
// database through its metadata is refused before it reaches the module, and
// one that selects another database is served.
func TestInProcess_SealedDatabaseFromMetadata(t *testing.T) {
	for name, opts := range map[string][]embedded.Option{
		"with seal streams":    {embedded.WithSealStreams(clusterseal.NewStreams())},
		"without seal streams": nil,
	} {
		t.Run(name, func(t *testing.T) {
			mod := moduletest.New()
			opts = append(opts, embedded.WithAuthMiddleware(inprocMiddleware(t)), embedded.WithServiceRegistry(sealedDatabase("vault")))
			conn := newModuleConn(t, newInprocTransport(t, opts...), false, publicPing{mod})
			calls := func(db string) map[string]error {
				// The database already bound to the context is not the one
				// the call selects.
				ctx := tenant.WithDatabase(as(t.Context(), inprocReader), "orders")
				ctx = metadata.AppendToOutgoingContext(ctx, "x-qrdb-database", db)
				errs := callUnaryAndStream(ctx, conn)
				errs[moduletest.PingMethod] = conn.Invoke(ctx, moduletest.PingMethod, moduletest.NewRequest("w"), moduletest.NewResponse())
				return errs
			}
			for method, err := range calls("vault") {
				wantSealedStatus(t, err)
				var sealed *service.BarrierSealedError
				if !errors.As(err, &sealed) {
					t.Errorf("%s: %v does not unwrap to *service.BarrierSealedError", method, err)
				}
				if n := mod.Calls(method); n != 0 {
					t.Errorf("%s reached the module %d times", method, n)
				}
			}
			for method, err := range calls("orders") {
				if err != nil || mod.Calls(method) != 1 {
					t.Errorf("%s on an unsealed database: %v after %d calls, want one served", method, err, mod.Calls(method))
				}
			}
		})
	}
}

// TestInProcess_SealedTenant: a call of a sealed tenant is refused, and an
// unclassified reason is Unavailable, not a failed authentication.
func TestInProcess_SealedTenant(t *testing.T) {
	errNotServing := errors.New("no server is running")
	for name, tc := range map[string]struct {
		cause  error
		sealed bool
	}{
		"sealed":       {&service.BarrierSealedError{TenantID: inprocTenant}, true},
		"unclassified": {errNotServing, false},
	} {
		t.Run(name, func(t *testing.T) {
			mod := moduletest.New()
			reg := &refusalRegistry{refuse: func(tenantID, _ string) error {
				if tenantID == inprocTenant {
					return tc.cause
				}
				return nil
			}}
			conn := newModuleConn(t, newInprocTransport(t, embedded.WithAuthMiddleware(inprocMiddleware(t)), embedded.WithServiceRegistry(reg)), false, mod)
			for method, err := range callUnaryAndStream(as(t.Context(), inprocReader), conn) {
				wantCode(t, err, codes.Unavailable)
				if tc.sealed {
					wantSealedStatus(t, err)
				}
				if !errors.Is(err, tc.cause) || mod.Calls(method) != 0 {
					t.Errorf("%s: %v after %d calls, want a refusal over its cause", method, err, mod.Calls(method))
				}
			}
			// A caller without the permission learns nothing of the seal.
			for method, err := range callUnaryAndStream(as(t.Context(), inprocStranger), conn) {
				if status.Code(err) != codes.PermissionDenied {
					t.Errorf("%s by a stranger: %v, want PermissionDenied", method, err)
				}
			}
		})
	}
}

// TestInProcess_SealedBeforeSubscription: a seal that lands after a stream
// passed every check, and before it subscribed to the seals, refuses it.
func TestInProcess_SealedBeforeSubscription(t *testing.T) {
	asked := 0
	reg := &refusalRegistry{refuse: func(tenantID, _ string) error {
		if asked++; asked == 1 {
			return nil
		}
		return &service.BarrierSealedError{TenantID: tenantID}
	}}
	streams := clusterseal.NewStreams()
	mod := moduletest.New()
	conn := newModuleConn(t, newInprocTransport(t, embedded.WithAuthMiddleware(inprocMiddleware(t)),
		embedded.WithSealStreams(streams), embedded.WithServiceRegistry(reg)), false, mod)
	_, err := conn.NewStream(as(t.Context(), inprocReader), &grpc.StreamDesc{ServerStreams: true}, moduletest.ListMethod)
	wantSealedStatus(t, err)
	if n := mod.Calls(moduletest.ListMethod); n != 0 {
		t.Errorf("the refused stream reached the module %d times", n)
	}
	if n := streams.Len(); n != 0 {
		t.Errorf("%d seal subscriptions left", n)
	}
}

// TestInProcess_SealKeepsAdmittedUnaryCall: a seal does not cancel a unary
// call it finds running; it refuses the next one.
func TestInProcess_SealKeepsAdmittedUnaryCall(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	probe := &switchProbe{}
	streams := clusterseal.NewStreams()
	conn := newModuleConn(t, newInprocTransport(t, embedded.WithAuthMiddleware(inprocMiddleware(t)),
		embedded.WithSealStreams(streams), embedded.WithSealProbe(probe)), false,
		probeGet(func(ctx context.Context, in *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
			close(started)
			<-release
			return in, ctx.Err()
		}))
	ctx := as(t.Context(), inprocReader)
	result := make(chan error, 1)
	go func() {
		result <- conn.Invoke(ctx, moduletest.GetMethod, wrapperspb.String(""), &wrapperspb.StringValue{})
	}()
	await(t, started, "the handler to start")
	probe.sealed.Store(true)
	streams.EndAll(&embedded.BarrierSealedError{})
	err := conn.Invoke(ctx, moduletest.GetMethod, wrapperspb.String(""), &wrapperspb.StringValue{})
	close(release)
	wantSealedStatus(t, err)
	if err := <-result; err != nil {
		t.Errorf("the admitted call ended with %v, want its answer", err)
	}
}

// TestInProcess_PublicCallsShareOneBucket: the public calls of a process count
// as one source for the rate limit, whoever the caller is.
func TestInProcess_PublicCallsShareOneBucket(t *testing.T) {
	limiter := ratelimit.NewTokenBucketLimiter()
	t.Cleanup(func() { _ = limiter.Close() })
	mw := authmw.New(authtest.NewGrantAuthorizer(nil), authmw.WithRoleResolver(authtest.BuiltInRoles(t)),
		authmw.WithRateLimiter(limiter), authmw.WithRateLimitPolicies(authtest.OneToken(permission.Public)))
	mod := moduletest.New()
	conn := newModuleConn(t, newInprocTransport(t, embedded.WithAuthMiddleware(mw)), false, publicPing{mod})
	ping := func(subject string) error {
		return conn.Invoke(as(t.Context(), subject), moduletest.PingMethod, moduletest.NewRequest("w"), moduletest.NewResponse())
	}
	if err := ping(inprocReader); err != nil {
		t.Fatalf("the first call: %v", err)
	}
	wantCode(t, ping(inprocStranger), codes.ResourceExhausted)
	if n := mod.Calls(moduletest.PingMethod); n != 1 {
		t.Errorf("the module was called %d times, want 1", n)
	}
}

// TestInProcess_GateRefusals: what the embedded transport's own gates refuse
// does not reach the module.
func TestInProcess_GateRefusals(t *testing.T) {
	errNoCaller := errors.New("no caller here")
	t.Run("context binder", func(t *testing.T) {
		mod := moduletest.New()
		tr := newInprocTransport(t, embedded.WithAuthMiddleware(inprocMiddleware(t)),
			embedded.WithContextBinder(func(ctx context.Context) (context.Context, error) { return ctx, errNoCaller }))
		for method, err := range callUnaryAndStream(as(t.Context(), inprocReader), newModuleConn(t, tr, false, mod)) {
			if !errors.Is(err, errNoCaller) || status.Code(err) != codes.Unauthenticated || mod.Calls(method) != 0 {
				t.Errorf("%s: %v after %d calls, want Unauthenticated over the binder's error", method, err, mod.Calls(method))
			}
		}
	})
	t.Run("awaiting admin credential", func(t *testing.T) {
		mod := moduletest.New()
		tr := newInprocTransport(t, embedded.WithAuthMiddleware(inprocMiddleware(t)), embedded.WithAwaitingAdminCredentialProbe(awaitingProbe{}))
		for method, err := range callUnaryAndStream(as(t.Context(), inprocReader), newModuleConn(t, tr, false, mod)) {
			var awaiting *authmw.AwaitingAdminCredentialError
			if !errors.As(err, &awaiting) || status.Code(err) != codes.Unavailable || mod.Calls(method) != 0 {
				t.Errorf("%s: %v after %d calls, want Unavailable over *AwaitingAdminCredentialError", method, err, mod.Calls(method))
			}
		}
	})
	t.Run("tenant service ceremony", func(t *testing.T) {
		mod := moduletest.New()
		conn := readerConn(t, publicPing{mod})
		ctx := tenant.WithTenantID(auth.WithIdentity(t.Context(), auth.NewTenantServiceCeremony("svc", inprocTenant, nil)), inprocTenant)
		ctx = auth.WithCeremonyCheck(ctx, func(context.Context) error { return nil })
		for _, method := range []string{moduletest.PingMethod, moduletest.GetMethod} {
			err := conn.Invoke(ctx, method, moduletest.NewRequest("w"), moduletest.NewResponse())
			if !errors.Is(err, auth.ErrCeremonyOperationRefused) || mod.Calls(method) != 0 {
				t.Errorf("%s: %v after %d calls, want ErrCeremonyOperationRefused", method, err, mod.Calls(method))
			}
		}
	})
}

// registerBareService puts a service whose one method has no permission option
// into the proto registry.
var registerBareService = sync.OnceValue(func() error {
	file, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name:       proto.String("inproctest/v1/bare.proto"),
		Package:    proto.String("inproctest.v1"),
		Syntax:     proto.String("proto3"),
		Dependency: []string{"google/protobuf/wrappers.proto"},
		Service: []*descriptorpb.ServiceDescriptorProto{{
			Name: proto.String("Bare"),
			Method: []*descriptorpb.MethodDescriptorProto{{
				Name:       proto.String("Get"),
				InputType:  proto.String(".google.protobuf.StringValue"),
				OutputType: proto.String(".google.protobuf.StringValue"),
			}},
		}},
	}, protoregistry.GlobalFiles)
	if err != nil {
		return err
	}
	return protoregistry.GlobalFiles.RegisterFile(file)
})

// TestInProcess_NoPermissionOption: a method that declares no permission is
// denied to every caller, whether or not its file is registered.
func TestInProcess_NoPermissionOption(t *testing.T) {
	if err := registerBareService(); err != nil {
		t.Fatalf("register the service: %v", err)
	}
	for _, service := range []string{"inproctest.v1.Bare", "inproctest.v1.Unregistered"} {
		calls := 0
		mod := probeGet(func(_ context.Context, in *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
			calls++
			return in, nil
		})
		mod.service = service
		mw := authmw.New(&auth.NoopAuthorizer{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)))
		conn := newModuleConn(t, newInprocTransport(t, embedded.WithAuthMiddleware(mw)), false, mod)
		err := conn.Invoke(as(t.Context(), inprocReader), "/"+service+"/Get", wrapperspb.String(""), &wrapperspb.StringValue{})
		var none *authmw.NoPermissionError
		if !errors.As(err, &none) || status.Code(err) != codes.PermissionDenied || calls != 0 {
			t.Errorf("%s: %v after %d calls, want PermissionDenied over *NoPermissionError", service, err, calls)
		}
	}
}

// otherStringValue is an empty google.protobuf.StringValue of another Go type,
// its value field of the given kind.
func otherStringValue(t *testing.T, kind descriptorpb.FieldDescriptorProto_Type) *dynamicpb.Message {
	t.Helper()
	fdp := protodesc.ToFileDescriptorProto(wrapperspb.File_google_protobuf_wrappers_proto)
	for _, m := range fdp.GetMessageType() {
		if m.GetName() == "StringValue" {
			m.Field[0].Type = kind.Enum()
		}
	}
	file, err := protodesc.NewFile(fdp, nil)
	if err != nil {
		t.Fatalf("NewFile: %v", err)
	}
	return dynamicpb.NewMessage(file.Messages().ByName("StringValue"))
}

// TestInProcess_MessageTypes: one message in two Go types is carried through
// its wire form; what cannot be carried is an Internal error.
func TestInProcess_MessageTypes(t *testing.T) {
	const (
		asString = descriptorpb.FieldDescriptorProto_TYPE_STRING
		asBytes  = descriptorpb.FieldDescriptorProto_TYPE_BYTES
	)
	answer := func(value string) *probeModule {
		return probeGet(func(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
			return wrapperspb.String(value), nil
		})
	}
	ctx := as(t.Context(), inprocReader)

	reply := otherStringValue(t, asString)
	if err := readerConn(t, answer("ok")).Invoke(ctx, moduletest.GetMethod, wrapperspb.String(""), reply); err != nil {
		t.Fatalf("a dynamic reply: %v", err)
	}
	if got := reply.Get(reply.Descriptor().Fields().Get(0)).String(); got != "ok" {
		t.Errorf("dynamic reply = %q, want ok", got)
	}

	badRequest := otherStringValue(t, asBytes)
	badRequest.Set(badRequest.Descriptor().Fields().Get(0), protoreflect.ValueOfBytes([]byte{0xff}))
	for name, tc := range map[string]struct {
		mod        *probeModule
		args, resp any
		want       string
	}{
		"request is no message":          {answer("ok"), "text", &wrapperspb.StringValue{}, "not a proto message"},
		"reply is no message":            {answer("ok"), wrapperspb.String(""), nil, "not a proto message"},
		"reply is another message":       {answer("ok"), wrapperspb.String(""), &wrapperspb.BoolValue{}, "want google.protobuf.BoolValue"},
		"answer cannot be marshalled":    {answer("\xff"), wrapperspb.String(""), otherStringValue(t, asString), ": marshal google.protobuf.StringValue"},
		"request cannot be unmarshalled": {answer("ok"), badRequest, &wrapperspb.StringValue{}, "unmarshal google.protobuf.StringValue"},
	} {
		err := readerConn(t, tc.mod).Invoke(ctx, moduletest.GetMethod, tc.args, tc.resp)
		if status.Code(err) != codes.Internal || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v, want Internal naming %q", name, err, tc.want)
		}
	}
}

// TestInProcess_HeaderSentOnce: a header cannot change once it was sent.
func TestInProcess_HeaderSentOnce(t *testing.T) {
	conn := readerConn(t, probeGet(func(ctx context.Context, in *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
		if err := grpc.SendHeader(ctx, metadata.Pairs("h", "1")); err != nil {
			return nil, err
		}
		for name, send := range map[string]func(context.Context, metadata.MD) error{"SetHeader": grpc.SetHeader, "SendHeader": grpc.SendHeader} {
			if err := send(ctx, metadata.Pairs("h", "2")); status.Code(err) != codes.Internal {
				t.Errorf("%s after the header was sent = %v, want Internal", name, err)
			}
		}
		return in, nil
	}))
	var header metadata.MD
	if err := conn.Invoke(as(t.Context(), inprocReader), moduletest.GetMethod, wrapperspb.String(""), &wrapperspb.StringValue{}, grpc.Header(&header)); err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got := header.Get("h"); len(got) != 1 || got[0] != "1" {
		t.Errorf("header = %v, want the one sent", header)
	}
}

// TestInProcess_HandlerErrorWithoutStatus: a handler's plain error gets the
// code gRPC gives it.
func TestInProcess_HandlerErrorWithoutStatus(t *testing.T) {
	for want, handlerErr := range map[codes.Code]error{
		codes.Unknown:          errors.New("plain"),
		codes.DeadlineExceeded: context.DeadlineExceeded,
	} {
		ctx := as(t.Context(), inprocReader)
		unary := readerConn(t, probeGet(func(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
			return nil, handlerErr
		}))
		wantCode(t, unary.Invoke(ctx, moduletest.GetMethod, wrapperspb.String(""), &wrapperspb.StringValue{}), want)
		_, err := listWidgets(ctx, readerConn(t, probeList(grpc.StreamDesc{ServerStreams: true, Handler: func(any, grpc.ServerStream) error { return handlerErr }})), "w")
		wantCode(t, err, want)
	}
}

// openProbe opens List on a module whose List is desc.
func openProbe(t *testing.T, ctx context.Context, desc grpc.StreamDesc) grpc.ClientStream {
	t.Helper()
	stream, err := readerConn(t, probeList(desc)).NewStream(ctx, &desc, moduletest.ListMethod)
	if err != nil {
		t.Fatalf("NewStream: %v", err)
	}
	return stream
}

// TestInProcess_OneAnswer: a method that answers with one message must send
// exactly one, and it counts only once the handler ended well.
func TestInProcess_OneAnswer(t *testing.T) {
	sends := func(n int, end error) grpc.StreamHandler {
		return func(_ any, s grpc.ServerStream) error {
			for range n {
				if err := s.SendMsg(wrapperspb.String("answer")); err != nil {
					return err
				}
			}
			return end
		}
	}
	for name, tc := range map[string]struct {
		handler grpc.StreamHandler
		into    proto.Message
		want    codes.Code
		message string
	}{
		"none":               {sends(0, nil), &wrapperspb.StringValue{}, codes.Internal, "no response"},
		"two":                {sends(2, nil), &wrapperspb.StringValue{}, codes.Internal, "more than one response"},
		"error":              {sends(0, status.Error(codes.Aborted, "lost")), &wrapperspb.StringValue{}, codes.Aborted, "lost"},
		"answer, then error": {sends(1, status.Error(codes.Aborted, "lost")), &wrapperspb.StringValue{}, codes.Aborted, "lost"},
		"another type":       {sends(1, nil), &wrapperspb.BoolValue{}, codes.Internal, "want google.protobuf.BoolValue"},
	} {
		t.Run(name, func(t *testing.T) {
			stream := openProbe(t, as(t.Context(), inprocReader), grpc.StreamDesc{ClientStreams: true, Handler: tc.handler})
			err := stream.RecvMsg(tc.into)
			wantCode(t, err, tc.want)
			if !strings.Contains(err.Error(), tc.message) {
				t.Errorf("error = %v, want it to name %q", err, tc.message)
			}
		})
	}
}

// TestInProcess_StreamBadMessage: a message a stream cannot carry is an
// Internal error; on the caller's side it also ends the stream's handler.
func TestInProcess_StreamBadMessage(t *testing.T) {
	for name, use := range map[string]func(grpc.ClientStream) error{
		"caller sends no message":           func(s grpc.ClientStream) error { return s.SendMsg("text") },
		"caller reads into another message": func(s grpc.ClientStream) error { return s.RecvMsg(&wrapperspb.BoolValue{}) },
	} {
		t.Run(name, func(t *testing.T) {
			ended := make(chan struct{})
			conn := readerConn(t, blockingList(ended))
			stream, err := conn.NewStream(as(t.Context(), inprocReader), &grpc.StreamDesc{ServerStreams: true}, moduletest.ListMethod)
			if err != nil {
				t.Fatalf("NewStream: %v", err)
			}
			wantCode(t, use(stream), codes.Internal)
			await(t, ended, "the handler to end")
		})
	}
	t.Run("handler sends no message", func(t *testing.T) {
		stream := openProbe(t, as(t.Context(), inprocReader), grpc.StreamDesc{ServerStreams: true, Handler: func(_ any, s grpc.ServerStream) error {
			return s.SendMsg("text")
		}})
		wantCode(t, stream.RecvMsg(&wrapperspb.StringValue{}), codes.Internal)
	})
}

// TestInProcess_StreamUsedAfterItsEnd: neither side of an ended stream blocks,
// and each is told that it ended.
func TestInProcess_StreamUsedAfterItsEnd(t *testing.T) {
	msg := wrapperspb.String("late")
	t.Run("handler returned", func(t *testing.T) {
		var kept grpc.ServerStream
		stream := openProbe(t, as(t.Context(), inprocReader), grpc.StreamDesc{ServerStreams: true, Handler: func(_ any, s grpc.ServerStream) error {
			kept = s
			return nil
		}})
		if err := stream.RecvMsg(&wrapperspb.StringValue{}); !errors.Is(err, io.EOF) {
			t.Fatalf("RecvMsg = %v, want io.EOF", err)
		}
		if err := stream.SendMsg(msg); err != nil {
			t.Errorf("caller's SendMsg on a method of one request = %v, want nil", err)
		}
		wantCode(t, kept.SendMsg(msg), codes.Canceled)
		wantCode(t, kept.RecvMsg(&wrapperspb.StringValue{}), codes.Canceled)
		await(t, kept.Context().Done(), "the handler's context to end")
	})
	t.Run("caller of a client stream", func(t *testing.T) {
		stream := openProbe(t, as(t.Context(), inprocReader), grpc.StreamDesc{ClientStreams: true, Handler: func(any, grpc.ServerStream) error {
			return status.Error(codes.Aborted, "lost")
		}})
		wantCode(t, stream.RecvMsg(&wrapperspb.StringValue{}), codes.Aborted)
		if err := stream.SendMsg(msg); !errors.Is(err, io.EOF) {
			t.Errorf("SendMsg = %v, want io.EOF", err)
		}
	})
	t.Run("sender waiting for its reader", func(t *testing.T) {
		ctx, cancel := context.WithCancel(as(t.Context(), inprocReader))
		defer cancel()
		handlerErr := make(chan error, 1)
		stream := openProbe(t, ctx, grpc.StreamDesc{ClientStreams: true, ServerStreams: true, Handler: func(_ any, s grpc.ServerStream) error {
			for {
				if err := s.SendMsg(msg); err != nil {
					handlerErr <- err
					return err
				}
			}
		}})
		if _, err := stream.Header(); err != nil {
			t.Fatalf("Header: %v", err)
		}
		if md := stream.Trailer(); md != nil {
			t.Errorf("trailer of a running stream = %v, want none", md)
		}
		time.AfterFunc(20*time.Millisecond, cancel)
		var err error
		for err == nil {
			err = stream.SendMsg(msg)
		}
		if !errors.Is(err, io.EOF) {
			t.Errorf("caller's SendMsg = %v, want io.EOF", err)
		}
		wantCode(t, <-handlerErr, codes.Canceled)
	})
}

// TestInProcess_SealCauses: a stream a seal ends has the status of the reason.
func TestInProcess_SealCauses(t *testing.T) {
	for name, tc := range map[string]struct {
		cause  error
		sealed bool
	}{
		"cluster seal":              {&clusterseal.SealedError{}, true},
		"tenant or database seal":   {&service.BarrierSealedError{TenantID: inprocTenant}, true},
		"seal state unconfirmed":    {&clusterseal.SealStateUnconfirmedError{}, false},
		"awaiting admin credential": {&authmw.AwaitingAdminCredentialError{}, false},
		"unclassified":              {errors.New("cannot serve"), false},
	} {
		t.Run(name, func(t *testing.T) {
			streams := clusterseal.NewStreams()
			conn := newModuleConn(t, newInprocTransport(t, embedded.WithAuthMiddleware(inprocMiddleware(t)), embedded.WithSealStreams(streams)), false, blockingList(make(chan struct{})))
			stream := openList(t, as(t.Context(), inprocReader), conn)
			streams.EndAll(tc.cause)
			err := stream.RecvMsg(&wrapperspb.StringValue{})
			if !errors.Is(err, tc.cause) {
				t.Errorf("%v does not unwrap to its cause", err)
			}
			if tc.sealed {
				wantSealedStatus(t, err)
				return
			}
			wantCode(t, err, codes.Unavailable)
			if got := status.Convert(err).Message(); got != tc.cause.Error() {
				t.Errorf("message = %q, want %q", got, tc.cause.Error())
			}
		})
	}
}

// TestInProcess_CloseDoesNotWaitForever: a handler that ignores its context
// does not keep Close from returning.
func TestInProcess_CloseDoesNotWaitForever(t *testing.T) {
	t.Parallel()
	started, release := make(chan struct{}), make(chan struct{})
	conn := readerConn(t, probeGet(func(_ context.Context, in *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
		close(started)
		<-release
		return in, nil
	}))
	ctx := as(t.Context(), inprocReader)
	result := make(chan error, 1)
	go func() {
		result <- conn.Invoke(ctx, moduletest.GetMethod, wrapperspb.String(""), &wrapperspb.StringValue{})
	}()
	await(t, started, "the handler to start")
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		_ = conn.Close()
	}()
	await(t, closed, "Close to give up on the handler")
	select {
	case err := <-result:
		t.Errorf("the call ended (%v) before its handler was released", err)
	default:
	}
	close(release)
	<-result
}

// TestNewModuleConn_BadDeclarations: a declaration a listener refuses at start
// fails the connection.
func TestNewModuleConn_BadDeclarations(t *testing.T) {
	tr := newInprocTransport(t)
	so, perm := soMethod(t)
	nop := func(_ context.Context, in *wrapperspb.StringValue) (*wrapperspb.StringValue, error) { return in, nil }

	t.Run("method registered twice", func(t *testing.T) {
		conn, err := embedded.NewModuleConn(tr, []apimodule.ServiceModule{moduletest.New(), probeGet(nop)}, false)
		var dup *embedded.DuplicateModuleMethodError
		if conn != nil || !errors.As(err, &dup) {
			t.Fatalf("NewModuleConn = %v, %v, want *DuplicateModuleMethodError", conn, err)
		}
		if dup.Module != "probe" || dup.Method != moduletest.GetMethod || !strings.Contains(err.Error(), moduletest.GetMethod) {
			t.Errorf("error = %+v (%v)", dup, err)
		}
	})
	for _, name := range []string{"", "Get", "/Get", "//Get", "/svc/", "/svc/Get/x"} {
		t.Run("public name "+name, func(t *testing.T) {
			conn, err := embedded.NewModuleConn(tr, []apimodule.ServiceModule{&probeModule{name: "p", service: "s", public: []string{name}}}, false)
			var invalid *authmw.InvalidPublicGRPCMethodError
			if conn != nil || !errors.As(err, &invalid) || invalid.Method != name {
				t.Fatalf("NewModuleConn = %v, %v, want *InvalidPublicGRPCMethodError", conn, err)
			}
		})
	}
	t.Run("public Security Officer method", func(t *testing.T) {
		mod := &probeModule{
			name:    "so",
			service: "qrdb.v1.QRDBService",
			unary: map[string]func(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error){
				so: nop,
			},
			public: []string{"/qrdb.v1.QRDBService/" + so},
		}
		conn, err := embedded.NewModuleConn(tr, []apimodule.ServiceModule{mod}, false)
		var public *embedded.PublicSOModuleMethodError
		if conn != nil || !errors.As(err, &public) {
			t.Fatalf("NewModuleConn = %v, %v, want *PublicSOModuleMethodError", conn, err)
		}
		if public.Permission != perm || !strings.Contains(err.Error(), string(perm)) {
			t.Errorf("error = %+v (%v), want permission %s", public, err, perm)
		}
	})
}
