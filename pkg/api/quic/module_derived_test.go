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

// module_derived_test.go covers QUIC derived from ServiceModule.RegisterGRPC
// (row module-single-descriptor): a module that implements only RegisterGRPC
// is dispatchable over QUIC under each method's (qrdb.v1.permission) option,
// a module whose RegisterQUIC delegates to RegisterGRPC registers each method
// once, and the default-deny and public carve-out hold on the derived path.

package quic

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

// grpcOnlyModule implements only Name and RegisterGRPC: RegisterQUIC is
// BaseModule's no-op. grpcCalls counts RegisterGRPC invocations.
type grpcOnlyModule struct {
	apimodule.BaseModule
	descs         []*grpc.ServiceDesc
	publicMethods []string
	grpcCalls     atomic.Int32
}

func (m *grpcOnlyModule) Name() string { return "grpc-only-module" }

func (m *grpcOnlyModule) PublicGRPCMethods() []string { return m.publicMethods }

func (m *grpcOnlyModule) RegisterGRPC(reg grpc.ServiceRegistrar) {
	m.grpcCalls.Add(1)
	for _, d := range m.descs {
		reg.RegisterService(d, struct{}{})
	}
}

// delegatingModule is the common module shape: RegisterQUIC calls
// RegisterGRPC on the registrar it is handed.
type delegatingModule struct {
	grpcOnlyModule
}

func (m *delegatingModule) RegisterQUIC(reg grpc.ServiceRegistrar) { m.RegisterGRPC(reg) }

// noPermissionDesc is a unary method with no (qrdb.v1.permission) option.
func noPermissionDesc(called *atomic.Bool) *grpc.ServiceDesc {
	return &grpc.ServiceDesc{
		ServiceName: "testmodule.v1.WidgetService",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{{
			MethodName: "Version",
			Handler: func(_ any, _ context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
				if err := dec(&emptypb.Empty{}); err != nil {
					return nil, err
				}
				called.Store(true)
				return &emptypb.Empty{}, nil
			},
		}},
	}
}

// TestModuleWithOnlyRegisterGRPCReachesQUIC: a module with no RegisterQUIC
// is dispatchable over a real QUIC connection, its permissioned method under
// the descriptor's permission. Before the derivation it answered
// StatusUnimplemented.
func TestModuleWithOnlyRegisterGRPCReachesQUIC(t *testing.T) {
	var called atomic.Bool
	module := &grpcOnlyModule{descs: []*grpc.ServiceDesc{putProjectionDesc(&called)}}

	env := startIntegrationServer(t, &mockKVService{}, &mockAdminService{},
		WithServiceModules([]apimodule.ServiceModule{module}),
	)
	const method = "/qrdb.v1.QRDBService/Put"
	// The proto declares kv:put; a read permission here would expose a
	// write under a read grant (TestDerivedQUICPutRequiresExactlyKVPut
	// drives that refusal end to end).
	if perm, ok := env.srv.methodPerms.Lookup(method); !ok || perm != permission.KVPut {
		t.Fatalf("derived method permission = %q (registered %v), want the descriptor's %q", perm, ok, permission.KVPut)
	}
	conn := env.dialServer(t)

	_, status, payload := roundTrip(t, conn, method, 7,
		mustMarshal(t, &pb.PutRequest{Key: "widget", Value: []byte("value")}))
	if status != wire.StatusOK {
		t.Fatalf("status = %d, want StatusOK (%d)", status, wire.StatusOK)
	}
	if !called.Load() {
		t.Fatal("the module's RegisterGRPC handler was never invoked over QUIC")
	}
	var resp pb.PutResponse
	if err := proto.Unmarshal(payload, &resp); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if got := module.grpcCalls.Load(); got != 1 {
		t.Fatalf("RegisterGRPC calls = %d, want 1", got)
	}
}

// TestModuleDelegatingRegisterQUICRegistersEachMethodOnce: RegisterQUIC
// delegating to RegisterGRPC registers the same methods again; construction
// must not panic on the duplicate, and the method stays dispatchable.
func TestModuleDelegatingRegisterQUICRegistersEachMethodOnce(t *testing.T) {
	var called atomic.Bool
	module := &delegatingModule{grpcOnlyModule{descs: []*grpc.ServiceDesc{putProjectionDesc(&called)}}}

	env := startIntegrationServer(t, &mockKVService{}, &mockAdminService{},
		WithServiceModules([]apimodule.ServiceModule{module}),
	)
	if got := module.grpcCalls.Load(); got != 2 {
		t.Fatalf("RegisterGRPC calls = %d, want 2 (derivation and the delegating RegisterQUIC)", got)
	}
	conn := env.dialServer(t)
	_, status, _ := roundTrip(t, conn, "/qrdb.v1.QRDBService/Put", 3,
		mustMarshal(t, &pb.PutRequest{Key: "k", Value: []byte("v")}))
	if status != wire.StatusOK || !called.Load() {
		t.Fatalf("status = %d called = %v, want StatusOK and the handler reached", status, called.Load())
	}
}

// TestModuleDelegatingRegisterQUICRegistersStreamOnce: a server-streaming
// method reached through both hooks (RegisterGRPC derives it, a delegating
// RegisterQUIC offers it again) is one stream handler, and it serves.
func TestModuleDelegatingRegisterQUICRegistersStreamOnce(t *testing.T) {
	const count = 3
	var called atomic.Bool
	module := &delegatingModule{grpcOnlyModule{descs: []*grpc.ServiceDesc{streamingDesc(count, nil, &called)}}}

	env := startIntegrationServer(t, &mockKVService{}, &mockAdminService{},
		WithServiceModules([]apimodule.ServiceModule{module}),
	)
	if got := module.grpcCalls.Load(); got != 2 {
		t.Fatalf("RegisterGRPC calls = %d, want 2 (derivation and the delegating RegisterQUIC)", got)
	}
	conn := env.dialServer(t)
	frames := readStream(t, conn, moduleWatchMethod, 5,
		mustMarshal(t, &pb.WatchRequest{Key: []byte("widget")}))
	if !called.Load() || len(frames) != count {
		t.Fatalf("called = %v frames = %d (first status %v), want the handler reached and %d frames",
			called.Load(), len(frames), firstStatus(frames), count)
	}
}

// TestDerivedQUICDuplicateAcrossModulesPanics: the skip is per module; a
// second module registering the same method still fails construction.
func TestDerivedQUICDuplicateAcrossModulesPanics(t *testing.T) {
	var a, b atomic.Bool
	first := &grpcOnlyModule{descs: []*grpc.ServiceDesc{putProjectionDesc(&a)}}
	second := &grpcOnlyModule{descs: []*grpc.ServiceDesc{putProjectionDesc(&b)}}
	bundle := generateIntegrationTLS(t)

	defer func() {
		if recover() == nil {
			t.Fatal("NewServer must panic when two modules derive the same QUIC method")
		}
	}()
	_ = NewServer(&mockKVService{}, &mockAdminService{}, "127.0.0.1:0",
		WithTLS(bundle.serverCfg),
		WithServiceModules([]apimodule.ServiceModule{first, second}),
	)
}

// TestDerivedQUICMethodWithoutPermissionPanics: a RegisterGRPC-only method
// with no permission option and no public declaration fails construction,
// the default-deny assertion RegisterQUIC methods already had.
func TestDerivedQUICMethodWithoutPermissionPanics(t *testing.T) {
	var called atomic.Bool
	module := &grpcOnlyModule{descs: []*grpc.ServiceDesc{noPermissionDesc(&called)}}
	bundle := generateIntegrationTLS(t)

	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("NewServer must panic when a derived module method has no declared permission")
		}
		msg, _ := r.(string)
		if !strings.Contains(msg, widgetVersionMethod) || !strings.Contains(msg, "without a permission") {
			t.Errorf("panic %v does not name %s and the default-deny assertion", r, widgetVersionMethod)
		}
	}()
	_ = NewServer(&mockKVService{}, &mockAdminService{}, "127.0.0.1:0",
		WithTLS(bundle.serverCfg),
		WithServiceModules([]apimodule.ServiceModule{module}),
	)
}

// TestDerivedQUICPublicMethodServedCertless: a RegisterGRPC-only method the
// module declares public is served to a caller with no client certificate,
// while its permissioned method refuses that caller.
func TestDerivedQUICPublicMethodServedCertless(t *testing.T) {
	var versionCalled, putCalled atomic.Bool
	module := &grpcOnlyModule{
		descs:         []*grpc.ServiceDesc{noPermissionDesc(&versionCalled), putProjectionDesc(&putCalled)},
		publicMethods: []string{widgetVersionMethod},
	}
	_, env := certlessMatrixEnv(t, WithServiceModules([]apimodule.ServiceModule{module}))
	conn := env.dialServer(t)

	if _, status, _ := roundTrip(t, conn, widgetVersionMethod, 1, mustMarshal(t, &emptypb.Empty{})); status != wire.StatusOK {
		t.Fatalf("public derived method status = %d, want StatusOK (%d)", status, wire.StatusOK)
	}
	if !versionCalled.Load() {
		t.Fatal("the public derived method's handler was never invoked")
	}
	if _, status, _ := roundTrip(t, conn, "/qrdb.v1.QRDBService/Put", 2,
		mustMarshal(t, &pb.PutRequest{Key: "k", Value: []byte("v")})); status != wire.StatusUnauthenticated {
		t.Fatalf("permissioned derived method status = %d, want StatusUnauthenticated (%d)", status, wire.StatusUnauthenticated)
	}
	if putCalled.Load() {
		t.Fatal("a certless caller reached the derived permissioned handler")
	}
}
