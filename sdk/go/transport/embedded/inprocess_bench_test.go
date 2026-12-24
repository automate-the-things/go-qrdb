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

package embedded_test

import (
	"bytes"
	"context"
	"net"
	"strconv"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	grpcapi "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// These benchmarks compare today's hand-written embedded call with the same
// operation carried as proto messages through the generated gRPC handler, in
// process (docs/plans/2766.md, slice 1). Both paths run the same admission,
// with real RBAC, over the same KV service. They run on demand:
//
//	go test -tags "<BUILD_TAGS>" -run '^$' -bench 'BenchmarkKV_' -benchmem ./transport/embedded/

const (
	benchTenant = "acme"
	benchKey    = "bench/key"
)

var benchValueSizes = []int{128, 4 << 10, 64 << 10}

// stubKV answers put and get at no cost, so a benchmark over it measures the
// call path alone. Every other method panics on the nil embedded interface.
type stubKV struct {
	service.KVServicer
	value []byte
}

func (s *stubKV) Put(context.Context, string, []byte) error { return nil }

func (s *stubKV) Get(context.Context, string) ([]byte, error) { return s.value, nil }

// benchStores are the KV services each path is measured over: the stub, and
// the MVCC engine on in-memory storage, which is the fastest real store and so
// the one where the call path weighs the most.
var benchStores = []struct {
	name string
	kv   func(b *testing.B, host *backend.LocalBackend, value []byte) service.KVServicer
}{
	{"stub", func(_ *testing.B, _ *backend.LocalBackend, value []byte) service.KVServicer {
		return &stubKV{value: value}
	}},
	{"engine", func(b *testing.B, host *backend.LocalBackend, value []byte) service.KVServicer {
		b.Helper()
		kv := service.NewKVService(host, 1)
		if err := kv.Put(context.Background(), benchKey, value); err != nil {
			b.Fatalf("seed: %v", err)
		}
		return kv
	}},
}

// benchPath builds the put and get of one call path over kv.
type benchPath func(b *testing.B, kv service.KVServicer, admin service.AdminServicer, mw *authmw.AuthMiddleware) (put func(context.Context, []byte) error, get func(context.Context) ([]byte, error))

// runPutGet measures path over every store and value size.
func runPutGet(b *testing.B, path benchPath) {
	b.Helper()
	roles := authtest.BuiltInRoles(b, benchTenant)
	mw := authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles))
	// The built-in Admin role holds no data permissions, so they are granted.
	caller := authtest.GrantedAdminIdentity(b, roles, benchTenant, "alice", permission.KVPut, permission.KVGet)
	ctx := tenant.WithTenantID(auth.WithIdentity(context.Background(), caller), benchTenant)

	for _, store := range benchStores {
		for _, size := range benchValueSizes {
			value := bytes.Repeat([]byte{'v'}, size)
			name := "store=" + store.name + "/value=" + strconv.Itoa(size)
			setup := func(b *testing.B) (func(context.Context, []byte) error, func(context.Context) ([]byte, error)) {
				b.Helper()
				eng, err := engine.NewMVCCEngine(memory.NewStorage())
				if err != nil {
					b.Fatalf("NewMVCCEngine: %v", err)
				}
				host := backend.NewLocalBackend(eng)
				b.Cleanup(func() { _ = host.Close() })
				return path(b, store.kv(b, host, value), service.NewAdminService(host), mw)
			}
			b.Run(name+"/op=put", func(b *testing.B) {
				put, _ := setup(b)
				b.ReportAllocs()
				for b.Loop() {
					if err := put(ctx, value); err != nil {
						b.Fatalf("put: %v", err)
					}
				}
			})
			b.Run(name+"/op=get", func(b *testing.B) {
				_, get := setup(b)
				b.ReportAllocs()
				var got []byte
				for b.Loop() {
					var err error
					if got, err = get(ctx); err != nil {
						b.Fatalf("get: %v", err)
					}
				}
				if !bytes.Equal(got, value) {
					b.Fatalf("get returned %d bytes, want the %d stored", len(got), len(value))
				}
			})
		}
	}
}

// BenchmarkKV_DirectCall_PutGet measures today's embedded transport: a Go call
// into the KV servicer behind the transport's gates.
func BenchmarkKV_DirectCall_PutGet(b *testing.B) {
	runPutGet(b, func(b *testing.B, kv service.KVServicer, admin service.AdminServicer, mw *authmw.AuthMiddleware) (func(context.Context, []byte) error, func(context.Context) ([]byte, error)) {
		b.Helper()
		tr, err := embedded.New(kv, admin, embedded.WithAuthMiddleware(mw))
		if err != nil {
			b.Fatalf("embedded.New: %v", err)
		}
		return func(ctx context.Context, value []byte) error { return tr.Put(ctx, benchKey, value) },
			func(ctx context.Context) ([]byte, error) { return tr.Get(ctx, benchKey) }
	})
}

// BenchmarkKV_InProcessProto_PutGet measures the derived path: the caller's
// messages through AuthMiddleware.Admit and the QRDBService_ServiceDesc
// handler. copy=merge deep-copies the request and the response between caller
// and handler; copy=share copies only the top-level fields, so byte slices,
// lists, maps and nested messages are the same memory on both sides.
func BenchmarkKV_InProcessProto_PutGet(b *testing.B) {
	for _, mode := range []struct {
		name string
		move func(dst, src proto.Message)
	}{
		{"merge", proto.Merge},
		{"share", shareFields},
	} {
		b.Run("copy="+mode.name, func(b *testing.B) {
			runPutGet(b, func(b *testing.B, kv service.KVServicer, admin service.AdminServicer, mw *authmw.AuthMiddleware) (func(context.Context, []byte) error, func(context.Context) ([]byte, error)) {
				b.Helper()
				client := pb.NewQRDBServiceClient(&benchConn{
					impl:    captureQRDBService(b, kv, admin),
					methods: unaryMethods(&pb.QRDBService_ServiceDesc),
					mw:      mw,
					move:    mode.move,
				})
				return func(ctx context.Context, value []byte) error {
						_, err := client.Put(ctx, &pb.PutRequest{Key: benchKey, Value: value})
						return err
					}, func(ctx context.Context) ([]byte, error) {
						resp, err := client.Get(ctx, &pb.GetRequest{Key: benchKey})
						return resp.GetValue(), err
					}
			})
		})
	}
}

// shareFields sets every populated top-level field of src on dst without
// copying what the field refers to.
func shareFields(dst, src proto.Message) {
	to := dst.ProtoReflect()
	src.ProtoReflect().Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		to.Set(fd, v)
		return true
	})
}

// unknownBenchMethodError reports a call to a method the service lacks.
type unknownBenchMethodError struct{ method string }

func (e *unknownBenchMethodError) Error() string { return "no such method: " + e.method }

// benchConn is the least in-process grpc.ClientConnInterface that carries a
// unary call: enough to measure, not the connection slice 2 of the plan adds.
type benchConn struct {
	impl    any
	methods map[string]grpc.MethodDesc
	mw      *authmw.AuthMiddleware
	move    func(dst, src proto.Message)
}

func (c *benchConn) Invoke(ctx context.Context, method string, args, reply any, _ ...grpc.CallOption) error {
	md, ok := c.methods[method]
	if !ok {
		return &unknownBenchMethodError{method: method}
	}
	perm, _ := authmw.LookupGRPCFromDescriptor(method)
	if err := c.mw.Admit(ctx, authmw.Call{Method: method, Transport: authmw.TransportEmbedded, Permission: perm}); err != nil {
		return err
	}
	resp, err := md.Handler(c.impl, ctx, func(in any) error {
		c.move(in.(proto.Message), args.(proto.Message))
		return nil
	}, nil)
	if err != nil {
		return err
	}
	c.move(reply.(proto.Message), resp.(proto.Message))
	return nil
}

func (c *benchConn) NewStream(_ context.Context, _ *grpc.StreamDesc, method string, _ ...grpc.CallOption) (grpc.ClientStream, error) {
	return nil, &unknownBenchMethodError{method: method}
}

// unaryMethods indexes a service's unary methods by full method name.
func unaryMethods(desc *grpc.ServiceDesc) map[string]grpc.MethodDesc {
	methods := make(map[string]grpc.MethodDesc, len(desc.Methods))
	for _, md := range desc.Methods {
		methods["/"+desc.ServiceName+"/"+md.MethodName] = md
	}
	return methods
}

// captureQRDBService returns the QRDBService implementation RegisterService
// registers for kv and admin. The type is unexported and *grpc.Server does not
// hand an implementation back, so one call over an in-memory listener reads it
// from the interceptor's UnaryServerInfo. The server is stopped before the
// benchmark loop starts.
func captureQRDBService(b *testing.B, kv service.KVServicer, admin service.AdminServicer) any {
	b.Helper()
	impl := make(chan any, 1)
	srv := grpc.NewServer(grpc.UnaryInterceptor(func(_ context.Context, _ any, info *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
		impl <- info.Server
		return &pb.GetResponse{}, nil
	}))
	defer srv.Stop()
	grpcapi.RegisterService(srv, kv, admin)

	lis := bufconn.Listen(1 << 16)
	go func() { _ = srv.Serve(lis) }()
	conn, err := grpc.NewClient("passthrough:///bench",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		b.Fatalf("grpc.NewClient: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := pb.NewQRDBServiceClient(conn).Get(b.Context(), &pb.GetRequest{Key: benchKey}); err != nil {
		b.Fatalf("capture the QRDBService implementation: %v", err)
	}
	return <-impl
}
