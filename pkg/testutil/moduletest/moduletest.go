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

// Package moduletest is a capability module that implements only the gRPC
// registration: it embeds apimodule.BaseModule and declares Name and
// RegisterGRPC, nothing else. Its one service, moduletest.v1.WidgetService,
// is a file descriptor built at package init and registered in
// protoregistry.GlobalFiles, and its method carries its permission only as
// the (qrdb.v1.permission) method option. A host that derives every
// transport from the descriptor (SPEC row module-single-descriptor) serves
// it on gRPC, unix, REST, QUIC and MCP with no further declaration.
//
// The package is for tests: it registers a descriptor in the global
// registry when imported.
package moduletest

import (
	"context"
	"fmt"
	"sync/atomic"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	qrdbv1 "github.com/jeremyhahn/go-qrdb/sdk/go/proto/qrdb/v1"
)

const (
	// ModuleName is the module's registered name.
	ModuleName = "moduletest-widget"
	// Service is the module's one gRPC service.
	Service = "moduletest.v1.WidgetService"
	// GetMethod is the full gRPC method name of WidgetService.Get, the key
	// the QUIC projection dispatches on.
	GetMethod = "/" + Service + "/Get"
	// GetRESTPath is the default REST route derived for GetMethod.
	GetRESTPath = "/" + Service + "/Get"
	// GetTool is the MCP tool name derived for GetMethod.
	GetTool = "moduletest_v1_WidgetService_Get"
	// GetPermission is the permission WidgetService.Get declares in its
	// (qrdb.v1.permission) method option.
	GetPermission = permission.KVGet
)

// file is the module's descriptor, registered in protoregistry.GlobalFiles.
var file = registerFile()

func registerFile() protoreflect.FileDescriptor {
	str := descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()
	opt := descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum()
	getOpts := &descriptorpb.MethodOptions{}
	proto.SetExtension(getOpts, qrdbv1.E_Permission, string(GetPermission))
	fdp := &descriptorpb.FileDescriptorProto{
		Name:       proto.String("qrdb/testutil/moduletest/v1/widget.proto"),
		Package:    proto.String("moduletest.v1"),
		Syntax:     proto.String("proto3"),
		Dependency: []string{qrdbv1.File_qrdb_v1_permission_proto.Path()},
		MessageType: []*descriptorpb.DescriptorProto{
			{Name: proto.String("GetRequest"), Field: []*descriptorpb.FieldDescriptorProto{
				{Name: proto.String("key"), JsonName: proto.String("key"), Number: proto.Int32(1), Label: opt, Type: str},
			}},
			{Name: proto.String("GetResponse"), Field: []*descriptorpb.FieldDescriptorProto{
				{Name: proto.String("value"), JsonName: proto.String("value"), Number: proto.Int32(1), Label: opt, Type: str},
			}},
		},
		Service: []*descriptorpb.ServiceDescriptorProto{{
			Name: proto.String("WidgetService"),
			Method: []*descriptorpb.MethodDescriptorProto{{
				Name:       proto.String("Get"),
				InputType:  proto.String(".moduletest.v1.GetRequest"),
				OutputType: proto.String(".moduletest.v1.GetResponse"),
				Options:    getOpts,
			}},
		}},
	}
	fd, err := protodesc.NewFile(fdp, protoregistry.GlobalFiles)
	if err != nil {
		panic(fmt.Errorf("moduletest: build widget descriptor: %w", err))
	}
	if err := protoregistry.GlobalFiles.RegisterFile(fd); err != nil {
		panic(fmt.Errorf("moduletest: register widget descriptor: %w", err))
	}
	return fd
}

// NewGetRequest returns a WidgetService.Get request for key.
func NewGetRequest(key string) proto.Message {
	in := dynamicpb.NewMessage(file.Messages().ByName("GetRequest"))
	in.Set(in.Descriptor().Fields().ByName("key"), protoreflect.ValueOfString(key))
	return in
}

// NewGetResponse returns an empty WidgetService.Get response to decode into.
func NewGetResponse() proto.Message {
	return dynamicpb.NewMessage(file.Messages().ByName("GetResponse"))
}

// ResponseValue returns the value field of a WidgetService.Get response.
func ResponseValue(m proto.Message) string {
	r := m.ProtoReflect()
	return r.Get(r.Descriptor().Fields().ByName("value")).String()
}

// Answer is the value WidgetService.Get answers for key.
func Answer(key string) string { return "widget:" + key }

// Module is the gRPC-only module. Calls counts handler runs across every
// transport.
type Module struct {
	apimodule.BaseModule
	calls atomic.Int32
}

// New returns a Module.
func New() *Module { return &Module{} }

// Name returns ModuleName.
func (*Module) Name() string { return ModuleName }

// Calls returns how many times WidgetService.Get's handler has run.
func (m *Module) Calls() int32 { return m.calls.Load() }

// RegisterGRPC registers WidgetService. Its handler runs the server's
// interceptor chain the way generated code does.
func (m *Module) RegisterGRPC(reg grpc.ServiceRegistrar) {
	reg.RegisterService(&grpc.ServiceDesc{
		ServiceName: Service,
		HandlerType: (*any)(nil),
		Methods:     []grpc.MethodDesc{{MethodName: "Get", Handler: m.get}},
		Metadata:    file.Path(),
	}, m)
}

func (m *Module) get(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	in := dynamicpb.NewMessage(file.Messages().ByName("GetRequest"))
	if err := dec(in); err != nil {
		return nil, err
	}
	handler := func(_ context.Context, req any) (any, error) {
		m.calls.Add(1)
		r := req.(*dynamicpb.Message)
		out := dynamicpb.NewMessage(file.Messages().ByName("GetResponse"))
		key := r.Get(r.Descriptor().Fields().ByName("key")).String()
		out.Set(out.Descriptor().Fields().ByName("value"), protoreflect.ValueOfString(Answer(key)))
		return out, nil
	}
	if interceptor == nil {
		return handler(ctx, in)
	}
	return interceptor(ctx, in, &grpc.UnaryServerInfo{Server: srv, FullMethod: GetMethod}, handler)
}
