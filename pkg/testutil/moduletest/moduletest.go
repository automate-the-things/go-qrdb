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

// Package moduletest is the capability module the transport tests share (SPEC
// row module-single-descriptor). The module implements Name and RegisterGRPC
// and nothing else: it has no REST, MCP or QUIC code and declares no
// permission in Go, so whatever a transport serves of it, the host derived
// from its protobuf service descriptor.
//
// The service is moduletest.v1.WidgetService, two unary methods with the same
// request and response:
//
//	Get(WidgetRequest) Widget   permission kv:get
//	Put(WidgetRequest) Widget   permission kv:put
//
// Each answers the requested name and the caller the handler saw, and refuses
// an empty name with InvalidArgument. Neither stores anything. A test that
// needs an optional module extension (a public method, a connection
// observer) embeds *Module in a type of its own and adds the method.
package moduletest

import (
	"context"
	"fmt"
	"sync/atomic"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	qrdbv1 "github.com/jeremyhahn/go-qrdb/sdk/go/proto/qrdb/v1"
)

const (
	// ModuleName is the module's name.
	ModuleName = "moduletest"

	// ServiceName is the full name of the module's one gRPC service.
	ServiceName = protoPackage + ".WidgetService"

	// GetMethod is the full gRPC name of Get, which requires kv:get.
	GetMethod = "/" + ServiceName + "/Get"

	// PutMethod is the full gRPC name of Put, which requires kv:put.
	PutMethod = "/" + ServiceName + "/Put"

	protoPackage = "moduletest.v1"

	fieldName     protoreflect.Name = "name"
	fieldSubject  protoreflect.Name = "subject"
	fieldTenantID protoreflect.Name = "tenant_id"
)

// service is the descriptor of ServiceName. Its file is in
// protoregistry.GlobalFiles from package initialization, as a generated file
// is, because every transport reads a method's permission and messages there.
var service = registerService()

func registerService() protoreflect.ServiceDescriptor {
	message := func(name string, fields ...protoreflect.Name) *descriptorpb.DescriptorProto {
		m := &descriptorpb.DescriptorProto{Name: proto.String(name)}
		for i, f := range fields {
			m.Field = append(m.Field, &descriptorpb.FieldDescriptorProto{
				Name:   proto.String(string(f)),
				Number: proto.Int32(int32(i + 1)),
				Type:   descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
				Label:  descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
			})
		}
		return m
	}
	method := func(name string, perm permission.Permission) *descriptorpb.MethodDescriptorProto {
		opts := &descriptorpb.MethodOptions{}
		proto.SetExtension(opts, qrdbv1.E_Permission, string(perm))
		return &descriptorpb.MethodDescriptorProto{
			Name:       proto.String(name),
			InputType:  proto.String("." + protoPackage + ".WidgetRequest"),
			OutputType: proto.String("." + protoPackage + ".Widget"),
			Options:    opts,
		}
	}
	file, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name:    proto.String("moduletest/v1/widget.proto"),
		Package: proto.String(protoPackage),
		Syntax:  proto.String("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{
			message("WidgetRequest", fieldName),
			message("Widget", fieldName, fieldSubject, fieldTenantID),
		},
		Service: []*descriptorpb.ServiceDescriptorProto{{
			Name: proto.String("WidgetService"),
			Method: []*descriptorpb.MethodDescriptorProto{
				method("Get", permission.KVGet),
				method("Put", permission.KVPut),
			},
		}},
	}, protoregistry.GlobalFiles)
	if err == nil {
		err = protoregistry.GlobalFiles.RegisterFile(file)
	}
	if err != nil {
		panic(fmt.Errorf("moduletest: register %s: %w", ServiceName, err))
	}
	return file.Services().Get(0)
}

// Module is the shared test module. Use New.
type Module struct {
	apimodule.BaseModule
	registrations atomic.Int64
	// calls has one counter per method, keyed by full gRPC name. The map is
	// complete before New returns and never written again.
	calls map[string]*atomic.Int64
}

// New returns a module that has served no call.
func New() *Module {
	return &Module{calls: map[string]*atomic.Int64{GetMethod: {}, PutMethod: {}}}
}

// Name implements apimodule.ServiceModule.
func (*Module) Name() string { return ModuleName }

// RegisterGRPC implements apimodule.ServiceModule. It is the module's only
// registration.
func (m *Module) RegisterGRPC(reg grpc.ServiceRegistrar) {
	m.registrations.Add(1)
	desc := &grpc.ServiceDesc{ServiceName: ServiceName, HandlerType: (*any)(nil)}
	methods := service.Methods()
	for i := range methods.Len() {
		desc.Methods = append(desc.Methods, m.methodDesc(methods.Get(i)))
	}
	reg.RegisterService(desc, m)
}

// methodDesc is the grpc.MethodDesc of md. Like generated code, its handler
// decodes the request first and runs the interceptor when there is one, so
// a gRPC server's authorization sees every call.
func (m *Module) methodDesc(md protoreflect.MethodDescriptor) grpc.MethodDesc {
	fullMethod := "/" + ServiceName + "/" + string(md.Name())
	return grpc.MethodDesc{
		MethodName: string(md.Name()),
		Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
			in := dynamicpb.NewMessage(md.Input())
			if err := dec(in); err != nil {
				return nil, err
			}
			handler := func(ctx context.Context, _ any) (any, error) { return m.serve(ctx, fullMethod, in) }
			if interceptor == nil {
				return handler(ctx, in)
			}
			return interceptor(ctx, in, &grpc.UnaryServerInfo{Server: srv, FullMethod: fullMethod}, handler)
		},
	}
}

// serve is the implementation of both methods.
func (m *Module) serve(ctx context.Context, fullMethod string, in *dynamicpb.Message) (proto.Message, error) {
	m.calls[fullMethod].Add(1)
	name := stringField(in, fieldName)
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "widget name is empty")
	}
	out := NewResponse()
	setStringField(out, fieldName, name)
	if id := auth.IdentityFromContext(ctx); id != nil {
		setStringField(out, fieldSubject, id.Subject)
		setStringField(out, fieldTenantID, id.TenantID)
	}
	return out, nil
}

// Calls is how many calls of fullMethod reached the module's implementation,
// on every transport together: a call a transport refused is not counted. It
// is zero for a name that is not GetMethod or PutMethod.
func (m *Module) Calls(fullMethod string) int64 {
	n, ok := m.calls[fullMethod]
	if !ok {
		return 0
	}
	return n.Load()
}

// Registrations is how many times a host called RegisterGRPC.
func (m *Module) Registrations() int64 { return m.registrations.Load() }

// NewRequest is a WidgetRequest for name, the request of both methods.
func NewRequest(name string) *dynamicpb.Message {
	msg := dynamicpb.NewMessage(service.Methods().ByName("Get").Input())
	setStringField(msg, fieldName, name)
	return msg
}

// NewResponse is an empty Widget message, for a client to decode a response
// of either method into.
func NewResponse() *dynamicpb.Message {
	return dynamicpb.NewMessage(service.Methods().ByName("Get").Output())
}

// Widget is a response in Go form. Subject and TenantID are the identity the
// handler saw, empty when the call carried none.
type Widget struct {
	Name     string
	Subject  string
	TenantID string
}

// WidgetOf reads a response decoded into a NewResponse message, from protobuf
// (gRPC, unix, QUIC) or protojson (REST, MCP).
func WidgetOf(msg *dynamicpb.Message) Widget {
	return Widget{
		Name:     stringField(msg, fieldName),
		Subject:  stringField(msg, fieldSubject),
		TenantID: stringField(msg, fieldTenantID),
	}
}

func stringField(msg *dynamicpb.Message, name protoreflect.Name) string {
	return msg.Get(msg.Descriptor().Fields().ByName(name)).String()
}

func setStringField(msg *dynamicpb.Message, name protoreflect.Name, value string) {
	msg.Set(msg.Descriptor().Fields().ByName(name), protoreflect.ValueOfString(value))
}
