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

package mcp

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"

	mcpclient "github.com/mark3labs/mcp-go/client"
	mcpgo "github.com/mark3labs/mcp-go/mcp"
	mcpserver "github.com/mark3labs/mcp-go/server"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/api/publicverbs"
	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
	qrdbv1 "github.com/jeremyhahn/go-qrdb/sdk/go/proto/qrdb/v1"
)

// The test services live in one file descriptor built here and registered
// in the global registry, as generated code registers its own at init:
// mcpderive.v1.WidgetService (Get carries kv:get, Watch streams),
// PublicService (Ping, no option, declared public by the module) and
// BareService (Get, no option, not public) and EmptyService (Ping takes
// google.protobuf.Empty, kv:get) and ScalarService (At takes a
// google.protobuf.Timestamp, Count a google.protobuf.ListValue, kv:get) and
// LimitService (kv:get), whose two methods derive tool names of exactly 64
// and 65 characters.
const (
	widgetGet   = "/mcpderive.v1.WidgetService/Get"
	widgetWatch = "/mcpderive.v1.WidgetService/Watch"
	publicPing  = "/mcpderive.v1.PublicService/Ping"
	bareGet     = "/mcpderive.v1.BareService/Get"
	widgetTool  = "mcpderive_v1_WidgetService_Get"

	limitService  = "mcpderive.v1.LimitService"
	limitMethod64 = "GetTheWidgetWhoseToolNameIsAtTheLimitX"
	limitMethod65 = limitMethod64 + "X"
)

var mcpDeriveFile = registerMCPDeriveFile()

func registerMCPDeriveFile() protoreflect.FileDescriptor {
	str := descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()
	opt := descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum()
	rep := descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum()
	field := func(name string, num int32, label *descriptorpb.FieldDescriptorProto_Label, typ descriptorpb.FieldDescriptorProto_Type, typeName string) *descriptorpb.FieldDescriptorProto {
		f := &descriptorpb.FieldDescriptorProto{Name: proto.String(name), Number: proto.Int32(num), Label: label, Type: typ.Enum()}
		if typeName != "" {
			f.TypeName = proto.String(typeName)
		}
		return f
	}
	permitted := &descriptorpb.MethodOptions{}
	proto.SetExtension(permitted, qrdbv1.E_Permission, string(permission.KVGet))
	method := func(name string, opts *descriptorpb.MethodOptions, streaming bool) *descriptorpb.MethodDescriptorProto {
		return &descriptorpb.MethodDescriptorProto{
			Name: proto.String(name), InputType: proto.String(".mcpderive.v1.GetRequest"),
			OutputType: proto.String(".mcpderive.v1.GetResponse"), Options: opts,
			ServerStreaming: proto.Bool(streaming),
		}
	}
	fdp := &descriptorpb.FileDescriptorProto{
		Name:    proto.String("qrdb/mcpderive/v1/widget.proto"),
		Package: proto.String("mcpderive.v1"),
		Syntax:  proto.String("proto3"),
		Dependency: []string{
			qrdbv1.File_qrdb_v1_permission_proto.Path(), timestamppb.File_google_protobuf_timestamp_proto.Path(),
			emptypb.File_google_protobuf_empty_proto.Path(), structpb.File_google_protobuf_struct_proto.Path(),
			anypb.File_google_protobuf_any_proto.Path(),
		},
		EnumType: []*descriptorpb.EnumDescriptorProto{{
			Name: proto.String("Color"),
			Value: []*descriptorpb.EnumValueDescriptorProto{
				{Name: proto.String("COLOR_UNSPECIFIED"), Number: proto.Int32(0)},
				{Name: proto.String("COLOR_RED"), Number: proto.Int32(1)},
			},
		}},
		MessageType: []*descriptorpb.DescriptorProto{
			{Name: proto.String("Inner"), Field: []*descriptorpb.FieldDescriptorProto{
				{Name: proto.String("label"), Number: proto.Int32(1), Label: opt, Type: str},
				field("child", 2, opt, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".mcpderive.v1.Inner"),
				field("size", 3, opt, descriptorpb.FieldDescriptorProto_TYPE_UINT64, ""),
				field("sizes", 4, rep, descriptorpb.FieldDescriptorProto_TYPE_INT64, ""),
			}},
			{
				Name: proto.String("GetRequest"),
				Field: []*descriptorpb.FieldDescriptorProto{
					{Name: proto.String("key"), Number: proto.Int32(1), Label: opt, Type: str},
					field("revision", 2, opt, descriptorpb.FieldDescriptorProto_TYPE_INT64, ""),
					{Name: proto.String("tags"), Number: proto.Int32(3), Label: rep, Type: str},
					field("inner", 4, opt, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".mcpderive.v1.Inner"),
					field("counts", 5, rep, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".mcpderive.v1.GetRequest.CountsEntry"),
					field("color", 6, opt, descriptorpb.FieldDescriptorProto_TYPE_ENUM, ".mcpderive.v1.Color"),
					field("blob", 7, opt, descriptorpb.FieldDescriptorProto_TYPE_BYTES, ""),
					field("at", 8, opt, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.Timestamp"),
					field("flag", 9, opt, descriptorpb.FieldDescriptorProto_TYPE_BOOL, ""),
					field("score", 10, opt, descriptorpb.FieldDescriptorProto_TYPE_DOUBLE, ""),
					field("page_size", 11, opt, descriptorpb.FieldDescriptorProto_TYPE_INT32, ""),
					field("packed", 12, opt, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.Any"),
				},
				NestedType: []*descriptorpb.DescriptorProto{{
					Name:    proto.String("CountsEntry"),
					Options: &descriptorpb.MessageOptions{MapEntry: proto.Bool(true)},
					Field: []*descriptorpb.FieldDescriptorProto{
						{Name: proto.String("key"), Number: proto.Int32(1), Label: opt, Type: str},
						field("value", 2, opt, descriptorpb.FieldDescriptorProto_TYPE_INT32, ""),
					},
				}},
			},
			{Name: proto.String("GetResponse"), Field: []*descriptorpb.FieldDescriptorProto{
				{Name: proto.String("value"), Number: proto.Int32(1), Label: opt, Type: str},
			}},
		},
		Service: []*descriptorpb.ServiceDescriptorProto{
			{Name: proto.String("WidgetService"), Method: []*descriptorpb.MethodDescriptorProto{
				method("Get", permitted, false), method("Watch", permitted, true),
			}},
			{Name: proto.String("PublicService"), Method: []*descriptorpb.MethodDescriptorProto{method("Ping", nil, false)}},
			{Name: proto.String("BareService"), Method: []*descriptorpb.MethodDescriptorProto{method("Get", nil, false)}},
			{Name: proto.String("LimitService"), Method: []*descriptorpb.MethodDescriptorProto{
				method(limitMethod64, permitted, false), method(limitMethod65, permitted, false),
			}},
			{Name: proto.String("EmptyService"), Method: []*descriptorpb.MethodDescriptorProto{{
				Name: proto.String("Ping"), InputType: proto.String(".google.protobuf.Empty"),
				OutputType: proto.String(".google.protobuf.Empty"), Options: permitted,
			}}},
			{Name: proto.String("ScalarService"), Method: []*descriptorpb.MethodDescriptorProto{{
				Name: proto.String("At"), InputType: proto.String(".google.protobuf.Timestamp"),
				OutputType: proto.String(".mcpderive.v1.GetResponse"), Options: permitted,
			}, {
				Name: proto.String("Count"), InputType: proto.String(".google.protobuf.ListValue"),
				OutputType: proto.String(".mcpderive.v1.GetResponse"), Options: permitted,
			}, {
				Name: proto.String("Echo"), InputType: proto.String(".google.protobuf.Value"),
				OutputType: proto.String(".mcpderive.v1.GetResponse"), Options: permitted,
			}}},
		},
	}
	fd, err := protodesc.NewFile(fdp, protoregistry.GlobalFiles)
	if err != nil {
		panic(err)
	}
	if err := protoregistry.GlobalFiles.RegisterFile(fd); err != nil {
		panic(err)
	}
	// Inner is a type an Any argument may pack, as a generated type is.
	if err := protoregistry.GlobalTypes.RegisterMessage(dynamicpb.NewMessageType(fd.Messages().ByName("Inner"))); err != nil {
		panic(err)
	}
	registerMCPDeriveExtFile(permitted)
	return fd
}

// mcpDeriveExtRequest is the proto2 request of
// mcpderive.v1.ExtService/Get, which the int64 extension
// mcpderive.v1.big (registered in the global type registry) extends.
const mcpDeriveExtRequest = "mcpderive.v1.ExtRequest"

func registerMCPDeriveExtFile(permitted *descriptorpb.MethodOptions) {
	fdp := &descriptorpb.FileDescriptorProto{
		Name:       proto.String("qrdb/mcpderive/v1/ext.proto"),
		Package:    proto.String("mcpderive.v1"),
		Syntax:     proto.String("proto2"),
		Dependency: []string{qrdbv1.File_qrdb_v1_permission_proto.Path(), "qrdb/mcpderive/v1/widget.proto"},
		MessageType: []*descriptorpb.DescriptorProto{{
			Name: proto.String("ExtRequest"),
			Field: []*descriptorpb.FieldDescriptorProto{{
				Name: proto.String("key"), Number: proto.Int32(1),
				Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
			}},
			ExtensionRange: []*descriptorpb.DescriptorProto_ExtensionRange{{Start: proto.Int32(100), End: proto.Int32(200)}},
		}},
		Extension: []*descriptorpb.FieldDescriptorProto{{
			Name: proto.String("big"), Number: proto.Int32(100), Extendee: proto.String(".mcpderive.v1.ExtRequest"),
			Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_INT64.Enum(),
		}},
		Service: []*descriptorpb.ServiceDescriptorProto{{Name: proto.String("ExtService"), Method: []*descriptorpb.MethodDescriptorProto{{
			Name: proto.String("Get"), InputType: proto.String(".mcpderive.v1.ExtRequest"),
			OutputType: proto.String(".mcpderive.v1.GetResponse"), Options: permitted,
		}}}},
	}
	fd, err := protodesc.NewFile(fdp, protoregistry.GlobalFiles)
	if err != nil {
		panic(err)
	}
	if err := protoregistry.GlobalFiles.RegisterFile(fd); err != nil {
		panic(err)
	}
	if err := protoregistry.GlobalTypes.RegisterExtension(dynamicpb.NewExtensionType(fd.Extensions().Get(0))); err != nil {
		panic(err)
	}
}

// widgetGetHandler is the generated-handler shape of a unary method: it
// allocates the request, decodes into it and answers "<key>@<revision>",
// or NotFound for the key "missing".
func widgetGetHandler(_ any, _ context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
	msgs := mcpDeriveFile.Messages()
	in := dynamicpb.NewMessage(msgs.ByName("GetRequest"))
	if err := dec(in); err != nil {
		return nil, err
	}
	key := in.Get(in.Descriptor().Fields().ByName("key")).String()
	if key == "missing" {
		return nil, status.Error(codes.NotFound, "no such widget")
	}
	rev := in.Get(in.Descriptor().Fields().ByName("revision")).Int()
	out := dynamicpb.NewMessage(msgs.ByName("GetResponse"))
	out.Set(out.Descriptor().Fields().ByName("value"), protoreflect.ValueOfString(key+"@"+strconv.FormatInt(rev, 10)))
	return out, nil
}

func serviceDesc(service string, methods ...string) *grpc.ServiceDesc {
	d := &grpc.ServiceDesc{ServiceName: service, HandlerType: (*any)(nil)}
	for _, m := range methods {
		d.Methods = append(d.Methods, grpc.MethodDesc{MethodName: m, Handler: widgetGetHandler})
	}
	return d
}

// grpcOnlyModule implements only RegisterGRPC: every MCP tool it has is
// derived from its descriptors.
type grpcOnlyModule struct {
	apimodule.BaseModule
	name     string
	descs    []*grpc.ServiceDesc
	public   []string
	handTool string
}

func (m *grpcOnlyModule) Name() string {
	if m.name != "" {
		return m.name
	}
	return "grpc-only"
}

func (m *grpcOnlyModule) RegisterGRPC(reg grpc.ServiceRegistrar) {
	for _, d := range m.descs {
		reg.RegisterService(d, struct{}{})
	}
}

func (m *grpcOnlyModule) RegisterMCP(s *mcpserver.MCPServer) {
	if m.handTool != "" {
		s.AddTool(mcpgo.NewTool(m.handTool), func(context.Context, mcpgo.CallToolRequest) (*mcpgo.CallToolResult, error) {
			return mcpgo.NewToolResultText("hand"), nil
		})
	}
}

func (m *grpcOnlyModule) PublicGRPCMethods() []string { return m.public }

func widgetModule() *grpcOnlyModule {
	widget := serviceDesc("mcpderive.v1.WidgetService", "Get")
	widget.Streams = []grpc.StreamDesc{{StreamName: "Watch", ServerStreams: true}}
	return &grpcOnlyModule{
		descs:  []*grpc.ServiceDesc{widget, serviceDesc("mcpderive.v1.PublicService", "Ping")},
		public: []string{publicPing},
	}
}

func newWidgetServer(t *testing.T, addr string, opts ...ServerOption) *Server {
	t.Helper()
	return NewServer(newMockKVService(), newMockAdminService(), addr,
		append(opts, WithServiceModules([]apimodule.ServiceModule{widgetModule()}))...)
}

// listedTools returns tools/list's answer through the real mcp-go server.
func listedTools(t *testing.T, s *Server) map[string]mcpgo.Tool {
	t.Helper()
	msg := []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)
	raw, err := json.Marshal(s.MCPServer().HandleMessage(context.Background(), msg))
	if err != nil {
		t.Fatal(err)
	}
	var reply struct {
		Result struct {
			Tools []json.RawMessage `json:"tools"`
		} `json:"result"`
	}
	if err := json.Unmarshal(raw, &reply); err != nil {
		t.Fatalf("decode tools/list %s: %v", raw, err)
	}
	out := map[string]mcpgo.Tool{}
	for _, rt := range reply.Result.Tools {
		var tool struct {
			Name        string          `json:"name"`
			InputSchema json.RawMessage `json:"inputSchema"`
		}
		if err := json.Unmarshal(rt, &tool); err != nil {
			t.Fatal(err)
		}
		out[tool.Name] = mcpgo.Tool{Name: tool.Name, RawInputSchema: tool.InputSchema}
	}
	return out
}

// TestModuleRPCTool_ListedWithSchemaFromRequestMessage is the row's
// acceptance on MCP: the method of a module with no MCP code is listed by
// tools/list with the schema of its request message, under the permission
// its proto option carries.
func TestModuleRPCTool_ListedWithSchemaFromRequestMessage(t *testing.T) {
	s := newWidgetServer(t, ":0")
	tools := listedTools(t, s)
	tool, ok := tools[widgetTool]
	if !ok {
		t.Fatalf("tools/list does not list %s", widgetTool)
	}
	var got map[string]any
	if err := json.Unmarshal(tool.RawInputSchema, &got); err != nil {
		t.Fatalf("schema %s: %v", tool.RawInputSchema, err)
	}
	want := map[string]any{
		"type":                 "object",
		"additionalProperties": false,
		"properties": map[string]any{
			"key":      map[string]any{"type": "string"},
			"revision": map[string]any{"type": "string", "format": "int64"},
			"tags":     map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
			"inner":    map[string]any{"$ref": "#/$defs/mcpderive.v1.Inner"},
			"counts":   map[string]any{"type": "object", "additionalProperties": map[string]any{"type": "integer"}},
			"color":    map[string]any{"type": "string", "enum": []any{"COLOR_UNSPECIFIED", "COLOR_RED"}},
			"blob":     map[string]any{"type": "string", "contentEncoding": "base64"},
			"at":       map[string]any{"type": "string", "format": "date-time"},
			"flag":     map[string]any{"type": "boolean"},
			"score":    map[string]any{"type": "number"},
			"pageSize": map[string]any{"type": "integer"},
			"packed":   map[string]any{"type": "object"},
		},
		"$defs": map[string]any{
			"mcpderive.v1.Inner": map[string]any{"type": "object", "additionalProperties": false, "properties": map[string]any{
				"label": map[string]any{"type": "string"},
				"child": map[string]any{"$ref": "#/$defs/mcpderive.v1.Inner"},
				"size":  map[string]any{"type": "string", "format": "int64"},
				"sizes": map[string]any{"type": "array", "items": map[string]any{"type": "string", "format": "int64"}},
			}},
		},
	}
	gotJSON, _ := json.Marshal(got)
	wantJSON, _ := json.Marshal(want)
	if string(gotJSON) != string(wantJSON) {
		t.Fatalf("schema\n got %s\nwant %s", gotJSON, wantJSON)
	}
	if perm, ok := s.toolPerms.Lookup(widgetTool); !ok || perm != permission.KVGet {
		t.Fatalf("%s permission = %q, %v; want the proto option's kv:get", widgetTool, perm, ok)
	}
	if _, ok := tools[derivedToolName(widgetWatch)]; ok {
		t.Errorf("%s is listed: a streaming method gets no derived tool", widgetWatch)
	}
	if _, ok := tools[derivedToolName(publicPing)]; !ok {
		t.Errorf("%s is not listed: a declared-public unary method gets a derived tool", publicPing)
	}
}

// schemaTestMessage builds a file descriptor for a schema test, resolved
// against the global registry but not registered in it, and returns its
// message name.
func schemaTestMessage(t *testing.T, fdp *descriptorpb.FileDescriptorProto, name string) protoreflect.MessageDescriptor {
	t.Helper()
	fd, err := protodesc.NewFile(fdp, protoregistry.GlobalFiles)
	if err != nil {
		t.Fatal(err)
	}
	msg := fd.Messages().ByName(protoreflect.Name(name))
	if msg == nil {
		t.Fatalf("no message %s", name)
	}
	return msg
}

func msgField(name string, num int32, typeName string) *descriptorpb.FieldDescriptorProto {
	return &descriptorpb.FieldDescriptorProto{
		Name: proto.String(name), Number: proto.Int32(num),
		Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
		Type:  descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(), TypeName: proto.String(typeName),
	}
}

// TestModuleRPCTool_SharedMessageDefinedOnce proves a message used on
// several branches is defined once and referenced, so the schema does not
// grow with each path to it.
func TestModuleRPCTool_SharedMessageDefinedOnce(t *testing.T) {
	str := descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()
	opt := descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum()
	msg := schemaTestMessage(t, &descriptorpb.FileDescriptorProto{
		Name: proto.String("qrdb/mcpderive/v1/shared.proto"), Package: proto.String("mcpshared.v1"), Syntax: proto.String("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{
			{Name: proto.String("Leaf"), Field: []*descriptorpb.FieldDescriptorProto{{Name: proto.String("v"), Number: proto.Int32(1), Label: opt, Type: str}}},
			{Name: proto.String("Branch"), Field: []*descriptorpb.FieldDescriptorProto{
				msgField("a", 1, ".mcpshared.v1.Leaf"), msgField("b", 2, ".mcpshared.v1.Leaf"),
			}},
			{Name: proto.String("Root"), Field: []*descriptorpb.FieldDescriptorProto{
				msgField("x", 1, ".mcpshared.v1.Branch"), msgField("y", 2, ".mcpshared.v1.Branch"),
			}},
		},
	}, "Root")
	schema := derivedToolSchema(msg)
	defs, _ := schema["$defs"].(map[string]any)
	if len(defs) != 2 || defs["mcpshared.v1.Leaf"] == nil || defs["mcpshared.v1.Branch"] == nil {
		t.Fatalf("$defs = %v; want one definition each of Leaf and Branch", defs)
	}
	props := schema["properties"].(map[string]any)
	for _, f := range []string{"x", "y"} {
		if ref := props[f].(map[string]any)["$ref"]; ref != "#/$defs/mcpshared.v1.Branch" {
			t.Errorf("%s = %v; want a $ref to Branch", f, props[f])
		}
	}
}

// TestModuleRPCTool_SchemaCarriesRequiredAndOneofConstraints proves the
// schema lists a proto2 required field as required and refuses two members
// of one real oneof, the two requests protojson refuses, while a proto3
// optional field's synthetic oneof adds no constraint.
func TestModuleRPCTool_SchemaCarriesRequiredAndOneofConstraints(t *testing.T) {
	str := descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()
	opt := descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum()
	req := descriptorpb.FieldDescriptorProto_LABEL_REQUIRED.Enum()
	member := func(name string, num int32) *descriptorpb.FieldDescriptorProto {
		return &descriptorpb.FieldDescriptorProto{Name: proto.String(name), Number: proto.Int32(num), Label: opt, Type: str, OneofIndex: proto.Int32(0)}
	}
	msg := schemaTestMessage(t, &descriptorpb.FileDescriptorProto{
		Name: proto.String("qrdb/mcpderive/v1/constraints.proto"), Package: proto.String("mcpconstraints.v1"), Syntax: proto.String("proto2"),
		MessageType: []*descriptorpb.DescriptorProto{{
			Name: proto.String("Req"),
			Field: []*descriptorpb.FieldDescriptorProto{
				{Name: proto.String("record_id"), Number: proto.Int32(1), Label: req, Type: str},
				member("a", 2), member("b", 3), member("c", 4),
				{Name: proto.String("note"), Number: proto.Int32(5), Label: opt, Type: str},
			},
			OneofDecl: []*descriptorpb.OneofDescriptorProto{{Name: proto.String("choice")}},
		}},
	}, "Req")
	got, _ := json.Marshal(derivedToolSchema(msg))
	var schema struct {
		Required []string `json:"required"`
		Not      struct {
			AnyOf []struct {
				Required []string `json:"required"`
			} `json:"anyOf"`
		} `json:"not"`
	}
	if err := json.Unmarshal(got, &schema); err != nil {
		t.Fatal(err)
	}
	if len(schema.Required) != 1 || schema.Required[0] != "recordId" {
		t.Errorf("required = %v; want [recordId] (%s)", schema.Required, got)
	}
	var pairs []string
	for _, p := range schema.Not.AnyOf {
		pairs = append(pairs, strings.Join(p.Required, "+"))
	}
	if strings.Join(pairs, ",") != "a+b,a+c,b+c" {
		t.Errorf("oneof exclusions = %v; want every pair of a, b, c (%s)", pairs, got)
	}

	optional := schemaTestMessage(t, &descriptorpb.FileDescriptorProto{
		Name: proto.String("qrdb/mcpderive/v1/optional.proto"), Package: proto.String("mcpoptional.v1"), Syntax: proto.String("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{{
			Name: proto.String("Req"),
			Field: []*descriptorpb.FieldDescriptorProto{{
				Name: proto.String("note"), Number: proto.Int32(1), Label: opt, Type: str,
				OneofIndex: proto.Int32(0), Proto3Optional: proto.Bool(true),
			}},
			OneofDecl: []*descriptorpb.OneofDescriptorProto{{Name: proto.String("_note")}},
		}},
	}, "Req")
	if s := derivedToolSchema(optional); s["not"] != nil || s["required"] != nil {
		t.Errorf("a proto3 optional field constrains the schema: %v", s)
	}
}

// mcpPublicModule declares derived tools public through PublicMCPTools.
type mcpPublicModule struct {
	grpcOnlyModule
	tools []string
}

func (m *mcpPublicModule) PublicMCPTools() []string { return m.tools }

// TestModuleRPCTool_DeclaredPublicMethodIsDerived proves a unary method the
// module declares public on gRPC still gets its tool, under identity:public
// when it has no option, and is admitted anonymously only when
// PublicMCPTools names it: listing it there no longer fails Start.
func TestModuleRPCTool_DeclaredPublicMethodIsDerived(t *testing.T) {
	ping := derivedToolName(publicPing)
	for name, tc := range map[string]struct {
		tools  []string
		public bool
	}{
		"listed in PublicMCPTools":     {tools: []string{ping}, public: true},
		"not listed in PublicMCPTools": {tools: nil, public: false},
	} {
		t.Run(name, func(t *testing.T) {
			mod := &mcpPublicModule{grpcOnlyModule: *widgetModule(), tools: tc.tools}
			s := NewServer(newMockKVService(), newMockAdminService(), ":0", WithServiceModules([]apimodule.ServiceModule{mod}))
			if s.publicToolsErr != nil {
				t.Fatalf("public tools: %v", s.publicToolsErr)
			}
			if perm, ok := s.toolPerms.Lookup(ping); !ok || perm != permission.Public {
				t.Fatalf("%s permission = %q, %v; want identity:public", ping, perm, ok)
			}
			if got := s.toolPerms.IsPublic(ping); got != tc.public {
				t.Fatalf("%s public = %v; want %v", ping, got, tc.public)
			}
		})
	}
	widget := &mcpPublicModule{grpcOnlyModule: *widgetModule(), tools: []string{widgetTool}}
	s := NewServer(newMockKVService(), newMockAdminService(), ":0", WithServiceModules([]apimodule.ServiceModule{widget}))
	var refused *authmw.PublicMCPToolRefusedError
	if !errors.As(s.publicToolsErr, &refused) {
		t.Fatalf("declaring the kv:get tool public = %v; want *PublicMCPToolRefusedError", s.publicToolsErr)
	}
}

func callWidget(t *testing.T, s *Server, args map[string]any) *mcpgo.CallToolResult {
	t.Helper()
	msg, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "tools/call",
		"params": map[string]any{"name": widgetTool, "arguments": args},
	})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(s.MCPServer().HandleMessage(context.Background(), msg))
	if err != nil {
		t.Fatal(err)
	}
	var reply struct {
		Result *mcpgo.CallToolResult `json:"result"`
	}
	if err := json.Unmarshal(raw, &reply); err != nil || reply.Result == nil {
		t.Fatalf("tools/call answered %s (%v)", raw, err)
	}
	return reply.Result
}

func toolText(t *testing.T, res *mcpgo.CallToolResult) string {
	t.Helper()
	if len(res.Content) != 1 {
		t.Fatalf("content = %+v; want one text item", res.Content)
	}
	text, ok := res.Content[0].(mcpgo.TextContent)
	if !ok {
		t.Fatalf("content = %T; want text", res.Content[0])
	}
	return text.Text
}

// TestModuleRPCTool_CallDecodesArgumentsAsTheRequest proves the tool's
// arguments are the protojson request and its result the protojson
// response.
func TestModuleRPCTool_CallDecodesArgumentsAsTheRequest(t *testing.T) {
	s := newWidgetServer(t, ":0")
	res := callWidget(t, s, map[string]any{"key": "w1", "revision": "7", "tags": []any{"a"}, "pageSize": 3})
	if res.IsError {
		t.Fatalf("call failed: %+v", res)
	}
	if got := toolText(t, res); got != `{"value":"w1@7"}` {
		t.Fatalf("result = %s; want the protojson response", got)
	}
}

// callRaw sends one raw tools/call message and returns its result.
func callRaw(t *testing.T, s *Server, msg string) *mcpgo.CallToolResult {
	t.Helper()
	raw, err := json.Marshal(s.MCPServer().HandleMessage(context.Background(), []byte(msg)))
	if err != nil {
		t.Fatal(err)
	}
	var reply struct {
		Result *mcpgo.CallToolResult `json:"result"`
	}
	if err := json.Unmarshal(raw, &reply); err != nil || reply.Result == nil {
		t.Fatalf("tools/call answered %s (%v)", raw, err)
	}
	return reply.Result
}

// TestModuleRPCTool_CallWithoutArgumentsMember proves a tools/call that
// omits the optional arguments member, as a client calling a no-argument
// tool sends it, runs an Empty-request method instead of decoding null.
func TestModuleRPCTool_CallWithoutArgumentsMember(t *testing.T) {
	ran := false
	empty := &grpc.ServiceDesc{ServiceName: "mcpderive.v1.EmptyService", HandlerType: (*any)(nil), Methods: []grpc.MethodDesc{{
		MethodName: "Ping",
		Handler: func(_ any, _ context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
			if err := dec(&emptypb.Empty{}); err != nil {
				return nil, err
			}
			ran = true
			return &emptypb.Empty{}, nil
		},
	}}}
	s := NewServer(newMockKVService(), newMockAdminService(), ":0",
		WithServiceModules([]apimodule.ServiceModule{&grpcOnlyModule{descs: []*grpc.ServiceDesc{empty}}}))
	res := callRaw(t, s, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"mcpderive_v1_EmptyService_Ping"}}`)
	if res.IsError || !ran || toolText(t, res) != `{}` {
		t.Fatalf("call without arguments = %+v (handler ran %v); want the empty response", res, ran)
	}
	for _, args := range []string{`[1]`, `null`} {
		ran = false
		res = callRaw(t, s, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"mcpderive_v1_EmptyService_Ping","arguments":`+args+`}}`)
		if payload, ok := wire.DecodeErrorPayload(res.StructuredContent); !res.IsError || !ok || payload.Code != wire.CodeInvalidArgument || ran {
			t.Fatalf("arguments %s = %+v (handler ran %v); want invalid_argument", args, res, ran)
		}
	}
}

func widgetResponse(value string) proto.Message {
	out := dynamicpb.NewMessage(mcpDeriveFile.Messages().ByName("GetResponse"))
	out.Set(out.Descriptor().Fields().ByName("value"), protoreflect.ValueOfString(value))
	return out
}

// scalarModule serves ScalarService: At answers its timestamp in RFC 3339,
// Count the length of its list.
func scalarModule() *grpcOnlyModule {
	return &grpcOnlyModule{descs: []*grpc.ServiceDesc{{
		ServiceName: "mcpderive.v1.ScalarService", HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{{
			MethodName: "At",
			Handler: func(_ any, _ context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
				in := &timestamppb.Timestamp{}
				if err := dec(in); err != nil {
					return nil, err
				}
				return widgetResponse(in.AsTime().UTC().Format("2006-01-02T15:04:05Z")), nil
			},
		}, {
			MethodName: "Count",
			Handler: func(_ any, _ context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
				in := &structpb.ListValue{}
				if err := dec(in); err != nil {
					return nil, err
				}
				return widgetResponse(strconv.Itoa(len(in.GetValues()))), nil
			},
		}, {
			MethodName: "Echo",
			Handler: func(_ any, _ context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
				in := &structpb.Value{}
				if err := dec(in); err != nil {
					return nil, err
				}
				obj := in.GetStructValue()
				if obj == nil {
					return widgetResponse(fmt.Sprintf("not an object: %v", in.AsInterface())), nil
				}
				keys := make([]string, 0, len(obj.GetFields()))
				for k := range obj.GetFields() {
					keys = append(keys, k)
				}
				sort.Strings(keys)
				return widgetResponse("object:" + strings.Join(keys, ",")), nil
			},
		}},
	}}}
}

// TestModuleRPCTool_ValueRequestKeepsItsObjectMeaning proves a
// google.protobuf.Value request is not wrapped: its arguments object is the
// Value, so {"value": 5} reaches the method as an object with one key
// "value", not as the number 5, and the schema is a plain object.
func TestModuleRPCTool_ValueRequestKeepsItsObjectMeaning(t *testing.T) {
	s := NewServer(newMockKVService(), newMockAdminService(), ":0",
		WithServiceModules([]apimodule.ServiceModule{scalarModule()}))
	const echo = "mcpderive_v1_ScalarService_Echo"
	tool, ok := listedTools(t, s)[echo]
	if !ok {
		t.Fatalf("tools/list does not list %s", echo)
	}
	var schema map[string]any
	if err := json.Unmarshal(tool.RawInputSchema, &schema); err != nil {
		t.Fatalf("schema %s: %v", tool.RawInputSchema, err)
	}
	if got, _ := json.Marshal(schema); string(got) != `{"type":"object"}` {
		t.Errorf("schema = %s; want {\"type\":\"object\"}", got)
	}
	for args, want := range map[string]string{
		`{"value":5}`:           `{"value":"object:value"}`,
		`{"a":1,"b":{"c":"d"}}`: `{"value":"object:a,b"}`,
		`{}`:                    `{"value":"object:"}`,
	} {
		res := callRaw(t, s, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"`+echo+`","arguments":`+args+`}}`)
		if res.IsError || toolText(t, res) != want {
			t.Errorf("arguments %s: call = %+v; want %s", args, res, want)
		}
	}
}

// TestModuleRPCTool_NonObjectRequestIsWrapped proves a request message
// with no object form (a Timestamp, a ListValue) is listed with an object
// schema holding it as "value", and a call with {"value": <request>}
// reaches the method, as MCP requires object arguments.
func TestModuleRPCTool_NonObjectRequestIsWrapped(t *testing.T) {
	s := NewServer(newMockKVService(), newMockAdminService(), ":0",
		WithServiceModules([]apimodule.ServiceModule{scalarModule()}))
	tools := listedTools(t, s)
	for tool, inner := range map[string]string{
		"mcpderive_v1_ScalarService_At":    `{"format":"date-time","type":"string"}`,
		"mcpderive_v1_ScalarService_Count": `{"type":"array"}`,
	} {
		var schema map[string]any
		if err := json.Unmarshal(tools[tool].RawInputSchema, &schema); err != nil {
			t.Fatalf("%s schema %s: %v", tool, tools[tool].RawInputSchema, err)
		}
		got, _ := json.Marshal(schema)
		want := `{"additionalProperties":false,"properties":{"value":` + inner + `},"required":["value"],"type":"object"}`
		if string(got) != want {
			t.Errorf("%s schema\n got %s\nwant %s", tool, got, want)
		}
	}
	for name, tc := range map[string]struct {
		msg, want string
	}{
		"timestamp": {`{"name":"mcpderive_v1_ScalarService_At","arguments":{"value":"2026-12-15T08:00:00Z"}}`, `{"value":"2026-12-15T08:00:00Z"}`},
		"list":      {`{"name":"mcpderive_v1_ScalarService_Count","arguments":{"value":[1,"a",true]}}`, `{"value":"3"}`},
	} {
		res := callRaw(t, s, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":`+tc.msg+`}`)
		if res.IsError || toolText(t, res) != tc.want {
			t.Errorf("%s: call = %+v; want %s", name, res, tc.want)
		}
	}
	res := callRaw(t, s, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"mcpderive_v1_ScalarService_At","arguments":{}}}`)
	if payload, ok := wire.DecodeErrorPayload(res.StructuredContent); !res.IsError || !ok || payload.Code != wire.CodeInvalidArgument {
		t.Fatalf("unwrapped timestamp call = %+v; want invalid_argument", res)
	}
}

// TestModuleRPCTool_ErrorsAreClassified proves arguments that are not the
// request message are an invalid argument, and a handler's gRPC status is
// the tool's error code.
func TestModuleRPCTool_ErrorsAreClassified(t *testing.T) {
	s := newWidgetServer(t, ":0")
	for name, tc := range map[string]struct {
		args map[string]any
		code wire.Code
	}{
		"unknown field": {args: map[string]any{"nope": 1}, code: wire.CodeInvalidArgument},
		"wrong type":    {args: map[string]any{"key": 5}, code: wire.CodeInvalidArgument},
		"not found":     {args: map[string]any{"key": "missing"}, code: wire.CodeNotFound},
	} {
		res := callWidget(t, s, tc.args)
		payload, ok := wire.DecodeErrorPayload(res.StructuredContent)
		if !res.IsError || !ok || payload.Code != tc.code {
			t.Errorf("%s: result %+v (%+v); want code %s", name, res, payload, tc.code)
		}
	}
}

// TestModuleRPCTool_64BitIntegerMustBeADecimalString proves a 64-bit
// integer above 2^53 sent as a JSON number, which the decoded arguments
// round, is refused at every depth instead of reaching the method with a
// different value, and the advertised decimal string keeps it exact.
func TestModuleRPCTool_64BitIntegerMustBeADecimalString(t *testing.T) {
	s := newWidgetServer(t, ":0")
	call := func(args string) *mcpgo.CallToolResult {
		return callRaw(t, s, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"`+widgetTool+`","arguments":`+args+`}}`)
	}
	const (
		int64Any = `"@type":"type.googleapis.com/google.protobuf.Int64Value"`
		innerAny = `"@type":"type.googleapis.com/mcpderive.v1.Inner"`
	)
	for name, args := range map[string]string{
		"top-level field":         `{"key":"w1","revision":9007199254740993}`,
		"nested field":            `{"key":"w1","inner":{"size":9007199254740993}}`,
		"recursive field":         `{"key":"w1","inner":{"child":{"size":9007199254740993}}}`,
		"list element":            `{"key":"w1","inner":{"sizes":["1",9007199254740993]}}`,
		"small number":            `{"key":"w1","revision":7}`,
		"null":                    `{"key":"w1","revision":null}`,
		"null list element":       `{"key":"w1","inner":{"sizes":[null]}}`,
		"exponent string":         `{"key":"w1","revision":"1e3"}`,
		"plus sign":               `{"key":"w1","revision":"+5"}`,
		"empty string":            `{"key":"w1","revision":""}`,
		"negative unsigned":       `{"key":"w1","inner":{"size":"-1"}}`,
		"signed overflow":         `{"key":"w1","revision":"9223372036854775808"}`,
		"unsigned overflow":       `{"key":"w1","inner":{"size":"18446744073709551616"}}`,
		"packed Int64Value":       `{"key":"w1","packed":{` + int64Any + `,"value":9007199254740993}}`,
		"packed message field":    `{"key":"w1","packed":{` + innerAny + `,"size":9007199254740993}}`,
		"packed message recursed": `{"key":"w1","packed":{` + innerAny + `,"child":{"sizes":[9007199254740993]}}}`,
	} {
		res := call(args)
		if payload, ok := wire.DecodeErrorPayload(res.StructuredContent); !res.IsError || !ok || payload.Code != wire.CodeInvalidArgument {
			t.Errorf("%s: call = %+v; want invalid_argument", name, res)
		}
	}
	for args, want := range map[string]string{
		`{"key":"w1","revision":"9007199254740993","inner":{"size":"18446744073709551615"}}`: `{"value":"w1@9007199254740993"}`,
		`{"key":"w1","revision":"-9223372036854775808"}`:                                     `{"value":"w1@-9223372036854775808"}`,
		`{"key":"w1","packed":{` + int64Any + `,"value":"9007199254740993"}}`:                `{"value":"w1@0"}`,
		`{"key":"w1","packed":{` + innerAny + `,"size":"9007199254740993"}}`:                 `{"value":"w1@0"}`,
		`{"key":"w1"}`: `{"value":"w1@0"}`,
	} {
		res := call(args)
		if res.IsError || toolText(t, res) != want {
			t.Errorf("call %s = %+v; want %s", args, res, want)
		}
	}
}

// TestModuleRPCTool_ExtensionArgumentRefused proves a registered protobuf
// extension cannot carry a value past the argument check: protojson would
// resolve [mcpderive.v1.big] and accept a JSON number for it, so any
// extension member is refused before the method runs.
func TestModuleRPCTool_ExtensionArgumentRefused(t *testing.T) {
	ran := false
	ext := &grpc.ServiceDesc{ServiceName: "mcpderive.v1.ExtService", HandlerType: (*any)(nil), Methods: []grpc.MethodDesc{{
		MethodName: "Get",
		Handler: func(_ any, _ context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
			md, err := protoregistry.GlobalFiles.FindDescriptorByName(mcpDeriveExtRequest)
			if err != nil {
				return nil, err
			}
			if err := dec(dynamicpb.NewMessage(md.(protoreflect.MessageDescriptor))); err != nil {
				return nil, err
			}
			ran = true
			return widgetResponse("ran"), nil
		},
	}}}
	s := NewServer(newMockKVService(), newMockAdminService(), ":0",
		WithServiceModules([]apimodule.ServiceModule{&grpcOnlyModule{descs: []*grpc.ServiceDesc{ext}}}))
	call := func(args string) *mcpgo.CallToolResult {
		return callRaw(t, s, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"mcpderive_v1_ExtService_Get","arguments":`+args+`}}`)
	}
	for _, args := range []string{`{"key":"k","[mcpderive.v1.big]":9007199254740993}`, `{"key":"k","[mcpderive.v1.big]":"5"}`} {
		res := call(args)
		if payload, ok := wire.DecodeErrorPayload(res.StructuredContent); !res.IsError || !ok || payload.Code != wire.CodeInvalidArgument || ran {
			t.Fatalf("extension argument %s = %+v (handler ran %v); want invalid_argument", args, res, ran)
		}
	}
	if res := call(`{"key":"k"}`); res.IsError || !ran {
		t.Fatalf("call without an extension = %+v; want the response", res)
	}
}

// TestModuleRPCTool_ArgumentNestingIsBounded proves the argument check
// refuses a request nested deeper than maxArgumentDepth before decoding it,
// serves one within the bound, and names the path of a refused value.
func TestModuleRPCTool_ArgumentNestingIsBounded(t *testing.T) {
	s := newWidgetServer(t, ":0")
	nested := func(depth int) string {
		return `{"key":"w1","inner":` + strings.Repeat(`{"child":`, depth) + `{}` + strings.Repeat(`}`, depth) + `}`
	}
	res := callRaw(t, s, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"`+widgetTool+`","arguments":`+nested(maxArgumentDepth+1)+`}}`)
	if payload, ok := wire.DecodeErrorPayload(res.StructuredContent); !res.IsError || !ok || payload.Code != wire.CodeInvalidArgument {
		t.Fatalf("over-deep call = %+v; want invalid_argument", res)
	}
	res = callRaw(t, s, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"`+widgetTool+`","arguments":`+nested(maxArgumentDepth-2)+`}}`)
	if res.IsError || toolText(t, res) != `{"value":"w1@0"}` {
		t.Fatalf("call within the bound = %+v; want the response", res)
	}
	var args any
	if err := json.Unmarshal([]byte(`{"inner":{"child":{"sizes":["1",2]}}}`), &args); err != nil {
		t.Fatal(err)
	}
	err := checkArguments(mcpDeriveFile.Messages().ByName("GetRequest"), args)
	if err == nil || !strings.HasPrefix(err.Error(), "inner.child.sizes[1]: ") {
		t.Fatalf("checkArguments = %v; want a refusal naming inner.child.sizes[1]", err)
	}
}

// onePermAuthorizer grants one permission and refuses every other.
type onePermAuthorizer struct{ allow permission.Permission }

func (a onePermAuthorizer) Authorize(_ context.Context, _ *auth.Identity, resource, action string) error {
	if permission.Permission(resource+":"+action) == a.allow {
		return nil
	}
	return errors.New("permission denied: " + resource + ":" + action)
}

// TestModuleRPCTool_CallerWithoutPermissionIsDenied drives the derived tool
// over a real authenticated session: a caller granted the proto option's
// kv:get is served, and one without it is refused before the handler runs.
func TestModuleRPCTool_CallerWithoutPermissionIsDenied(t *testing.T) {
	for name, tc := range map[string]struct {
		grant  permission.Permission
		served bool
	}{
		"granted kv:get": {grant: permission.KVGet, served: true},
		"granted kv:put": {grant: permission.KVPut, served: false},
	} {
		t.Run(name, func(t *testing.T) {
			caller := authtest.NewFixedAuthenticator(&auth.Identity{Subject: "alice", TenantID: authtest.BindingTenant})
			mw := authmw.New(onePermAuthorizer{allow: tc.grant}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)),
				authmw.WithAuthenticator(caller), authmw.WithUserService(authtest.NewBindingUsers()))
			tlsCfg := testTLSConfig(t)
			srv := newWidgetServer(t, "127.0.0.1:0", WithTLS(tlsCfg), WithAuthMiddleware(mw))
			if err := srv.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(srv.Stop)
			client := dialMCP(t, srv.Addr(), &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{
				RootCAs: tlsCfg.RootCAs, ServerName: "localhost", MinVersion: tls.VersionTLS13,
			}}})
			req := mcpgo.CallToolRequest{}
			req.Params.Name = widgetTool
			req.Params.Arguments = map[string]any{"key": "w1", "revision": "2"}
			res, err := client.CallTool(callCtx(t), req)
			if tc.served {
				if err != nil || res.IsError || toolText(t, res) != `{"value":"w1@2"}` {
					t.Fatalf("authorized call = %+v, %v; want the response", res, err)
				}
				return
			}
			if err == nil && !res.IsError {
				t.Fatalf("a caller without kv:get was served: %+v", res)
			}
		})
	}
}

// oneCallPerHour lets one call through and then refuses for an hour.
var oneCallPerHour = ratelimit.Policy{RatePerSecond: 1.0 / 3600, Burst: 1}

// startRuledWidgets starts the widget server, its Ping tool declared public,
// over TLS, with authn authenticating its callers, kv:get granted to them and
// policies as its rate-limit rules, and returns the server and an HTTP client
// for it. extra options are applied to its middleware last.
func startRuledWidgets(t *testing.T, authn auth.Authenticator, policies *ratelimit.Registry, extra ...authmw.Option) (*Server, *http.Client) {
	t.Helper()
	limiter := ratelimit.NewTokenBucketLimiter()
	t.Cleanup(func() { _ = limiter.Close() })
	mw := authmw.New(onePermAuthorizer{allow: permission.KVGet}, append([]authmw.Option{
		authmw.WithRoleResolver(authtest.BuiltInRoles(t)),
		authmw.WithAuthenticator(authn), authmw.WithUserService(authtest.NewBindingUsers()),
		authmw.WithRateLimiter(limiter), authmw.WithRateLimitPolicies(policies),
	}, extra...)...)
	tlsCfg := testTLSConfig(t)
	widgets := &mcpPublicModule{grpcOnlyModule: *widgetModule(), tools: []string{derivedToolName(publicPing)}}
	srv := NewServer(newMockKVService(), newMockAdminService(), "127.0.0.1:0", WithTLS(tlsCfg), WithAuthMiddleware(mw),
		WithServiceModules([]apimodule.ServiceModule{widgets}))
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{
		RootCAs: tlsCfg.RootCAs, ServerName: "localhost", MinVersion: tls.VersionTLS13,
	}}}
	t.Cleanup(client.CloseIdleConnections)
	return srv, client
}

// aliceCaller authenticates every request as alice of the binding tenant.
func aliceCaller() auth.Authenticator {
	return authtest.NewFixedAuthenticator(&auth.Identity{Subject: "alice", TenantID: authtest.BindingTenant})
}

// callWidgetTool calls the derived Get tool through client.
func callWidgetTool(t *testing.T, client *mcpclient.Client) *mcpgo.CallToolResult {
	t.Helper()
	req := mcpgo.CallToolRequest{}
	req.Params.Name = widgetTool
	req.Params.Arguments = map[string]any{"key": "w1", "revision": "2"}
	res, err := client.CallTool(callCtx(t), req)
	if err != nil {
		t.Fatalf("call %s: %v", widgetTool, err)
	}
	return res
}

// requireWidgetThenThrottled makes two calls: the first is served, the
// second is answered with the rate-limited tool error.
func requireWidgetThenThrottled(t *testing.T, client *mcpclient.Client) {
	t.Helper()
	if res := callWidgetTool(t, client); res.IsError || toolText(t, res) != `{"value":"w1@2"}` {
		t.Fatalf("first call = %+v; want the response", res)
	}
	res := callWidgetTool(t, client)
	raw, err := json.Marshal(res)
	if err != nil {
		t.Fatal(err)
	}
	if !res.IsError || !strings.Contains(string(raw), "RESOURCE_EXHAUSTED") {
		t.Fatalf("second call = %s; want the rate-limited tool error", raw)
	}
}

// TestModuleRPCTool_MethodRuleThrottles: a rule on a module method holds the
// tool derived from it, over a real listener -- per caller for a tool behind
// a permission, by source address for a public one called anonymously.
func TestModuleRPCTool_MethodRuleThrottles(t *testing.T) {
	t.Run("permission", func(t *testing.T) {
		policies := ratelimit.NewRegistry()
		policies.RegisterMethod(widgetGet, oneCallPerHour)
		srv, httpClient := startRuledWidgets(t, aliceCaller(), policies)
		requireWidgetThenThrottled(t, dialMCP(t, srv.Addr(), httpClient))
	})
	t.Run("public", func(t *testing.T) {
		policies := ratelimit.NewRegistry()
		policies.RegisterMethod(publicPing, oneCallPerHour)
		srv, httpClient := startRuledWidgets(t, &bearerStubAuthenticator{token: "Bearer good"}, policies)
		ping := callToolBody(derivedToolName(publicPing))
		// Each session is anonymous and new: the bucket is the address's.
		for i, throttled := range []bool{false, true} {
			s := &mcpSession{t: t, url: "https://" + srv.Addr() + "/mcp", client: httpClient}
			s.initialize()
			status, body := s.post(ping)
			if status != http.StatusOK {
				t.Fatalf("call %d: status %d, body %q", i+1, status, body)
			}
			if got := strings.Contains(body, "RESOURCE_EXHAUSTED"); got != throttled || strings.Contains(body, `"isError":true`) != throttled {
				t.Fatalf("call %d: body %q; want throttled = %v", i+1, body, throttled)
			}
		}
	})
}

// TestToolsList_ChargesNothing: listing the tools draws on no bucket, the
// method's or the permission's: after several listings the caller's only
// token is still there for the call.
func TestToolsList_ChargesNothing(t *testing.T) {
	for name, policies := range map[string]*ratelimit.Registry{
		"method rule":     ratelimit.NewRegistry(),
		"permission rule": authtest.OneToken(permission.KVGet),
	} {
		t.Run(name, func(t *testing.T) {
			if name == "method rule" {
				policies.RegisterMethod(widgetGet, oneCallPerHour)
			}
			srv, httpClient := startRuledWidgets(t, aliceCaller(), policies)
			client := dialMCP(t, srv.Addr(), httpClient)
			for range 3 {
				listed, err := client.ListTools(callCtx(t), mcpgo.ListToolsRequest{})
				if err != nil {
					t.Fatalf("tools/list: %v", err)
				}
				if !slices.ContainsFunc(listed.Tools, func(tool mcpgo.Tool) bool { return tool.Name == widgetTool }) {
					t.Fatalf("%s is not listed to a caller holding its permission", widgetTool)
				}
			}
			requireWidgetThenThrottled(t, client)
		})
	}
}

// quicOnlyModule is the widget module with a service it registers for QUIC
// alone: a unary method, a server stream and a stream QUIC does not serve.
type quicOnlyModule struct{ *grpcOnlyModule }

const quicOnlyService = "acme.v1.QUICOnly"

func (quicOnlyModule) RegisterQUIC(reg grpc.ServiceRegistrar) {
	desc := serviceDesc(quicOnlyService, "Get")
	desc.Streams = []grpc.StreamDesc{
		{StreamName: "Watch", ServerStreams: true},
		{StreamName: "Upload", ClientStreams: true},
	}
	reg.RegisterService(desc, struct{}{})
}

// TestMethodRule_TakenOnlyForAMethodTheModulesServe: the listener takes a
// rule on a method its modules serve on some transport, as a node does for its
// gRPC and Unix listeners -- a streaming method and a QUIC-only one included,
// though neither has a tool this listener could charge -- and refuses one on
// any other name.
func TestMethodRule_TakenOnlyForAMethodTheModulesServe(t *testing.T) {
	mod := quicOnlyModule{widgetModule()}
	for method, taken := range map[string]bool{
		widgetGet:                         true,
		widgetWatch:                       true,
		"/" + quicOnlyService + "/Get":    true,
		"/" + quicOnlyService + "/Watch":  true,
		"/" + quicOnlyService + "/Upload": false,
		"/acme.v1.Widget/Get":             false,
	} {
		policies := ratelimit.NewRegistry()
		policies.RegisterMethod(method, oneCallPerHour)
		err := unenforcedMethodRuleError(policies, mod)
		if taken {
			if err != nil {
				t.Errorf("rule on the served %s refused: %v", method, err)
			}
			continue
		}
		var refused *ratelimit.UnenforcedMethodRuleError
		if !errors.As(err, &refused) || refused.Method != method {
			t.Errorf("rule on the unserved %s = %v, want *ratelimit.UnenforcedMethodRuleError naming it", method, err)
		}
	}
}

// decisionAudit keeps the audit entries of the admission decisions.
type decisionAudit struct {
	mu      sync.Mutex
	entries []*audit.Entry
}

func (a *decisionAudit) Log(_ context.Context, e *audit.Entry) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.entries = append(a.entries, e)
	return nil
}

func (a *decisionAudit) Close() error { return nil }

// require fails unless exactly the given results were recorded, each for
// subject and naming method and the mcp transport.
func (a *decisionAudit) require(t *testing.T, subject, method string, results ...string) {
	t.Helper()
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.entries) != len(results) {
		t.Fatalf("audit entries = %d, want %d", len(a.entries), len(results))
	}
	for i, want := range results {
		e := a.entries[i]
		if e.Result != want || e.Subject != subject || e.Metadata["method"] != method || e.Metadata["transport"] != "mcp" {
			t.Fatalf("entry %d = {%s %s %v}, want %s of %s naming %s on mcp", i, e.Result, e.Subject, e.Metadata, want, subject, method)
		}
	}
}

// TestMCPAdmission_AuditNamesTheCall: over a real listener, the audit record
// of a throttled call names the module method a derived tool calls, and the
// tool itself when no module method backs it; an anonymous qrdb_health call is
// charged to, and recorded under, its source address without the port.
func TestMCPAdmission_AuditNamesTheCall(t *testing.T) {
	// The subject of a bound caller is its user ID.
	alice := strconv.FormatUint(authtest.UserInBindingTenant, 10)
	t.Run("module method", func(t *testing.T) {
		policies := ratelimit.NewRegistry()
		policies.RegisterMethod(widgetGet, oneCallPerHour)
		log := &decisionAudit{}
		srv, httpClient := startRuledWidgets(t, aliceCaller(), policies, authmw.WithAuditLogger(log))
		requireWidgetThenThrottled(t, dialMCP(t, srv.Addr(), httpClient))
		log.require(t, alice, widgetGet, audit.ResultSuccess, audit.ResultDenied)
	})
	t.Run("built-in tool", func(t *testing.T) {
		log := &decisionAudit{}
		srv, httpClient := startRuledWidgets(t, aliceCaller(), authtest.OneToken(permission.KVGet), authmw.WithAuditLogger(log))
		client := dialMCP(t, srv.Addr(), httpClient)
		for range 2 {
			req := mcpgo.CallToolRequest{}
			req.Params.Name = "qrdb_get"
			req.Params.Arguments = map[string]any{"key": "k"}
			if _, err := client.CallTool(callCtx(t), req); err != nil {
				t.Fatalf("call qrdb_get: %v", err)
			}
		}
		log.require(t, alice, "qrdb_get", audit.ResultSuccess, audit.ResultDenied)
	})
	t.Run("public health", func(t *testing.T) {
		health := publicverbs.Table[publicverbs.VerbHealth]
		log := &decisionAudit{}
		srv, httpClient := startRuledWidgets(t, &bearerStubAuthenticator{token: "Bearer good"},
			authtest.OneToken(health.RateLimit), authmw.WithAuditLogger(log))
		for i, throttled := range []bool{false, true} {
			// A new connection, so a new source port, on the same address.
			httpClient.CloseIdleConnections()
			s := &mcpSession{t: t, url: "https://" + srv.Addr() + "/mcp", client: httpClient}
			s.initialize()
			status, body := s.post(callToolBody(health.MCP))
			if status != http.StatusOK || strings.Contains(body, "RESOURCE_EXHAUSTED") != throttled {
				t.Fatalf("call %d: status %d, body %q; want throttled = %v", i+1, status, body, throttled)
			}
		}
		log.require(t, "127.0.0.1", health.MCP, audit.ResultDenied)
	})
}

// TestModuleRPCTool_UnlistedPublicMethodServesAuthenticatedCallers proves a
// gRPC-public method the module does not list in PublicMCPTools is a tool
// any authenticated caller sees in tools/list and may call: its
// identity:public permission admits an identity, not anonymous calls, and
// needs no role grant (the sentinel cannot be granted).
func TestModuleRPCTool_UnlistedPublicMethodServesAuthenticatedCallers(t *testing.T) {
	ping := derivedToolName(publicPing)
	caller := authtest.NewFixedAuthenticator(&auth.Identity{Subject: "alice", TenantID: authtest.BindingTenant})
	mw := authmw.New(onePermAuthorizer{allow: permission.KVPut}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)),
		authmw.WithAuthenticator(caller), authmw.WithUserService(authtest.NewBindingUsers()))
	tlsCfg := testTLSConfig(t)
	srv := newWidgetServer(t, "127.0.0.1:0", WithTLS(tlsCfg), WithAuthMiddleware(mw))
	if srv.toolPerms.IsPublic(ping) {
		t.Fatalf("%s is public without a PublicMCPTools declaration", ping)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Stop)
	client := dialMCP(t, srv.Addr(), &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{
		RootCAs: tlsCfg.RootCAs, ServerName: "localhost", MinVersion: tls.VersionTLS13,
	}}})
	list, err := client.ListTools(callCtx(t), mcpgo.ListToolsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	listed := false
	for _, tool := range list.Tools {
		listed = listed || tool.Name == ping
	}
	if !listed {
		t.Fatalf("tools/list for an authenticated caller omits %s", ping)
	}
	req := mcpgo.CallToolRequest{}
	req.Params.Name = ping
	req.Params.Arguments = map[string]any{"key": "p1"}
	res, err := client.CallTool(callCtx(t), req)
	if err != nil || res.IsError || toolText(t, res) != `{"value":"p1@0"}` {
		t.Fatalf("authenticated call of %s = %+v, %v; want the response", ping, res, err)
	}
}

func constructionPanic(t *testing.T, mod apimodule.ServiceModule) (recovered any) {
	t.Helper()
	defer func() { recovered = recover() }()
	NewServer(newMockKVService(), newMockAdminService(), ":0", WithServiceModules([]apimodule.ServiceModule{mod}))
	return nil
}

// TestModuleRPCTool_UnderivableMethodFailsConstruction proves a unary
// method with no permission option, or with no descriptor at all, fails
// construction with the typed error instead of being registered open.
func TestModuleRPCTool_UnderivableMethodFailsConstruction(t *testing.T) {
	for name, desc := range map[string]*grpc.ServiceDesc{
		"no permission option": serviceDesc("mcpderive.v1.BareService", "Get"),
		"no descriptor":        serviceDesc("mcpderive.v1.Unregistered", "Get"),
	} {
		got := constructionPanic(t, &grpcOnlyModule{descs: []*grpc.ServiceDesc{desc}})
		var derr *moduleMethodDescriptorError
		if err, ok := got.(error); !ok || !errors.As(err, &derr) || derr.Module != "grpc-only" {
			t.Errorf("%s: construction recovered %v; want *moduleMethodDescriptorError", name, got)
		}
	}
	if got := constructionPanic(t, &grpcOnlyModule{descs: []*grpc.ServiceDesc{serviceDesc("mcpderive.v1.BareService", "Get")}, public: []string{bareGet}}); got != nil {
		t.Errorf("a declared public method failed construction: %v", got)
	}
}

// TestModuleRPCTool_NameCollisionFailsConstruction proves a derived tool
// never silently replaces a tool the module registered by hand.
func TestModuleRPCTool_NameCollisionFailsConstruction(t *testing.T) {
	mod := widgetModule()
	mod.handTool = widgetTool
	got := constructionPanic(t, mod)
	var cerr *moduleToolNameCollisionError
	if err, ok := got.(error); !ok || !errors.As(err, &cerr) || cerr.Tool != widgetTool {
		t.Fatalf("construction recovered %v; want *moduleToolNameCollisionError", got)
	}
}

// TestModuleRPCTool_CrossModuleCollisionFailsConstruction proves a tool
// another module registers by hand under a derived name is a collision in
// either module order: a later module's RegisterMCP never replaces the
// derived handler while toolPerms holds the derived method's permission.
func TestModuleRPCTool_CrossModuleCollisionFailsConstruction(t *testing.T) {
	for name, handFirst := range map[string]bool{
		"hand module first":    true,
		"derived module first": false,
	} {
		t.Run(name, func(t *testing.T) {
			hand := &grpcOnlyModule{name: "hand", handTool: widgetTool}
			derived := widgetModule()
			derived.name = "derived"
			mods := []apimodule.ServiceModule{derived, hand}
			if handFirst {
				mods = []apimodule.ServiceModule{hand, derived}
			}
			got := func() (recovered any) {
				defer func() { recovered = recover() }()
				NewServer(newMockKVService(), newMockAdminService(), ":0", WithServiceModules(mods))
				return nil
			}()
			var cerr *moduleToolNameCollisionError
			if err, ok := got.(error); !ok || !errors.As(err, &cerr) || cerr.Tool != widgetTool || cerr.Module != "derived" {
				t.Fatalf("construction recovered %v; want *moduleToolNameCollisionError of the derived module", got)
			}
		})
	}
}

// TestModuleRPCTool_NameOverLimitFailsConstruction proves a derived tool
// name of 65 characters fails construction with the typed error naming the
// module, the method and the tool, and one of exactly 64 is served.
func TestModuleRPCTool_NameOverLimitFailsConstruction(t *testing.T) {
	atLimit, over := "mcpderive_v1_LimitService_"+limitMethod64, "mcpderive_v1_LimitService_"+limitMethod65
	if len(atLimit) != 64 || len(over) != 65 {
		t.Fatalf("test tool names are %d and %d characters; want 64 and 65", len(atLimit), len(over))
	}

	s := NewServer(newMockKVService(), newMockAdminService(), ":0", WithServiceModules([]apimodule.ServiceModule{
		&grpcOnlyModule{descs: []*grpc.ServiceDesc{serviceDesc(limitService, limitMethod64)}},
	}))
	if _, ok := listedTools(t, s)[atLimit]; !ok {
		t.Errorf("tools/list omits %s, a name of exactly 64 characters", atLimit)
	}

	got := constructionPanic(t, &grpcOnlyModule{descs: []*grpc.ServiceDesc{serviceDesc(limitService, limitMethod65)}})
	var lerr *moduleToolNameTooLongError
	if err, ok := got.(error); !ok || !errors.As(err, &lerr) {
		t.Fatalf("construction recovered %v; want *moduleToolNameTooLongError", got)
	}
	want := moduleToolNameTooLongError{Module: "grpc-only", FullMethod: "/" + limitService + "/" + limitMethod65, Tool: over}
	if *lerr != want {
		t.Errorf("error = %+v; want %+v", *lerr, want)
	}
	for _, part := range []string{want.Module, want.FullMethod, want.Tool} {
		if !strings.Contains(lerr.Error(), part) {
			t.Errorf("error text %q does not name %q", lerr.Error(), part)
		}
	}
}

// legacyPermsModule still carries the removed MCPToolPermissions table and
// declares its hand-registered tool public through PublicMCPTools.
type legacyPermsModule struct {
	grpcOnlyModule
	legacy map[string]permission.Permission
}

func (m *legacyPermsModule) MCPToolPermissions() map[string]permission.Permission { return m.legacy }

func (m *legacyPermsModule) PublicMCPTools() []string { return []string{m.handTool} }

// TestModuleTool_LegacyPermissionTableConflictRefused proves dropping the
// second permission table opens no protected tool to anonymous calls: a
// tool the legacy table maps to a data permission and PublicMCPTools names
// is refused at startup as before, the legacy table grants nothing, and a
// legacy identity:public entry stays public.
func TestModuleTool_LegacyPermissionTableConflictRefused(t *testing.T) {
	for name, tc := range map[string]struct {
		perm    permission.Permission
		refused bool
	}{
		"data permission": {perm: permission.KVPut, refused: true},
		"identity:public": {perm: permission.Public, refused: false},
	} {
		t.Run(name, func(t *testing.T) {
			mod := &legacyPermsModule{
				grpcOnlyModule: grpcOnlyModule{name: "legacy", handTool: "legacy_tool"},
				legacy:         map[string]permission.Permission{"legacy_tool": tc.perm},
			}
			s := NewServer(newMockKVService(), newMockAdminService(), ":0", WithServiceModules([]apimodule.ServiceModule{mod}))
			if tc.refused {
				var refused *authmw.PublicMCPToolRefusedError
				if !errors.As(s.publicToolsErr, &refused) {
					t.Fatalf("public tools error = %v; want *PublicMCPToolRefusedError", s.publicToolsErr)
				}
			} else {
				if s.publicToolsErr != nil {
					t.Fatalf("public tools error = %v; want none", s.publicToolsErr)
				}
				if !s.toolPerms.IsPublic("legacy_tool") {
					t.Fatal("legacy identity:public tool declared public is not public")
				}
			}
			if perm, ok := s.toolPerms.Lookup("legacy_tool"); ok {
				t.Fatalf("legacy table granted %q: grants come only from descriptors", perm)
			}
		})
	}
}

// legacyOnlyModule hand-registers a tool its legacy MCPToolPermissions
// table maps, and declares nothing public.
type legacyOnlyModule struct {
	grpcOnlyModule
	legacy map[string]permission.Permission
}

func (m *legacyOnlyModule) MCPToolPermissions() map[string]permission.Permission { return m.legacy }

// TestModuleTool_LegacyConflictAcrossModulesRefused proves public tool names
// are server-wide: a tool one module registers and its legacy table maps to
// a data permission is refused when a second module declares it public, in
// either module order.
func TestModuleTool_LegacyConflictAcrossModulesRefused(t *testing.T) {
	protector := &legacyOnlyModule{
		grpcOnlyModule: grpcOnlyModule{name: "protector", handTool: "legacy_tool"},
		legacy:         map[string]permission.Permission{"legacy_tool": permission.KVPut},
	}
	opener := &mcpPublicModule{grpcOnlyModule: grpcOnlyModule{name: "opener"}, tools: []string{"legacy_tool"}}
	for name, mods := range map[string][]apimodule.ServiceModule{
		"protector first": {protector, opener},
		"opener first":    {opener, protector},
	} {
		t.Run(name, func(t *testing.T) {
			s := NewServer(newMockKVService(), newMockAdminService(), ":0", WithServiceModules(mods))
			var refused *authmw.PublicMCPToolRefusedError
			if !errors.As(s.publicToolsErr, &refused) {
				t.Fatalf("public tools error = %v; want *PublicMCPToolRefusedError", s.publicToolsErr)
			}
			if s.toolPerms.IsPublic("legacy_tool") {
				t.Fatal("a tool another module's legacy table protects became public")
			}
		})
	}
}

// TestModuleTool_AbsentBuiltinNameNotPublic proves a module tool that takes
// the name of a built-in no-login tool this endpoint does not serve
// (invitation redemption, served on the separate invitation endpoint) is not
// admitted anonymously by the built-in's row: only the module's own
// PublicMCPTools opens it.
func TestModuleTool_AbsentBuiltinNameNotPublic(t *testing.T) {
	const redeem = "qrdb_invitation_redeem"
	for name, tc := range map[string]struct {
		mod    apimodule.ServiceModule
		public bool
	}{
		"not declared": {mod: &grpcOnlyModule{name: "squatter", handTool: redeem}, public: false},
		"declared":     {mod: &mcpPublicModule{grpcOnlyModule: grpcOnlyModule{name: "squatter", handTool: redeem}, tools: []string{redeem}}, public: true},
	} {
		t.Run(name, func(t *testing.T) {
			s := NewServer(newMockKVService(), newMockAdminService(), ":0", WithServiceModules([]apimodule.ServiceModule{tc.mod}))
			if s.publicToolsErr != nil {
				t.Fatalf("public tools: %v", s.publicToolsErr)
			}
			if s.mcpSrv.GetTool(redeem) == nil {
				t.Fatalf("module tool %s not registered", redeem)
			}
			if got := s.toolPerms.IsPublic(redeem); got != tc.public {
				t.Fatalf("%s public = %v; want %v", redeem, got, tc.public)
			}
		})
	}
}
