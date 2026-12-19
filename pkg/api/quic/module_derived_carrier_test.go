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

// module_derived_carrier_test.go covers review findings #2528 on the SO gate
// of methods derived from ServiceModule.RegisterGRPC onto QUIC: the
// permission is read from the descriptor as it stands at construction, the
// PIN the gate verifies is the one the decoded request holds, an invalid PIN
// carrier fails construction, and the server-streaming path is gated as the
// unary one is. The fixtures are protobuf files registered at run time, as a
// module's own generated code registers its file.

package quic

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	qrdbv1 "github.com/jeremyhahn/go-qrdb/sdk/go/proto/qrdb/v1"
)

const (
	gateTestPackage = "qrdbtest.sogate.v1"
	gateTestService = gateTestPackage + ".GateService"
	lateTestPackage = "qrdbtest.sogatelate.v1"
	lateTestMethod  = "/" + lateTestPackage + ".LateService/Rekey"
	lateTestStream  = "/" + lateTestPackage + ".LateService/Watch"
)

// gateTestMethod is the full gRPC name of a GateService method.
func gateTestMethod(name string) string { return "/" + gateTestService + "/" + name }

var (
	gateTestFileOnce sync.Once
	lateTestFileOnce sync.Once
)

// soMethodProto is one RPC of a test service whose (qrdb.v1.permission)
// option is the SO-gated seal:rekey.
func soMethodProto(name, input, output string, serverStreams bool) *descriptorpb.MethodDescriptorProto {
	opts := &descriptorpb.MethodOptions{}
	proto.SetExtension(opts, qrdbv1.E_Permission, string(permission.SealRekey))
	return &descriptorpb.MethodDescriptorProto{
		Name:            proto.String(name),
		InputType:       proto.String(input),
		OutputType:      proto.String(output),
		ServerStreaming: proto.Bool(serverStreams),
		Options:         opts,
	}
}

// stringField is a singular proto3 string field.
func stringField(name string, number int32) *descriptorpb.FieldDescriptorProto {
	return &descriptorpb.FieldDescriptorProto{
		Name:     proto.String(name),
		Number:   proto.Int32(number),
		Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
		Type:     descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
		JsonName: proto.String(name),
	}
}

// registerTestFile registers fdp in the global proto registry, as a module's
// generated code does when its package is initialised. A file that names no
// syntax is proto3.
func registerTestFile(t *testing.T, fdp *descriptorpb.FileDescriptorProto) {
	t.Helper()
	if fdp.Syntax == nil {
		fdp.Syntax = proto.String("proto3")
	}
	fdp.Dependency = []string{qrdbv1.E_Permission.TypeDescriptor().ParentFile().Path()}
	fd, err := protodesc.NewFile(fdp, protoregistry.GlobalFiles)
	if err != nil {
		t.Fatalf("build %s: %v", fdp.GetName(), err)
	}
	if err := protoregistry.GlobalFiles.RegisterFile(fd); err != nil {
		t.Fatalf("register %s: %v", fdp.GetName(), err)
	}
}

// registerGateTestFile registers GateService: SO-gated methods whose
// requests carry so_pin in every shape the registrar must judge.
func registerGateTestFile(t *testing.T) {
	t.Helper()
	gateTestFileOnce.Do(func() {
		pinNumber := stringField("so_pin", 1)
		pinNumber.Type = descriptorpb.FieldDescriptorProto_TYPE_INT32.Enum()
		pinRepeated := stringField("so_pin", 1)
		pinRepeated.Label = descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum()
		pinOneof, tokenOneof := stringField("so_pin", 1), stringField("token", 2)
		pinOneof.OneofIndex, tokenOneof.OneofIndex = proto.Int32(0), proto.Int32(0)
		pinOptional := stringField("so_pin", 1)
		pinOptional.OneofIndex, pinOptional.Proto3Optional = proto.Int32(0), proto.Bool(true)
		msg := func(name string, fields ...*descriptorpb.FieldDescriptorProto) *descriptorpb.DescriptorProto {
			return &descriptorpb.DescriptorProto{Name: proto.String(name), Field: fields}
		}
		oneofMsg := msg("OneofPinRequest", pinOneof, tokenOneof)
		oneofMsg.OneofDecl = []*descriptorpb.OneofDescriptorProto{{Name: proto.String("factor")}}
		optionalMsg := msg("OptionalPinRequest", pinOptional)
		optionalMsg.OneofDecl = []*descriptorpb.OneofDescriptorProto{{Name: proto.String("_so_pin")}}
		q := func(name string) string { return "." + gateTestPackage + "." + name }
		registerTestFile(t, &descriptorpb.FileDescriptorProto{
			Name:    proto.String("qrdbtest/sogate/v1/gate.proto"),
			Package: proto.String(gateTestPackage),
			MessageType: []*descriptorpb.DescriptorProto{
				msg("PinRequest", stringField("so_pin", 1), stringField("name", 2)),
				msg("NoPinRequest", stringField("name", 1)),
				msg("NumberPinRequest", pinNumber),
				msg("RepeatedPinRequest", pinRepeated),
				oneofMsg,
				optionalMsg,
				msg("Reply"),
			},
			Service: []*descriptorpb.ServiceDescriptorProto{{
				Name: proto.String("GateService"),
				Method: []*descriptorpb.MethodDescriptorProto{
					soMethodProto("NoPin", q("NoPinRequest"), q("Reply"), false),
					soMethodProto("NumberPin", q("NumberPinRequest"), q("Reply"), false),
					soMethodProto("RepeatedPin", q("RepeatedPinRequest"), q("Reply"), false),
					soMethodProto("OneofPin", q("OneofPinRequest"), q("Reply"), false),
					soMethodProto("OptionalPin", q("OptionalPinRequest"), q("Reply"), false),
					soMethodProto("Watch", q("PinRequest"), q("Reply"), true),
				},
			}},
		})
		registerTestFile(t, wireOneofTestFile())
	})
}

// wireOneofSiblings names, for each wire type a oneof member can be decoded
// from, the member of WireOneofPinRequest's oneof that so_pin shares and its
// field number there.
var wireOneofSiblings = []struct {
	name   string
	number protowire.Number
	typ    descriptorpb.FieldDescriptorProto_Type
	wire   protowire.Type
}{
	{"count", 2, descriptorpb.FieldDescriptorProto_TYPE_INT64, protowire.VarintType},
	{"crc", 3, descriptorpb.FieldDescriptorProto_TYPE_FIXED32, protowire.Fixed32Type},
	{"stamp", 4, descriptorpb.FieldDescriptorProto_TYPE_FIXED64, protowire.Fixed64Type},
	{"grp", 5, descriptorpb.FieldDescriptorProto_TYPE_GROUP, protowire.StartGroupType},
	{"blob", 6, descriptorpb.FieldDescriptorProto_TYPE_BYTES, protowire.BytesType},
	{"nested", 7, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, protowire.BytesType},
}

// wireOutsideOneofFields are WireOneofPinRequest's string fields outside
// so_pin's oneof: an ordinary field (oneof -1) and a member of another
// oneof. Each shares so_pin's wire type, so only the oneof comparison in
// clearsSOPIN tells them from a sibling: neither clears the PIN.
var wireOutsideOneofFields = []struct {
	name   string
	number protowire.Number
	oneof  int32
}{
	{"label", 8, -1},
	{"alt", 9, 1},
}

// wireOneofTestFile is a proto2 file, since a group field needs proto2,
// holding WireOneofPinRequest: so_pin in a oneof with a member of every
// wire type, listed by wireOneofSiblings.
func wireOneofTestFile() *descriptorpb.FileDescriptorProto {
	const msgName = "WireOneofPinRequest"
	full := "." + gateTestPackage + "." + msgName
	pin := stringField("so_pin", 1)
	pin.OneofIndex = proto.Int32(0)
	fields := []*descriptorpb.FieldDescriptorProto{pin}
	for _, s := range wireOneofSiblings {
		f := stringField(s.name, int32(s.number))
		f.Type, f.OneofIndex = s.typ.Enum(), proto.Int32(0)
		switch s.typ {
		case descriptorpb.FieldDescriptorProto_TYPE_GROUP:
			f.TypeName = proto.String(full + ".Grp")
		case descriptorpb.FieldDescriptorProto_TYPE_MESSAGE:
			f.TypeName = proto.String(full + ".Nested")
		}
		fields = append(fields, f)
	}
	for _, o := range wireOutsideOneofFields {
		f := stringField(o.name, int32(o.number))
		if o.oneof >= 0 {
			f.OneofIndex = proto.Int32(o.oneof)
		}
		fields = append(fields, f)
	}
	return &descriptorpb.FileDescriptorProto{
		Name:    proto.String("qrdbtest/sogate/v1/wire.proto"),
		Package: proto.String(gateTestPackage),
		Syntax:  proto.String("proto2"),
		MessageType: []*descriptorpb.DescriptorProto{{
			Name:       proto.String(msgName),
			Field:      fields,
			OneofDecl:  []*descriptorpb.OneofDescriptorProto{{Name: proto.String("factor")}, {Name: proto.String("other")}},
			NestedType: []*descriptorpb.DescriptorProto{{Name: proto.String("Grp")}, {Name: proto.String("Nested")}},
		}},
	}
}

// appendWireSibling appends a correctly encoded value of field num of wire
// type typ to b.
func appendWireSibling(b []byte, num protowire.Number, typ protowire.Type) []byte {
	b = protowire.AppendTag(b, num, typ)
	switch typ {
	case protowire.VarintType:
		return protowire.AppendVarint(b, 7)
	case protowire.Fixed32Type:
		return protowire.AppendFixed32(b, 7)
	case protowire.Fixed64Type:
		return protowire.AppendFixed64(b, 7)
	case protowire.StartGroupType:
		return protowire.AppendTag(b, num, protowire.EndGroupType)
	default:
		return protowire.AppendBytes(b, nil)
	}
}

// gateTestMessage returns a new dynamic message of a GateService type.
func gateTestMessage(t *testing.T, name string) *dynamicpb.Message {
	t.Helper()
	d, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(gateTestPackage + "." + name))
	if err != nil {
		t.Fatalf("find %s: %v", name, err)
	}
	return dynamicpb.NewMessage(d.(protoreflect.MessageDescriptor))
}

// gateTestUnaryDesc projects one unary GateService method whose handler
// decodes the request and records that it ran and the so_pin it decoded.
func gateTestUnaryDesc(t *testing.T, method, request string, called *atomic.Bool, decodedPIN *atomic.Value) *grpc.ServiceDesc {
	t.Helper()
	req := gateTestMessage(t, request)
	return &grpc.ServiceDesc{
		ServiceName: gateTestService,
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{{
			MethodName: method,
			Handler: func(_ any, _ context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
				in := req.New().Interface()
				if err := dec(in); err != nil {
					return nil, err
				}
				called.Store(true)
				if decodedPIN != nil {
					fd := in.ProtoReflect().Descriptor().Fields().ByName(soPINField)
					decodedPIN.Store(in.ProtoReflect().Get(fd).String())
				}
				return gateTestMessage(t, "Reply"), nil
			},
		}},
	}
}

// gateTestStreamDesc projects the server-streaming GateService/Watch: its
// handler reads the one request and sends one reply.
func gateTestStreamDesc(t *testing.T, called *atomic.Bool) *grpc.ServiceDesc {
	t.Helper()
	req, reply := gateTestMessage(t, "PinRequest"), gateTestMessage(t, "Reply")
	return &grpc.ServiceDesc{
		ServiceName: gateTestService,
		HandlerType: (*any)(nil),
		Streams: []grpc.StreamDesc{{
			StreamName:    "Watch",
			ServerStreams: true,
			Handler: func(_ any, stream grpc.ServerStream) error {
				if err := stream.RecvMsg(req.New().Interface()); err != nil {
					return err
				}
				called.Store(true)
				return stream.SendMsg(reply)
			},
		}},
	}
}

// pinRequestPayload encodes a GateService/Watch request.
func pinRequestPayload(t *testing.T, pin string) []byte {
	t.Helper()
	m := gateTestMessage(t, "PinRequest")
	fields := m.Descriptor().Fields()
	m.Set(fields.ByName("name"), protoreflect.ValueOfString("w"))
	if pin != "" {
		m.Set(fields.ByName(soPINField), protoreflect.ValueOfString(pin))
	}
	return mustMarshal(t, m)
}

// requirePanicNames fails unless r is a panic whose message names each want.
func requirePanicNames(t *testing.T, r any, wants ...string) {
	t.Helper()
	if r == nil {
		t.Fatal("NewServer must panic")
	}
	msg := fmt.Sprint(r)
	for _, want := range wants {
		if !strings.Contains(msg, want) {
			t.Errorf("panic %q does not name %q", msg, want)
		}
	}
}

// TestDerivedQUICPermissionSurvivesCachedMiss: a descriptor lookup made
// before a module registers its protobuf file caches a miss in
// authmw.LookupGRPCFromDescriptor. QUIC construction still reads the SO
// option from the descriptor as it now stands, so a public declaration of
// the gated method fails construction instead of serving it with no SO gate
// (#2528 finding 1).
// registerLateTestFile registers LateService's file once, after looking up
// both its methods, so authmw.LookupGRPCFromDescriptor holds a cached miss
// for each when construction later reads them.
func registerLateTestFile(t *testing.T) {
	t.Helper()
	lateTestFileOnce.Do(func() {
		for _, method := range []string{lateTestMethod, lateTestStream} {
			if _, ok := authmw.LookupGRPCFromDescriptor(method); ok {
				t.Fatalf("%s resolved before its file was registered", method)
			}
		}
		q := "." + lateTestPackage + ".RekeyRequest"
		registerTestFile(t, &descriptorpb.FileDescriptorProto{
			Name:    proto.String("qrdbtest/sogatelate/v1/late.proto"),
			Package: proto.String(lateTestPackage),
			MessageType: []*descriptorpb.DescriptorProto{{
				Name:  proto.String("RekeyRequest"),
				Field: []*descriptorpb.FieldDescriptorProto{stringField("so_pin", 1)},
			}},
			Service: []*descriptorpb.ServiceDescriptorProto{{
				Name: proto.String("LateService"),
				Method: []*descriptorpb.MethodDescriptorProto{
					soMethodProto("Rekey", q, q, false),
					soMethodProto("Watch", q, q, true),
				},
			}},
		})
	})
}

func TestDerivedQUICPermissionSurvivesCachedMiss(t *testing.T) {
	registerLateTestFile(t)
	if got := descriptorPermission(lateTestMethod); got != permission.SealRekey {
		t.Fatalf("descriptorPermission(%s) = %q, want %q", lateTestMethod, got, permission.SealRekey)
	}
	var called atomic.Bool
	module := &grpcOnlyModule{
		descs: []*grpc.ServiceDesc{{
			ServiceName: lateTestPackage + ".LateService",
			HandlerType: (*any)(nil),
			Methods: []grpc.MethodDesc{{
				MethodName: "Rekey",
				Handler: func(any, context.Context, func(any) error, grpc.UnaryServerInterceptor) (any, error) {
					called.Store(true)
					return nil, nil
				},
			}},
		}},
		publicMethods: []string{lateTestMethod},
	}
	requirePanicNames(t, newServerPanic(t, module), lateTestMethod, string(permission.SealRekey), "Security Officer")
}

// TestDerivedQUICStreamPermissionSurvivesCachedMiss is
// TestDerivedQUICPermissionSurvivesCachedMiss for a stream: the stream
// registrar also reads the SO option from the descriptor as it now stands,
// not from the cached miss, so declaring the gated stream public fails
// construction.
func TestDerivedQUICStreamPermissionSurvivesCachedMiss(t *testing.T) {
	registerLateTestFile(t)
	module := &grpcOnlyModule{
		descs: []*grpc.ServiceDesc{{
			ServiceName: lateTestPackage + ".LateService",
			HandlerType: (*any)(nil),
			Streams: []grpc.StreamDesc{{
				StreamName:    "Watch",
				ServerStreams: true,
				Handler:       func(any, grpc.ServerStream) error { return nil },
			}},
		}},
		publicMethods: []string{lateTestStream},
	}
	requirePanicNames(t, newServerPanic(t, module), lateTestStream, string(permission.SealRekey), "Security Officer")
}

// TestDerivedQUICInvalidPINCarrierPanics: an SO-gated method whose request
// has no so_pin, a non-string so_pin or a repeated so_pin could never
// present a PIN on QUIC; construction refuses it and names the method and
// its request message (#2528 finding 3).
func TestDerivedQUICInvalidPINCarrierPanics(t *testing.T) {
	registerGateTestFile(t)
	for _, tc := range []struct{ method, request string }{
		{"NoPin", "NoPinRequest"},
		{"NumberPin", "NumberPinRequest"},
		{"RepeatedPin", "RepeatedPinRequest"},
	} {
		t.Run(tc.method, func(t *testing.T) {
			var called atomic.Bool
			module := &grpcOnlyModule{descs: []*grpc.ServiceDesc{gateTestUnaryDesc(t, tc.method, tc.request, &called, nil)}}
			requirePanicNames(t, newServerPanic(t, module),
				gateTestMethod(tc.method), gateTestPackage+"."+tc.request, soPINField, string(permission.SealRekey))
		})
	}
	t.Run("proto3 optional so_pin registers", func(t *testing.T) {
		var called atomic.Bool
		module := &grpcOnlyModule{descs: []*grpc.ServiceDesc{gateTestUnaryDesc(t, "OptionalPin", "OptionalPinRequest", &called, nil)}}
		if r := newServerPanic(t, module); r != nil {
			t.Fatalf("NewServer panicked on a proto3 optional so_pin: %v", r)
		}
	})
}

// TestSOPINFromMessageHonoursOneof: proto.Unmarshal clears so_pin when a
// later field sets another member of its oneof, so the scan yields no PIN
// then, and the PIN when so_pin is the last member set (#2528 finding 2).
func TestSOPINFromMessageHonoursOneof(t *testing.T) {
	registerGateTestFile(t)
	desc := gateTestMessage(t, "OneofPinRequest").Descriptor()
	pin := protowire.AppendString(protowire.AppendTag(nil, 1, protowire.BytesType), soTestPIN)
	token := protowire.AppendString(protowire.AppendTag(nil, 2, protowire.BytesType), "t")
	varintToken := protowire.AppendVarint(protowire.AppendTag(nil, 2, protowire.VarintType), 1)
	cases := []struct {
		name    string
		payload []byte
		want    string
	}{
		{"pin alone", pin, soTestPIN},
		{"sibling supersedes pin", append(append([]byte(nil), pin...), token...), ""},
		{"pin supersedes sibling", append(append([]byte(nil), token...), pin...), soTestPIN},
		// A sibling of the wrong wire type is an unknown field to
		// proto.Unmarshal: it does not clear the PIN.
		{"sibling of another wire type keeps pin", append(append([]byte(nil), pin...), varintToken...), soTestPIN},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := string(soPINFromMessage(desc, tc.payload))
			decoded := dynamicpb.NewMessage(desc)
			if err := proto.Unmarshal(tc.payload, decoded); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			if inRequest := decoded.Get(desc.Fields().ByName(soPINField)).String(); got != inRequest || got != tc.want {
				t.Fatalf("scanned PIN %q, decoded request PIN %q, want %q", got, inRequest, tc.want)
			}
		})
	}
	optional := gateTestMessage(t, "OptionalPinRequest").Descriptor()
	if got := string(soPINFromMessage(optional, pin)); got != soTestPIN {
		t.Fatalf("proto3 optional so_pin scanned as %q, want %q", got, soTestPIN)
	}
}

// TestSOPINFromMessageOneofSiblingOfEveryWireType covers Codex P1 on #2655:
// a oneof sibling of each wire type proto.Unmarshal decodes a member from
// (varint, fixed32, fixed64, group, bytes and an embedded message) clears
// so_pin when it follows it, and the same sibling read with another wire
// type is an unknown field that keeps it. The scanned PIN is compared
// against the decoded request each time.
func TestSOPINFromMessageOneofSiblingOfEveryWireType(t *testing.T) {
	registerGateTestFile(t)
	desc := gateTestMessage(t, "WireOneofPinRequest").Descriptor()
	pin := protowire.AppendString(protowire.AppendTag(nil, 1, protowire.BytesType), soTestPIN)
	for _, sib := range wireOneofSiblings {
		if got := desc.Fields().ByNumber(sib.number); got == nil || got.ContainingOneof() == nil {
			t.Fatalf("fixture: %s is not a oneof member", sib.name)
		}
		other := protowire.VarintType
		if sib.wire == protowire.VarintType {
			other = protowire.Fixed32Type
		}
		cases := []struct {
			name    string
			payload []byte
			want    string
		}{
			{"follows pin", appendWireSibling(append([]byte(nil), pin...), sib.number, sib.wire), ""},
			{"precedes pin", append(appendWireSibling(nil, sib.number, sib.wire), pin...), soTestPIN},
			{"wrong wire type keeps pin", appendWireSibling(append([]byte(nil), pin...), sib.number, other), soTestPIN},
		}
		for _, tc := range cases {
			t.Run(sib.name+"/"+tc.name, func(t *testing.T) {
				got := string(soPINFromMessage(desc, tc.payload))
				decoded := dynamicpb.NewMessage(desc)
				if err := proto.Unmarshal(tc.payload, decoded); err != nil {
					t.Fatalf("unmarshal: %v", err)
				}
				if inRequest := decoded.Get(desc.Fields().ByName(soPINField)).String(); got != inRequest || got != tc.want {
					t.Fatalf("scanned PIN %q, decoded request PIN %q, want %q", got, inRequest, tc.want)
				}
			})
		}
	}
}

// TestSOPINFromMessageFieldOutsideOneofKeepsPIN pins that a field after
// so_pin keeps the PIN unless it is a member of so_pin's own oneof: an
// ordinary field and a member of another oneof leave so_pin set in the
// decoded request, so the scan keeps it too (#2528).
func TestSOPINFromMessageFieldOutsideOneofKeepsPIN(t *testing.T) {
	registerGateTestFile(t)
	desc := gateTestMessage(t, "WireOneofPinRequest").Descriptor()
	pinOneof := desc.Fields().ByName(soPINField).ContainingOneof()
	pin := protowire.AppendString(protowire.AppendTag(nil, 1, protowire.BytesType), soTestPIN)
	for _, o := range wireOutsideOneofFields {
		f := desc.Fields().ByNumber(o.number)
		if f == nil || f.ContainingOneof() == pinOneof || (o.oneof >= 0) != (f.ContainingOneof() != nil) {
			t.Fatalf("fixture: %s is not outside so_pin's oneof as declared", o.name)
		}
		t.Run(o.name+"/follows pin", func(t *testing.T) {
			payload := protowire.AppendString(protowire.AppendTag(append([]byte(nil), pin...), o.number, protowire.BytesType), "x")
			got := string(soPINFromMessage(desc, payload))
			decoded := dynamicpb.NewMessage(desc)
			if err := proto.Unmarshal(payload, decoded); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			if inRequest := decoded.Get(desc.Fields().ByName(soPINField)).String(); got != inRequest || got != soTestPIN {
				t.Fatalf("scanned PIN %q, decoded request PIN %q, want %q", got, inRequest, soTestPIN)
			}
		})
	}
}

// requireScanKeepsDecodedPIN fails unless the scan of payload and
// proto.Unmarshal into desc both yield want as so_pin.
func requireScanKeepsDecodedPIN(t *testing.T, desc protoreflect.MessageDescriptor, payload []byte, want string) {
	t.Helper()
	got := string(soPINFromMessage(desc, payload))
	decoded := dynamicpb.NewMessage(desc)
	if err := proto.Unmarshal(payload, decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if inRequest := decoded.Get(desc.Fields().ByName(soPINField)).String(); got != inRequest || got != want {
		t.Fatalf("scanned PIN %q, decoded request PIN %q, want %q", got, inRequest, want)
	}
}

// TestSOPINFromMessageUnregisteredFieldAfterOneofPIN covers Codex P1 at
// dd21b5cc31 on #2655: a field number the server's descriptor lacks, as a
// newer client may send, after a oneof so_pin is an unknown field to
// proto.Unmarshal, which keeps the PIN. The scan looks the number up, finds
// no field, and must keep the PIN too, at every wire type, without
// dereferencing the missing field.
func TestSOPINFromMessageUnregisteredFieldAfterOneofPIN(t *testing.T) {
	registerGateTestFile(t)
	const unregistered protowire.Number = 99
	pin := protowire.AppendString(protowire.AppendTag(nil, 1, protowire.BytesType), soTestPIN)
	for _, request := range []string{"OneofPinRequest", "WireOneofPinRequest"} {
		desc := gateTestMessage(t, request).Descriptor()
		if desc.Fields().ByName(soPINField).ContainingOneof() == nil || desc.Fields().ByNumber(unregistered) != nil {
			t.Fatalf("fixture: %s needs a oneof so_pin and no field %d", request, unregistered)
		}
		for _, typ := range []protowire.Type{protowire.VarintType, protowire.Fixed32Type, protowire.Fixed64Type, protowire.StartGroupType, protowire.BytesType} {
			t.Run(fmt.Sprintf("%s/wire type %d", request, typ), func(t *testing.T) {
				requireScanKeepsDecodedPIN(t, desc, appendWireSibling(append([]byte(nil), pin...), unregistered, typ), soTestPIN)
			})
		}
	}
}

// TestSOPINFromMessageScanBranches pins the scan's remaining branches
// against the decoded request: a repeated oneof so_pin (the last wins, also
// across a sibling that cleared it), an ordinary field after a so_pin in no
// oneof (only a oneof member clears it), and a carrier with no string
// so_pin, which yields no PIN however the payload reads.
func TestSOPINFromMessageScanBranches(t *testing.T) {
	registerGateTestFile(t)
	pinOf := func(v string) []byte {
		return protowire.AppendString(protowire.AppendTag(nil, 1, protowire.BytesType), v)
	}
	token := protowire.AppendString(protowire.AppendTag(nil, 2, protowire.BytesType), "t")
	cat := func(parts ...[]byte) []byte {
		var b []byte
		for _, p := range parts {
			b = append(b, p...)
		}
		return b
	}
	oneof := gateTestMessage(t, "OneofPinRequest").Descriptor()
	t.Run("repeated oneof pin, the last wins", func(t *testing.T) {
		requireScanKeepsDecodedPIN(t, oneof, cat(pinOf("old"), pinOf(soTestPIN)), soTestPIN)
	})
	t.Run("oneof pin set again after a sibling cleared it", func(t *testing.T) {
		requireScanKeepsDecodedPIN(t, oneof, cat(pinOf("old"), token, pinOf(soTestPIN)), soTestPIN)
	})
	t.Run("ordinary field after a pin in no oneof keeps it", func(t *testing.T) {
		plain := gateTestMessage(t, "PinRequest").Descriptor()
		if plain.Fields().ByName(soPINField).ContainingOneof() != nil || plain.Fields().ByNumber(2).ContainingOneof() != nil {
			t.Fatal("fixture: PinRequest's so_pin and name must be in no oneof")
		}
		requireScanKeepsDecodedPIN(t, plain, cat(pinOf(soTestPIN), token), soTestPIN)
	})
	for _, request := range []string{"NoPinRequest", "NumberPinRequest"} {
		t.Run(request+" yields no PIN", func(t *testing.T) {
			if got := soPINFromMessage(gateTestMessage(t, request).Descriptor(), pinOf(soTestPIN)); got != nil {
				t.Fatalf("scanned PIN %q from a carrier with no string so_pin", got)
			}
		})
	}
}

// TestDerivedQUICOneofSiblingSupersedesPIN: over QUIC, an officer whose
// request sets so_pin and then its oneof sibling presents no PIN in the
// decoded request, and the gate refuses it before the handler runs (#2528
// finding 2).
func TestDerivedQUICOneofSiblingSupersedesPIN(t *testing.T) {
	registerGateTestFile(t)
	officer := authtest.SOIdentity(soTestTenant, "officer")
	pin := protowire.AppendString(protowire.AppendTag(nil, 1, protowire.BytesType), soTestPIN)
	token := protowire.AppendString(protowire.AppendTag(nil, 2, protowire.BytesType), "t")
	cases := []struct {
		name    string
		payload []byte
		status  uint16
		served  bool
	}{
		{"pin is served", pin, wire.StatusOK, true},
		{"sibling after pin is refused", append(append([]byte(nil), pin...), token...), wire.StatusUnauthenticated, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var called atomic.Bool
			var decoded atomic.Value
			module := &grpcOnlyModule{descs: []*grpc.ServiceDesc{gateTestUnaryDesc(t, "OneofPin", "OneofPinRequest", &called, &decoded)}}
			f := newSOFixture(t, true, WithServiceModules([]apimodule.ServiceModule{module}))
			f.caller.Set(officer)
			status, _ := credentialE2ERoundTrip(t, f.addr, f.clientCfg, gateTestMethod("OneofPin"), tc.payload)
			if status != tc.status {
				t.Fatalf("status = %s, want %s", wire.StatusName(status), wire.StatusName(tc.status))
			}
			if called.Load() != tc.served {
				t.Fatalf("handler reached = %v, want %v", called.Load(), tc.served)
			}
			if tc.served && decoded.Load() != soTestPIN {
				t.Fatalf("handler decoded so_pin %v, want the verified PIN", decoded.Load())
			}
		})
	}
}

// TestDerivedQUICStreamSOGate: a server-streaming method whose descriptor
// permission is SO-gated keeps the gate on QUIC: a public declaration fails
// construction, an officer with a valid PIN is served, and a missing PIN or
// a non-SO caller is refused before the stream handler runs (#2528
// finding 4).
func TestDerivedQUICStreamSOGate(t *testing.T) {
	registerGateTestFile(t)
	method := gateTestMethod("Watch")
	t.Run("public declaration panics", func(t *testing.T) {
		var called atomic.Bool
		module := &grpcOnlyModule{descs: []*grpc.ServiceDesc{gateTestStreamDesc(t, &called)}, publicMethods: []string{method}}
		requirePanicNames(t, newServerPanic(t, module), method, string(permission.SealRekey), "Security Officer")
	})
	officer := authtest.SOIdentity(soTestTenant, "officer")
	token := authtest.GrantedNonSOIdentity(soTestTenant, "token", permission.SealRekey)
	cases := []struct {
		name   string
		caller *auth.Identity
		pin    string
		status uint16
		served bool
	}{
		{"officer with PIN is served", officer, soTestPIN, wire.StatusOK, true},
		{"officer without PIN is refused", officer, "", wire.StatusUnauthenticated, false},
		{"officer with wrong PIN is refused", officer, "wrong", wire.StatusUnauthenticated, false},
		{"authorized non-SO caller is refused", token, soTestPIN, wire.StatusPermissionDenied, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var called atomic.Bool
			module := &grpcOnlyModule{descs: []*grpc.ServiceDesc{gateTestStreamDesc(t, &called)}}
			f := newSOFixture(t, true, WithServiceModules([]apimodule.ServiceModule{module}))
			f.caller.Set(tc.caller)
			status, _ := credentialE2ERoundTrip(t, f.addr, f.clientCfg, method, pinRequestPayload(t, tc.pin))
			if status != tc.status {
				t.Fatalf("status = %s, want %s", wire.StatusName(status), wire.StatusName(tc.status))
			}
			if called.Load() != tc.served {
				t.Fatalf("stream handler reached = %v, want %v", called.Load(), tc.served)
			}
		})
	}
}
