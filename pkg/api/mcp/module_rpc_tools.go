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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"

	"github.com/mark3labs/mcp-go/mcp"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"
	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

// moduleMethodDescriptorError is the construction-time refusal of a module
// unary method the MCP server cannot derive a tool from: its method
// descriptor is not in the protobuf registry (so there is no request schema
// and no permission option to read), or it carries no (qrdb.v1.permission)
// option and the module does not declare it public. NewServer panics with
// it, the MCP transport's default-deny startup assertion for derived tools,
// as the QUIC transport panics for the same method.
type moduleMethodDescriptorError struct {
	Module     string
	FullMethod string
	Reason     string
}

func (e *moduleMethodDescriptorError) Error() string {
	return fmt.Sprintf("mcp: module %q method %s: %s", e.Module, e.FullMethod, e.Reason)
}

// moduleToolNameCollisionError is the construction-time refusal of a derived
// tool whose name a tool already on the server holds: one the module
// registered by hand through RegisterMCP, a built-in tool, or a tool derived
// from another method. NewServer panics with it rather than let one
// registration silently replace the other.
type moduleToolNameCollisionError struct {
	Module     string
	FullMethod string
	Tool       string
}

func (e *moduleToolNameCollisionError) Error() string {
	return fmt.Sprintf("mcp: module %q method %s: tool name %q is already registered", e.Module, e.FullMethod, e.Tool)
}

// maxDerivedToolName is the longest derived tool name, in characters: MCP
// clients refuse or truncate a longer one.
const maxDerivedToolName = 64

// moduleToolNameTooLongError is the construction-time refusal of a derived
// tool whose name is over maxDerivedToolName characters. NewServer panics
// with it rather than list a tool a client cannot call.
type moduleToolNameTooLongError struct {
	Module     string
	FullMethod string
	Tool       string
}

func (e *moduleToolNameTooLongError) Error() string {
	return fmt.Sprintf("mcp: module %q method %s: tool name %q is %d characters, over the limit of %d",
		e.Module, e.FullMethod, e.Tool, len(e.Tool), maxDerivedToolName)
}

// moduleMethodRequestTypeError reports a module method handler that asked
// the derived tool to decode its request into a value that is not a
// protobuf message: the module's grpc.ServiceDesc does not match its
// generated code.
type moduleMethodRequestTypeError struct {
	FullMethod string
}

func (e *moduleMethodRequestTypeError) Error() string {
	return "mcp: module method " + e.FullMethod + ": request is not a protobuf message"
}

// moduleMethodResponseTypeError reports a module method handler that
// returned a value that is not a protobuf message.
type moduleMethodResponseTypeError struct {
	FullMethod string
}

func (e *moduleMethodResponseTypeError) Error() string {
	return "mcp: module method " + e.FullMethod + ": response is not a protobuf message"
}

// moduleToolArgumentsError reports tool arguments that are not the
// protojson form of the method's request message. It carries the decode
// error as its cause.
type moduleToolArgumentsError struct {
	FullMethod string
	Err        error
}

func (e *moduleToolArgumentsError) Error() string {
	return "mcp: module method " + e.FullMethod + ": arguments are not its request message: " + e.Err.Error()
}

func (e *moduleToolArgumentsError) Unwrap() error { return e.Err }

// ErrorClass classes the refusal as an invalid argument, so the caller is
// answered CodeInvalidArgument, not an internal failure.
func (e *moduleToolArgumentsError) ErrorClass() errclass.Class { return errclass.InvalidArgument }

// registerModuleRPCTools derives one MCP tool per unary method of every
// gRPC service module m registers through RegisterGRPC: the tool's input
// schema comes from the method's request message descriptor and its
// permission from the method's (qrdb.v1.permission) option, the one
// declaration the gRPC, unix and QUIC transports authorize the method
// against. NewServer calls it after every module's RegisterMCP, so a tool any
// module registers by hand under the same name, before or after m in the
// module order, is a collision, not a silent replacement.
func (s *Server) registerModuleRPCTools(m apimodule.ServiceModule) {
	m.RegisterGRPC(&moduleToolRegistrar{s: s, module: m})
}

// moduleToolRegistrar is the grpc.ServiceRegistrar the MCP server hands to a
// module's RegisterGRPC to read its service descriptors. It serves nothing
// itself: every unary method becomes a tool on the MCP server.
type moduleToolRegistrar struct {
	s      *Server
	module apimodule.ServiceModule
}

// RegisterService implements grpc.ServiceRegistrar. Every unary method
// gets a tool, one the module declares public (apimodule.GRPCPublicMethodLister)
// included: a declared-public method's tool carries the method's option, or
// identity:public when it has none, and is still never public by
// derivation. Only MCPPublicToolLister admits it anonymously, and that
// refuses a tool whose permission reaches data. Streaming methods get no
// tool: a tool call has one request and one result.
func (r *moduleToolRegistrar) RegisterService(desc *grpc.ServiceDesc, impl any) {
	if len(desc.Streams) > 0 {
		skipped := make([]string, len(desc.Streams))
		for i, sd := range desc.Streams {
			skipped[i] = "/" + desc.ServiceName + "/" + sd.StreamName
		}
		slog.Warn("mcp: module streaming methods are not derived as tools",
			"module", r.module.Name(), "service", desc.ServiceName, "methods", skipped)
	}
	for _, md := range desc.Methods {
		fullMethod := "/" + desc.ServiceName + "/" + md.MethodName
		r.s.addTools(r.deriveTool(fullMethod, impl, md))
	}
}

// deriveTool builds the tool of one unary method, panicking with a typed
// error when the method cannot be derived or its name is too long or taken.
func (r *moduleToolRegistrar) deriveTool(fullMethod string, impl any, md grpc.MethodDesc) serverTool {
	method, err := lookupMethodDescriptor(fullMethod)
	if err != nil {
		panic(&moduleMethodDescriptorError{Module: r.module.Name(), FullMethod: fullMethod, Reason: err.Error()})
	}
	perm, ok := authmw.LookupGRPCFromDescriptor(fullMethod)
	if !ok && r.declaredPublic(fullMethod) {
		perm, ok = permission.Public, true
	}
	if !ok {
		panic(&moduleMethodDescriptorError{
			Module: r.module.Name(), FullMethod: fullMethod,
			Reason: "no (qrdb.v1.permission) option and not declared public",
		})
	}
	name := derivedToolName(fullMethod)
	if len(name) > maxDerivedToolName {
		panic(&moduleToolNameTooLongError{Module: r.module.Name(), FullMethod: fullMethod, Tool: name})
	}
	if r.s.mcpSrv.GetTool(name) != nil {
		panic(&moduleToolNameCollisionError{Module: r.module.Name(), FullMethod: fullMethod, Tool: name})
	}
	schema, err := json.Marshal(derivedToolSchema(method.Input()))
	if err != nil {
		panic(&moduleMethodDescriptorError{Module: r.module.Name(), FullMethod: fullMethod, Reason: "input schema: " + err.Error()})
	}
	return serverTool{
		Tool:    mcp.NewToolWithRawSchema(name, "Calls "+fullMethod+" of module "+r.module.Name()+".", schema),
		Perm:    perm,
		Handler: moduleRPCToolHandler(fullMethod, method.Input(), impl, md),
		Method:  fullMethod,
	}
}

// declaredPublic reports whether the module declares fullMethod public
// through apimodule.GRPCPublicMethodLister.
func (r *moduleToolRegistrar) declaredPublic(fullMethod string) bool {
	lister, ok := r.module.(apimodule.GRPCPublicMethodLister)
	return ok && slices.Contains(lister.PublicGRPCMethods(), fullMethod)
}

// lookupMethodDescriptor finds the method descriptor of a full gRPC method
// name ("/package.Service/Method") in the global protobuf registry, where
// every generated file registers itself at init.
func lookupMethodDescriptor(fullMethod string) (protoreflect.MethodDescriptor, error) {
	name := protoreflect.FullName(strings.ReplaceAll(strings.TrimPrefix(fullMethod, "/"), "/", "."))
	desc, err := protoregistry.GlobalFiles.FindDescriptorByName(name)
	if err != nil {
		return nil, fmt.Errorf("method descriptor %s: %w", name, err)
	}
	method, ok := desc.(protoreflect.MethodDescriptor)
	if !ok {
		return nil, fmt.Errorf("descriptor %s is not a method", name)
	}
	return method, nil
}

// derivedToolName is the MCP tool name of a full gRPC method name: the
// leading "/" dropped and every "/" and "." mapped to "_", so
// "/widget.v1.WidgetService/Put" is "widget_v1_WidgetService_Put". The
// result holds only characters MCP tool names allow.
func derivedToolName(fullMethod string) string {
	return strings.NewReplacer("/", "_", ".", "_").Replace(strings.TrimPrefix(fullMethod, "/"))
}

// derivedToolSchema is the JSON Schema of a request message's protojson
// form, the form the tool's arguments are decoded from: one property per
// field under its JSON name, no unknown property (protojson refuses one).
// Every message below the request message is defined once under $defs, by
// its full name, and referenced with $ref wherever it is used: a recursive
// field keeps its message's schema, and a message shared by several fields
// is not expanded once per path.
//
// MCP requires an object input schema and object arguments, so a request
// message whose protojson form is not an object (a well-known type such as
// google.protobuf.Timestamp or ListValue) is wrapped: the arguments are
// {"value": <request>}, and the handler unwraps them before decoding. A
// google.protobuf.Value request is the exception: its arguments object is
// the Value itself, so its schema is a plain object.
func derivedToolSchema(msg protoreflect.MessageDescriptor) map[string]any {
	b := &schemaBuilder{defs: map[string]any{}}
	var root map[string]any
	switch wkt, ok := wellKnownSchema(msg.FullName()); {
	case msg.FullName() == valueMessage:
		// A Value request takes the arguments object as its value, so
		// {"value": 5} is the object {"value": 5}, not the number 5.
		root = map[string]any{"type": "object"}
	case rootWrapped(msg):
		root = map[string]any{
			"type":                 "object",
			"properties":           map[string]any{wrappedRootArgument: wkt},
			"required":             []string{wrappedRootArgument},
			"additionalProperties": false,
		}
	case ok:
		root = wkt
	default:
		root = b.objectSchema(msg)
	}
	if len(b.defs) > 0 {
		root["$defs"] = b.defs
	}
	return root
}

// schemaBuilder builds one tool's input schema. defs holds the definition
// of every message the schema refers to, keyed by full name.
// wrappedRootArgument is the one argument of a tool whose request message
// has no object form: it holds the request's protojson value.
const wrappedRootArgument = "value"

// valueMessage is google.protobuf.Value. Its protojson form may be any JSON
// value, an object among them, so a Value request is not wrapped: MCP
// arguments are always an object, and that object is the Value.
const valueMessage protoreflect.FullName = "google.protobuf.Value"

// rootWrapped reports whether a request message's protojson form is not a
// JSON object, so its tool takes the request as wrappedRootArgument. A
// google.protobuf.Value request is never wrapped: its arguments object is
// the Value, keeping the object meaning of a top-level Value.
func rootWrapped(msg protoreflect.MessageDescriptor) bool {
	if msg.FullName() == valueMessage {
		return false
	}
	wkt, ok := wellKnownSchema(msg.FullName())
	return ok && wkt["type"] != "object"
}

type schemaBuilder struct {
	defs map[string]any
}

// messageSchema is the schema of a message-typed value: a well-known type's
// own JSON form, or a $ref to the message's definition, built on its first
// use. The name is reserved before the definition is built, so a recursive
// use refers to the definition instead of expanding it again.
func (b *schemaBuilder) messageSchema(msg protoreflect.MessageDescriptor) map[string]any {
	if wkt, ok := wellKnownSchema(msg.FullName()); ok {
		return wkt
	}
	name := string(msg.FullName())
	if _, defined := b.defs[name]; !defined {
		b.defs[name] = map[string]any{}
		b.defs[name] = b.objectSchema(msg)
	}
	return map[string]any{"$ref": "#/$defs/" + name}
}

// objectSchema is the object schema of one message's fields.
func (b *schemaBuilder) objectSchema(msg protoreflect.MessageDescriptor) map[string]any {
	props := map[string]any{}
	var required []string
	fields := msg.Fields()
	for i := range fields.Len() {
		fd := fields.Get(i)
		props[fd.JSONName()] = b.fieldSchema(fd)
		if fd.Cardinality() == protoreflect.Required {
			required = append(required, fd.JSONName())
		}
	}
	schema := map[string]any{
		"type":                 "object",
		"properties":           props,
		"additionalProperties": false,
	}
	if len(required) > 0 {
		schema["required"] = required
	}
	if pairs := oneofPairs(msg); len(pairs) > 0 {
		schema["not"] = map[string]any{"anyOf": pairs}
	}
	return schema
}

// oneofPairs is one {"required": [a, b]} schema per pair of members of the
// same real oneof: an object that matches any of them sets two members of
// one oneof, which protojson refuses. A proto3 optional field's synthetic
// oneof has one member and constrains nothing.
func oneofPairs(msg protoreflect.MessageDescriptor) []any {
	var pairs []any
	oneofs := msg.Oneofs()
	for i := range oneofs.Len() {
		od := oneofs.Get(i)
		if od.IsSynthetic() {
			continue
		}
		members := od.Fields()
		for j := range members.Len() {
			for k := j + 1; k < members.Len(); k++ {
				pairs = append(pairs, map[string]any{"required": []string{members.Get(j).JSONName(), members.Get(k).JSONName()}})
			}
		}
	}
	return pairs
}

// fieldSchema is the schema of one field: a map is an object of its value
// schema, a repeated field an array of its element schema.
func (b *schemaBuilder) fieldSchema(fd protoreflect.FieldDescriptor) map[string]any {
	switch {
	case fd.IsMap():
		return map[string]any{"type": "object", "additionalProperties": b.singularSchema(fd.MapValue())}
	case fd.IsList():
		return map[string]any{"type": "array", "items": b.singularSchema(fd)}
	default:
		return b.singularSchema(fd)
	}
}

// singularSchema is the schema of one value of a field, in protojson's
// mapping: 64-bit integers are decimal strings, bytes are base64, an enum
// is one of its value names.
func (b *schemaBuilder) singularSchema(fd protoreflect.FieldDescriptor) map[string]any {
	switch fd.Kind() {
	case protoreflect.BoolKind:
		return map[string]any{"type": "boolean"}
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind,
		protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		return map[string]any{"type": "integer"}
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind,
		protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		return map[string]any{"type": "string", "format": "int64"}
	case protoreflect.FloatKind, protoreflect.DoubleKind:
		return map[string]any{"type": "number"}
	case protoreflect.StringKind:
		return map[string]any{"type": "string"}
	case protoreflect.BytesKind:
		return map[string]any{"type": "string", "contentEncoding": "base64"}
	case protoreflect.EnumKind:
		values := fd.Enum().Values()
		names := make([]string, values.Len())
		for i := range values.Len() {
			names[i] = string(values.Get(i).Name())
		}
		return map[string]any{"type": "string", "enum": names}
	default: // MessageKind, GroupKind
		return b.messageSchema(fd.Message())
	}
}

// wellKnownSchema is the schema of a well-known type, which protojson
// encodes in its own JSON form rather than as an object of its fields.
func wellKnownSchema(name protoreflect.FullName) (map[string]any, bool) {
	switch name {
	case "google.protobuf.Timestamp":
		return map[string]any{"type": "string", "format": "date-time"}, true
	case "google.protobuf.Duration", "google.protobuf.FieldMask",
		"google.protobuf.StringValue", "google.protobuf.Int64Value", "google.protobuf.UInt64Value":
		return map[string]any{"type": "string"}, true
	case "google.protobuf.BytesValue":
		return map[string]any{"type": "string", "contentEncoding": "base64"}, true
	case "google.protobuf.BoolValue":
		return map[string]any{"type": "boolean"}, true
	case "google.protobuf.Int32Value", "google.protobuf.UInt32Value":
		return map[string]any{"type": "integer"}, true
	case "google.protobuf.FloatValue", "google.protobuf.DoubleValue":
		return map[string]any{"type": "number"}, true
	case "google.protobuf.Struct", "google.protobuf.Any":
		return map[string]any{"type": "object"}, true
	case "google.protobuf.Empty":
		return map[string]any{"type": "object", "properties": map[string]any{}, "additionalProperties": false}, true
	case "google.protobuf.ListValue":
		return map[string]any{"type": "array"}, true
	case "google.protobuf.Value":
		return map[string]any{}, true
	}
	return nil, false
}

// moduleRPCToolHandler calls one unary method: the tool arguments are
// decoded as the protojson form of the request message the generated
// handler allocates, the handler runs with no interceptor (the MCP
// authorization middleware already authorized the call against the
// method's permission, with the caller's identity on ctx), and the response
// message is the tool's text result in protojson. A handler error is
// returned as is, so the server's error-code middleware classifies a gRPC
// status the way it classifies every tool's.
func moduleRPCToolHandler(fullMethod string, input protoreflect.MessageDescriptor, impl any, md grpc.MethodDesc) func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		args, err := toolArguments(input, req)
		if err != nil {
			return nil, &moduleToolArgumentsError{FullMethod: fullMethod, Err: err}
		}
		dec := func(v any) error {
			msg, ok := v.(proto.Message)
			if !ok {
				return &moduleMethodRequestTypeError{FullMethod: fullMethod}
			}
			if err := protojson.Unmarshal(args, msg); err != nil {
				return &moduleToolArgumentsError{FullMethod: fullMethod, Err: err}
			}
			return nil
		}
		out, err := md.Handler(impl, ctx, dec, nil)
		if err != nil {
			return nil, err
		}
		msg, ok := out.(proto.Message)
		if !ok {
			return nil, &moduleMethodResponseTypeError{FullMethod: fullMethod}
		}
		body, err := protojson.Marshal(msg)
		if err != nil {
			return nil, fmt.Errorf("mcp: module method %s: encode response: %w", fullMethod, err)
		}
		return mcp.NewToolResultText(string(body)), nil
	}
}

// toolArguments is the protojson form of the request in a call's
// arguments, checked by checkArguments. It reads the arguments member as
// the caller sent it (RawArguments), with every JSON number kept as its
// literal, so no number is rounded on the way to protojson. The arguments
// member is optional in tools/call, and a client calling a tool with no
// arguments omits it, so an absent member is the empty object: it decodes
// as the empty request. An explicit null, or arguments that are not an
// object, are refused: the method never runs with inputs the caller did
// not send.
func toolArguments(input protoreflect.MessageDescriptor, req mcp.CallToolRequest) ([]byte, error) {
	raw := []byte(req.Params.RawArguments)
	if raw == nil && req.Params.Arguments != nil {
		// An in-process caller built the request without its wire form.
		var err error
		if raw, err = json.Marshal(req.Params.Arguments); err != nil {
			return nil, err
		}
	}
	args := map[string]any{}
	if raw != nil {
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		var v any
		if err := dec.Decode(&v); err != nil {
			return nil, err
		}
		obj, ok := v.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("arguments are %s, not an object; omit the member to send the empty request", jsonKind(v))
		}
		args = obj
	}
	request, err := unwrapRoot(input, args)
	if err != nil {
		return nil, err
	}
	if err := checkArguments(input, request); err != nil {
		return nil, err
	}
	return json.Marshal(request)
}

// jsonKind names the kind of a decoded JSON value for a refusal.
func jsonKind(v any) string {
	switch v.(type) {
	case nil:
		return "null"
	case []any:
		return "an array"
	case string:
		return "a string"
	case json.Number:
		return "a number"
	case bool:
		return "a boolean"
	}
	return fmt.Sprintf("a %T", v)
}

// unwrapRoot is the protojson value of the request in a call's arguments:
// the arguments object itself, or, for a request message with no object
// form, the one wrappedRootArgument it holds.
func unwrapRoot(input protoreflect.MessageDescriptor, args map[string]any) (any, error) {
	if !rootWrapped(input) {
		return args, nil
	}
	v, ok := args[wrappedRootArgument]
	if !ok || len(args) != 1 {
		return nil, fmt.Errorf("arguments of a %s request are {%q: <request>}", input.FullName(), wrappedRootArgument)
	}
	return v, nil
}

// maxArgumentDepth bounds how deep checkArguments walks nested messages. A
// request nested deeper is refused before protojson decodes it.
const maxArgumentDepth = 100

// argumentPath is the location of a value in a call's arguments, one step
// per frame: a field name, a list index or a map key. A step costs one
// frame however deep it is, and the path is formatted only for a refusal.
type argumentPath struct {
	parent *argumentPath
	name   string // a field name, or a map key when key is set
	index  int
	step   argumentStep
}

type argumentStep uint8

const (
	stepField argumentStep = iota
	stepIndex
	stepKey
)

func (p *argumentPath) field(name string) *argumentPath {
	return &argumentPath{parent: p, name: name, step: stepField}
}

func (p *argumentPath) elem(i int) *argumentPath {
	return &argumentPath{parent: p, index: i, step: stepIndex}
}

func (p *argumentPath) key(k string) *argumentPath {
	return &argumentPath{parent: p, name: k, step: stepKey}
}

// String formats the path as field.child[2][key]; the arguments object
// itself is "arguments".
func (p *argumentPath) String() string {
	if p == nil {
		return "arguments"
	}
	var steps []*argumentPath
	for q := p; q != nil; q = q.parent {
		steps = append(steps, q)
	}
	var b strings.Builder
	for i := len(steps) - 1; i >= 0; i-- {
		switch q := steps[i]; q.step {
		case stepIndex:
			fmt.Fprintf(&b, "[%d]", q.index)
		case stepKey:
			b.WriteString("[" + q.name + "]")
		default:
			if b.Len() > 0 {
				b.WriteByte('.')
			}
			b.WriteString(q.name)
		}
	}
	return b.String()
}

// checkArguments checks the request value of a call before protojson
// decodes it: every 64-bit integer, at any depth, is the base-10 string the
// schema advertises (check64BitScalar), the arguments name no protobuf
// extension, and messages nest no deeper than maxArgumentDepth. It looks
// inside a google.protobuf.Any at the message its @type names, as protojson
// does. A value of the wrong JSON shape is left to protojson, which refuses
// it.
func checkArguments(msg protoreflect.MessageDescriptor, v any) error {
	var root *argumentPath
	if rootWrapped(msg) {
		root = root.field(wrappedRootArgument)
	}
	return checkMessageArgument(msg, v, root, 0)
}

func checkMessageArgument(msg protoreflect.MessageDescriptor, v any, path *argumentPath, depth int) error {
	if depth > maxArgumentDepth {
		return fmt.Errorf("%s: messages nest deeper than %d", path, maxArgumentDepth)
	}
	switch msg.FullName() {
	case "google.protobuf.Int64Value", "google.protobuf.UInt64Value":
		return check64BitScalar(msg.Fields().ByName("value").Kind(), v, path)
	case "google.protobuf.Any":
		return checkAnyArgument(v, path, depth)
	}
	if _, wkt := wellKnownSchema(msg.FullName()); wkt {
		return nil // no 64-bit integer in its JSON form
	}
	obj, ok := v.(map[string]any)
	if !ok {
		return nil // not an object: protojson refuses it
	}
	return checkFieldArguments(msg, obj, path, depth, false)
}

// checkFieldArguments checks each member of a message's JSON object. In an
// Any's object (inAny), the @type member names the message and is skipped.
func checkFieldArguments(msg protoreflect.MessageDescriptor, obj map[string]any, path *argumentPath, depth int, inAny bool) error {
	fields := msg.Fields()
	for name, fv := range obj {
		if inAny && name == "@type" {
			continue
		}
		if strings.HasPrefix(name, "[") {
			return fmt.Errorf("%s: a protobuf extension is not accepted in tool arguments", path.field(name))
		}
		fd := fields.ByJSONName(name)
		if fd == nil {
			fd = fields.ByName(protoreflect.Name(name))
		}
		if fd == nil {
			continue // unknown field: protojson refuses it
		}
		if err := checkFieldArgument(fd, fv, path.field(name), depth); err != nil {
			return err
		}
	}
	return nil
}

// checkAnyArgument checks the payload of a google.protobuf.Any against the
// message its @type names, resolved in the registry protojson resolves it
// in. A message with a JSON form of its own (a well-known type) is the
// Any's value member; any other message's fields are the Any's members.
func checkAnyArgument(v any, path *argumentPath, depth int) error {
	obj, ok := v.(map[string]any)
	if !ok {
		return nil // not an object: protojson refuses it
	}
	url, ok := obj["@type"].(string)
	if !ok {
		return nil // protojson refuses an Any with a payload and no @type
	}
	mt, err := protoregistry.GlobalTypes.FindMessageByURL(url)
	if err != nil {
		return nil // protojson cannot resolve it either, and refuses it
	}
	md := mt.Descriptor()
	if _, wkt := wellKnownSchema(md.FullName()); wkt {
		return checkMessageArgument(md, obj["value"], path.field("value"), depth+1)
	}
	if depth+1 > maxArgumentDepth {
		return fmt.Errorf("%s: messages nest deeper than %d", path, maxArgumentDepth)
	}
	return checkFieldArguments(md, obj, path, depth+1, true)
}

// checkFieldArgument checks one field's value: each element of a list,
// each value of a map, or the single value.
func checkFieldArgument(fd protoreflect.FieldDescriptor, v any, path *argumentPath, depth int) error {
	switch {
	case fd.IsMap():
		entries, _ := v.(map[string]any)
		for key, ev := range entries {
			if err := checkValueArgument(fd.MapValue(), ev, path.key(key), depth); err != nil {
				return err
			}
		}
	case fd.IsList():
		elems, _ := v.([]any)
		for i, ev := range elems {
			if err := checkValueArgument(fd, ev, path.elem(i), depth); err != nil {
				return err
			}
		}
	default:
		return checkValueArgument(fd, v, path, depth)
	}
	return nil
}

// checkValueArgument checks one value of field fd's type.
func checkValueArgument(fd protoreflect.FieldDescriptor, v any, path *argumentPath, depth int) error {
	switch fd.Kind() {
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind,
		protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		return check64BitScalar(fd.Kind(), v, path)
	case protoreflect.MessageKind, protoreflect.GroupKind:
		return checkMessageArgument(fd.Message(), v, path, depth+1)
	}
	return nil
}

// check64BitScalar requires a 64-bit integer of the given kind to be the
// form the schema advertises: a base-10 integer string, with a leading "-"
// only for a signed kind, in the kind's range. A JSON number is refused,
// since a client's JSON encoder may already have rounded an integer above
// 2^53, as is null, which protojson would read as zero, and every other
// string protojson would read as an integer (exponent notation, a "+"
// sign). A field the caller omits is never checked.
func check64BitScalar(kind protoreflect.Kind, v any, path *argumentPath) error {
	signed := kind == protoreflect.Int64Kind || kind == protoreflect.Sint64Kind || kind == protoreflect.Sfixed64Kind
	s, ok := v.(string)
	if ok && decimalInteger(s, signed) {
		var err error
		if signed {
			_, err = strconv.ParseInt(s, 10, 64)
		} else {
			_, err = strconv.ParseUint(s, 10, 64)
		}
		if err == nil {
			return nil
		}
	}
	form := "an unsigned"
	if signed {
		form = "a signed"
	}
	return fmt.Errorf("%s: a 64-bit integer is sent as %s 64-bit base-10 integer string, not %s", path, form, jsonKind(v))
}

// decimalInteger reports whether s is a run of ASCII digits, after one
// leading "-" when signed.
func decimalInteger(s string, signed bool) bool {
	if signed && strings.HasPrefix(s, "-") {
		s = s[1:]
	}
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
