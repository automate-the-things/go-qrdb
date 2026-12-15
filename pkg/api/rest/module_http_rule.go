package rest

// REST routes for a module's gRPC methods (SPEC row module-rest-derivation,
// #2355). A unary method answers on the routes its google.api.http
// annotation names, or, with no annotation, on the default route
// POST /<package.Service>/<Method> with the whole request message as its
// JSON body. The request is transcoded from the path variables, the query
// string and the body into the method's request message, and the response
// message (or its response_body field) is written back as JSON, both with
// protojson. Everything a rule cannot express unambiguously is refused when
// the route is derived, so a server never serves a rule it half understands,
// and every request that does not fit its rule is refused, never partly
// applied.

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// moduleRESTBinding is one REST route of one module method: the HTTP method
// and chi pattern it answers on, and how a request maps onto the method's
// request message.
type moduleRESTBinding struct {
	// FullMethod is the gRPC full method name, "/package.Service/Method".
	FullMethod string
	// HTTPMethod is the request method the route answers.
	HTTPMethod string
	// Pattern is the chi route pattern. Path variables are named p0, p1, ...
	Pattern string
	// Template is the path template as the rule spells it, for errors.
	Template string
	// Default is true for the route derived without an annotation.
	Default bool

	vars         []modulePathVar
	body         string // "" no body, "*" the whole message, else a top-level field
	bodyField    protoreflect.FieldDescriptor
	responseBody protoreflect.FieldDescriptor
	input        protoreflect.MessageDescriptor
}

// modulePathVar binds the chi parameter Param to a request field path.
type modulePathVar struct {
	Param string
	Path  string
	field []protoreflect.FieldDescriptor
}

// ModuleHTTPRuleError reports a method whose REST route cannot be derived:
// its google.api.http rule names something the request or response message
// does not have, binds a field twice, or uses a template form this server
// does not serve. Server construction fails with it.
type ModuleHTTPRuleError struct {
	FullMethod string
	Template   string
	Reason     string
}

func (e *ModuleHTTPRuleError) Error() string {
	if e.Template == "" {
		return fmt.Sprintf("module method %s: google.api.http rule: %s", e.FullMethod, e.Reason)
	}
	return fmt.Sprintf("module method %s: google.api.http rule %q: %s", e.FullMethod, e.Template, e.Reason)
}

// ModuleRESTRequestError reports a request that does not fit its route's
// rule: a malformed JSON body, a path or query value that does not parse as
// its field, an unknown query parameter, or a body on a route that takes
// none. The REST route answers it with 400.
type ModuleRESTRequestError struct {
	FullMethod string
	Part       string // "body", "path variable <name>" or "query parameter <name>"
	Err        error
}

func (e *ModuleRESTRequestError) Error() string {
	return fmt.Sprintf("module method %s: request %s: %v", e.FullMethod, e.Part, e.Err)
}

func (e *ModuleRESTRequestError) Unwrap() error { return e.Err }

// moduleDefaultRESTPattern is the default route of a method without a
// google.api.http annotation: its gRPC full method name. Its first segment
// holds a dot, so it cannot collide with a built-in route.
func moduleDefaultRESTPattern(md protoreflect.MethodDescriptor) string {
	return "/" + string(md.Parent().FullName()) + "/" + string(md.Name())
}

// deriveModuleRESTBindings returns the REST routes of md: one per
// google.api.http rule (the rule and each of its additional_bindings), or
// the default route when md carries no annotation. A streaming method has no
// REST route (module-quic-streaming, #2359, owns streams) and returns none.
func deriveModuleRESTBindings(md protoreflect.MethodDescriptor) ([]moduleRESTBinding, error) {
	if md.IsStreamingClient() || md.IsStreamingServer() {
		return nil, nil
	}
	fullMethod := moduleDefaultRESTPattern(md)
	rule := moduleHTTPRule(md)
	if rule == nil {
		return []moduleRESTBinding{{
			FullMethod: fullMethod,
			HTTPMethod: http.MethodPost,
			Pattern:    fullMethod,
			Template:   fullMethod,
			Default:    true,
			body:       "*",
			input:      md.Input(),
		}}, nil
	}
	bindings := make([]moduleRESTBinding, 0, 1+len(rule.GetAdditionalBindings()))
	b, err := deriveModuleRESTBinding(md, fullMethod, rule)
	if err != nil {
		return nil, err
	}
	bindings = append(bindings, b)
	for _, extra := range rule.GetAdditionalBindings() {
		if len(extra.GetAdditionalBindings()) > 0 {
			return nil, &ModuleHTTPRuleError{FullMethod: fullMethod, Template: moduleRuleTemplate(extra),
				Reason: "an additional binding may not have additional bindings"}
		}
		b, err := deriveModuleRESTBinding(md, fullMethod, extra)
		if err != nil {
			return nil, err
		}
		bindings = append(bindings, b)
	}
	return bindings, nil
}

// moduleHTTPRule returns md's google.api.http rule, or nil without one.
func moduleHTTPRule(md protoreflect.MethodDescriptor) *annotations.HttpRule {
	opts := md.Options()
	if opts == nil || !proto.HasExtension(opts, annotations.E_Http) {
		return nil
	}
	rule, _ := proto.GetExtension(opts, annotations.E_Http).(*annotations.HttpRule)
	return rule
}

// moduleRuleVerb returns a rule's HTTP method and path template.
func moduleRuleVerb(rule *annotations.HttpRule) (method, template string) {
	switch p := rule.GetPattern().(type) {
	case *annotations.HttpRule_Get:
		return http.MethodGet, p.Get
	case *annotations.HttpRule_Put:
		return http.MethodPut, p.Put
	case *annotations.HttpRule_Post:
		return http.MethodPost, p.Post
	case *annotations.HttpRule_Delete:
		return http.MethodDelete, p.Delete
	case *annotations.HttpRule_Patch:
		return http.MethodPatch, p.Patch
	case *annotations.HttpRule_Custom:
		return p.Custom.GetKind(), p.Custom.GetPath()
	}
	return "", ""
}

func moduleRuleTemplate(rule *annotations.HttpRule) string {
	_, t := moduleRuleVerb(rule)
	return t
}

func deriveModuleRESTBinding(md protoreflect.MethodDescriptor, fullMethod string, rule *annotations.HttpRule) (moduleRESTBinding, error) {
	method, template := moduleRuleVerb(rule)
	fail := func(format string, args ...any) (moduleRESTBinding, error) {
		return moduleRESTBinding{}, &ModuleHTTPRuleError{FullMethod: fullMethod, Template: template, Reason: fmt.Sprintf(format, args...)}
	}
	if method == "" {
		return fail("no HTTP method")
	}
	if method != strings.ToUpper(method) || strings.ContainsAny(method, " \t/") {
		return fail("custom method %q is not an upper-case HTTP method token", method)
	}
	b := moduleRESTBinding{
		FullMethod: fullMethod,
		HTTPMethod: method,
		Template:   template,
		input:      md.Input(),
		body:       rule.GetBody(),
	}
	pattern, vars, err := moduleParseTemplate(md.Input(), template)
	if err != nil {
		return fail("%v", err)
	}
	b.Pattern, b.vars = pattern, vars
	bound := map[string]bool{}
	for _, v := range vars {
		if bound[v.Path] {
			return fail("field %q is bound by two path variables", v.Path)
		}
		bound[v.Path] = true
	}
	switch b.body {
	case "":
	case "*":
		if method == http.MethodGet || method == http.MethodDelete {
			return fail("a %s route takes no body", method)
		}
	default:
		if method == http.MethodGet || method == http.MethodDelete {
			return fail("a %s route takes no body", method)
		}
		fd := md.Input().Fields().ByName(protoreflect.Name(b.body))
		if fd == nil {
			return fail("body field %q is not a field of %s", b.body, md.Input().FullName())
		}
		for _, v := range vars {
			if v.Path == b.body || strings.HasPrefix(v.Path, b.body+".") {
				return fail("body field %q is also bound by path variable %q", b.body, v.Path)
			}
		}
		b.bodyField = fd
	}
	if rb := rule.GetResponseBody(); rb != "" {
		fd := md.Output().Fields().ByName(protoreflect.Name(rb))
		if fd == nil {
			return fail("response_body field %q is not a field of %s", rb, md.Output().FullName())
		}
		b.responseBody = fd
	}
	return b, nil
}

// moduleParseTemplate turns a google.api.http path template into a chi
// pattern. It serves literal segments, single-segment variables {field} and
// {field=*} on a dotted field path to a singular scalar field, and a final
// :verb. A multi-segment variable ({name=shelves/*}, **) is refused: chi
// cannot bind it to one field without rebuilding the segments.
func moduleParseTemplate(input protoreflect.MessageDescriptor, template string) (string, []modulePathVar, error) {
	if !strings.HasPrefix(template, "/") {
		return "", nil, errors.New("the path template does not start with /")
	}
	segments := strings.Split(template[1:], "/")
	out := make([]string, 0, len(segments))
	var vars []modulePathVar
	for i, seg := range segments {
		if seg == "" {
			return "", nil, errors.New("the path template has an empty segment")
		}
		if !strings.HasPrefix(seg, "{") {
			if strings.ContainsAny(seg, "{}*") {
				return "", nil, fmt.Errorf("segment %q: wildcard segments are not served; bind a field with {field}", seg)
			}
			out = append(out, seg)
			continue
		}
		end := strings.IndexByte(seg, '}')
		if end < 0 {
			return "", nil, fmt.Errorf("segment %q: unterminated variable", seg)
		}
		inner, tail := seg[1:end], seg[end+1:]
		if tail != "" && (i != len(segments)-1 || !strings.HasPrefix(tail, ":") || strings.ContainsAny(tail[1:], "{}*:") || len(tail) == 1) {
			return "", nil, fmt.Errorf("segment %q: only a final :verb may follow a variable", seg)
		}
		path := inner
		if eq := strings.IndexByte(inner, '='); eq >= 0 {
			path = inner[:eq]
			if inner[eq+1:] != "*" {
				return "", nil, fmt.Errorf("variable %q: multi-segment variables are not served", inner)
			}
		}
		fields, err := moduleResolveFieldPath(input, path)
		if err != nil {
			return "", nil, fmt.Errorf("variable %q: %w", path, err)
		}
		leaf := fields[len(fields)-1]
		if leaf.IsList() || leaf.IsMap() || leaf.Kind() == protoreflect.MessageKind || leaf.Kind() == protoreflect.GroupKind {
			return "", nil, fmt.Errorf("variable %q: field is not a singular scalar", path)
		}
		param := "p" + strconv.Itoa(len(vars))
		vars = append(vars, modulePathVar{Param: param, Path: path, field: fields})
		out = append(out, "{"+param+"}"+tail)
	}
	return "/" + strings.Join(out, "/"), vars, nil
}

// moduleResolveFieldPath resolves a dotted field path (proto or JSON names)
// in md. Every field but the last is a singular message field.
func moduleResolveFieldPath(md protoreflect.MessageDescriptor, path string) ([]protoreflect.FieldDescriptor, error) {
	if path == "" {
		return nil, errors.New("empty field path")
	}
	parts := strings.Split(path, ".")
	fields := make([]protoreflect.FieldDescriptor, 0, len(parts))
	for i, name := range parts {
		if md == nil {
			return nil, fmt.Errorf("%q is not a message field", strings.Join(parts[:i], "."))
		}
		fd := md.Fields().ByName(protoreflect.Name(name))
		if fd == nil {
			fd = md.Fields().ByJSONName(name)
		}
		if fd == nil {
			return nil, fmt.Errorf("no field %q in %s", name, md.FullName())
		}
		fields = append(fields, fd)
		md = nil
		if i < len(parts)-1 {
			if fd.IsList() || fd.IsMap() || fd.Message() == nil {
				return nil, fmt.Errorf("field %q is not a singular message", name)
			}
			md = fd.Message()
		}
	}
	return fields, nil
}

// decodeRequest fills msg, a fresh request message of the binding's method,
// from the request's body, path variables (pathParam returns the chi value
// of a parameter) and query string. The body is decoded first; a path
// variable then sets its field.
func (b moduleRESTBinding) decodeRequest(msg proto.Message, pathParam func(string) string, query url.Values, body []byte) error {
	m := msg.ProtoReflect()
	if m.Descriptor().FullName() != b.input.FullName() {
		return &ModuleRESTRequestError{FullMethod: b.FullMethod, Part: "message",
			Err: fmt.Errorf("request message is %s, the method takes %s", m.Descriptor().FullName(), b.input.FullName())}
	}
	if err := b.decodeBody(m, body); err != nil {
		return &ModuleRESTRequestError{FullMethod: b.FullMethod, Part: "body", Err: err}
	}
	for _, v := range b.vars {
		raw := pathParam(v.Param)
		val, err := url.PathUnescape(raw)
		if err != nil {
			return &ModuleRESTRequestError{FullMethod: b.FullMethod, Part: "path variable " + v.Path, Err: err}
		}
		if err := moduleSetScalar(m, v.field, val); err != nil {
			return &ModuleRESTRequestError{FullMethod: b.FullMethod, Part: "path variable " + v.Path, Err: err}
		}
	}
	return b.decodeQuery(m, query)
}

func (b moduleRESTBinding) decodeBody(m protoreflect.Message, body []byte) error {
	empty := len(strings.TrimSpace(string(body))) == 0
	switch {
	case b.body == "":
		if !empty {
			return errors.New("this route takes no body")
		}
		return nil
	case empty:
		return nil
	case b.body == "*":
		return protojson.Unmarshal(body, m.Interface())
	}
	// A body bound to one field: decode {"<field>": body} into a scratch
	// message and move the field across, so every field kind (message,
	// scalar, repeated, map) decodes the way protojson decodes it.
	wrapped, err := json.Marshal(map[string]json.RawMessage{b.bodyField.JSONName(): json.RawMessage(body)})
	if err != nil {
		return fmt.Errorf("encode body for field %s: %w", b.bodyField.Name(), err)
	}
	scratch := m.New()
	if err := protojson.Unmarshal(wrapped, scratch.Interface()); err != nil {
		return err
	}
	if scratch.Has(b.bodyField) {
		m.Set(b.bodyField, scratch.Get(b.bodyField))
	}
	return nil
}

// decodeQuery sets each query parameter's field. Only a field the body and
// the path do not bind may be a query parameter; an unknown or bound one is
// refused, so a caller never believes a parameter took effect that did not.
func (b moduleRESTBinding) decodeQuery(m protoreflect.Message, query url.Values) error {
	for key, values := range query {
		fail := func(err error) error {
			return &ModuleRESTRequestError{FullMethod: b.FullMethod, Part: "query parameter " + key, Err: err}
		}
		if b.body == "*" {
			return fail(errors.New("the body binds the whole request; this route takes no query parameters"))
		}
		fields, err := moduleResolveFieldPath(b.input, key)
		if err != nil {
			return fail(err)
		}
		path := moduleFieldPathName(fields)
		if b.bodyField != nil && (path == string(b.bodyField.Name()) || strings.HasPrefix(path, string(b.bodyField.Name())+".")) {
			return fail(errors.New("the field is bound by the body"))
		}
		for _, v := range b.vars {
			if moduleFieldPathName(v.field) == path {
				return fail(errors.New("the field is bound by a path variable"))
			}
		}
		leaf := fields[len(fields)-1]
		if leaf.IsMap() || leaf.Kind() == protoreflect.MessageKind || leaf.Kind() == protoreflect.GroupKind {
			return fail(errors.New("the field is not a scalar"))
		}
		if !leaf.IsList() && len(values) > 1 {
			return fail(errors.New("the field is not repeated and was given more than once"))
		}
		for _, val := range values {
			if err := moduleSetScalar(m, fields, val); err != nil {
				return fail(err)
			}
		}
	}
	return nil
}

func moduleFieldPathName(fields []protoreflect.FieldDescriptor) string {
	names := make([]string, len(fields))
	for i, fd := range fields {
		names[i] = string(fd.Name())
	}
	return strings.Join(names, ".")
}

// moduleSetScalar parses raw as the leaf field's kind and sets it, creating
// the parent messages on the way. A repeated leaf gets raw appended.
func moduleSetScalar(m protoreflect.Message, fields []protoreflect.FieldDescriptor, raw string) error {
	for _, fd := range fields[:len(fields)-1] {
		m = m.Mutable(fd).Message()
	}
	leaf := fields[len(fields)-1]
	val, err := moduleParseScalar(leaf, raw)
	if err != nil {
		return err
	}
	if leaf.IsList() {
		m.Mutable(leaf).List().Append(val)
		return nil
	}
	m.Set(leaf, val)
	return nil
}

func moduleParseScalar(fd protoreflect.FieldDescriptor, raw string) (protoreflect.Value, error) {
	bad := func(err error) (protoreflect.Value, error) {
		return protoreflect.Value{}, fmt.Errorf("%q is not a valid %s: %w", raw, fd.Kind(), err)
	}
	switch fd.Kind() {
	case protoreflect.StringKind:
		return protoreflect.ValueOfString(raw), nil
	case protoreflect.BytesKind:
		v, err := base64.StdEncoding.DecodeString(raw)
		if err != nil {
			v, err = base64.URLEncoding.DecodeString(raw)
		}
		if err != nil {
			return bad(err)
		}
		return protoreflect.ValueOfBytes(v), nil
	case protoreflect.BoolKind:
		v, err := strconv.ParseBool(raw)
		if err != nil {
			return bad(err)
		}
		return protoreflect.ValueOfBool(v), nil
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		v, err := strconv.ParseInt(raw, 10, 32)
		if err != nil {
			return bad(err)
		}
		return protoreflect.ValueOfInt32(int32(v)), nil
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return bad(err)
		}
		return protoreflect.ValueOfInt64(v), nil
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		v, err := strconv.ParseUint(raw, 10, 32)
		if err != nil {
			return bad(err)
		}
		return protoreflect.ValueOfUint32(uint32(v)), nil
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		v, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			return bad(err)
		}
		return protoreflect.ValueOfUint64(v), nil
	case protoreflect.FloatKind:
		v, err := strconv.ParseFloat(raw, 32)
		if err != nil {
			return bad(err)
		}
		return protoreflect.ValueOfFloat32(float32(v)), nil
	case protoreflect.DoubleKind:
		v, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			return bad(err)
		}
		return protoreflect.ValueOfFloat64(v), nil
	case protoreflect.EnumKind:
		if ev := fd.Enum().Values().ByName(protoreflect.Name(raw)); ev != nil {
			return protoreflect.ValueOfEnum(ev.Number()), nil
		}
		n, err := strconv.ParseInt(raw, 10, 32)
		if err != nil || n < math.MinInt32 || n > math.MaxInt32 {
			return bad(errors.New("not a value name or number of " + string(fd.Enum().FullName())))
		}
		return protoreflect.ValueOfEnum(protoreflect.EnumNumber(n)), nil
	}
	return protoreflect.Value{}, fmt.Errorf("field %s of kind %s cannot be set from a string", fd.Name(), fd.Kind())
}

// encodeResponse is the JSON body of the method's response: the whole
// message, or its response_body field alone.
func (b moduleRESTBinding) encodeResponse(msg proto.Message) ([]byte, error) {
	if b.responseBody == nil {
		out, err := protojson.Marshal(msg)
		if err != nil {
			return nil, fmt.Errorf("module method %s: encode response: %w", b.FullMethod, err)
		}
		return out, nil
	}
	m := msg.ProtoReflect()
	scratch := m.New()
	if m.Has(b.responseBody) {
		scratch.Set(b.responseBody, m.Get(b.responseBody))
	}
	whole, err := protojson.MarshalOptions{EmitUnpopulated: true}.Marshal(scratch.Interface())
	if err != nil {
		return nil, fmt.Errorf("module method %s: encode response field %s: %w", b.FullMethod, b.responseBody.Name(), err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(whole, &fields); err != nil {
		return nil, fmt.Errorf("module method %s: encode response field %s: %w", b.FullMethod, b.responseBody.Name(), err)
	}
	field, ok := fields[b.responseBody.JSONName()]
	if !ok {
		return nil, fmt.Errorf("module method %s: encode response field %s: field missing from the encoded message", b.FullMethod, b.responseBody.Name())
	}
	return field, nil
}
