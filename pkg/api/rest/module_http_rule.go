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
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/go-chi/chi/v5"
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

// moduleRESTMethods are the HTTP methods a derived route may answer: the
// methods chi serves without chi.RegisterMethod, which both the serving
// router and the permission registry's matcher are. A custom kind outside
// them would make route registration panic, so derivation refuses it.
var moduleRESTMethods = map[string]bool{
	http.MethodGet: true, http.MethodHead: true, http.MethodPost: true,
	http.MethodPut: true, http.MethodPatch: true, http.MethodDelete: true,
	http.MethodConnect: true, http.MethodOptions: true, http.MethodTrace: true,
}

// moduleOneofConflict returns the oneof two resolved field paths set
// different members of, or nil. The paths share a prefix up to the first
// field they differ in; they conflict when those two fields are members of
// one (non-synthetic) oneof of the same message.
func moduleOneofConflict(a, b []protoreflect.FieldDescriptor) protoreflect.OneofDescriptor {
	for i := 0; i < len(a) && i < len(b); i++ {
		if a[i].Number() == b[i].Number() {
			continue
		}
		oa, ob := a[i].ContainingOneof(), b[i].ContainingOneof()
		if oa != nil && !oa.IsSynthetic() && ob != nil && oa.FullName() == ob.FullName() {
			return oa
		}
		return nil
	}
	return nil
}

// moduleJSONNotObject reports whether md is a well-known type whose protobuf
// JSON form is not an object of its fields (a wrapper is its value, a
// Timestamp a string, a Struct any object, an Any an object with @type), so
// a body or response_body naming one of its fields cannot be transcoded by
// wrapping or unwrapping that field.
func moduleJSONNotObject(md protoreflect.MessageDescriptor) bool {
	if md.ParentFile() == nil || md.ParentFile().Package() != "google.protobuf" {
		return false
	}
	switch md.Name() {
	case "Any", "Timestamp", "Duration", "FieldMask", "Struct", "Value", "ListValue",
		"DoubleValue", "FloatValue", "Int64Value", "UInt64Value", "Int32Value",
		"UInt32Value", "BoolValue", "StringValue", "BytesValue":
		return true
	}
	return false
}

func deriveModuleRESTBinding(md protoreflect.MethodDescriptor, fullMethod string, rule *annotations.HttpRule) (moduleRESTBinding, error) {
	method, template := moduleRuleVerb(rule)
	fail := func(format string, args ...any) (moduleRESTBinding, error) {
		return moduleRESTBinding{}, &ModuleHTTPRuleError{FullMethod: fullMethod, Template: template, Reason: fmt.Sprintf(format, args...)}
	}
	if method == "" {
		return fail("no HTTP method")
	}
	if !moduleRESTMethods[method] {
		return fail("HTTP method %q is not one the REST router and its permission registry serve", method)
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
	// Collisions are judged on resolved descriptor paths, so a field spelled
	// once by its proto name and once by its JSON name is still one field.
	bound := map[string]string{}
	for _, v := range vars {
		path := moduleFieldPathName(v.field)
		if other, dup := bound[path]; dup {
			return fail("field %s is bound by two path variables (%q and %q)", path, other, v.Path)
		}
		bound[path] = v.Path
	}
	for i := range vars {
		for j := i + 1; j < len(vars); j++ {
			if od := moduleOneofConflict(vars[i].field, vars[j].field); od != nil {
				return fail("path variables %q and %q set two members of oneof %s", vars[i].Path, vars[j].Path, od.FullName())
			}
		}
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
		if moduleJSONNotObject(md.Input()) {
			return fail("body field %q: %s has no JSON object form to bind a field of", b.body, md.Input().FullName())
		}
		for _, v := range vars {
			if modulePathCovers(string(fd.Name()), moduleFieldPathName(v.field)) {
				return fail("body field %q is also bound by path variable %q", b.body, v.Path)
			}
			if od := moduleOneofConflict([]protoreflect.FieldDescriptor{fd}, v.field); od != nil {
				return fail("body field %q and path variable %q set two members of oneof %s", b.body, v.Path, od.FullName())
			}
		}
		b.bodyField = fd
	}
	if rb := rule.GetResponseBody(); rb != "" {
		fd := md.Output().Fields().ByName(protoreflect.Name(rb))
		if fd == nil {
			return fail("response_body field %q is not a field of %s", rb, md.Output().FullName())
		}
		if moduleJSONNotObject(md.Output()) {
			return fail("response_body field %q: %s has no JSON object form to project a field of", rb, md.Output().FullName())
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

// decodeRequest fills msg, a request message of the binding's method, from
// the request's body, path variables (pathParam returns the router's value of
// a parameter, already decoded: canonicalPathMiddleware clears RawPath, so
// the router matches and extracts on the decoded path and the value is used
// as it is) and query string. The parts are assembled into a fresh message,
// with partial messages allowed while they are combined; the completed
// message must then hold every required field, and only then is it copied
// into msg. A request refused for any reason leaves msg as it was.
func (b moduleRESTBinding) decodeRequest(msg proto.Message, pathParam func(string) string, query url.Values, body []byte) error {
	dst := msg.ProtoReflect()
	if dst.Descriptor().FullName() != b.input.FullName() {
		return &ModuleRESTRequestError{FullMethod: b.FullMethod, Part: "message",
			Err: fmt.Errorf("request message is %s, the method takes %s", dst.Descriptor().FullName(), b.input.FullName())}
	}
	m := dst.New()
	if err := b.decodeBody(m, body); err != nil {
		return &ModuleRESTRequestError{FullMethod: b.FullMethod, Part: "body", Err: err}
	}
	for _, v := range b.vars {
		if b.body == "*" && moduleJSONSupplies(body, v.field) {
			return &ModuleRESTRequestError{FullMethod: b.FullMethod, Part: "path variable " + v.Path,
				Err: fmt.Errorf("the field %s is bound by the path and also given in the body", moduleFieldPathName(v.field))}
		}
		if err := moduleSetScalar(m, v.field, pathParam(v.Param)); err != nil {
			return &ModuleRESTRequestError{FullMethod: b.FullMethod, Part: "path variable " + v.Path, Err: err}
		}
	}
	if err := b.decodeQuery(m, query); err != nil {
		return err
	}
	if err := proto.CheckInitialized(m.Interface()); err != nil {
		return &ModuleRESTRequestError{FullMethod: b.FullMethod, Part: "message", Err: err}
	}
	proto.Reset(msg)
	proto.Merge(msg, m.Interface())
	return nil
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
		return protojson.UnmarshalOptions{AllowPartial: true}.Unmarshal(body, m.Interface())
	}
	// A body bound to one field: decode {"<field>": body} into a scratch
	// message and move the field across, so every field kind (message,
	// scalar, repeated, map) decodes the way protojson decodes it.
	wrapped, err := json.Marshal(map[string]json.RawMessage{b.bodyField.JSONName(): json.RawMessage(body)})
	if err != nil {
		return fmt.Errorf("encode body for field %s: %w", b.bodyField.Name(), err)
	}
	scratch := m.New()
	if err := (protojson.UnmarshalOptions{AllowPartial: true}).Unmarshal(wrapped, scratch.Interface()); err != nil {
		return err
	}
	if scratch.Has(b.bodyField) {
		m.Set(b.bodyField, scratch.Get(b.bodyField))
	}
	return nil
}

// moduleJSONSupplies reports whether the JSON object body names the field at
// the end of fields, by its JSON or its proto name, at any nesting, whatever
// its value: an explicit zero or null is a supplied value all the same, which
// proto3 presence alone cannot tell from an absent field. A body that gives a
// message on the way whose JSON form is not an object of its fields
// (moduleJSONNotObject) supplies every field inside it.
func moduleJSONSupplies(body []byte, fields []protoreflect.FieldDescriptor) bool {
	raw := json.RawMessage(body)
	if len(bytes.TrimSpace(raw)) == 0 {
		return false
	}
	for _, fd := range fields {
		// A message whose JSON form is not an object of its fields (a
		// wrapper is its value, a Timestamp a string, an Any carries its
		// fields under @type) takes them all from whatever form it is given
		// in: a body that gives the message at all, even as null, supplies
		// the field inside it.
		if moduleJSONNotObject(fd.ContainingMessage()) {
			return true
		}
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
			return false
		}
		next, ok := obj[fd.JSONName()]
		if !ok {
			next, ok = obj[string(fd.Name())]
		}
		if !ok {
			return false
		}
		raw = next
	}
	return true
}

// decodeQuery sets each query parameter's field. Only a field the body and
// the path do not bind may be a query parameter; an unknown or bound one is
// refused, so a caller never believes a parameter took effect that did not.
// A field is named by its resolved descriptor path, so two keys that spell
// one field differently (its proto and its JSON name) are refused as a
// field given twice. Keys are visited in sorted order, so the refusal a
// request gets does not depend on map iteration.
func (b moduleRESTBinding) decodeQuery(m protoreflect.Message, query url.Values) error {
	keys := make([]string, 0, len(query))
	for key := range query {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	seen := make(map[string]string, len(keys))
	for _, key := range keys {
		values := query[key]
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
		if other, dup := seen[path]; dup {
			return fail(fmt.Errorf("the field %s is also given as query parameter %q", path, other))
		}
		seen[path] = key
		if b.bodyField != nil && modulePathCovers(string(b.bodyField.Name()), path) {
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

// modulePathCovers reports whether the resolved field path outer is path or
// one of its parents.
func modulePathCovers(outer, path string) bool {
	return path == outer || strings.HasPrefix(path, outer+".")
}

// readRequest decodes an HTTP request on the binding's route into msg. The
// query string is parsed strictly at this boundary: a malformed pair refuses
// the request, where url.URL.Query would silently drop it.
func (b moduleRESTBinding) readRequest(req *http.Request, msg proto.Message) error {
	query, err := url.ParseQuery(req.URL.RawQuery)
	if err != nil {
		return &ModuleRESTRequestError{FullMethod: b.FullMethod, Part: "query", Err: err}
	}
	var body []byte
	if req.Body != nil {
		body, err = io.ReadAll(req.Body)
		if err != nil {
			return &ModuleRESTRequestError{FullMethod: b.FullMethod, Part: "body", Err: err}
		}
	}
	return b.decodeRequest(msg, func(name string) string { return chi.URLParam(req, name) }, query, body)
}

func moduleFieldPathName(fields []protoreflect.FieldDescriptor) string {
	names := make([]string, len(fields))
	for i, fd := range fields {
		names[i] = string(fd.Name())
	}
	return strings.Join(names, ".")
}

// moduleSetScalar parses raw as the leaf field's kind and sets it, creating
// the parent messages on the way. A repeated leaf gets raw appended. A field
// that is a member of a oneof whose other member is already set (by the
// body, the path or another query parameter) is refused: setting it would
// silently clear the value supplied for the other member.
func moduleSetScalar(m protoreflect.Message, fields []protoreflect.FieldDescriptor, raw string) error {
	for i, fd := range fields {
		if od := fd.ContainingOneof(); od != nil && !od.IsSynthetic() {
			if set := m.WhichOneof(od); set != nil && set.Number() != fd.Number() {
				return fmt.Errorf("field %s and field %s are members of oneof %s; only one may be set",
					moduleFieldPathName(fields[:i+1]), set.Name(), od.Name())
			}
		}
		if i < len(fields)-1 {
			m = m.Mutable(fd).Message()
		}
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
		// URL decoding yields arbitrary bytes; a proto3 string must be
		// UTF-8. Bytes fields carry arbitrary data through base64.
		if !utf8.ValidString(raw) {
			return protoreflect.Value{}, fmt.Errorf("value of string field %s is not valid UTF-8", fd.Name())
		}
		return protoreflect.ValueOfString(raw), nil
	case protoreflect.BytesKind:
		// protobuf JSON accepts standard and URL-safe base64, padded or not.
		var v []byte
		var err error
		for _, enc := range []*base64.Encoding{base64.StdEncoding, base64.URLEncoding, base64.RawStdEncoding, base64.RawURLEncoding} {
			if v, err = enc.DecodeString(raw); err == nil {
				break
			}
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
// message, or its response_body field alone, with the proto field names. The response is checked for
// its required fields as a whole; the projection, a scratch message holding
// only the selected field, is then marshalled as a partial message, so a
// required sibling outside the projection does not fail it.
func (b moduleRESTBinding) encodeResponse(msg proto.Message) ([]byte, error) {
	if b.responseBody == nil {
		out, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(msg)
		if err != nil {
			return nil, fmt.Errorf("module method %s: encode response: %w", b.FullMethod, err)
		}
		return out, nil
	}
	if err := proto.CheckInitialized(msg); err != nil {
		return nil, fmt.Errorf("module method %s: encode response: %w", b.FullMethod, err)
	}
	m := msg.ProtoReflect()
	scratch := m.New()
	if m.Has(b.responseBody) {
		scratch.Set(b.responseBody, m.Get(b.responseBody))
	}
	whole, err := protojson.MarshalOptions{UseProtoNames: true, EmitUnpopulated: true, AllowPartial: true}.Marshal(scratch.Interface())
	if err != nil {
		return nil, fmt.Errorf("module method %s: encode response field %s: %w", b.FullMethod, b.responseBody.Name(), err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(whole, &fields); err != nil {
		return nil, fmt.Errorf("module method %s: encode response field %s: %w", b.FullMethod, b.responseBody.Name(), err)
	}
	// TextName is the key UseProtoNames writes: the proto name, or for a
	// proto2 group its message name.
	field, ok := fields[b.responseBody.TextName()]
	if !ok && b.responseBody.ContainingOneof() != nil && !m.Has(b.responseBody) {
		// EmitUnpopulated omits an unselected oneof member: the response
		// selected another member, or none, so the projection is absent.
		return []byte("null"), nil
	}
	if !ok {
		return nil, fmt.Errorf("module method %s: encode response field %s: field missing from the encoded message", b.FullMethod, b.responseBody.Name())
	}
	return field, nil
}
