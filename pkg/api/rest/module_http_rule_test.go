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

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/go-chi/chi/v5"
	"google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	_ "google.golang.org/protobuf/types/known/wrapperspb"
)

var ruleTestFileSeq atomic.Int64

func ruleField(name string, num int32, typ descriptorpb.FieldDescriptorProto_Type, typeName string, repeated bool) *descriptorpb.FieldDescriptorProto {
	label := descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL
	if repeated {
		label = descriptorpb.FieldDescriptorProto_LABEL_REPEATED
	}
	f := &descriptorpb.FieldDescriptorProto{
		Name:     proto.String(name),
		Number:   proto.Int32(num),
		Type:     typ.Enum(),
		Label:    label.Enum(),
		JsonName: proto.String(ruleJSONName(name)),
	}
	if typeName != "" {
		f.TypeName = proto.String(typeName)
	}
	return f
}

func ruleJSONName(name string) string {
	parts := strings.Split(name, "_")
	for i := 1; i < len(parts); i++ {
		if parts[i] != "" {
			parts[i] = strings.ToUpper(parts[i][:1]) + parts[i][1:]
		}
	}
	return strings.Join(parts, "")
}

// ruleTestService builds the widget.v1.WidgetService descriptor with one
// method per entry of rules (a nil rule leaves the method unannotated) and a
// server-streaming method "Watch".
func ruleTestService(t *testing.T, rules map[string]*annotations.HttpRule) protoreflect.ServiceDescriptor {
	t.Helper()
	const (
		str   = descriptorpb.FieldDescriptorProto_TYPE_STRING
		i64   = descriptorpb.FieldDescriptorProto_TYPE_INT64
		i32   = descriptorpb.FieldDescriptorProto_TYPE_INT32
		enum  = descriptorpb.FieldDescriptorProto_TYPE_ENUM
		msg   = descriptorpb.FieldDescriptorProto_TYPE_MESSAGE
		byt   = descriptorpb.FieldDescriptorProto_TYPE_BYTES
		boolT = descriptorpb.FieldDescriptorProto_TYPE_BOOL
	)
	svc := &descriptorpb.ServiceDescriptorProto{Name: proto.String("WidgetService")}
	for name, rule := range rules {
		m := &descriptorpb.MethodDescriptorProto{
			Name:       proto.String(name),
			InputType:  proto.String(".widget.v1.Req"),
			OutputType: proto.String(".widget.v1.Resp"),
		}
		if rule != nil {
			m.Options = &descriptorpb.MethodOptions{}
			proto.SetExtension(m.Options, annotations.E_Http, rule)
		}
		svc.Method = append(svc.Method, m)
	}
	svc.Method = append(svc.Method, &descriptorpb.MethodDescriptorProto{
		Name:            proto.String("Watch"),
		InputType:       proto.String(".widget.v1.Req"),
		OutputType:      proto.String(".widget.v1.Resp"),
		ServerStreaming: proto.Bool(true),
	})
	fdp := &descriptorpb.FileDescriptorProto{
		Name:    proto.String("widget/v1/widget_rule_test_" + string(rune('a'+ruleTestFileSeq.Add(1)%26)) + ".proto"),
		Package: proto.String("widget.v1"),
		Syntax:  proto.String("proto3"),
		EnumType: []*descriptorpb.EnumDescriptorProto{{
			Name: proto.String("Color"),
			Value: []*descriptorpb.EnumValueDescriptorProto{
				{Name: proto.String("COLOR_UNSPECIFIED"), Number: proto.Int32(0)},
				{Name: proto.String("COLOR_RED"), Number: proto.Int32(1)},
			},
		}},
		MessageType: []*descriptorpb.DescriptorProto{
			{Name: proto.String("Inner"), Field: []*descriptorpb.FieldDescriptorProto{
				ruleField("note", 1, str, "", false),
				ruleField("count", 2, i32, "", false),
				ruleField("parts", 3, str, "", true),
			}},
			{Name: proto.String("Widget"), Field: []*descriptorpb.FieldDescriptorProto{
				ruleField("display_name", 1, str, "", false),
			}},
			{Name: proto.String("Req"), Field: []*descriptorpb.FieldDescriptorProto{
				ruleField("id", 1, str, "", false),
				ruleField("size", 2, i64, "", false),
				ruleField("color", 3, enum, ".widget.v1.Color", false),
				ruleField("tags", 4, str, "", true),
				ruleField("inner", 5, msg, ".widget.v1.Inner", false),
				ruleField("widget", 6, msg, ".widget.v1.Widget", false),
				ruleField("data", 7, byt, "", false),
				ruleField("verbose", 8, boolT, "", false),
				ruleOneofField(ruleField("name", 9, str, "", false)),
				ruleOneofField(ruleField("number", 10, i32, "", false)),
			}, OneofDecl: []*descriptorpb.OneofDescriptorProto{{Name: proto.String("pick")}}},
			{Name: proto.String("Resp"), Field: []*descriptorpb.FieldDescriptorProto{
				ruleField("widget", 1, msg, ".widget.v1.Widget", false),
				ruleField("total", 2, i32, "", false),
				ruleOneofField(ruleField("label", 3, str, "", false)),
				ruleOneofField(ruleField("found", 4, msg, ".widget.v1.Widget", false)),
				ruleField("main_widget", 5, msg, ".widget.v1.Widget", false),
			}, OneofDecl: []*descriptorpb.OneofDescriptorProto{{Name: proto.String("outcome")}}},
		},
		Service: []*descriptorpb.ServiceDescriptorProto{svc},
	}
	fd, err := protodesc.NewFile(fdp, nil)
	if err != nil {
		t.Fatalf("build test descriptor: %v", err)
	}
	return fd.Services().Get(0)
}

func ruleTestMethod(t *testing.T, rule *annotations.HttpRule) protoreflect.MethodDescriptor {
	t.Helper()
	return ruleTestService(t, map[string]*annotations.HttpRule{"M": rule}).Methods().ByName("M")
}

func mustBindings(t *testing.T, md protoreflect.MethodDescriptor) []moduleRESTBinding {
	t.Helper()
	b, err := deriveModuleRESTBindings(md)
	if err != nil {
		t.Fatalf("deriveModuleRESTBindings(%s): %v", md.FullName(), err)
	}
	return b
}

// serveBinding routes one request through a chi router carrying b, behind
// the server's canonicalPathMiddleware, and returns the decoded request
// message or the decode error. The request is read at the same HTTP
// boundary the server uses (readRequest).
func serveBinding(t *testing.T, b moduleRESTBinding, method, target, body string) (proto.Message, error) {
	t.Helper()
	var (
		got     proto.Message
		gotErr  error
		reached bool
	)
	r := chi.NewRouter()
	r.Method(b.HTTPMethod, b.Pattern, http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		reached = true
		msg := dynamicpb.NewMessage(b.input)
		gotErr = b.readRequest(req, msg)
		got = msg
	}))
	rec := httptest.NewRecorder()
	canonicalPathMiddleware(r).ServeHTTP(rec, httptest.NewRequest(method, target, strings.NewReader(body)))
	if !reached {
		t.Fatalf("%s %s did not reach route %s %s (status %d)", method, target, b.HTTPMethod, b.Pattern, rec.Code)
	}
	return got, gotErr
}

func jsonOf(t *testing.T, m proto.Message) string {
	t.Helper()
	out, err := protojson.MarshalOptions{UseProtoNames: true, AllowPartial: true}.Marshal(m)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return strings.ReplaceAll(string(out), " ", "")
}

func TestModuleRESTRule_UnannotatedMethodGetsDefaultRoute(t *testing.T) {
	md := ruleTestMethod(t, nil)
	bs := mustBindings(t, md)
	if len(bs) != 1 {
		t.Fatalf("bindings = %d, want 1", len(bs))
	}
	b := bs[0]
	if !b.Default || b.HTTPMethod != http.MethodPost || b.Pattern != "/widget.v1.WidgetService/M" {
		t.Fatalf("default binding = %s %s (default %v), want POST /widget.v1.WidgetService/M", b.HTTPMethod, b.Pattern, b.Default)
	}
	got, err := serveBinding(t, b, http.MethodPost, "/widget.v1.WidgetService/M", `{"id":"w1","size":"7","color":"COLOR_RED","inner":{"note":"n"}}`)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if want := `{"id":"w1","size":"7","color":"COLOR_RED","inner":{"note":"n"}}`; jsonOf(t, got) != want {
		t.Fatalf("request = %s, want %s", jsonOf(t, got), want)
	}
	// An empty body is the empty request message.
	got, err = serveBinding(t, b, http.MethodPost, "/widget.v1.WidgetService/M", "")
	if err != nil || jsonOf(t, got) != "{}" {
		t.Fatalf("empty body: request %s, err %v; want {} and no error", jsonOf(t, got), err)
	}
}

func TestModuleRESTRule_StreamingMethodHasNoRoute(t *testing.T) {
	svc := ruleTestService(t, nil)
	bs, err := deriveModuleRESTBindings(svc.Methods().ByName("Watch"))
	if err != nil || len(bs) != 0 {
		t.Fatalf("streaming method: bindings %v, err %v; want none", bs, err)
	}
}

func TestModuleRESTRule_GetBindsPathAndQuery(t *testing.T) {
	md := ruleTestMethod(t, &annotations.HttpRule{
		Pattern: &annotations.HttpRule_Get{Get: "/v1/widgets/{id}"},
	})
	b := mustBindings(t, md)[0]
	if b.HTTPMethod != http.MethodGet || b.Pattern != "/v1/widgets/{p0}" || b.Default {
		t.Fatalf("binding = %s %s, want GET /v1/widgets/{p0}", b.HTTPMethod, b.Pattern)
	}
	got, err := serveBinding(t, b, http.MethodGet, "/v1/widgets/w1?size=3&color=COLOR_RED&tags=a&tags=b&inner.count=4&verbose=true&data=aGk%3D", "")
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	want := `{"id":"w1","size":"3","color":"COLOR_RED","tags":["a","b"],"inner":{"count":4},"data":"aGk=","verbose":true}`
	if jsonOf(t, got) != want {
		t.Fatalf("request = %s, want %s", jsonOf(t, got), want)
	}
}

func TestModuleRESTRule_AdditionalBindingWithNestedVarAndVerb(t *testing.T) {
	md := ruleTestMethod(t, &annotations.HttpRule{
		Pattern:      &annotations.HttpRule_Get{Get: "/v1/widgets/{id}"},
		ResponseBody: "widget",
		AdditionalBindings: []*annotations.HttpRule{{
			Pattern: &annotations.HttpRule_Get{Get: "/v1/notes/{inner.note=*}:peek"},
		}},
	})
	bs := mustBindings(t, md)
	if len(bs) != 2 || bs[1].Pattern != "/v1/notes/{p0}:peek" {
		t.Fatalf("bindings = %+v, want the rule and /v1/notes/{p0}:peek", bs)
	}
	got, err := serveBinding(t, bs[1], http.MethodGet, "/v1/notes/hello:peek", "")
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if want := `{"inner":{"note":"hello"}}`; jsonOf(t, got) != want {
		t.Fatalf("request = %s, want %s", jsonOf(t, got), want)
	}
}

func TestModuleRESTRule_BodyStarAndPathVariable(t *testing.T) {
	md := ruleTestMethod(t, &annotations.HttpRule{
		Pattern: &annotations.HttpRule_Put{Put: "/v1/widgets/{id}"},
		Body:    "*",
	})
	b := mustBindings(t, md)[0]
	got, err := serveBinding(t, b, http.MethodPut, "/v1/widgets/fromPath", `{"size":"2"}`)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if want := `{"id":"fromPath","size":"2"}`; jsonOf(t, got) != want {
		t.Fatalf("request = %s, want %s (the path variable sets its field)", jsonOf(t, got), want)
	}
	if _, err := serveBinding(t, b, http.MethodPut, "/v1/widgets/fromPath", `{"id":"fromBody","size":"2"}`); !isRequestError(err) {
		t.Fatalf("body also names the path-bound id: err %v, want *ModuleRESTRequestError", err)
	}
	if _, err := serveBinding(t, b, http.MethodPut, "/v1/widgets/x?size=1", `{}`); !isRequestError(err) {
		t.Fatalf("query parameter on a body:* route: err %v, want *ModuleRESTRequestError", err)
	}
}

func TestModuleRESTRule_BodyFieldAndResponseBody(t *testing.T) {
	md := ruleTestMethod(t, &annotations.HttpRule{
		Pattern:      &annotations.HttpRule_Patch{Patch: "/v1/widgets/{id}"},
		Body:         "widget",
		ResponseBody: "widget",
	})
	b := mustBindings(t, md)[0]
	got, err := serveBinding(t, b, http.MethodPatch, "/v1/widgets/w1?size=5", `{"displayName":"Big"}`)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if want := `{"id":"w1","size":"5","widget":{"display_name":"Big"}}`; jsonOf(t, got) != want {
		t.Fatalf("request = %s, want %s", jsonOf(t, got), want)
	}
	if _, err := serveBinding(t, b, http.MethodPatch, "/v1/widgets/w1?widget.display_name=x", `{}`); !isRequestError(err) {
		t.Fatalf("query parameter under the body field: err %v, want *ModuleRESTRequestError", err)
	}

	resp := dynamicpb.NewMessage(md.Output())
	if err := protojson.Unmarshal([]byte(`{"widget":{"displayName":"Big"},"total":3}`), resp); err != nil {
		t.Fatal(err)
	}
	out, err := b.encodeResponse(resp)
	if err != nil || strings.ReplaceAll(string(out), " ", "") != `{"display_name":"Big"}` {
		t.Fatalf("response body = %s, err %v; want the widget field alone", out, err)
	}
	whole, err := mustBindings(t, ruleTestMethod(t, nil))[0].encodeResponse(resp)
	if err != nil || strings.ReplaceAll(string(whole), " ", "") != `{"widget":{"display_name":"Big"},"total":3}` {
		t.Fatalf("default response = %s, err %v; want the whole message", whole, err)
	}
}

func TestModuleRESTRule_ResponseBodyOneofMember(t *testing.T) {
	for _, tc := range []struct {
		field, resp, want string
	}{
		{"label", `{"label":"hi"}`, `"hi"`},
		{"label", `{"label":""}`, `""`},
		{"label", `{"found":{"displayName":"w"}}`, `null`},
		{"label", `{}`, `null`},
		{"found", `{"found":{"displayName":"w"}}`, `{"display_name":"w"}`},
		{"found", `{"found":{}}`, `{"display_name":""}`},
		{"found", `{"label":"hi"}`, `null`},
	} {
		md := ruleTestMethod(t, &annotations.HttpRule{
			Pattern:      &annotations.HttpRule_Get{Get: "/v1/widgets/{id}"},
			ResponseBody: tc.field,
		})
		b := mustBindings(t, md)[0]
		resp := dynamicpb.NewMessage(md.Output())
		if err := protojson.Unmarshal([]byte(tc.resp), resp); err != nil {
			t.Fatal(err)
		}
		out, err := b.encodeResponse(resp)
		if err != nil || strings.ReplaceAll(string(out), " ", "") != tc.want {
			t.Fatalf("response_body %s of %s = %s, err %v; want %s", tc.field, tc.resp, out, err, tc.want)
		}
	}
}

// A derived route answers with the proto field names, at every depth, for
// the whole response and for a response_body projection, and takes a request
// body under either the proto or the JSON names.
func TestModuleRESTRule_ResponseCarriesProtoFieldNames(t *testing.T) {
	for _, tc := range []struct {
		name, responseBody, want string
	}{
		{"whole response", "", `{"main_widget":{"display_name":"Big"}}`},
		{"response_body projection", "main_widget", `{"display_name":"Big"}`},
	} {
		for _, body := range []string{`{"widget":{"display_name":"Big"}}`, `{"widget":{"displayName":"Big"}}`} {
			t.Run(tc.name+" "+body, func(t *testing.T) {
				md := ruleTestMethod(t, &annotations.HttpRule{
					Pattern:      &annotations.HttpRule_Post{Post: "/v1/widgets"},
					Body:         "*",
					ResponseBody: tc.responseBody,
				})
				b := mustBindings(t, md)[0]
				gm := grpc.MethodDesc{
					MethodName: "M",
					Handler: func(_ any, _ context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
						in := dynamicpb.NewMessage(md.Input())
						if err := dec(in); err != nil {
							return nil, err
						}
						sent := in.Get(md.Input().Fields().ByName("widget")).Message()
						out := dynamicpb.NewMessage(md.Output())
						widget := out.Mutable(md.Output().Fields().ByName("main_widget")).Message()
						name := widget.Descriptor().Fields().ByName("display_name")
						widget.Set(name, sent.Get(sent.Descriptor().Fields().ByName("display_name")))
						return out, nil
					},
				}
				r := chi.NewRouter()
				r.Method(b.HTTPMethod, b.Pattern, moduleRPCHandler(b, nil, gm))
				rec := httptest.NewRecorder()
				r.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/widgets", strings.NewReader(body)))
				if got := strings.ReplaceAll(rec.Body.String(), " ", ""); rec.Code != http.StatusOK || got != tc.want {
					t.Fatalf("POST /v1/widgets = %d %s, want 200 %s", rec.Code, got, tc.want)
				}
			})
		}
	}
}

func isRequestError(err error) bool {
	var re *ModuleRESTRequestError
	return errors.As(err, &re)
}

func TestModuleRESTRule_RequestsThatDoNotFitAreRefused(t *testing.T) {
	get := mustBindings(t, ruleTestMethod(t, &annotations.HttpRule{
		Pattern: &annotations.HttpRule_Get{Get: "/v1/widgets/{size}"},
	}))[0]
	post := mustBindings(t, ruleTestMethod(t, nil))[0]
	cases := []struct {
		name              string
		b                 moduleRESTBinding
		method, url, body string
	}{
		{"malformed JSON body", post, http.MethodPost, "/widget.v1.WidgetService/M", `{"id":`},
		{"unknown body field", post, http.MethodPost, "/widget.v1.WidgetService/M", `{"nope":1}`},
		{"body on a route without one", get, http.MethodGet, "/v1/widgets/3", `{"id":"x"}`},
		{"path value not an int64", get, http.MethodGet, "/v1/widgets/three", ""},
		{"unknown query parameter", get, http.MethodGet, "/v1/widgets/3?nope=1", ""},
		{"query parameter bound by the path", get, http.MethodGet, "/v1/widgets/3?size=4", ""},
		{"singular query parameter twice", get, http.MethodGet, "/v1/widgets/3?id=a&id=b", ""},
		{"message query parameter", get, http.MethodGet, "/v1/widgets/3?inner=x", ""},
		{"bad enum", get, http.MethodGet, "/v1/widgets/3?color=COLOR_BLUE", ""},
		{"bad bool", get, http.MethodGet, "/v1/widgets/3?verbose=maybe", ""},
		{"malformed query pair beside a valid one", get, http.MethodGet, "/v1/widgets/3?id=ok&tags=%ZZ", ""},
		{"one field under its proto and JSON names", get, http.MethodGet, "/v1/widgets/3?widget.display_name=a&widget.displayName=b", ""},
		{"two members of one oneof", get, http.MethodGet, "/v1/widgets/3?name=a&number=4", ""},
		{"unpadded base64 that is not base64", get, http.MethodGet, "/v1/widgets/3?data=a", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := serveBinding(t, tc.b, tc.method, tc.url, tc.body)
			if !isRequestError(err) {
				t.Fatalf("err = %v (request %s), want *ModuleRESTRequestError", err, jsonOf(t, got))
			}
			// Refused means not partly applied: the valid path variable
			// (and anything else decoded before the refusal) is not set.
			if j := jsonOf(t, got); j != "{}" {
				t.Fatalf("refused request left the message populated: %s, want {}", j)
			}
		})
	}
}

func TestModuleRESTRule_RuleThatCannotBeServedFailsDerivation(t *testing.T) {
	cases := []struct {
		name string
		rule *annotations.HttpRule
	}{
		{"no pattern", &annotations.HttpRule{}},
		{"relative template", &annotations.HttpRule{Pattern: &annotations.HttpRule_Get{Get: "v1/widgets"}}},
		{"multi-segment variable", &annotations.HttpRule{Pattern: &annotations.HttpRule_Get{Get: "/v1/{id=widgets/*}"}}},
		{"double wildcard", &annotations.HttpRule{Pattern: &annotations.HttpRule_Get{Get: "/v1/**"}}},
		{"unknown path field", &annotations.HttpRule{Pattern: &annotations.HttpRule_Get{Get: "/v1/widgets/{nope}"}}},
		{"message path field", &annotations.HttpRule{Pattern: &annotations.HttpRule_Get{Get: "/v1/widgets/{inner}"}}},
		{"repeated path field", &annotations.HttpRule{Pattern: &annotations.HttpRule_Get{Get: "/v1/widgets/{tags}"}}},
		{"field bound twice", &annotations.HttpRule{Pattern: &annotations.HttpRule_Get{Get: "/v1/{id}/{id}"}}},
		{"GET with body", &annotations.HttpRule{Pattern: &annotations.HttpRule_Get{Get: "/v1/widgets"}, Body: "*"}},
		{"unknown body field", &annotations.HttpRule{Pattern: &annotations.HttpRule_Post{Post: "/v1/widgets"}, Body: "nope"}},
		{"body field bound by path", &annotations.HttpRule{Pattern: &annotations.HttpRule_Post{Post: "/v1/{inner.note}"}, Body: "inner"}},
		{"unknown response_body", &annotations.HttpRule{Pattern: &annotations.HttpRule_Get{Get: "/v1/widgets"}, ResponseBody: "nope"}},
		{"lower-case custom method", &annotations.HttpRule{Pattern: &annotations.HttpRule_Custom{Custom: &annotations.CustomHttpPattern{Kind: "fetch", Path: "/v1/widgets"}}}},
		{"custom method chi does not serve", &annotations.HttpRule{Pattern: &annotations.HttpRule_Custom{Custom: &annotations.CustomHttpPattern{Kind: "FETCH", Path: "/v1/widgets"}}}},
		{"one field under its proto and JSON names", &annotations.HttpRule{Pattern: &annotations.HttpRule_Get{Get: "/v1/{widget.display_name}/{widget.displayName}"}}},
		{"two members of one oneof in the path", &annotations.HttpRule{Pattern: &annotations.HttpRule_Get{Get: "/v1/{name}/{number}"}}},
		{"nested additional binding", &annotations.HttpRule{
			Pattern: &annotations.HttpRule_Get{Get: "/v1/widgets"},
			AdditionalBindings: []*annotations.HttpRule{{
				Pattern:            &annotations.HttpRule_Get{Get: "/v1/w"},
				AdditionalBindings: []*annotations.HttpRule{{Pattern: &annotations.HttpRule_Get{Get: "/v1/x"}}},
			}},
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			bs, err := deriveModuleRESTBindings(ruleTestMethod(t, tc.rule))
			var re *ModuleHTTPRuleError
			if !errors.As(err, &re) {
				t.Fatalf("bindings %+v, err %v; want *ModuleHTTPRuleError", bs, err)
			}
			if re.FullMethod != "/widget.v1.WidgetService/M" {
				t.Fatalf("error names %q, want /widget.v1.WidgetService/M", re.FullMethod)
			}
		})
	}
}

func TestModuleRESTRule_RequestOfAnotherMessageIsRefused(t *testing.T) {
	md := ruleTestMethod(t, nil)
	b := mustBindings(t, md)[0]
	err := b.decodeRequest(dynamicpb.NewMessage(md.Output()), func(string) string { return "" }, url.Values{}, nil)
	if !isRequestError(err) {
		t.Fatalf("err = %v, want *ModuleRESTRequestError", err)
	}
}

// ruleOneofField puts f in the message's first oneof ("pick").
func ruleOneofField(f *descriptorpb.FieldDescriptorProto) *descriptorpb.FieldDescriptorProto {
	f.OneofIndex = proto.Int32(0)
	return f
}

// ruleProto2Method builds method M of a proto2 file whose request
// widget.v2.Req2 requires id and whose response widget.v2.Resp2 requires id
// beside an optional sub message. input and output name the method's
// message types (".widget.v2.Req2", ".google.protobuf.StringValue", ...).
func ruleProto2Method(t *testing.T, rule *annotations.HttpRule, input, output string) protoreflect.MethodDescriptor {
	t.Helper()
	const str = descriptorpb.FieldDescriptorProto_TYPE_STRING
	req := func(f *descriptorpb.FieldDescriptorProto) *descriptorpb.FieldDescriptorProto {
		f.Label = descriptorpb.FieldDescriptorProto_LABEL_REQUIRED.Enum()
		return f
	}
	m := &descriptorpb.MethodDescriptorProto{Name: proto.String("M"), InputType: proto.String(input), OutputType: proto.String(output)}
	if rule != nil {
		m.Options = &descriptorpb.MethodOptions{}
		proto.SetExtension(m.Options, annotations.E_Http, rule)
	}
	fdp := &descriptorpb.FileDescriptorProto{
		Name:       proto.String("widget/v2/widget_rule_test_" + strconv.FormatInt(ruleTestFileSeq.Add(1), 10) + ".proto"),
		Package:    proto.String("widget.v2"),
		Syntax:     proto.String("proto2"),
		Dependency: []string{"google/protobuf/wrappers.proto"},
		MessageType: []*descriptorpb.DescriptorProto{
			{Name: proto.String("Sub"), Field: []*descriptorpb.FieldDescriptorProto{ruleField("x", 1, str, "", false)}},
			{Name: proto.String("Req2"), Field: []*descriptorpb.FieldDescriptorProto{
				req(ruleField("id", 1, str, "", false)),
				ruleField("note", 2, str, "", false),
				ruleField("label", 3, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.StringValue", false),
			}},
			{Name: proto.String("Resp2"), Field: []*descriptorpb.FieldDescriptorProto{
				req(ruleField("id", 1, str, "", false)),
				ruleField("sub", 2, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".widget.v2.Sub", false),
			}},
		},
		Service: []*descriptorpb.ServiceDescriptorProto{{Name: proto.String("WidgetService"), Method: []*descriptorpb.MethodDescriptorProto{m}}},
	}
	fd, err := protodesc.NewFile(fdp, protoregistry.GlobalFiles)
	if err != nil {
		t.Fatalf("build proto2 test descriptor: %v", err)
	}
	return fd.Services().Get(0).Methods().ByName("M")
}

func TestModuleRESTRule_PercentInPathVariableIsTheIdentifier(t *testing.T) {
	b := mustBindings(t, ruleTestMethod(t, &annotations.HttpRule{
		Pattern: &annotations.HttpRule_Get{Get: "/v1/widgets/{id}"},
	}))[0]
	for target, want := range map[string]string{
		"/v1/widgets/50%25":   `{"id":"50%"}`,
		"/v1/widgets/a%2541":  `{"id":"a%41"}`,
		"/v1/widgets/plain-1": `{"id":"plain-1"}`,
	} {
		got, err := serveBinding(t, b, http.MethodGet, target, "")
		if err != nil {
			t.Fatalf("GET %s: %v", target, err)
		}
		if jsonOf(t, got) != want {
			t.Fatalf("GET %s: request %s, want %s (decoded once, by the canonical path)", target, jsonOf(t, got), want)
		}
	}
}

func TestModuleRESTRule_InvalidUTF8StringIsRefused(t *testing.T) {
	b := mustBindings(t, ruleTestMethod(t, &annotations.HttpRule{
		Pattern: &annotations.HttpRule_Get{Get: "/v1/widgets/{id}"},
	}))[0]
	for _, target := range []string{
		"/v1/widgets/a%FFb",
		"/v1/widgets/w?inner.note=%C3",
		"/v1/widgets/w?tags=ok&tags=%80",
	} {
		got, err := serveBinding(t, b, http.MethodGet, target, "")
		if !isRequestError(err) || jsonOf(t, got) != "{}" {
			t.Fatalf("GET %s: request %s, err %v; want refusal before the module", target, jsonOf(t, got), err)
		}
	}
	got, err := serveBinding(t, b, http.MethodGet, "/v1/widgets/%C3%A9?data=-_8", "")
	if err != nil || jsonOf(t, got) != `{"id":"é","data":"+/8="}` {
		t.Fatalf("valid UTF-8 id and arbitrary bytes: request %s, err %v", jsonOf(t, got), err)
	}
}

func TestModuleRESTRule_OneofSetTwiceAcrossSourcesIsRefused(t *testing.T) {
	b := mustBindings(t, ruleTestMethod(t, &annotations.HttpRule{
		Pattern: &annotations.HttpRule_Put{Put: "/v1/numbers/{number}"},
		Body:    "*",
	}))[0]
	got, err := serveBinding(t, b, http.MethodPut, "/v1/numbers/4", `{"name":"fromBody"}`)
	if !isRequestError(err) || jsonOf(t, got) != "{}" {
		t.Fatalf("body sets name, path sets number: request %s, err %v; want refusal and an untouched message", jsonOf(t, got), err)
	}
	got, err = serveBinding(t, b, http.MethodPut, "/v1/numbers/4", `{"size":"2"}`)
	if err != nil || jsonOf(t, got) != `{"size":"2","number":4}` {
		t.Fatalf("number from the path only: request %s, err %v; want the path's number", jsonOf(t, got), err)
	}
}

func TestModuleRESTRule_WildcardBodyNamingAPathFieldIsRefused(t *testing.T) {
	b := mustBindings(t, ruleTestMethod(t, &annotations.HttpRule{
		Pattern: &annotations.HttpRule_Put{Put: "/v1/numbers/{number}/{inner.count}"},
		Body:    "*",
	}))[0]
	for _, body := range []string{
		`{"number":9,"size":"2"}`,
		`{"number":0}`,
		`{"number":4}`,
		`{"number":null}`,
		`{"inner":{"count":0}}`,
		`{"inner":{"count":7,"note":"n"}}`,
	} {
		got, err := serveBinding(t, b, http.MethodPut, "/v1/numbers/4/7", body)
		if !isRequestError(err) || jsonOf(t, got) != "{}" {
			t.Fatalf("body %s with path-bound fields: request %s, err %v; want refusal before the module", body, jsonOf(t, got), err)
		}
	}
	got, err := serveBinding(t, b, http.MethodPut, "/v1/numbers/4/7", `{"inner":{"note":"n"},"size":"2"}`)
	if err != nil || jsonOf(t, got) != `{"size":"2","inner":{"note":"n","count":7},"number":4}` {
		t.Fatalf("disjoint body and path: request %s, err %v", jsonOf(t, got), err)
	}
}

// A path variable inside a message whose JSON form is not an object of its
// fields (here google.protobuf.StringValue, whose JSON is its value) is
// supplied by a wildcard body that gives that message in any form; the path
// must not silently replace the body's value.
func TestModuleRESTRule_WildcardBodyGivingAPathFieldsWrapperIsRefused(t *testing.T) {
	nested := mustBindings(t, ruleProto2Method(t, &annotations.HttpRule{
		Pattern: &annotations.HttpRule_Put{Put: "/v2/r/{id}/{label.value}"}, Body: "*"},
		".widget.v2.Req2", ".widget.v2.Resp2"))[0]
	for _, body := range []string{`{"label":"other"}`, `{"label":""}`, `{"label":null}`} {
		got, err := serveBinding(t, nested, http.MethodPut, "/v2/r/a/path", body)
		if !isRequestError(err) || jsonOf(t, got) != "{}" {
			t.Fatalf("body %s with path-bound label.value: request %s, err %v; want refusal before the module", body, jsonOf(t, got), err)
		}
	}
	got, err := serveBinding(t, nested, http.MethodPut, "/v2/r/a/path", `{"note":"n"}`)
	if err != nil || jsonOf(t, got) != `{"id":"a","note":"n","label":"path"}` {
		t.Fatalf("disjoint body and path: request %s, err %v", jsonOf(t, got), err)
	}

	whole := mustBindings(t, ruleProto2Method(t, &annotations.HttpRule{
		Pattern: &annotations.HttpRule_Put{Put: "/v2/s/{value}"}, Body: "*"},
		".google.protobuf.StringValue", ".google.protobuf.StringValue"))[0]
	got, err = serveBinding(t, whole, http.MethodPut, "/v2/s/path", `"other"`)
	if !isRequestError(err) || jsonOf(t, got) != `""` {
		t.Fatalf("StringValue body with path-bound value: request %s, err %v; want refusal before the module", jsonOf(t, got), err)
	}
	got, err = serveBinding(t, whole, http.MethodPut, "/v2/s/path", "")
	if err != nil || jsonOf(t, got) != `"path"` {
		t.Fatalf("no body, path-bound value: request %s, err %v", jsonOf(t, got), err)
	}
}

func TestModuleRESTRule_UnpaddedBase64Bytes(t *testing.T) {
	b := mustBindings(t, ruleTestMethod(t, &annotations.HttpRule{
		Pattern: &annotations.HttpRule_Get{Get: "/v1/widgets/{id}"},
	}))[0]
	for _, q := range []string{"aGk%3D", "aGk", "-_8", "%2B%2F8"} {
		got, err := serveBinding(t, b, http.MethodGet, "/v1/widgets/w?data="+q, "")
		if err != nil {
			t.Fatalf("data=%s: %v", q, err)
		}
		if q == "aGk%3D" || q == "aGk" {
			if want := `{"id":"w","data":"aGk="}`; jsonOf(t, got) != want {
				t.Fatalf("data=%s: request %s, want %s", q, jsonOf(t, got), want)
			}
		} else if want := `{"id":"w","data":"+/8="}`; jsonOf(t, got) != want {
			t.Fatalf("data=%s: request %s, want %s", q, jsonOf(t, got), want)
		}
	}
}

func TestModuleRESTRule_RequiredFieldsCheckedOnTheAssembledRequest(t *testing.T) {
	patch := mustBindings(t, ruleProto2Method(t, &annotations.HttpRule{
		Pattern: &annotations.HttpRule_Patch{Patch: "/v2/things/{id}"},
		Body:    "note",
	}, ".widget.v2.Req2", ".widget.v2.Resp2"))[0]
	got, err := serveBinding(t, patch, http.MethodPatch, "/v2/things/t1", `"hello"`)
	if err != nil || jsonOf(t, got) != `{"id":"t1","note":"hello"}` {
		t.Fatalf("required id from the path, note from the body: request %s, err %v", jsonOf(t, got), err)
	}
	get := mustBindings(t, ruleProto2Method(t, &annotations.HttpRule{
		Pattern: &annotations.HttpRule_Get{Get: "/v2/things"},
	}, ".widget.v2.Req2", ".widget.v2.Resp2"))[0]
	if got, err := serveBinding(t, get, http.MethodGet, "/v2/things?note=n", ""); !isRequestError(err) || jsonOf(t, got) != "{}" {
		t.Fatalf("bodyless request without required id: request %s, err %v; want *ModuleRESTRequestError", jsonOf(t, got), err)
	}
	if got, err := serveBinding(t, get, http.MethodGet, "/v2/things?id=q", ""); err != nil || jsonOf(t, got) != `{"id":"q"}` {
		t.Fatalf("required id from the query: request %s, err %v", jsonOf(t, got), err)
	}
}

func TestModuleRESTRule_ProjectionIgnoresRequiredSiblings(t *testing.T) {
	md := ruleProto2Method(t, &annotations.HttpRule{
		Pattern:      &annotations.HttpRule_Get{Get: "/v2/things/{id}"},
		ResponseBody: "sub",
	}, ".widget.v2.Req2", ".widget.v2.Resp2")
	b := mustBindings(t, md)[0]
	resp := dynamicpb.NewMessage(md.Output())
	if err := protojson.Unmarshal([]byte(`{"id":"t1","sub":{"x":"y"}}`), resp); err != nil {
		t.Fatal(err)
	}
	out, err := b.encodeResponse(resp)
	if err != nil || strings.ReplaceAll(string(out), " ", "") != `{"x":"y"}` {
		t.Fatalf("projection of a complete proto2 response = %s, err %v; want the sub field", out, err)
	}
	partial := dynamicpb.NewMessage(md.Output())
	if err := (protojson.UnmarshalOptions{AllowPartial: true}).Unmarshal([]byte(`{"sub":{"x":"y"}}`), partial); err != nil {
		t.Fatal(err)
	}
	if _, err := b.encodeResponse(partial); err == nil {
		t.Fatal("a response missing its required id was encoded; want an error")
	}
}

func TestModuleRESTRule_FieldOfANonObjectMessageFailsDerivation(t *testing.T) {
	const sv = ".google.protobuf.StringValue"
	for name, md := range map[string]protoreflect.MethodDescriptor{
		"body field of StringValue": ruleProto2Method(t, &annotations.HttpRule{
			Pattern: &annotations.HttpRule_Post{Post: "/v2/s"}, Body: "value"}, sv, ".widget.v2.Resp2"),
		"response_body of StringValue": ruleProto2Method(t, &annotations.HttpRule{
			Pattern: &annotations.HttpRule_Post{Post: "/v2/s"}, Body: "*", ResponseBody: "value"}, ".widget.v2.Req2", sv),
	} {
		var re *ModuleHTTPRuleError
		if _, err := deriveModuleRESTBindings(md); !errors.As(err, &re) {
			t.Fatalf("%s: err %v, want *ModuleHTTPRuleError", name, err)
		}
	}
	// The whole StringValue as the body transcodes as its JSON string.
	b := mustBindings(t, ruleProto2Method(t, &annotations.HttpRule{
		Pattern: &annotations.HttpRule_Post{Post: "/v2/s"}, Body: "*"}, sv, sv))[0]
	got, err := serveBinding(t, b, http.MethodPost, "/v2/s", `"text"`)
	if err != nil || jsonOf(t, got) != `"text"` {
		t.Fatalf("body * of StringValue: request %s, err %v", jsonOf(t, got), err)
	}
}
