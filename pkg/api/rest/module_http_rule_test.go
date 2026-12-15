package rest

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/go-chi/chi/v5"
	"google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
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
			}},
			{Name: proto.String("Resp"), Field: []*descriptorpb.FieldDescriptorProto{
				ruleField("widget", 1, msg, ".widget.v1.Widget", false),
				ruleField("total", 2, i32, "", false),
			}},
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

// serveBinding routes one request through a chi router carrying b and
// returns the decoded request message (as protojson) or the decode error.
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
		gotErr = b.decodeRequest(msg, func(name string) string { return chi.URLParam(req, name) }, req.URL.Query(), []byte(body))
		got = msg
	}))
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(method, target, strings.NewReader(body)))
	if !reached {
		t.Fatalf("%s %s did not reach route %s %s (status %d)", method, target, b.HTTPMethod, b.Pattern, rec.Code)
	}
	return got, gotErr
}

func jsonOf(t *testing.T, m proto.Message) string {
	t.Helper()
	out, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(m)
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
	got, err := serveBinding(t, b, http.MethodGet, "/v1/widgets/w%2F1?size=3&color=COLOR_RED&tags=a&tags=b&inner.count=4&verbose=true&data=aGk%3D", "")
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	want := `{"id":"w/1","size":"3","color":"COLOR_RED","tags":["a","b"],"inner":{"count":4},"data":"aGk=","verbose":true}`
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
	got, err := serveBinding(t, b, http.MethodPut, "/v1/widgets/fromPath", `{"id":"fromBody","size":"2"}`)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if want := `{"id":"fromPath","size":"2"}`; jsonOf(t, got) != want {
		t.Fatalf("request = %s, want %s (the path variable sets its field)", jsonOf(t, got), want)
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
	if err != nil || strings.ReplaceAll(string(out), " ", "") != `{"displayName":"Big"}` {
		t.Fatalf("response body = %s, err %v; want the widget field alone", out, err)
	}
	whole, err := mustBindings(t, ruleTestMethod(t, nil))[0].encodeResponse(resp)
	if err != nil || strings.ReplaceAll(string(whole), " ", "") != `{"widget":{"displayName":"Big"},"total":3}` {
		t.Fatalf("default response = %s, err %v; want the whole message", whole, err)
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
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := serveBinding(t, tc.b, tc.method, tc.url, tc.body)
			if !isRequestError(err) {
				t.Fatalf("err = %v (request %s), want *ModuleRESTRequestError", err, jsonOf(t, got))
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
