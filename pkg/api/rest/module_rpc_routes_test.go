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

package rest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"google.golang.org/genproto/googleapis/api/annotations"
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
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	qrdbv1 "github.com/jeremyhahn/go-qrdb/sdk/go/proto/qrdb/v1"
)

// The test services live in one file descriptor registered in the global
// registry, as generated code registers its own at init:
// restderive.v1.WidgetService (Get: kv:get, no google.api.http rule; Lookup:
// kv:get, GET /v1/restderive/widgets/{key}; Watch streams), PublicService
// (Ping, no option, declared public by the module) and BareService (Get,
// no option, not public).
const (
	deriveWidgetGet    = "/restderive.v1.WidgetService/Get"
	deriveWidgetLookup = "/restderive.v1.WidgetService/Lookup"
	deriveWidgetWatch  = "/restderive.v1.WidgetService/Watch"
	derivePublicPing   = "/restderive.v1.PublicService/Ping"
	deriveLookupPath   = "/v1/restderive/widgets/"
)

var restDeriveFile = registerRESTDeriveFile()

func registerRESTDeriveFile() protoreflect.FileDescriptor {
	str := descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()
	i64 := descriptorpb.FieldDescriptorProto_TYPE_INT64.Enum()
	opt := descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum()
	permitted := func(rule *annotations.HttpRule) *descriptorpb.MethodOptions {
		o := &descriptorpb.MethodOptions{}
		proto.SetExtension(o, qrdbv1.E_Permission, string(permission.KVGet))
		if rule != nil {
			proto.SetExtension(o, annotations.E_Http, rule)
		}
		return o
	}
	method := func(name string, opts *descriptorpb.MethodOptions, streaming bool) *descriptorpb.MethodDescriptorProto {
		return &descriptorpb.MethodDescriptorProto{
			Name: proto.String(name), InputType: proto.String(".restderive.v1.GetRequest"),
			OutputType: proto.String(".restderive.v1.GetResponse"), Options: opts,
			ServerStreaming: proto.Bool(streaming),
		}
	}
	lookup := &annotations.HttpRule{Pattern: &annotations.HttpRule_Get{Get: deriveLookupPath + "{key}"}}
	fdp := &descriptorpb.FileDescriptorProto{
		Name:       proto.String("qrdb/restderive/v1/widget.proto"),
		Package:    proto.String("restderive.v1"),
		Syntax:     proto.String("proto3"),
		Dependency: []string{qrdbv1.File_qrdb_v1_permission_proto.Path(), annotations.File_google_api_annotations_proto.Path()},
		MessageType: []*descriptorpb.DescriptorProto{
			{Name: proto.String("GetRequest"), Field: []*descriptorpb.FieldDescriptorProto{
				{Name: proto.String("key"), JsonName: proto.String("key"), Number: proto.Int32(1), Label: opt, Type: str},
				{Name: proto.String("revision"), JsonName: proto.String("revision"), Number: proto.Int32(2), Label: opt, Type: i64},
			}},
			{Name: proto.String("GetResponse"), Field: []*descriptorpb.FieldDescriptorProto{
				{Name: proto.String("value"), JsonName: proto.String("value"), Number: proto.Int32(1), Label: opt, Type: str},
			}},
		},
		Service: []*descriptorpb.ServiceDescriptorProto{
			{Name: proto.String("WidgetService"), Method: []*descriptorpb.MethodDescriptorProto{
				method("Get", permitted(nil), false),
				method("Lookup", permitted(lookup), false),
				method("Watch", permitted(nil), true),
			}},
			{Name: proto.String("PublicService"), Method: []*descriptorpb.MethodDescriptorProto{method("Ping", nil, false)}},
			{Name: proto.String("BareService"), Method: []*descriptorpb.MethodDescriptorProto{method("Get", nil, false)}},
		},
	}
	fd, err := protodesc.NewFile(fdp, protoregistry.GlobalFiles)
	if err != nil {
		panic(err)
	}
	if err := protoregistry.GlobalFiles.RegisterFile(fd); err != nil {
		panic(err)
	}
	return fd
}

// deriveModule implements only RegisterGRPC (and, when hand is set, one
// RegisterHTTP route): its REST surface is derived from its descriptors.
type deriveModule struct {
	apimodule.BaseModule
	descs  []*grpc.ServiceDesc
	public []string
	hand   func(r *apimodule.HTTPRegistrar)
	calls  *atomic.Int32
}

func (m *deriveModule) Name() string { return "derive" }

func (m *deriveModule) RegisterGRPC(reg grpc.ServiceRegistrar) {
	for _, d := range m.descs {
		reg.RegisterService(d, m)
	}
}

func (m *deriveModule) RegisterHTTP(r *apimodule.HTTPRegistrar) {
	if m.hand != nil {
		m.hand(r)
	}
}

func (m *deriveModule) PublicGRPCMethods() []string { return m.public }

// deriveGetHandler is the generated-handler shape of a unary method: it
// allocates the request, decodes into it and answers "<key>@<revision>",
// or NotFound for the key "missing". It counts the calls that got past
// decoding on the module.
func deriveGetHandler(srv any, _ context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
	msgs := restDeriveFile.Messages()
	in := dynamicpb.NewMessage(msgs.ByName("GetRequest"))
	if err := dec(in); err != nil {
		return nil, err
	}
	srv.(*deriveModule).calls.Add(1)
	key := in.Get(in.Descriptor().Fields().ByName("key")).String()
	switch key {
	case "missing":
		return nil, status.Error(codes.NotFound, "no such widget")
	case "forbidden":
		return nil, status.Error(codes.PermissionDenied, "widget is sealed")
	case "busy":
		return nil, status.Error(codes.Unavailable, "widget store is down")
	case "bad":
		return nil, status.Error(codes.InvalidArgument, "widget key is malformed")
	}
	rev := in.Get(in.Descriptor().Fields().ByName("revision")).Int()
	out := dynamicpb.NewMessage(msgs.ByName("GetResponse"))
	out.Set(out.Descriptor().Fields().ByName("value"), protoreflect.ValueOfString(key+"@"+strconv.FormatInt(rev, 10)))
	return out, nil
}

func deriveServiceDesc(service string, streams []string, methods ...string) *grpc.ServiceDesc {
	d := &grpc.ServiceDesc{ServiceName: service, HandlerType: (*any)(nil)}
	for _, m := range methods {
		d.Methods = append(d.Methods, grpc.MethodDesc{MethodName: m, Handler: deriveGetHandler})
	}
	for _, st := range streams {
		d.Streams = append(d.Streams, grpc.StreamDesc{StreamName: st, ServerStreams: true,
			Handler: func(any, grpc.ServerStream) error { return nil }})
	}
	return d
}

func newDeriveModule() *deriveModule {
	return &deriveModule{
		descs: []*grpc.ServiceDesc{
			deriveServiceDesc("restderive.v1.WidgetService", []string{"Watch"}, "Get", "Lookup"),
			deriveServiceDesc("restderive.v1.PublicService", nil, "Ping"),
		},
		public: []string{derivePublicPing},
		calls:  &atomic.Int32{},
	}
}

func kvGetAuthorizer() *permAuthorizer {
	return &permAuthorizer{granted: map[string]bool{
		permission.Resource(permission.KVGet) + ":" + permission.Action(permission.KVGet): true,
	}}
}

func serveDerive(srv *Server, method, target, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	var req *http.Request
	if body == "" {
		req = httptest.NewRequest(method, target, nil)
	} else {
		req = httptest.NewRequest(method, target, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
	}
	srv.server.Handler.ServeHTTP(rec, req)
	return rec
}

func deriveValue(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	var got struct {
		Value string `json:"value"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode response %q: %v", rec.Body.String(), err)
	}
	return got.Value
}

// TestModuleRPCRoute_MethodWithNoRESTCodeIsReachable is the row's
// acceptance, first half: a method the module wrote no REST code for
// answers on its default route and on its google.api.http route, with the
// request transcoded from the JSON body, the path and the query.
func TestModuleRPCRoute_MethodWithNoRESTCodeIsReachable(t *testing.T) {
	mod := newDeriveModule()
	srv := authedServer(t, kvGetAuthorizer(), WithServiceModules([]apimodule.ServiceModule{mod}))

	rec := serveDerive(srv, http.MethodPost, deriveWidgetGet, `{"key":"a","revision":"3"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST %s = %d %s, want 200", deriveWidgetGet, rec.Code, rec.Body)
	}
	if got := deriveValue(t, rec); got != "a@3" {
		t.Fatalf("POST %s value = %q, want a@3", deriveWidgetGet, got)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", ct)
	}

	rec = serveDerive(srv, http.MethodGet, deriveLookupPath+"b?revision=4", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET %sb = %d %s, want 200", deriveLookupPath, rec.Code, rec.Body)
	}
	if got := deriveValue(t, rec); got != "b@4" {
		t.Fatalf("GET %sb value = %q, want b@4", deriveLookupPath, got)
	}
	if n := mod.calls.Load(); n != 2 {
		t.Fatalf("handler ran %d times, want 2", n)
	}
	perm, _, ok := srv.routePerms.Lookup(http.MethodPost, deriveWidgetGet)
	if !ok || perm != permission.KVGet {
		t.Fatalf("registered permission of %s = %q (%v), want %q from its proto option", deriveWidgetGet, perm, ok, permission.KVGet)
	}
}

// TestModuleRPCRoute_CallerWithoutPermissionIsDenied is the acceptance's
// second half: the same routes refuse a caller without the method's
// permission, and the method never runs.
func TestModuleRPCRoute_CallerWithoutPermissionIsDenied(t *testing.T) {
	mod := newDeriveModule()
	authz := &permAuthorizer{}
	srv := authedServer(t, authz, WithServiceModules([]apimodule.ServiceModule{mod}))

	for _, tc := range []struct{ method, target, body string }{
		{http.MethodPost, deriveWidgetGet, `{"key":"a"}`},
		{http.MethodGet, deriveLookupPath + "a", ""},
	} {
		rec := serveDerive(srv, tc.method, tc.target, tc.body)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("%s %s without kv:get = %d %s, want 403", tc.method, tc.target, rec.Code, rec.Body)
		}
	}
	if n := mod.calls.Load(); n != 0 {
		t.Fatalf("a caller without kv:get ran the method %d time(s)", n)
	}
	authz.mu.Lock()
	asked := append([]string(nil), authz.asked...)
	authz.mu.Unlock()
	want := permission.Resource(permission.KVGet) + ":" + permission.Action(permission.KVGet)
	if len(asked) == 0 || asked[0] != want {
		t.Fatalf("authorizer was asked %v, want %s", asked, want)
	}
}

// TestModuleRPCRoute_PublicMethodNeedsNoPermission: a method the module
// declares public answers a caller holding no permission.
func TestModuleRPCRoute_PublicMethodNeedsNoPermission(t *testing.T) {
	mod := newDeriveModule()
	srv := authedServer(t, &permAuthorizer{}, WithServiceModules([]apimodule.ServiceModule{mod}))

	rec := serveDerive(srv, http.MethodPost, derivePublicPing, `{"key":"p"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST %s = %d %s, want 200", derivePublicPing, rec.Code, rec.Body)
	}
	if got := deriveValue(t, rec); got != "p@0" {
		t.Fatalf("POST %s value = %q, want p@0", derivePublicPing, got)
	}
}

// TestModuleRPCRoute_RefusalsAndErrors: a request that does not fit its
// rule is a 400 before the method runs; a gRPC status the method returns
// answers the HTTP status of its class.
func TestModuleRPCRoute_RefusalsAndErrors(t *testing.T) {
	mod := newDeriveModule()
	srv := authedServer(t, kvGetAuthorizer(), WithServiceModules([]apimodule.ServiceModule{mod}))

	for _, tc := range []struct{ name, method, target, body string }{
		{"malformed body", http.MethodPost, deriveWidgetGet, `{"key":`},
		{"unknown body field", http.MethodPost, deriveWidgetGet, `{"nope":1}`},
		{"unparsable query", http.MethodGet, deriveLookupPath + "a?revision=x", ""},
		{"unknown query parameter", http.MethodGet, deriveLookupPath + "a?nope=1", ""},
		{"body on a GET rule", http.MethodGet, deriveLookupPath + "a", `{"key":"b"}`},
	} {
		rec := serveDerive(srv, tc.method, tc.target, tc.body)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("%s: %s %s = %d %s, want 400", tc.name, tc.method, tc.target, rec.Code, rec.Body)
		}
	}
	if n := mod.calls.Load(); n != 0 {
		t.Fatalf("a request that does not fit its rule ran the method %d time(s)", n)
	}

	rec := serveDerive(srv, http.MethodPost, deriveWidgetGet, `{"key":"missing"}`)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("NotFound from the method = %d %s, want 404", rec.Code, rec.Body)
	}
	if !strings.Contains(rec.Body.String(), "no such widget") {
		t.Fatalf("NotFound body %q does not carry the status message", rec.Body)
	}
}

// TestModuleRPCRoute_ServiceErrorClassDecidesStatus proves the derived
// route answers a method's refusal with the HTTP status of its error class
// (mapHTTPError), not a fixed status.
func TestModuleRPCRoute_ServiceErrorClassDecidesStatus(t *testing.T) {
	mod := newDeriveModule()
	srv := authedServer(t, kvGetAuthorizer(), WithServiceModules([]apimodule.ServiceModule{mod}))

	for _, tc := range []struct {
		key  string
		want int
	}{
		{"missing", http.StatusNotFound},
		{"forbidden", http.StatusForbidden},
		{"busy", http.StatusServiceUnavailable},
		{"bad", http.StatusBadRequest},
	} {
		rec := serveDerive(srv, http.MethodPost, deriveWidgetGet, `{"key":"`+tc.key+`"}`)
		if rec.Code != tc.want {
			t.Fatalf("method refusal for key %q = %d %s, want %d", tc.key, rec.Code, rec.Body, tc.want)
		}
	}
}

// TestModuleRPCRoute_StreamingMethodHasNoRoute: a streaming method is not
// served on REST.
func TestModuleRPCRoute_StreamingMethodHasNoRoute(t *testing.T) {
	srv := authedServer(t, kvGetAuthorizer(), WithServiceModules([]apimodule.ServiceModule{newDeriveModule()}))
	if _, _, ok := srv.routePerms.Lookup(http.MethodPost, deriveWidgetWatch); ok {
		t.Fatalf("streaming method %s has a REST route", deriveWidgetWatch)
	}
}

// TestModuleRPCRoute_HandRouteStaysTheModules: a route the module wrote by
// hand on a method's derived pattern is the module's REST code for it and
// is served instead of the derived one.
func TestModuleRPCRoute_HandRouteStaysTheModules(t *testing.T) {
	mod := newDeriveModule()
	mod.hand = func(r *apimodule.HTTPRegistrar) {
		r.Handle(http.MethodGet, deriveLookupPath+"{id}", permission.KVGet, func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"value":"hand"}`))
		})
	}
	srv := authedServer(t, kvGetAuthorizer(), WithServiceModules([]apimodule.ServiceModule{mod}))
	rec := serveDerive(srv, http.MethodGet, deriveLookupPath+"a", "")
	if rec.Code != http.StatusOK || deriveValue(t, rec) != "hand" {
		t.Fatalf("GET %sa = %d %s, want the hand-written route", deriveLookupPath, rec.Code, rec.Body)
	}
}

// TestModuleRPCRoute_UnderivableMethodFailsConstruction: a method with no
// permission option that is not declared public, or whose descriptor is not
// registered, fails NewServer: no derived route is ever served without a
// permission.
func TestModuleRPCRoute_UnderivableMethodFailsConstruction(t *testing.T) {
	for _, tc := range []struct{ name, service, method string }{
		{"no permission option", "restderive.v1.BareService", "Get"},
		{"descriptor not registered", "restderive.v1.GhostService", "Get"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mod := &deriveModule{descs: []*grpc.ServiceDesc{deriveServiceDesc(tc.service, nil, tc.method)}, calls: &atomic.Int32{}}
			err := func() (err error) {
				defer func() {
					if r := recover(); r != nil {
						err, _ = r.(error)
						if err == nil {
							t.Fatalf("NewServer panicked with %v, want an error", r)
						}
					}
				}()
				authedServer(t, kvGetAuthorizer(), WithServiceModules([]apimodule.ServiceModule{mod}))
				return nil
			}()
			var de *ModuleMethodDescriptorError
			if !errors.As(err, &de) {
				t.Fatalf("NewServer error = %v, want *ModuleMethodDescriptorError", err)
			}
			if de.FullMethod != "/"+tc.service+"/"+tc.method || de.Module != "derive" {
				t.Fatalf("error names %s of %q, want /%s/%s of \"derive\"", de.FullMethod, de.Module, tc.service, tc.method)
			}
		})
	}
}
