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
	"errors"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/jeremyhahn/go-qrdb/pkg/api/publicverbs"
	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	qrdbv1 "github.com/jeremyhahn/go-qrdb/sdk/go/proto/qrdb/v1"
)

var (
	overlapFileOnce sync.Once
	overlapServices protoreflect.ServiceDescriptors
)

// overlapRules are the google.api.http rules of the restoverlap.v1 services,
// one service (and one method, Call, under kv:get) per rule.
var overlapRules = map[string]*annotations.HttpRule{
	// A different verb at a pre-authentication path.
	"ExemptPath": {Pattern: &annotations.HttpRule_Delete{Delete: "/v1/ca/bootstrap"}},
	// A template over the disabled public invitation-redemption route.
	"DisabledPublic": {Pattern: &annotations.HttpRule_Post{Post: "/{id}/redeem"}},
	// A template over a sealed-window allowlist entry.
	"SealedWindow": {Pattern: &annotations.HttpRule_Post{Post: "/v1/barrier/officers/{id}/claim/{name}"}},
	// A template over the cluster key-transport prefix allowlist entry.
	"ClusterPrefix": {Pattern: &annotations.HttpRule_Get{Get: "/v1/cluster/{id}/{name}"}},
	// The exact verb and pattern of a built-in route.
	"SameRoute": {Pattern: &annotations.HttpRule_Get{Get: "/v1/tenants/list"}},
	// A literal verb suffix keeps it apart from every one-segment built-in.
	"VerbSuffix": {Pattern: &annotations.HttpRule_Get{Get: "/{id}:cancel"}},
	// No built-in, exempt or allowlisted path matches it.
	"Free": {Pattern: &annotations.HttpRule_Get{Get: "/v1/overlapfree/{id}"}},
}

// overlapService registers, once per process, restoverlap.v1 in the global
// protobuf registry and returns the named service.
func overlapService(t *testing.T, name string) protoreflect.ServiceDescriptor {
	t.Helper()
	overlapFileOnce.Do(func() {
		str := descriptorpb.FieldDescriptorProto_TYPE_STRING
		fdp := &descriptorpb.FileDescriptorProto{
			Name:    proto.String("restoverlap/v1/overlap_test.proto"),
			Package: proto.String("restoverlap.v1"),
			Syntax:  proto.String("proto3"),
			MessageType: []*descriptorpb.DescriptorProto{
				{Name: proto.String("Req"), Field: []*descriptorpb.FieldDescriptorProto{
					ruleField("id", 1, str, "", false), ruleField("name", 2, str, "", false),
				}},
				{Name: proto.String("Resp"), Field: []*descriptorpb.FieldDescriptorProto{ruleField("id", 1, str, "", false)}},
			},
		}
		for svc, rule := range overlapRules {
			m := &descriptorpb.MethodDescriptorProto{
				Name:       proto.String("Call"),
				InputType:  proto.String(".restoverlap.v1.Req"),
				OutputType: proto.String(".restoverlap.v1.Resp"),
				Options:    &descriptorpb.MethodOptions{},
			}
			proto.SetExtension(m.Options, qrdbv1.E_Permission, string(permission.KVGet))
			proto.SetExtension(m.Options, annotations.E_Http, rule)
			fdp.Service = append(fdp.Service, &descriptorpb.ServiceDescriptorProto{
				Name: proto.String(svc), Method: []*descriptorpb.MethodDescriptorProto{m},
			})
		}
		fd, err := protodesc.NewFile(fdp, protoregistry.GlobalFiles)
		if err != nil {
			panic(err)
		}
		if err := protoregistry.GlobalFiles.RegisterFile(fd); err != nil {
			panic(err)
		}
		overlapServices = fd.Services()
	})
	svc := overlapServices.ByName(protoreflect.Name(name))
	if svc == nil {
		t.Fatalf("no restoverlap.v1 service %s", name)
	}
	return svc
}

// overlapConstructionError builds a server mounting the named service's
// gRPC-only module and returns the *ModuleHTTPRuleError construction fails
// with.
func overlapConstructionError(t *testing.T, name string) *ModuleHTTPRuleError {
	t.Helper()
	mod := grpcOnlyModule{svc: overlapService(t, name), hits: &atomic.Int32{}}
	recovered := func() (got any) {
		defer func() { got = recover() }()
		NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
			WithServiceModules([]apimodule.ServiceModule{mod}))
		return nil
	}()
	err, _ := recovered.(error)
	var rule *ModuleHTTPRuleError
	if !errors.As(err, &rule) {
		t.Fatalf("construction with %s panicked with %#v, want *ModuleHTTPRuleError", name, recovered)
	}
	if want := "/restoverlap.v1." + name + "/Call"; rule.FullMethod != want {
		t.Fatalf("refused method %q, want %q", rule.FullMethod, want)
	}
	return rule
}

func TestDerivedRouteOverlap_ExemptPathOnAnotherVerbIsRefused(t *testing.T) {
	rule := overlapConstructionError(t, "ExemptPath")
	if !strings.Contains(rule.Reason, "the pre-authentication path /v1/ca/bootstrap") {
		t.Fatalf("reason = %q, want it to name the pre-authentication path", rule.Reason)
	}
}

func TestDerivedRouteOverlap_ExactBuiltInRouteIsARuleError(t *testing.T) {
	rule := overlapConstructionError(t, "SameRoute")
	if rule.Template != "/v1/tenants/list" {
		t.Fatalf("template = %q, want /v1/tenants/list", rule.Template)
	}
	if !strings.Contains(rule.Reason, "GET /v1/tenants/list is exactly a route of built-in") {
		t.Fatalf("reason = %q, want it to name the built-in it collides with", rule.Reason)
	}
}

func TestDerivedRouteOverlap_DisabledBuiltInPublicRouteIsRefused(t *testing.T) {
	method, path := publicverbs.RESTRoute(publicverbs.VerbInvitationRedeem)
	// Precondition: without an invitation service the redemption route is
	// recorded in the permission matcher but not served.
	plain := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")
	if _, served := plain.routes[path]; served {
		t.Fatalf("%s %s is served without an invitation service; the test needs it disabled", method, path)
	}
	rule := overlapConstructionError(t, "DisabledPublic")
	if !strings.Contains(rule.Reason, "the built-in route "+method+" "+path) {
		t.Fatalf("reason = %q, want it to name the built-in route %s %s", rule.Reason, method, path)
	}
}

func TestDerivedRouteOverlap_GateAllowlistedPathIsRefused(t *testing.T) {
	for name, want := range map[string]string{
		"SealedWindow":  "allowlist entry \"POST /v1/barrier/officers/{username}/claim/",
		"ClusterPrefix": "allowlist entry \"/v1/cluster/\"",
	} {
		t.Run(name, func(t *testing.T) {
			rule := overlapConstructionError(t, name)
			if !strings.Contains(rule.Reason, want) {
				t.Fatalf("reason = %q, want it to contain %q", rule.Reason, want)
			}
		})
	}
}

func TestDerivedRouteOverlap_NonOverlappingRouteServesAuthenticatedOnly(t *testing.T) {
	srv := optionalModuleServer(t, grpcOnlyModule{svc: overlapService(t, "Free"), hits: &atomic.Int32{}})
	if rec := serveAuthorized(srv, "/v1/overlapfree/x", ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("anonymous GET /v1/overlapfree/x = %d %s, want 401", rec.Code, rec.Body.String())
	}
	rec := serveAuthorized(srv, "/v1/overlapfree/x", "Bearer good")
	if rec.Code != http.StatusOK || strings.TrimSpace(rec.Body.String()) != `{"id":"x"}` {
		t.Fatalf("authenticated GET /v1/overlapfree/x = %d %s, want 200 {\"id\":\"x\"}", rec.Code, rec.Body.String())
	}
}

func TestDerivedRouteOverlap_LiteralVerbSuffixIsDisjoint(t *testing.T) {
	srv := optionalModuleServer(t, grpcOnlyModule{svc: overlapService(t, "VerbSuffix"), hits: &atomic.Int32{}})
	rec := serveAuthorized(srv, "/x:cancel", "Bearer good")
	if rec.Code != http.StatusOK || strings.TrimSpace(rec.Body.String()) != `{"id":"x"}` {
		t.Fatalf("GET /x:cancel = %d %s, want 200 {\"id\":\"x\"}", rec.Code, rec.Body.String())
	}
	if rec := serveAuthorized(srv, "/health", ""); rec.Code != http.StatusOK {
		t.Fatalf("GET /health = %d %s, want the built-in's 200", rec.Code, rec.Body.String())
	}
}

func TestRoutePatternsOverlap(t *testing.T) {
	for _, c := range []struct {
		a, b string
		want bool
	}{
		{"/v1/{p0}/x", "/v1/invitations/x", true},
		// A "{" with no closing "}" after it is a literal segment, not a variable.
		{"/v1/{a", "/v1/b", false},
		{"/v1/{a", "/v1/{a", true},
		{"/v1/{p0}/x", "/v1/b/{c}", true},
		{"/v1/{p0}/x", "/v1/b/y", false},
		{"/v1/a", "/v1/a", true},
		{"/v1/a", "/v1/a/b", false},
		{"/v1/a/{p0}", "/v1/a", false},
		{"/v1/cluster/{p0}/{p1}", "/v1/cluster/*", true},
		{"/v1/cluster", "/v1/cluster/*", true},
		{"/v1/clusters/{p0}", "/v1/cluster/*", false},
		{"/assets/x", "/assets/*", true},
		{"/{p0}:cancel", "/health", false},
		{"/{p0}:cancel", "/x:cancel", true},
		{"/{p0}:cancel", "/:cancel", true},
		{"/{p0}:cancel", "/{p1}", true},
		{"/{p0}:cancel", "/{p1}:run", false},
		{"/{p0}:cancel", "/{p1}cancel", true},
		{"/v{p0}", "/health", false},
		{"/v{p0}", "/v1", true},
		{"/v{p0}", "/w{p1}", false},
		{"/v{p0}", "/{p1}:cancel", true},
		{"/kv/{:[a-z/]+}/x", "/kv/{}/x", true},
		{"/kv/{:[a-z/]+}/x", "/kv/{}/y", false},
		{"/a.v1.S/M", "/v1/ca/bootstrap", false},
	} {
		if got := routePatternsOverlap(c.a, c.b); got != c.want {
			t.Errorf("routePatternsOverlap(%q, %q) = %v, want %v", c.a, c.b, got, c.want)
		}
		if got := routePatternsOverlap(c.b, c.a); got != c.want {
			t.Errorf("routePatternsOverlap(%q, %q) = %v, want %v", c.b, c.a, got, c.want)
		}
	}
	if got := allowlistEntryPattern("POST /v1/cluster/"); got != "/v1/cluster/*" {
		t.Errorf("allowlistEntryPattern = %q, want /v1/cluster/*", got)
	}
}
