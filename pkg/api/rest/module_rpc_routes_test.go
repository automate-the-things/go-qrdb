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
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
	qrdbv1 "github.com/jeremyhahn/go-qrdb/sdk/go/proto/qrdb/v1"
)

var (
	rpcRouteFileOnce sync.Once
	rpcRouteService  protoreflect.ServiceDescriptor
)

// rpcRouteTestService registers, once per process, restderive.v1.Echo in
// the global protobuf registry: Get is annotated GET /v1/echo/{id}, with
// the additional binding GET /v1/echo/{id}/again, under kv:get, Put has no annotation (its default route) under admin:drain, and
// Bare has no permission option and is not public.
func rpcRouteTestService(t *testing.T) protoreflect.ServiceDescriptor {
	t.Helper()
	rpcRouteFileOnce.Do(func() {
		method := func(name string, perm permission.Permission, rule *annotations.HttpRule) *descriptorpb.MethodDescriptorProto {
			m := &descriptorpb.MethodDescriptorProto{
				Name:       proto.String(name),
				InputType:  proto.String(".restderive.v1.EchoReq"),
				OutputType: proto.String(".restderive.v1.EchoResp"),
				Options:    &descriptorpb.MethodOptions{},
			}
			if perm != "" {
				proto.SetExtension(m.Options, qrdbv1.E_Permission, string(perm))
			}
			if rule != nil {
				proto.SetExtension(m.Options, annotations.E_Http, rule)
			}
			return m
		}
		str := descriptorpb.FieldDescriptorProto_TYPE_STRING
		fdp := &descriptorpb.FileDescriptorProto{
			Name:    proto.String("restderive/v1/echo_rpc_routes_test.proto"),
			Package: proto.String("restderive.v1"),
			Syntax:  proto.String("proto3"),
			MessageType: []*descriptorpb.DescriptorProto{
				{Name: proto.String("EchoReq"), Field: []*descriptorpb.FieldDescriptorProto{ruleField("id", 1, str, "", false)}},
				{Name: proto.String("EchoResp"), Field: []*descriptorpb.FieldDescriptorProto{ruleField("id", 1, str, "", false)}},
			},
			Service: []*descriptorpb.ServiceDescriptorProto{{
				Name: proto.String("Echo"),
				Method: []*descriptorpb.MethodDescriptorProto{
					method("Get", permission.KVGet, &annotations.HttpRule{
						Pattern:            &annotations.HttpRule_Get{Get: "/v1/echo/{id}"},
						AdditionalBindings: []*annotations.HttpRule{{Pattern: &annotations.HttpRule_Get{Get: "/v1/echo/{id}/again"}}},
					}),
					method("Put", permission.AdminDrain, nil),
					method("Bare", "", nil),
				},
			}},
		}
		fd, err := protodesc.NewFile(fdp, protoregistry.GlobalFiles)
		if err != nil {
			panic(err)
		}
		if err := protoregistry.GlobalFiles.RegisterFile(fd); err != nil {
			panic(err)
		}
		rpcRouteService = fd.Services().Get(0)
	})
	return rpcRouteService
}

// grpcOnlyModule registers restderive.v1.Echo through RegisterGRPC alone:
// it has no REST code. Every method echoes the request id. Bare, which has
// no permission option, is registered only when bare is set.
type grpcOnlyModule struct {
	apimodule.BaseModule
	svc  protoreflect.ServiceDescriptor
	hits *atomic.Int32
	bare bool
}

func (grpcOnlyModule) Name() string { return "grpc-only" }

func (m grpcOnlyModule) RegisterGRPC(reg grpc.ServiceRegistrar) {
	desc := &grpc.ServiceDesc{ServiceName: string(m.svc.FullName()), HandlerType: (*any)(nil)}
	for i := 0; i < m.svc.Methods().Len(); i++ {
		md := m.svc.Methods().Get(i)
		if md.Name() == "Bare" && !m.bare {
			continue
		}
		desc.Methods = append(desc.Methods, grpc.MethodDesc{
			MethodName: string(md.Name()),
			Handler: func(_ any, _ context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
				in := dynamicpb.NewMessage(md.Input())
				if err := dec(in); err != nil {
					return nil, err
				}
				m.hits.Add(1)
				out := dynamicpb.NewMessage(md.Output())
				out.Set(md.Output().Fields().ByName("id"), in.Get(md.Input().Fields().ByName("id")))
				return out, nil
			},
		})
	}
	reg.RegisterService(desc, m)
}

func TestModuleRPCRoutes_GRPCOnlyModuleIsReachableOverRESTAndDeniedWithoutPermission(t *testing.T) {
	hits := &atomic.Int32{}
	mod := grpcOnlyModule{svc: rpcRouteTestService(t), hits: hits}
	kvGet := permission.KVGet
	authz := &permAuthorizer{granted: map[string]bool{
		permission.Resource(kvGet) + ":" + permission.Action(kvGet): true,
	}}
	srv := authedServer(t, authz, WithServiceModules([]apimodule.ServiceModule{mod}))
	serve := func(method, target, body string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		srv.server.Handler.ServeHTTP(rec, httptest.NewRequest(method, target, strings.NewReader(body)))
		return rec
	}

	// Authorized, on the annotated route, with a percent-containing id.
	rec := serve(http.MethodGet, "/v1/echo/50%25", "")
	if rec.Code != http.StatusOK || strings.TrimSpace(rec.Body.String()) != `{"id":"50%"}` {
		t.Fatalf("GET /v1/echo/50%%25 = %d %s, want 200 {\"id\":\"50%%\"}", rec.Code, rec.Body.String())
	}
	// Denied: the caller lacks admin:drain, Put's permission, on its default route.
	rec = serve(http.MethodPost, "/restderive.v1.Echo/Put", `{"id":"x"}`)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("POST /restderive.v1.Echo/Put without admin:drain = %d %s, want 403", rec.Code, rec.Body.String())
	}
	if n := hits.Load(); n != 1 {
		t.Fatalf("implementation calls = %d, want 1: the denied call must not reach it", n)
	}
	// A request that does not fit the rule is refused before the implementation.
	rec = serve(http.MethodGet, "/v1/echo/a?id=%ZZ", "")
	if rec.Code != http.StatusBadRequest || hits.Load() != 1 {
		t.Fatalf("malformed query = %d (calls %d), want 400 and no call", rec.Code, hits.Load())
	}
	// A method with no permission option and no public declaration fails
	// construction: REST cannot authorize it, and a server that started
	// without it would answer its callers 404.
	bare := grpcOnlyModule{svc: rpcRouteTestService(t), hits: &atomic.Int32{}, bare: true}
	recovered := func() (got any) {
		defer func() { got = recover() }()
		NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
			WithServiceModules([]apimodule.ServiceModule{bare}))
		return nil
	}()
	err, _ := recovered.(error)
	var derr *ModuleMethodDescriptorError
	if !errors.As(err, &derr) {
		t.Fatalf("construction with Bare panicked with %#v, want *ModuleMethodDescriptorError", recovered)
	}
	if derr.Module != "grpc-only" || derr.FullMethod != "/restderive.v1.Echo/Bare" {
		t.Fatalf("refusal = %+v, want module grpc-only method /restderive.v1.Echo/Bare", derr)
	}
}

// overrideEchoModule is grpcOnlyModule with one REST route of its own,
// GET pattern: one of Get's two bindings under another variable name.
type overrideEchoModule struct {
	grpcOnlyModule
	pattern string
}

func (m overrideEchoModule) RegisterHTTP(r *apimodule.HTTPRegistrar) {
	r.Handle(http.MethodGet, m.pattern, permission.KVGet, func(w http.ResponseWriter, req *http.Request) {
		_, _ = w.Write([]byte("own " + chi.URLParam(req, "key")))
	})
}

// optionalEchoModule is grpcOnlyModule with an own route that replaces Get's
// GET /v1/echo/{id} and takes a login without requiring one.
type optionalEchoModule struct{ grpcOnlyModule }

func (m optionalEchoModule) RegisterHTTP(r *apimodule.HTTPRegistrar) {
	r.HandleOptional(http.MethodGet, "/v1/echo/{id}", func(w http.ResponseWriter, _ *http.Request) {
		m.hits.Add(1)
		w.WriteHeader(http.StatusOK)
	})
}

// A module's own route takes precedence over the derived binding on its
// HTTP method and pattern, and over no other: Get's other binding, and its
// unrelated RPC, keep their derived routes.
func TestModuleRPCRoutes_OwnRouteOverridesOnlyItsBinding(t *testing.T) {
	for name, tc := range map[string]struct {
		own, ownPath, derivedPath, derivedPattern string
	}{
		"primary binding overridden": {
			own: "/v1/echo/{key}", ownPath: "/v1/echo/x",
			derivedPath: "/v1/echo/x/again", derivedPattern: "/v1/echo/{p0}/again",
		},
		"additional binding overridden": {
			own: "/v1/echo/{key}/again", ownPath: "/v1/echo/x/again",
			derivedPath: "/v1/echo/x", derivedPattern: "/v1/echo/{p0}",
		},
	} {
		t.Run(name, func(t *testing.T) {
			hits := &atomic.Int32{}
			mod := overrideEchoModule{grpcOnlyModule{svc: rpcRouteTestService(t), hits: hits}, tc.own}
			authz := &permAuthorizer{granted: map[string]bool{
				permission.Resource(permission.KVGet) + ":" + permission.Action(permission.KVGet):           true,
				permission.Resource(permission.AdminDrain) + ":" + permission.Action(permission.AdminDrain): true,
			}}
			srv := authedServer(t, authz, WithServiceModules([]apimodule.ServiceModule{mod}))
			serve := func(method, target, body string) *httptest.ResponseRecorder {
				rec := httptest.NewRecorder()
				srv.server.Handler.ServeHTTP(rec, httptest.NewRequest(method, target, strings.NewReader(body)))
				return rec
			}
			if rec := serve(http.MethodGet, tc.ownPath, ""); rec.Code != http.StatusOK || rec.Body.String() != "own x" || hits.Load() != 0 {
				t.Fatalf("GET %s = %d %q (calls %d), want the module's own 200 \"own x\"", tc.ownPath, rec.Code, rec.Body.String(), hits.Load())
			}
			rec := serve(http.MethodGet, tc.derivedPath, "")
			if rec.Code != http.StatusOK || strings.TrimSpace(rec.Body.String()) != `{"id":"x"}` || hits.Load() != 1 {
				t.Fatalf("GET %s = %d %s (calls %d), want Get's derived 200 {\"id\":\"x\"}", tc.derivedPath, rec.Code, rec.Body.String(), hits.Load())
			}
			rec = serve(http.MethodPost, "/restderive.v1.Echo/Put", `{"id":"p"}`)
			if rec.Code != http.StatusOK || strings.TrimSpace(rec.Body.String()) != `{"id":"p"}` || hits.Load() != 2 {
				t.Fatalf("POST /restderive.v1.Echo/Put = %d %s (calls %d), want the derived 200 {\"id\":\"p\"}", rec.Code, rec.Body.String(), hits.Load())
			}
			var getPatterns []string
			for _, d := range srv.derivedRoutes {
				if d.binding.FullMethod == "/restderive.v1.Echo/Get" {
					getPatterns = append(getPatterns, d.binding.HTTPMethod+" "+d.binding.Pattern)
				}
			}
			if len(getPatterns) != 1 || getPatterns[0] != "GET "+tc.derivedPattern {
				t.Fatalf("Get's derived routes = %v, want only GET %s beside the module's own route", getPatterns, tc.derivedPattern)
			}
		})
	}
}

// constrainedEchoModule is grpcOnlyModule with an own route that is a
// different route to chi from Get's derived GET /v1/echo/{id}: its parameter
// carries a regexp constraint.
type constrainedEchoModule struct{ grpcOnlyModule }

func (m constrainedEchoModule) RegisterHTTP(r *apimodule.HTTPRegistrar) {
	r.Handle(http.MethodGet, "/v1/echo/{id:[0-9]+}", permission.KVGet, func(w http.ResponseWriter, req *http.Request) {
		_, _ = w.Write([]byte("own " + chi.URLParam(req, "id")))
	})
}

// An own route whose parameter is constrained does not displace the
// unconstrained derived route: chi routes by the constraint, so the derived
// route still serves the IDs the own route does not match.
func TestModuleRPCRoutes_ConstrainedOwnRouteKeepsTheDerivedRoute(t *testing.T) {
	hits := &atomic.Int32{}
	srv := optionalModuleServer(t, constrainedEchoModule{grpcOnlyModule{svc: rpcRouteTestService(t), hits: hits}})
	if rec := serveAuthorized(srv, "/v1/echo/42", "Bearer good"); rec.Code != http.StatusOK || rec.Body.String() != "own 42" || hits.Load() != 0 {
		t.Fatalf("GET /v1/echo/42 = %d %q (calls %d), want the module's own 200 \"own 42\"", rec.Code, rec.Body.String(), hits.Load())
	}
	rec := serveAuthorized(srv, "/v1/echo/abc", "Bearer good")
	if rec.Code != http.StatusOK || strings.TrimSpace(rec.Body.String()) != `{"id":"abc"}` || hits.Load() != 1 {
		t.Fatalf("GET /v1/echo/abc = %d %q (calls %d), want the derived 200 {\"id\":\"abc\"}", rec.Code, rec.Body.String(), hits.Load())
	}
}

// verbSuffixOwnModule serves restoverlap.v1.VerbSuffix (GET /{id}:cancel)
// with an own route on the same route under its own parameter name.
type verbSuffixOwnModule struct{ grpcOnlyModule }

func (m verbSuffixOwnModule) RegisterHTTP(r *apimodule.HTTPRegistrar) {
	r.Handle(http.MethodGet, "/{id}:cancel", permission.KVGet, func(w http.ResponseWriter, req *http.Request) {
		_, _ = w.Write([]byte("own " + chi.URLParam(req, "id")))
	})
}

// An own route with a parameter before a verb suffix is the derived
// /{p0}:cancel route: it overrides that binding rather than colliding with it.
func TestModuleRPCRoutes_OwnVerbSuffixRouteOverridesItsBinding(t *testing.T) {
	hits := &atomic.Int32{}
	mod := verbSuffixOwnModule{grpcOnlyModule{svc: overlapService(t, "VerbSuffix"), hits: hits}}
	if got := constructPanic(t, mod); got != nil {
		t.Fatalf("construction panicked with %v, want the own route to override the derived binding", got)
	}
	srv := optionalModuleServer(t, mod)
	if rec := serveAuthorized(srv, "/x:cancel", "Bearer good"); rec.Code != http.StatusOK || rec.Body.String() != "own x" || hits.Load() != 0 {
		t.Fatalf("GET /x:cancel = %d %q (calls %d), want the module's own 200 \"own x\"", rec.Code, rec.Body.String(), hits.Load())
	}
	if len(srv.derivedRoutes) != 0 {
		t.Fatalf("derived routes = %+v, want none beside the module's own route", srv.derivedRoutes)
	}
}

// publicEchoModule is grpcOnlyModule declaring Bare, which has no permission
// option, public.
type publicEchoModule struct{ grpcOnlyModule }

func (publicEchoModule) PublicGRPCMethods() []string { return []string{"/restderive.v1.Echo/Bare"} }

func TestModuleRPCRoutes_DeclaredPublicMethodServesAnonymouslyBesideAProtectedOne(t *testing.T) {
	hits := &atomic.Int32{}
	srv := optionalModuleServer(t, publicEchoModule{grpcOnlyModule{svc: rpcRouteTestService(t), hits: hits, bare: true}})
	if _, kind, ok := srv.routePerms.Lookup(http.MethodPost, "/restderive.v1.Echo/Bare"); !ok || kind != authmw.RESTRoutePublic {
		t.Fatalf("POST /restderive.v1.Echo/Bare registry kind %v (found %v), want public", kind, ok)
	}
	rec := httptest.NewRecorder()
	srv.server.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/restderive.v1.Echo/Bare", strings.NewReader(`{"id":"anon"}`)))
	if rec.Code != http.StatusOK || strings.TrimSpace(rec.Body.String()) != `{"id":"anon"}` || hits.Load() != 1 {
		t.Fatalf("anonymous POST /restderive.v1.Echo/Bare = %d %s (calls %d), want 200 {\"id\":\"anon\"}", rec.Code, rec.Body.String(), hits.Load())
	}
	if rec := serveAuthorized(srv, "/v1/echo/x", ""); rec.Code != http.StatusUnauthorized || hits.Load() != 1 {
		t.Fatalf("anonymous GET /v1/echo/x = %d (calls %d), want 401 and no call", rec.Code, hits.Load())
	}
	if rec := serveAuthorized(srv, "/v1/echo/x", "Bearer good"); rec.Code != http.StatusOK || hits.Load() != 2 {
		t.Fatalf("authenticated GET /v1/echo/x = %d %s (calls %d), want 200", rec.Code, rec.Body.String(), hits.Load())
	}
}

// TestModuleRPCRoute_MethodRuleAnswers429WithRetryAfter: a rate-limit rule
// that names a module method holds every REST route serving that method, the
// module's own replacement for a derived one included, and no other method. A
// refused call answers 429 with Retry-After and does not reach the module
// (#2357).
func TestModuleRPCRoute_MethodRuleAnswers429WithRetryAfter(t *testing.T) {
	const get, bare = "/restderive.v1.Echo/Get", "/restderive.v1.Echo/Bare"
	type call struct{ method, path, auth, source string }
	good := func(method, path string) call { return call{method, path, "Bearer good", "192.0.2.1:1000"} }
	put := good(http.MethodPost, "/restderive.v1.Echo/Put")
	echo := grpcOnlyModule{svc: rpcRouteTestService(t), hits: &atomic.Int32{}}
	bareEcho := echo
	bareEcho.bare = true

	for name, tc := range map[string]struct {
		mod           apimodule.ServiceModule
		rule          string
		first, second call
		stillAdmitted call
	}{
		"both bindings of one method share its bucket": {
			mod: echo, rule: get,
			first: good(http.MethodGet, "/v1/echo/x"), second: good(http.MethodGet, "/v1/echo/y/again"),
			stillAdmitted: put,
		},
		"the module's own route for the method": {
			mod: overrideEchoModule{echo, "/v1/echo/{key}"}, rule: get,
			first: good(http.MethodGet, "/v1/echo/x"), second: good(http.MethodGet, "/v1/echo/x"),
			stillAdmitted: put,
		},
		"the module's own optional-login route, with and without a login": {
			mod: optionalEchoModule{echo}, rule: get,
			first:         call{http.MethodGet, "/v1/echo/x", "", "192.0.2.1:1000"},
			second:        good(http.MethodGet, "/v1/echo/x"),
			stillAdmitted: put,
		},
		"a public method by source address, not port": {
			mod: publicEchoModule{bareEcho}, rule: bare,
			first:         call{http.MethodPost, bare, "", "192.0.2.1:1000"},
			second:        call{http.MethodPost, bare, "", "192.0.2.1:2000"},
			stillAdmitted: call{http.MethodPost, bare, "", "192.0.2.2:1000"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			limiter := ratelimit.NewTokenBucketLimiter()
			t.Cleanup(func() { _ = limiter.Close() })
			policies := ratelimit.NewRegistry()
			policies.RegisterMethod(tc.rule, ratelimit.Policy{RatePerSecond: 0.01, Burst: 1})
			mw := authmw.New(allowAllAuthorizer{},
				authmw.WithRoleResolver(authtest.BuiltInRoles(t)),
				authmw.WithAuthenticator(bearerAuthenticator{}),
				authmw.WithRateLimiter(limiter),
				authmw.WithRateLimitPolicies(policies))
			srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
				WithAuthMiddleware(mw), WithServiceModules([]apimodule.ServiceModule{tc.mod}))
			serve := func(c call) *httptest.ResponseRecorder {
				body := ""
				if c.method == http.MethodPost {
					body = `{"id":"x"}`
				}
				req := httptest.NewRequest(c.method, c.path, strings.NewReader(body))
				req.RemoteAddr = c.source
				if c.auth != "" {
					req.Header.Set("Authorization", c.auth)
				}
				rec := httptest.NewRecorder()
				srv.server.Handler.ServeHTTP(rec, req)
				return rec
			}

			if rec := serve(tc.first); rec.Code != http.StatusOK {
				t.Fatalf("first call = %d %s, want 200", rec.Code, rec.Body.String())
			}
			before := echo.hits.Load()
			rec := serve(tc.second)
			if rec.Code != http.StatusTooManyRequests {
				t.Fatalf("second call = %d %s, want 429", rec.Code, rec.Body.String())
			}
			if secs, err := strconv.Atoi(rec.Header().Get("Retry-After")); err != nil || secs < 1 {
				t.Fatalf("Retry-After = %q, want at least one whole second", rec.Header().Get("Retry-After"))
			}
			if n := echo.hits.Load(); n != before {
				t.Fatalf("the throttled call reached the module (%d calls, want %d)", n, before)
			}
			if rec := serve(tc.stillAdmitted); rec.Code != http.StatusOK {
				t.Fatalf("call outside the exhausted bucket = %d %s, want 200", rec.Code, rec.Body.String())
			}
		})
	}
}

// TestModuleRPCHandler_ErrorsMapThroughTheirClass drives moduleRPCHandler
// directly: a request body over the server's bound answers 413, a request
// that does not parse answers 400, and an error the implementation returns
// answers the status of its errclass class (500 when it has none).
func TestModuleRPCHandler_ErrorsMapThroughTheirClass(t *testing.T) {
	b := moduleRESTBinding{FullMethod: "/restderive.v1.Echo/Put"}
	decoding := grpc.MethodDesc{MethodName: "Put", Handler: func(_ any, _ context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
		in := dynamicpb.NewMessage(rpcRouteTestService(t).Methods().ByName("Put").Input())
		if err := dec(in); err != nil {
			return nil, err
		}
		t.Fatal("a refused request reached the implementation")
		return nil, nil
	}}
	failing := func(err error) grpc.MethodDesc {
		return grpc.MethodDesc{MethodName: "Put", Handler: func(any, context.Context, func(any) error, grpc.UnaryServerInterceptor) (any, error) {
			return nil, err
		}}
	}

	cases := []struct {
		name string
		gm   grpc.MethodDesc
		req  func(rec *httptest.ResponseRecorder) *http.Request
		want int
	}{
		{"body over the bound", decoding, func(rec *httptest.ResponseRecorder) *http.Request {
			r := httptest.NewRequest(http.MethodPost, "/restderive.v1.Echo/Put", strings.NewReader(`{"id":"too long"}`))
			r.Body = http.MaxBytesReader(rec, r.Body, 4)
			return r
		}, http.StatusRequestEntityTooLarge},
		{"malformed query", decoding, func(*httptest.ResponseRecorder) *http.Request {
			return httptest.NewRequest(http.MethodPost, "/restderive.v1.Echo/Put?id=%ZZ", strings.NewReader(`{}`))
		}, http.StatusBadRequest},
		{"classed implementation error", failing(&ServiceNotImplementedError{}), func(*httptest.ResponseRecorder) *http.Request {
			return httptest.NewRequest(http.MethodPost, "/restderive.v1.Echo/Put", strings.NewReader(`{}`))
		}, http.StatusNotImplemented},
		{"unclassified implementation error", failing(errors.New("boom")), func(*httptest.ResponseRecorder) *http.Request {
			return httptest.NewRequest(http.MethodPost, "/restderive.v1.Echo/Put", strings.NewReader(`{}`))
		}, http.StatusInternalServerError},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			moduleRPCHandler(b, nil, tc.gm)(rec, tc.req(rec))
			if rec.Code != tc.want {
				t.Fatalf("status = %d %s, want %d", rec.Code, rec.Body.String(), tc.want)
			}
		})
	}
}

// TestModuleRPCHandler_StatusErrorsMapThroughRESTConventions: a qrdb class
// beats a gRPC status carried beside it, and a status-only error maps its
// code through the REST class table with its message, ErrorInfo and
// RetryInfo intact.
func TestModuleRPCHandler_StatusErrorsMapThroughRESTConventions(t *testing.T) {
	b := moduleRESTBinding{FullMethod: "/restderive.v1.Echo/Put"}
	answer := func(err error) *httptest.ResponseRecorder {
		gm := grpc.MethodDesc{MethodName: "Put", Handler: func(any, context.Context, func(any) error, grpc.UnaryServerInterceptor) (any, error) {
			return nil, err
		}}
		rec := httptest.NewRecorder()
		moduleRPCHandler(b, nil, gm)(rec, httptest.NewRequest(http.MethodPost, "/restderive.v1.Echo/Put", strings.NewReader(`{}`)))
		return rec
	}
	for name, tc := range map[string]struct {
		err  error
		want int
	}{
		"OutOfRange":         {status.Error(codes.OutOfRange, "past the end"), http.StatusRequestedRangeNotSatisfiable},
		"FailedPrecondition": {status.Error(codes.FailedPrecondition, "not yet"), http.StatusConflict},
		"InvalidArgument":    {status.Error(codes.InvalidArgument, "bad"), http.StatusBadRequest},
		"Unknown":            {status.Error(codes.Unknown, "what"), http.StatusInternalServerError},
		"class beats status": {fmt.Errorf("%w: %w", &ServiceNotImplementedError{}, status.Error(codes.InvalidArgument, "bad")), http.StatusNotImplemented},
	} {
		t.Run(name, func(t *testing.T) {
			if rec := answer(tc.err); rec.Code != tc.want {
				t.Fatalf("status = %d %s, want %d", rec.Code, rec.Body.String(), tc.want)
			}
		})
	}

	st, err := status.New(codes.ResourceExhausted, "slow down").WithDetails(
		&errdetails.ErrorInfo{Domain: "example.com", Reason: "QUOTA", Metadata: map[string]string{"bucket": "b1"}},
		&errdetails.RetryInfo{RetryDelay: durationpb.New(7 * time.Second)},
	)
	if err != nil {
		t.Fatalf("status details: %v", err)
	}
	rec := answer(st.Err())
	if rec.Code != http.StatusTooManyRequests || rec.Header().Get("Retry-After") != "7" {
		t.Fatalf("status = %d Retry-After %q, want 429 and 7", rec.Code, rec.Header().Get("Retry-After"))
	}
	var body errorResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode body %s: %v", rec.Body.String(), err)
	}
	if body.Error != "slow down" || body.Code != "QUOTA" || body.Metadata["bucket"] != "b1" || body.Domain != "example.com" {
		t.Fatalf("body = %+v, want the status message, reason, metadata and domain", body)
	}
}

// TestWriteModuleRPCError_QrdbErrorInfoWinsInEitherOrder: a status carrying
// both a foreign ErrorInfo and qrdb's NOT_A_REPLICA answers qrdb's refusal,
// with no domain, whichever detail comes first; with qrdb's absent the
// foreign one is the answer, under its domain (go-qrdb#2597 finding 5).
func TestWriteModuleRPCError_QrdbErrorInfoWinsInEitherOrder(t *testing.T) {
	foreign := &errdetails.ErrorInfo{Domain: "example.com", Reason: "QUOTA", Metadata: map[string]string{"bucket": "b1"}}
	qrdb := &errdetails.ErrorInfo{Domain: replicaforward.ErrorDomain, Reason: replicaforward.ReasonNotAReplica, Metadata: map[string]string{"shard": "7"}}
	answer := func(t *testing.T, details ...*errdetails.ErrorInfo) errorResponse {
		t.Helper()
		st := status.New(codes.Unavailable, "refused")
		var err error
		for _, d := range details {
			if st, err = st.WithDetails(d); err != nil {
				break
			}
		}
		if err != nil {
			t.Fatalf("status details: %v", err)
		}
		rec := httptest.NewRecorder()
		writeModuleRPCError(rec, st.Err())
		var body errorResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("decode body %s: %v", rec.Body.String(), err)
		}
		return body
	}
	for name, details := range map[string][]*errdetails.ErrorInfo{
		"foreign first": {foreign, qrdb},
		"qrdb first":    {qrdb, foreign},
	} {
		t.Run(name, func(t *testing.T) {
			body := answer(t, details...)
			if body.Code != replicaforward.ReasonNotAReplica || body.Domain != "" || body.Metadata["shard"] != "7" {
				t.Fatalf("body = %+v, want qrdb's NOT_A_REPLICA with its metadata and no domain", body)
			}
		})
	}
	t.Run("foreign alone", func(t *testing.T) {
		body := answer(t, foreign)
		if body.Code != "QUOTA" || body.Domain != "example.com" || body.Metadata["bucket"] != "b1" {
			t.Fatalf("body = %+v, want the foreign reason under its domain", body)
		}
	})
}
