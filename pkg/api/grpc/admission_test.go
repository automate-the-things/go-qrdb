// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package grpc

import (
	"context"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/publicverbs"
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
)

// admissionAuthorizer grants everything, so a refusal in these tests is
// never RBAC's.
type admissionAuthorizer struct{}

func (admissionAuthorizer) Authorize(context.Context, *auth.Identity, string, string) error {
	return nil
}

// admissionAudit keeps the audit events of the admission decisions.
type admissionAudit struct {
	mu     sync.Mutex
	events []audit.AuditEvent
}

func (a *admissionAudit) Emit(_ context.Context, e audit.AuditEvent) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.events = append(a.events, e)
	return nil
}

func (a *admissionAudit) Query(context.Context, audit.Filter) (*audit.Page, error) {
	return &audit.Page{}, nil
}

func (a *admissionAudit) Close() error { return nil }

// require fails unless exactly the given results were recorded, each naming
// method and the grpc transport.
func (a *admissionAudit) require(t *testing.T, method string, results ...string) {
	t.Helper()
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.events) != len(results) {
		t.Fatalf("audit events = %+v, want %d", a.events, len(results))
	}
	for i, want := range results {
		e := a.events[i]
		if e.Result != want || e.Metadata["method"] != method || e.Metadata["transport"] != "grpc" {
			t.Fatalf("event %d = {%s %v}, want %s naming %s on grpc", i, e.Result, e.Metadata, want, method)
		}
	}
}

// admissionAddr is a peer address as the listener reports it.
type admissionAddr string

func (admissionAddr) Network() string  { return "tcp" }
func (a admissionAddr) String() string { return string(a) }

// admissionStream is a ServerStream that always has a message to receive.
type admissionStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s admissionStream) Context() context.Context { return s.ctx }
func (admissionStream) RecvMsg(any) error          { return nil }

// admissionServerChains returns the server's own unary and stream chains over
// a middleware that authenticates every caller as alice, throttled by
// policies and audited to log.
func admissionServerChains(t *testing.T, log audit.Logger, policies *ratelimit.Registry, publicMethods ...string) (grpc.UnaryServerInterceptor, grpc.StreamServerInterceptor) {
	t.Helper()
	limiter := ratelimit.NewTokenBucketLimiter()
	t.Cleanup(func() { _ = limiter.Close() })
	mw := authmw.New(admissionAuthorizer{},
		authmw.WithRoleResolver(authtest.BuiltInRoles(t)),
		authmw.WithAuthenticator(authtest.NewFixedAuthenticator(&auth.Identity{Subject: "alice", TenantID: "acme"})),
		authmw.WithAuditLogger(log),
		authmw.WithRateLimiter(limiter),
		authmw.WithRateLimitPolicies(policies))
	if err := mw.RegisterPublicGRPCMethods(publicMethods); err != nil {
		t.Fatalf("RegisterPublicGRPCMethods: %v", err)
	}
	s := &Server{}
	WithAuthMiddleware(mw)(s)
	return s.admissionChains()
}

// TestModulePublicMethod_ThrottledBySource: a rule on a module's own public
// method throttles it per caller source, unary and streaming alike, and the
// refusal is audited with the method and the transport.
func TestModulePublicMethod_ThrottledBySource(t *testing.T) {
	const method = "/acme.widgets.v1.WidgetService/Ping"
	from := func(addr string) context.Context {
		return peer.NewContext(context.Background(), &peer.Peer{Addr: admissionAddr(addr)})
	}
	for _, kind := range []string{"unary", "stream"} {
		t.Run(kind, func(t *testing.T) {
			policies := ratelimit.NewRegistry()
			policies.RegisterMethod(method, ratelimit.Policy{RatePerSecond: 1.0 / 3600, Burst: 1})
			log := &admissionAudit{}
			unary, stream := admissionServerChains(t, log, policies, method)
			served := 0
			call := func(ctx context.Context) error {
				if kind == "stream" {
					return stream(nil, admissionStream{ctx: ctx}, &grpc.StreamServerInfo{FullMethod: method},
						func(any, grpc.ServerStream) error { served++; return nil })
				}
				_, err := unary(ctx, nil, &grpc.UnaryServerInfo{FullMethod: method},
					func(context.Context, any) (any, error) { served++; return nil, nil })
				return err
			}

			if err := call(from("192.0.2.7:4242")); err != nil {
				t.Fatalf("first call: %v", err)
			}
			if err := call(from("192.0.2.7:4243")); status.Code(err) != codes.ResourceExhausted {
				t.Fatalf("second call from the same source: err = %v, want ResourceExhausted", err)
			}
			if err := call(from("192.0.2.8:4242")); err != nil {
				t.Fatalf("first call from another source: %v", err)
			}
			if served != 2 {
				t.Fatalf("handler served %d calls, want 2", served)
			}
			log.require(t, method, audit.ResultDenied)
		})
	}
}

// TestStream_AdmittedOnce: a stream is charged and audited once, when it
// opens, however many messages it carries; the next stream is refused before
// its handler runs.
func TestStream_AdmittedOnce(t *testing.T) {
	const method = pb.QRDBService_Watch_FullMethodName
	perm, ok := authmw.LookupGRPCFromDescriptor(method)
	if !ok {
		t.Fatalf("no permission declared for %s", method)
	}
	log := &admissionAudit{}
	_, stream := admissionServerChains(t, log, authtest.OneToken(perm))
	opened := 0
	handler := func(_ any, ss grpc.ServerStream) error {
		opened++
		if id := auth.IdentityFromContext(ss.Context()); id == nil || id.Subject != "alice" {
			t.Fatalf("stream identity = %+v, want alice", id)
		}
		for range 3 {
			if err := ss.RecvMsg(nil); err != nil {
				return err
			}
		}
		return nil
	}
	open := func() error {
		return stream(nil, admissionStream{ctx: context.Background()}, &grpc.StreamServerInfo{FullMethod: method}, handler)
	}

	if err := open(); err != nil {
		t.Fatalf("first stream: %v", err)
	}
	log.require(t, method, audit.ResultSuccess)
	if err := open(); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("second stream: err = %v, want ResourceExhausted", err)
	}
	if opened != 1 {
		t.Fatalf("handler ran %d times, want 1", opened)
	}
	log.require(t, method, audit.ResultSuccess, audit.ResultDenied)
}

// TestUndeclaredMethod_DeniedAndAudited: an authenticated caller of a method
// that declares no permission is denied, unary and streaming alike, and the
// denial is on the audit trail.
func TestUndeclaredMethod_DeniedAndAudited(t *testing.T) {
	const method = "/acme.widgets.v1.WidgetService/Undeclared"
	log := &admissionAudit{}
	unary, stream := admissionServerChains(t, log, ratelimit.NewRegistry())
	_, err := unary(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: method},
		func(context.Context, any) (any, error) { t.Fatal("handler reached"); return nil, nil })
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("unary: err = %v, want PermissionDenied", err)
	}
	err = stream(nil, admissionStream{ctx: context.Background()}, &grpc.StreamServerInfo{FullMethod: method},
		func(any, grpc.ServerStream) error { t.Fatal("handler reached"); return nil })
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("stream: err = %v, want PermissionDenied", err)
	}
	log.require(t, method, audit.ResultDenied, audit.ResultDenied)
}

// TestPublicMethodPolicy: every built-in public verb is known under the
// policy its table row declares, an empty one included (the service throttles
// itself), and nothing else is known.
func TestPublicMethodPolicy(t *testing.T) {
	service := "/" + pb.QRDBService_ServiceDesc.ServiceName + "/"
	for _, v := range publicverbs.Verbs {
		names := publicverbs.Table[v]
		if names.GRPC == "" {
			continue
		}
		if got, ok := PublicMethodPolicy(service + names.GRPC); !ok || got != names.RateLimit {
			t.Fatalf("PublicMethodPolicy(%s) = %q, %v; want %q, true", names.GRPC, got, ok, names.RateLimit)
		}
	}
	for _, method := range []string{pb.QRDBService_Get_FullMethodName, "/acme.v1.S/Health", service, ""} {
		if got, ok := PublicMethodPolicy(method); ok {
			t.Fatalf("PublicMethodPolicy(%q) = %q, true; want unknown", method, got)
		}
	}
}
