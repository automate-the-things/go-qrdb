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

package server

import (
	"errors"
	"testing"

	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
)

var methodRulePolicy = ratelimit.Policy{RatePerSecond: 1, Burst: 1}

// startWithMethodRule starts a REST and gRPC node serving healthModule, with
// one rate-limit rule naming method, and returns the server and Start's error.
func startWithMethodRule(t *testing.T, method string) (*Server, error) {
	t.Helper()
	policies := ratelimit.NewRegistry()
	policies.RegisterMethod(method, methodRulePolicy)
	limiter := ratelimit.NewTokenBucketLimiter()
	t.Cleanup(func() { _ = limiter.Close() })
	mw := authmw.New(allowAll{}, authmw.WithRateLimiter(limiter), authmw.WithRateLimitPolicies(policies))
	srv := New(testConfig(t, true, true), newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA), WithAuthMiddleware(mw), WithModule(healthModule{}))
	err := srv.Start()
	if err == nil {
		t.Cleanup(srv.Stop)
	}
	return srv, err
}

func requireNoListener(t *testing.T, srv *Server) {
	t.Helper()
	if srv.RESTAddr() != "" || srv.GRPCAddr() != "" {
		t.Fatalf("a listener opened (REST %q, gRPC %q) before the rules were refused", srv.RESTAddr(), srv.GRPCAddr())
	}
}

// TestStart_UnknownMethodRuleRefused: a rule naming a method no module serves
// stops the node before any listener opens, and a rule naming a module's
// method starts it.
func TestStart_UnknownMethodRuleRefused(t *testing.T) {
	const unknown = "/acme.widgets.v1.WidgetService/GetWidgt"
	srv, err := startWithMethodRule(t, unknown)
	var e *ratelimit.UnknownMethodError
	if !errors.As(err, &e) || e.Method != unknown {
		t.Fatalf("Start = %T(%v), want *ratelimit.UnknownMethodError naming %s", err, err, unknown)
	}
	requireNoListener(t, srv)

	if _, err := startWithMethodRule(t, healthpb.Health_Check_FullMethodName); err != nil {
		t.Fatalf("Start with a rule on the module method %s: %v", healthpb.Health_Check_FullMethodName, err)
	}
}

// TestStart_BuiltinMethodRuleNamesPermission: a rule naming a built-in
// operation's method stops the node, and the refusal names the permission a
// rule for that operation takes.
func TestStart_BuiltinMethodRuleNamesPermission(t *testing.T) {
	want, ok := authmw.LookupGRPCFromDescriptor(pb.QRDBService_Put_FullMethodName)
	if !ok || want == "" {
		t.Fatalf("no permission declared for %s", pb.QRDBService_Put_FullMethodName)
	}
	srv, err := startWithMethodRule(t, pb.QRDBService_Put_FullMethodName)
	var e *ratelimit.BuiltinMethodRuleError
	if !errors.As(err, &e) {
		t.Fatalf("Start = %T(%v), want *ratelimit.BuiltinMethodRuleError", err, err)
	}
	if e.Method != pb.QRDBService_Put_FullMethodName || e.Permission != want {
		t.Fatalf("refusal names method %q, permission %q; want %q, %q", e.Method, e.Permission, pb.QRDBService_Put_FullMethodName, want)
	}
	requireNoListener(t, srv)
}
