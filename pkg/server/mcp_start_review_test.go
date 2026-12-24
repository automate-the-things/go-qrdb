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
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	mcpapi "github.com/jeremyhahn/go-qrdb/pkg/api/mcp"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
	"github.com/jeremyhahn/go-qrdb/pkg/tlsconfig"
)

// startRecovering runs srv.Start and turns a panic into an error, so a test
// reports it instead of dying.
func startRecovering(srv *Server) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("Start panicked: %v", r)
		}
	}()
	return srv.Start()
}

// TestStart_RetryAfterMethodRuleRefusalRefusesClosedMCPOptionListener: an
// MCP-only server whose WithMCPServerOptions option hands the MCP server a
// listener and, on the first Start, middleware with a method rule. The
// refusal closes that listener. The retried Start, whose option now supplies
// middleware without the rule and the same listener, refuses with
// *PreboundSocketError rather than report success on the closed socket, which
// MCPAddr would then advertise (#2640 review).
func TestStart_RetryAfterMethodRuleRefusalRefusesClosedMCPOptionListener(t *testing.T) {
	policies := ratelimit.NewRegistry()
	policies.RegisterMethod(healthpb.Health_Check_FullMethodName, methodRulePolicy)
	limiter := ratelimit.NewTokenBucketLimiter()
	t.Cleanup(func() { _ = limiter.Close() })
	ruled := authmw.New(allowAll{}, authmw.WithRateLimiter(limiter), authmw.WithRateLimitPolicies(policies))
	corrected := authmw.New(allowAll{})

	mcpLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = mcpLn.Close() })
	builds := 0
	middleware := mcpapi.ServerOption(func(m *mcpapi.Server) {
		builds++
		mw := corrected
		if builds == 1 {
			mw = ruled
		}
		mcpapi.WithAuthMiddleware(mw)(m)
	})

	srv := New(testConfigFull(t, protocolFlags{mcp: true}, ""), newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA),
		WithAuthMiddleware(authmw.New(allowAll{})),
		WithModule(healthModule{}),
		WithMCPServerOptions(mcpapi.WithListener(mcpLn), middleware))

	var refusal *ratelimit.UnenforcedMethodRuleError
	if err := srv.Start(); !errors.As(err, &refusal) {
		srv.Stop()
		t.Fatalf("first Start = %T(%v), want *ratelimit.UnenforcedMethodRuleError", err, err)
	}
	err = srv.Start()
	if err == nil {
		addr := srv.MCPAddr()
		stopWithin(t, srv, 30*time.Second)
		t.Fatalf("retried Start on the MCP listener the refusal closed = nil (MCPAddr %q), want *PreboundSocketError", addr)
	}
	var e *PreboundSocketError
	if !errors.As(err, &e) || e.Protocol != "mcp" {
		t.Fatalf("retried Start = %T(%v), want *PreboundSocketError for mcp", err, err)
	}
	if builds != 2 {
		t.Fatalf("the MCP option was applied %d times, want twice: the retry never built its MCP server", builds)
	}
	if addr := srv.MCPAddr(); addr != "" {
		t.Fatalf("MCPAddr after the refused retry = %q, want \"\"", addr)
	}
}

// sliceListener is a net.Listener of a value type that is not comparable: it
// holds a slice, so == between two of them panics.
type sliceListener struct {
	net.Listener
	tags []string
}

// funcListener is a value wrapper around a net.Listener holding a non-nil
// callback: reflect.DeepEqual tells two copies of it apart, as it reports
// two non-nil funcs unequal even when they are the same func.
type funcListener struct {
	net.Listener
	onAccept func()
}

// opaqueListener is a value-type net.Listener that holds no listener and no
// pointer, so the socket it stands for cannot be established.
type opaqueListener struct{ ports []int }

func (opaqueListener) Accept() (net.Conn, error) { return nil, net.ErrClosed }
func (opaqueListener) Close() error              { return nil }
func (opaqueListener) Addr() net.Addr            { return &net.TCPAddr{} }

// TestStart_RetryRefusesClosedValueWrapperMCPListener: an MCP-only server
// handed, through WithMCPServerOptions, a listener whose dynamic type is a
// value wrapper around a socket -- one holding a slice (not comparable) and
// one holding a callback (which reflect.DeepEqual never finds equal to
// itself). A Start whose module fails closes it in its rollback; the retried
// Start on the same wrapper refuses with *PreboundSocketError, and does not
// panic comparing it with the listener recorded as closed (#2640 review).
func TestStart_RetryRefusesClosedValueWrapperMCPListener(t *testing.T) {
	for _, tc := range []struct {
		name string
		wrap func(net.Listener) net.Listener
	}{
		{"slice", func(ln net.Listener) net.Listener { return sliceListener{Listener: ln, tags: []string{"embedder"}} }},
		{"callback", func(ln net.Listener) net.Listener { return funcListener{Listener: ln, onAccept: func() {}} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inner, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("listen: %v", err)
			}
			t.Cleanup(func() { _ = inner.Close() })
			ln := tc.wrap(inner)
			errModule := errors.New("module start failed")
			calls := 0
			mod := &startHookModule{start: func() error {
				calls++
				if calls == 1 {
					return errModule
				}
				return nil
			}}
			srv := New(testConfigFull(t, protocolFlags{mcp: true}, ""), newMockKVService(), &mockAdminService{},
				WithCeremonyCA(testServerCA), WithModule(mod),
				WithMCPServerOptions(mcpapi.WithListener(ln)))

			if err := srv.Start(); !errors.Is(err, errModule) {
				srv.Stop()
				t.Fatalf("first Start = %v, want the module's start error", err)
			}
			err = startRecovering(srv)
			if err == nil {
				stopWithin(t, srv, 30*time.Second)
				t.Fatal("retried Start on the closed listener = nil, want *PreboundSocketError")
			}
			var e *PreboundSocketError
			if !errors.As(err, &e) || e.Protocol != "mcp" {
				t.Fatalf("retried Start = %T(%v), want *PreboundSocketError for mcp", err, err)
			}
			if calls != 1 {
				t.Fatalf("the module started %d times, want once", calls)
			}
		})
	}
}

// TestSameListener: listeners are told apart without == and without
// reflect.DeepEqual, by the socket they wrap: a value wrapper matches every
// copy of itself and the listener it wraps, and nothing around another
// socket; a listener whose socket cannot be established is the same as no
// other listener, not even one of its type (#2640 review).
func TestSameListener(t *testing.T) {
	a, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = a.Close() })
	b, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	wa := sliceListener{Listener: a, tags: []string{"x"}}
	wb := sliceListener{Listener: b, tags: []string{"x"}}
	fa := funcListener{Listener: a, onAccept: func() {}}
	fb := funcListener{Listener: b, onAccept: func() {}}
	for _, tc := range []struct {
		name string
		x, y net.Listener
		want bool
	}{
		{"same pointer", a, a, true},
		{"different pointers", a, b, false},
		{"same value wrapper", wa, wa, true},
		{"value wrappers on two sockets", wa, wb, false},
		{"wrapper and the socket it wraps", wa, a, true},
		{"same callback wrapper", fa, fa, true},
		{"callback wrappers on two sockets", fa, fb, false},
		{"pointer wrapper and its socket", &funcListener{Listener: a}, a, true},
		{"opaque listeners of one type", opaqueListener{ports: []int{1}}, opaqueListener{ports: []int{2}}, false},
		{"one opaque listener", opaqueListener{ports: []int{1}}, opaqueListener{ports: []int{1}}, false},
		{"opaque listener and a socket", opaqueListener{}, a, false},
		{"nil", nil, a, false},
	} {
		if got := sameListener(tc.x, tc.y); got != tc.want {
			t.Errorf("%s: sameListener = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestStart_RetryAfterMCPStartFailureRefusesClosedMCPOptionListener: an
// MCP-only server whose WithMCPServerOptions option hands the MCP server a
// listener and, on the first Start, a WithTLS config with a weak MinVersion.
// The MCP server's Start refuses it and closes that listener. The retried
// Start, whose option now supplies no weak TLS and the same listener,
// refuses with *PreboundSocketError rather than report success on the closed
// socket, which MCPAddr would then advertise (#2640 review).
func TestStart_RetryAfterMCPStartFailureRefusesClosedMCPOptionListener(t *testing.T) {
	mcpLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = mcpLn.Close() })
	builds := 0
	weakFirst := mcpapi.ServerOption(func(m *mcpapi.Server) {
		builds++
		if builds == 1 {
			mcpapi.WithTLS(&tls.Config{MinVersion: tls.VersionTLS12})(m)
		}
	})
	srv := New(testConfigFull(t, protocolFlags{mcp: true}, ""), newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA),
		WithMCPServerOptions(mcpapi.WithListener(mcpLn), weakFirst))

	var weak *tlsconfig.NotBuiltError
	if err := srv.Start(); !errors.As(err, &weak) {
		srv.Stop()
		t.Fatalf("first Start = %T(%v), want *tlsconfig.NotBuiltError", err, err)
	}
	err = srv.Start()
	if err == nil {
		addr := srv.MCPAddr()
		stopWithin(t, srv, 30*time.Second)
		t.Fatalf("retried Start on the MCP listener the failed Start closed = nil (MCPAddr %q), want *PreboundSocketError", addr)
	}
	var e *PreboundSocketError
	if !errors.As(err, &e) || e.Protocol != "mcp" {
		t.Fatalf("retried Start = %T(%v), want *PreboundSocketError for mcp", err, err)
	}
	if builds != 2 {
		t.Fatalf("the MCP option was applied %d times, want twice: the retry never built its MCP server", builds)
	}
	if addr := srv.MCPAddr(); addr != "" {
		t.Fatalf("MCPAddr after the refused retry = %q, want \"\"", addr)
	}
}

// TestStart_MCPOptionMiddlewareBuiltinMethodRuleNamesItsThrottle: a method
// rule on /qrdb.v1.QRDBService/RedeemInvitation in middleware a
// WithMCPServerOptions option gives the MCP listener is refused as a rule on
// a built-in, saying its service throttles it, not with the transport error
// whose remedy, a permission rule, does not exist for invitation redemption
// (plan 2357, #2640 review).
func TestStart_MCPOptionMiddlewareBuiltinMethodRuleNamesItsThrottle(t *testing.T) {
	policies := ratelimit.NewRegistry()
	policies.RegisterMethod(pb.QRDBService_RedeemInvitation_FullMethodName, methodRulePolicy)
	limiter := ratelimit.NewTokenBucketLimiter()
	t.Cleanup(func() { _ = limiter.Close() })
	mcpMW := authmw.New(allowAll{}, authmw.WithRateLimiter(limiter), authmw.WithRateLimitPolicies(policies))

	srv := New(testConfigFull(t, protocolFlags{mcp: true}, ""), newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA),
		WithAuthMiddleware(authmw.New(allowAll{})),
		WithMCPServerOptions(mcpapi.WithAuthMiddleware(mcpMW)))
	err := srv.Start()
	if err == nil {
		srv.Stop()
	}
	var e *ratelimit.BuiltinMethodRuleError
	if !errors.As(err, &e) || e.Method != pb.QRDBService_RedeemInvitation_FullMethodName || !e.ServiceThrottled || e.Permission != "" {
		t.Fatalf("Start = %T(%+v), want *ratelimit.BuiltinMethodRuleError for %s saying its service throttles it", err, err, pb.QRDBService_RedeemInvitation_FullMethodName)
	}
}
