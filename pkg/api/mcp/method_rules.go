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

package mcp

import (
	"maps"
	"net"
	"slices"

	"google.golang.org/grpc"

	"github.com/jeremyhahn/go-qrdb/internal/builtinmethod"
	"github.com/jeremyhahn/go-qrdb/internal/mcpstart"
	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
)

// unenforcedMethodRuleError returns the refusal of a method rate-limit rule in
// limits, the registry of the middleware a listener serving modules admits
// through, and nil when it takes every rule limits declares. A tool derived
// from a module method is admitted under the method's name (AuthorizeMCP), so
// a rule naming a method the modules serve on some transport is taken
// (moduleMethods), the rule a node takes for its gRPC and Unix listeners. A
// rule on any other name is refused: no call would ever be charged to it. The
// listener checks the middleware it was actually given -- by the node, by
// WithAuthMiddleware in a WithMCPServerOptions option, or by an embedder
// starting the server on its own -- so no rule escapes the check. NewServer
// runs it as the options are applied, before any tool handler exists. The
// rules are frozen as they are read (ratelimit.Registry.FreezeMethods), so
// none joins after it (#2632).
func unenforcedMethodRuleError(limits *ratelimit.Registry, modules ...apimodule.ServiceModule) error {
	rules := limits.FreezeMethods()
	if len(rules) == 0 {
		return nil
	}
	methods := slices.Sorted(maps.Keys(rules))
	// A rule on a built-in operation is refused naming the permission or
	// service throttle that applies to it instead (plan 2357): a built-in has
	// no method rule on any transport, so the transport's own remedy -- a
	// permission rule -- would be the wrong one for a public built-in its
	// service throttles. This holds for every middleware the listener is
	// given, the node's, an option's or a standalone embedder's (#2632).
	for _, method := range methods {
		if err := builtinmethod.RuleRefusal(method); err != nil {
			return err
		}
	}
	served := moduleMethods(modules)
	for _, method := range methods {
		if _, ok := served[method]; !ok {
			return &ratelimit.UnenforcedMethodRuleError{Method: method, Transport: string(authmw.TransportMCP)}
		}
	}
	return nil
}

// moduleMethods returns the full names of the methods modules register
// through RegisterGRPC and RegisterQUIC that some transport serves, the set a
// node checks its own rules against. A streaming method, and one a module
// registers for QUIC alone, counts though it has no tool: this listener never
// charges its rule, and serves no call of it that could escape the rule. A
// stream registered for QUIC alone that QUIC does not serve is left out: no
// transport serves it.
func moduleMethods(modules []apimodule.ServiceModule) map[string]struct{} {
	served := &servedMethods{names: make(map[string]struct{})}
	for _, m := range modules {
		served.fromQUICHook = false
		m.RegisterGRPC(served)
		served.fromQUICHook = true
		m.RegisterQUIC(served)
	}
	return served.names
}

// servedMethods is a grpc.ServiceRegistrar that records the full name of every
// method and stream it is handed that some transport serves, and serves
// nothing.
type servedMethods struct {
	names map[string]struct{}
	// fromQUICHook is set while the registrar is handed to RegisterQUIC.
	fromQUICHook bool
}

// RegisterService implements grpc.ServiceRegistrar.
func (r *servedMethods) RegisterService(desc *grpc.ServiceDesc, _ any) {
	for _, m := range desc.Methods {
		r.names["/"+desc.ServiceName+"/"+m.MethodName] = struct{}{}
	}
	for _, st := range desc.Streams {
		// QUIC serves server-streaming methods only (quicapi.ProjectsStream).
		if r.fromQUICHook && (st.ClientStreams || !st.ServerStreams) {
			continue
		}
		r.names["/"+desc.ServiceName+"/"+st.StreamName] = struct{}{}
	}
}

// methodRuleVerdict is the refusal of a method rate-limit rule on the
// middleware s admits through now. NewServer's verdict, methodRuleErr, is
// returned only while s admits through the very middleware, holding the very
// rule registry, it was computed for (methodRuleMW, methodRuleLimits). A
// registry WithRateLimitPolicies applied to that middleware after NewServer is
// checked afresh: it may add a rule the cached verdict never saw, or drop the
// one it refused (#2636).
//
// A middleware WithAuthMiddleware applied to s after NewServer is refused
// whatever it carries: NewServer handed the middleware it was built with to
// the tool families that authorize a call's target themselves (tenantTools,
// userTools and the rest), so a replacement would authorize the caller
// through one middleware and the target through the other. A replacement
// carrying a method rule is refused with that rule's refusal, the more
// specific one (#2636).
func (s *Server) methodRuleVerdict() error {
	mw := s.authMW
	if mw != s.methodRuleMW {
		if err := unenforcedMethodRuleError(mw.RateLimitPolicies(), s.modules...); err != nil {
			return err
		}
		return replacedMiddlewareError{}
	}
	// The verdict is decided on this one snapshot of the registry and cached
	// against it. Every registry installed after NewServer marked the
	// middleware is frozen (authmw.WithRateLimitPolicies), so the verdict of a
	// cached registry cannot change. A registry not cached yet is judged on the
	// modules s serves, as NewServer judged the first.
	limits := mw.RateLimitPolicies()
	s.methodRuleMu.Lock()
	defer s.methodRuleMu.Unlock()
	if limits != s.methodRuleLimits {
		s.methodRuleLimits = limits
		s.methodRuleErr = unenforcedMethodRuleError(limits, s.modules...)
	}
	return s.methodRuleErr
}

// methodRuleRefusal refuses a method rate-limit rule on the middleware s
// admits through (methodRuleVerdict) and, on that refusal, releases the
// listener s was handed, so s starts nothing. Start runs it before it binds;
// the node runs it, through internal/mcpstart, on the server it built, before
// any of its listeners opens (#2632).
func (s *Server) methodRuleRefusal() error {
	if err := s.methodRuleVerdict(); err != nil {
		s.closePrebound()
		return err
	}
	return nil
}

// notAServerError is the refusal internal/mcpstart reports when the node
// hands it a value that is not a *Server, so a wiring mistake stops the node
// rather than skipping the check.
type notAServerError struct{}

func (notAServerError) Error() string {
	return "mcp: the method-rule check was given a value that is not an MCP server"
}

// replacedMiddlewareError is the refusal of a server whose auth middleware
// was replaced, by WithAuthMiddleware, after NewServer built it
// (methodRuleVerdict).
type replacedMiddlewareError struct{}

func (replacedMiddlewareError) Error() string {
	return "mcp: the auth middleware was replaced after NewServer built the server; build a new server with it"
}

func init() {
	mcpstart.SetMethodRuleRefusal(func(srv any) error {
		s, ok := srv.(*Server)
		if !ok || s == nil {
			return notAServerError{}
		}
		return s.methodRuleRefusal()
	})
	mcpstart.SetPreboundListener(func(srv any) net.Listener {
		if s, ok := srv.(*Server); ok && s != nil {
			return s.preboundListener
		}
		return nil
	})
}
