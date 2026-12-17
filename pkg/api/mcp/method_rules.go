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
	"slices"

	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
)

// unenforcedMethodRuleError returns the refusal of a method rate-limit rule
// on mw, the middleware this listener admits through, and nil when mw
// declares none. MCP authorizes a tool call through AuthorizeMCP, which never
// charges a method rule's bucket, so a rule on it would be accepted and then
// ignored on every call. The listener checks the middleware it was actually
// given -- by the node, by WithAuthMiddleware in a WithMCPServerOptions
// option, or by an embedder starting the server on its own -- so no rule
// escapes the check. The rules are frozen as they are read
// (ratelimit.Registry.FreezeMethods), so none joins after it (#2632).
func unenforcedMethodRuleError(mw *authmw.AuthMiddleware) error {
	rules := mw.RateLimitPolicies().FreezeMethods()
	if len(rules) == 0 {
		return nil
	}
	methods := slices.Sorted(maps.Keys(rules))
	return &ratelimit.UnenforcedMethodRuleError{Method: methods[0], Transport: string(authmw.TransportMCP)}
}

// CheckMethodRules returns the refusal Start would return for a method
// rate-limit rule on the middleware a server built with opts admits
// through: the one the last WithAuthMiddleware among opts supplies, as
// NewServer applies them. The node calls it before any of its listeners
// opens, so a rule MCP would never charge is refused before REST, gRPC,
// QUIC or Unix serves a call (#2632). The rules are frozen as they are
// read, as Start freezes them.
func CheckMethodRules(opts ...ServerOption) error {
	// NewServer applies the options to a bare Server too, so applying them
	// here reads exactly the middleware the listener will admit through.
	probe := &Server{}
	for _, opt := range opts {
		opt(probe)
	}
	return unenforcedMethodRuleError(probe.authMW)
}
