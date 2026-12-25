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

// Package mcpstart carries the MCP listener's start-time method-rule refusal
// from pkg/api/mcp to the node (pkg/server) without making it part of
// pkg/api/mcp's public API. The node builds its MCP server before any of its
// listeners opens and runs the refusal on that server, so a method rule MCP
// would never charge stops the node before REST, gRPC, QUIC or Unix serves a
// call (#2632). pkg/api/mcp registers the refusal when it is initialised.
package mcpstart

import "net"

// methodRuleRefusal is the refusal pkg/api/mcp registered.
var methodRuleRefusal func(srv any) error

// SetMethodRuleRefusal registers the refusal; pkg/api/mcp calls it once, from
// its init.
func SetMethodRuleRefusal(refusal func(srv any) error) {
	methodRuleRefusal = refusal
}

// MethodRuleRefusal runs the refusal on srv, an *mcp.Server the node built
// and has not started: it returns the error Start would return for a method
// rule on the middleware srv admits through, and on that refusal releases
// the listener srv was handed, so srv starts nothing. It freezes the method
// rules as Start does.
func MethodRuleRefusal(srv any) error {
	if methodRuleRefusal == nil {
		return nil
	}
	return methodRuleRefusal(srv)
}

// preboundListener is the accessor pkg/api/mcp registered.
var preboundListener func(srv any) net.Listener

// SetPreboundListener registers the accessor; pkg/api/mcp calls it once,
// from its init.
func SetPreboundListener(accessor func(srv any) net.Listener) {
	preboundListener = accessor
}

// PreboundListener returns the listener srv, an *mcp.Server, was handed
// through mcp.WithListener, or nil when it was handed none. The server owns
// that listener from its Start on and closes it in Stop, so the node refuses
// a later Start that would hand it the same closed listener (#2632).
func PreboundListener(srv any) net.Listener {
	if preboundListener == nil {
		return nil
	}
	return preboundListener(srv)
}
