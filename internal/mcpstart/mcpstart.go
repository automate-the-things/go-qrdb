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
