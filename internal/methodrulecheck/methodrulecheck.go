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

// Package methodrulecheck lets the node and the MCP listener tell the auth
// middleware that they checked its method rate-limit rules, without adding
// that to pkg/auth/middleware's public API. pkg/auth/middleware installs the
// functions in its init; pkg/server and pkg/api/mcp import
// pkg/auth/middleware, so they are installed before anything is checked
// (#2636).
package methodrulecheck

import "github.com/jeremyhahn/go-qrdb/pkg/ratelimit"

var (
	markChecked func(mw any) (*ratelimit.Registry, bool)
	hold        func(mw any) (map[string]ratelimit.Policy, bool, func())
)

// SetHold installs the function behind Hold. pkg/auth/middleware calls it
// from its init.
func SetHold(f func(mw any) (rules map[string]ratelimit.Policy, limited bool, release func())) {
	hold = f
}

// Hold freezes mw's method rules (ratelimit.Registry.FreezeMethods) and pins
// them to mw in one step, so no registry installed later carries other method
// rules. It returns the rules, for the node to check, and whether mw has a
// rate limiter to enforce them; a nil or unknown mw has neither. A node that
// refuses the rules calls release, once, so that mw can be given corrected
// ones; a node that accepts them keeps the hold. With no function installed
// it panics, as MarkChecked does.
func Hold(mw any) (rules map[string]ratelimit.Policy, limited bool, release func()) {
	if hold == nil {
		panic("methodrulecheck: no holding function installed")
	}
	return hold(mw)
}

// SetMarkChecked installs the function that marks a middleware's method
// rules as checked. pkg/auth/middleware calls it from its init.
func SetMarkChecked(f func(mw any) (limits *ratelimit.Registry, limited bool)) {
	markChecked = f
}

// MarkChecked marks mw's method rules as checked by a listener and returns
// what the listener decides its verdict on: the registry mw held when it was
// marked, frozen (ratelimit.Registry.FreezeMethods), and whether mw has a
// rate limiter to enforce it. A nil or unknown mw has neither. The mark and
// the freeze are one step, so no registry installed between them escapes the
// check, and mw keeps a limiter reported here while it has a method rule. A
// middleware may be marked again, to read both afresh. With no function
// installed it panics: a mark that is silently dropped would let a checked
// middleware take rules the listener never sees.
func MarkChecked(mw any) (limits *ratelimit.Registry, limited bool) {
	if markChecked == nil {
		panic("methodrulecheck: no marking function installed")
	}
	return markChecked(mw)
}
