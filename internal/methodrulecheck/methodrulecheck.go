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

// Package methodrulecheck lets the MCP listener mark the auth middleware
// whose method rate-limit rules it checked, without adding that mark to
// pkg/auth/middleware's public API. pkg/auth/middleware installs the marking
// function in its init; pkg/api/mcp imports pkg/auth/middleware, so the
// function is installed before the listener marks anything (#2636).
package methodrulecheck

import "github.com/jeremyhahn/go-qrdb/pkg/ratelimit"

var markChecked func(mw any) *ratelimit.Registry

// SetMarkChecked installs the function that marks a middleware's method
// rules as checked. pkg/auth/middleware calls it from its init.
func SetMarkChecked(f func(mw any) *ratelimit.Registry) {
	markChecked = f
}

// MarkChecked marks mw's method rules as checked by a listener and returns
// the registry mw held when it was marked, frozen
// (ratelimit.Registry.FreezeMethods), or nil for a nil or unknown mw: the
// registry the listener decides its verdict on. The mark and the freeze are
// one step, so no registry installed between them escapes the check. With no
// function installed it panics: a mark that is silently dropped would let a
// checked middleware take rules the listener never sees.
func MarkChecked(mw any) *ratelimit.Registry {
	if markChecked == nil {
		panic("methodrulecheck: no marking function installed")
	}
	return markChecked(mw)
}
