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

// Package methodrulecheck lets the node and the MCP listener tell the auth
// middleware that they checked its method rate-limit rules, without adding
// that to pkg/auth/middleware's public API. pkg/auth/middleware installs the
// functions in its init; pkg/server and pkg/api/mcp import
// pkg/auth/middleware, so they are installed before anything is checked
// (#2636).
package methodrulecheck

import "github.com/jeremyhahn/go-qrdb/pkg/ratelimit"

var (
	markChecked func(mw any) *ratelimit.Registry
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
