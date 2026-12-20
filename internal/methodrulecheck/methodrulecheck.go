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
