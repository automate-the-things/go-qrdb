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

// Package restroutemethod lets the REST server name the module method a
// registered route serves, without adding that to pkg/auth/middleware's
// public API. pkg/auth/middleware installs the function in its init;
// pkg/api/rest imports pkg/auth/middleware, so it is installed before the
// server registers a route (#2357).
package restroutemethod

import "github.com/jeremyhahn/go-qrdb/pkg/permission"

// SetFunc records on routes that the registered route (httpMethod, pattern)
// serves the full gRPC method fullMethod. policy is the permission whose
// rate-limit rule a call with no login draws on, or empty. It reports whether
// the route is registered.
type SetFunc func(routes any, httpMethod, pattern, fullMethod string, policy permission.Permission) bool

var set SetFunc

// Install installs the function Set calls. pkg/auth/middleware calls it from
// its init.
func Install(f SetFunc) { set = f }

// Set names the method a registered route serves, so admission charges that
// method's rate-limit rule. It reports false when routes holds no such route.
// With no function installed it panics: a name silently dropped would leave a
// method rule unenforced on the route.
func Set(routes any, httpMethod, pattern, fullMethod string, policy permission.Permission) bool {
	if set == nil {
		panic("restroutemethod: no function installed")
	}
	return set(routes, httpMethod, pattern, fullMethod, policy)
}
