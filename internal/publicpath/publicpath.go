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

// Package publicpath holds the built-in pre-authentication allowlist: the
// exact request paths the REST authentication middleware exempts from
// authentication, some of them for one request method only. A handler mounted
// on an exempt path and method never sees a caller identity, so a registration
// that needs one must refuse it.
package publicpath

import (
	"net/http"
	"sort"
)

// anyMethod marks a path that is exempt whatever the request method.
const anyMethod = ""

// paths is the built-in pre-authentication allowlist: each path with the one
// method it is exempt for, or anyMethod. See the comment at its use in the REST
// authentication middleware for why each path is public.
var paths = map[string]string{
	"/v1/ca/bootstrap":         anyMethod,
	"/v1/config/initialized":   anyMethod,
	"/v1/cluster/formation":    http.MethodGet,
	"/v1/cluster/introduction": http.MethodPost,
	"/v1/cluster/keydelivery":  anyMethod,
	"/v1/cluster/nodekey":      anyMethod,
}

// Is reports whether a request with method for path is on the built-in
// pre-authentication allowlist. Only an exact match counts.
func Is(method, path string) bool {
	exempt, ok := paths[path]
	return ok && (exempt == anyMethod || exempt == method)
}

// Paths returns the paths of the built-in pre-authentication allowlist, sorted.
// It exists so a registration can refuse a route that could match one of them,
// whatever its method.
func Paths() []string {
	out := make([]string, 0, len(paths))
	for p := range paths {
		out = append(out, p)
	}
	sort.Strings(out)
	return out
}
