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
// authentication whatever the request method. A handler mounted on such a
// path never sees a caller identity, so a registration that needs one must
// refuse it.
package publicpath

import "sort"

// paths is the built-in pre-authentication allowlist. See the comment at its
// use in the REST authentication middleware for why each path is public.
var paths = map[string]struct{}{
	"/v1/ca/bootstrap":         {},
	"/v1/config/initialized":   {},
	"/v1/cluster/formation":    {},
	"/v1/cluster/introduction": {},
	"/v1/cluster/keydelivery":  {},
	"/v1/cluster/nodekey":      {},
}

// Is reports whether path is on the built-in pre-authentication allowlist.
// Only an exact match counts.
func Is(path string) bool {
	_, ok := paths[path]
	return ok
}

// Paths returns the built-in pre-authentication allowlist, sorted. It exists
// so a registration can refuse a route that could match one of them.
func Paths() []string {
	out := make([]string, 0, len(paths))
	for p := range paths {
		out = append(out, p)
	}
	sort.Strings(out)
	return out
}
