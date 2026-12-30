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

package rest

import (
	"net/http"

	"github.com/jeremyhahn/go-qrdb/internal/requestpath"
)

// canonicalPathMiddleware makes every layer of the REST stack route and
// authorize on ONE path: the decoded r.URL.Path.
//
// Before it, they did not agree. The authorization registry, the sealed-window
// allowlist, the SO gate and every handler resolve r.URL.Path, which Go has
// already percent-decoded; chi v5 routes on r.URL.RawPath whenever the request
// carried an escape that decoding changes (%2F above all). One request could
// therefore be AUTHORIZED as one route and SERVED by another:
//
//   - DELETE /v1/databases/prod%2Fx was authorized as /v1/databases/prod/x (no
//     such route: passed through as outside the API surface) and routed by chi
//     to DELETE /v1/databases/{name}, whose handler read "prod" from the
//     decoded path and dropped it -- under a deny-all authorizer;
//   - a module route could be authorized under a weak permission and served by
//     a stronger one's handler;
//   - a HandlePublic route's decoded path could open a protected handler with
//     no authentication at all.
//
// Clearing RawPath makes chi route on the decoded path too, so the route that
// is authorized is the route that is served. It is safe for every handler:
// each already reads r.URL.Path, and a wildcard route (/kv/*) matches the
// decoded key exactly as before. A name that itself contains "/" was never
// addressable through a single-segment route -- the handlers split the decoded
// path -- and now simply routes as the path it decodes to.
//
// The path as sent stays in the request context (internal/requestpath) for the
// DPoP target URI, which the client signed with its escapes. No routing or
// authorization reads it.
//
// The request is copied, not mutated: middleware must not change the caller's
// *http.Request.
func canonicalPathMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawPath != "" {
			u := *r.URL
			u.RawPath = ""
			r2 := r.WithContext(requestpath.WithSent(r))
			r2.URL = &u
			r = r2
		}
		next.ServeHTTP(w, r)
	})
}
