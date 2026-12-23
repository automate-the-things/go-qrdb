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

import "net/http"

// maxBodyMiddleware caps every request body at limit via
// http.MaxBytesReader before next (and everything next wraps -- CORS, the
// sealed-window gate, authentication, authorization, every handler) ever
// reads a byte of it. It is installed as the OUTERMOST layer of the
// middleware chain for exactly that reason: a cap applied anywhere inside
// authentication would still let an unauthenticated peer's body be read
// (and its backing bytes allocated) up to that point.
//
// A body over limit fails the first Read past it with *http.MaxBytesError;
// net/http answers that as 413 Request Entity Too Large and closes the
// connection, so the oversized remainder is never buffered either.
func maxBodyMiddleware(limit int64, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Body != nil {
			r.Body = http.MaxBytesReader(w, r.Body, limit)
		}
		next.ServeHTTP(w, r)
	})
}
