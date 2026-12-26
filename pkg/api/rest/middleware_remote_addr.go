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

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

// remoteAddrMiddleware carries the caller's remote address into the request
// context through auth.WithRemoteAddr, the per-source fallback
// auth.CallerPrincipal uses for an SO PIN check made by a caller neither
// authenticated nor presenting a TLS-verified certificate (go-qrdb#560
// review C).
//
// It is the OUTERMOST wrapper of all -- outside even
// AwaitingAdminCredentialMiddleware's bypass to the raw router -- because
// that bypass exists precisely for the caller this fix targets: a reissue
// request reaching ceremony-initialize while the node is "awaiting admin
// credential" has no bound identity to authenticate as and skips authMW
// (and therefore RESTMiddleware's own TLS-state injection) entirely. Without
// this wrapper such a request would reach auth.CallerPrincipal with no
// remote address in context at all, falling back to "" and sharing the one
// anonymous lockout bucket with every other unauthenticated source on this
// listener -- the exact bucket-sharing go-qrdb#560 review C fixes.
func remoteAddrMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := auth.WithRemoteAddr(r.Context(), r.RemoteAddr)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}
