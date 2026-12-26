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

// peerTLSMiddleware carries the request's TLS connection state and v, the
// listener's chain verifier, into the request context through
// auth.WithTLSState and auth.WithPeerChainVerifier, so a handler that binds
// the caller's verified client certificate (auth.VerifiedPeerCertificate)
// resolves it on every path.
//
// It wraps the whole handler, independent of authentication, because two
// paths never reach RESTMiddleware's own binding: the boot-time sealed-window
// listener, which has no authentication, and a re-sealed node's sealed-window
// dispatch to the raw router. A share claim on either would otherwise refuse
// a certificate the client trust pool accepted without crypto/tls building a
// chain. A request with no TLS, or a nil v, leaves that part of the context
// unbound.
func peerTLSMiddleware(v auth.IssuerVerifier, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil {
			next.ServeHTTP(w, r)
			return
		}
		ctx := auth.WithPeerChainVerifier(auth.WithTLSState(r.Context(), r.TLS), v)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}
