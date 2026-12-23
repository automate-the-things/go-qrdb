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

	"github.com/jeremyhahn/go-qrdb/pkg/api/sealedwindow"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
)

// awaitingAdminCredentialProbe is the abstraction the gate needs to know
// whether the node is currently "awaiting admin credential" (go-qrdb#548
// review item 3): auth.mtls_binding_policy is "required" and the bootstrap
// admin holds no live certificate binding. Defined as an interface, exactly
// like sealedWindowProbe, so tests can substitute a deterministic fake.
type awaitingAdminCredentialProbe interface {
	AwaitingAdminCredential() bool
}

// AwaitingAdminCredentialAllowlist is the set of REST entries that remain
// reachable while the node is awaiting admin credential. Derived from the
// canonical transport-neutral verb table so it cannot drift from the other
// transports.
var AwaitingAdminCredentialAllowlist = sealedwindow.RESTAwaitingAdminCredential()

// awaitingAdminCredentialResponseBody is the JSON envelope returned for a
// request outside AwaitingAdminCredentialAllowlist while the node is in that
// state.
const awaitingAdminCredentialResponseBody = `{"error":"` + sealedwindow.AwaitingAdminCredentialClosedMessage + `","code":"AWAITING_ADMIN_CREDENTIAL"}`

// AwaitingAdminCredentialMiddleware returns a middleware that, while probe
// reports awaiting, serves ONLY AwaitingAdminCredentialAllowlist, routed
// directly to raw -- bypassing every other middleware in the chain,
// including authMW, since there is no bound identity to authenticate as --
// and refuses everything else with *middleware.AwaitingAdminCredentialError
// (503). Once probe reports false, every request reaches authenticated (the
// server's normal, fully wired chain) unchanged. A nil probe is always
// false: the gate is then a pure passthrough to authenticated.
func AwaitingAdminCredentialMiddleware(probe awaitingAdminCredentialProbe, raw http.Handler) func(authenticated http.Handler) http.Handler {
	return func(authenticated http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if probe == nil || !probe.AwaitingAdminCredential() {
				authenticated.ServeHTTP(w, r)
				return
			}
			if !requestInAllowlist(r, AwaitingAdminCredentialAllowlist) {
				writeAwaitingAdminCredentialRefusal(w)
				return
			}
			raw.ServeHTTP(w, r)
		})
	}
}

// writeAwaitingAdminCredentialRefusal writes the 503 JSON envelope for a
// request the awaiting-admin-credential gate refused.
func writeAwaitingAdminCredentialRefusal(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Retry-After", "5")
	w.WriteHeader(authmw.HTTPStatus(&authmw.AwaitingAdminCredentialError{}, http.StatusServiceUnavailable))
	_, _ = w.Write([]byte(awaitingAdminCredentialResponseBody))
}
