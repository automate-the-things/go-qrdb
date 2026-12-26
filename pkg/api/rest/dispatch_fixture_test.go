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

// dispatch is a test fixture: it serves a request through the chi router,
// the full route table WITHOUT the authn/authz middleware chain, so a
// handler test reaches its handler without credentials. The server itself
// serves through the middleware chain; tests of that chain go through it.
func (s *Server) dispatch(w http.ResponseWriter, r *http.Request) {
	s.router.ServeHTTP(w, r)
}
