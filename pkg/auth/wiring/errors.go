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

package wiring

// MissingServiceError is returned when a caller requests enforced
// authorization or authentication (AuthMiddlewareConfig.Enabled == true, or
// a direct BuildAuthorizer call) but did not supply a required service. It
// signals a fail-loud boot abort rather than an embedder silently serving
// every request unauthenticated because a dependency was never wired.
type MissingServiceError struct {
	// Service names the missing dependency ("role" or "user").
	Service string
}

// Error returns a human-readable description of the missing service.
func (e *MissingServiceError) Error() string {
	return "auth/wiring: auth enforcement is enabled but the " + e.Service +
		" service was not supplied; refusing to serve unauthenticated"
}
