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

package auth

import "context"

// httpAuthorizationKey carries the raw HTTP Authorization header value
// through the request context.
type httpAuthorizationKey struct{}

// WithHTTPAuthorization stores the raw HTTP Authorization header value
// (e.g. "Bearer eyJ...") in the context so credential-bearing
// Authenticators supplied by an embedder — an OAuth 2.1 bearer-token
// validator, for instance — can read it without a dependency on net/http.
// qrdb itself ships NO token-validating authenticator: this carrier plus
// the Authenticator interface is the extension seam; the implementation is
// the embedder's (see pkg/auth/wiring.AuthMiddlewareConfig.
// ExtraAuthenticators). REST and MCP fill it from the Authorization header,
// gRPC and Unix from the "authorization" metadata. An empty value is not
// stored.
func WithHTTPAuthorization(ctx context.Context, headerValue string) context.Context {
	if headerValue == "" {
		return ctx
	}
	return context.WithValue(ctx, httpAuthorizationKey{}, headerValue)
}

// HTTPAuthorizationFromContext retrieves the raw HTTP Authorization header
// value stored by WithHTTPAuthorization, or "" when none is present.
func HTTPAuthorizationFromContext(ctx context.Context) string {
	v, _ := ctx.Value(httpAuthorizationKey{}).(string) //nolint:errcheck // comma-ok on a value only WithHTTPAuthorization stores
	return v
}
