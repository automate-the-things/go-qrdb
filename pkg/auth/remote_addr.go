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

// remoteAddrContextKey is the unexported context key WithRemoteAddr and
// RemoteAddrFromContext share, following the same pattern as
// tlsStateContextKey (mtls.go).
type remoteAddrContextKey struct{}

// WithRemoteAddr returns a copy of ctx carrying addr as the caller's remote
// network address, for CallerPrincipal's anonymous fallback (go-qrdb#560
// review C). Every transport that can establish one calls this where it
// first builds the request's context, BEFORE any gate that might bypass
// authentication entirely (an awaiting-admin-credential or sealed-window
// passthrough) -- those are exactly the callers CallerPrincipal would
// otherwise classify as the single shared "" anonymous principal, letting
// one source's wrong guesses lock out every other source on the same
// listener. An empty addr is not stored: it carries no more information
// than ctx already did.
//
// A nil ctx returns context.Background() decorated with addr, rather than
// panicking the way context.WithValue(nil, ...) does: the embedded
// transport's fixed "embedded" source is injected unconditionally
// (sdk/go/transport/embedded's CeremonyInitialize/CeremonySignCSR), and a
// caller reaching those methods with a nil context -- a real call site a
// test caught -- must not turn this purely-additive instrumentation into a
// crash.
func WithRemoteAddr(ctx context.Context, addr string) context.Context {
	if addr == "" {
		return ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, remoteAddrContextKey{}, addr)
}

// RemoteAddrFromContext returns the remote address WithRemoteAddr stored in
// ctx, and whether one was present. A nil ctx is never present.
func RemoteAddrFromContext(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	addr, ok := ctx.Value(remoteAddrContextKey{}).(string)
	return addr, ok
}
