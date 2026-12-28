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

// Package requestpath carries the path a client sent through the layers that
// rewrite an HTTP request's path: the REST server decodes it, the gRPC-Web
// handler strips its prefix. Routing and authorization use the rewritten
// path. This one is only for the DPoP target URI, which the client signed as
// it sent it.
//
// The path travels in the request context alone. Only the server's own HTTP
// handlers record it, so no header or gRPC metadata can set it.
package requestpath

import (
	"context"
	"net/http"
)

type sentKey struct{}

// WithSent returns r's context holding r's escaped path as the path the
// client sent. A handler calls it before it rewrites r's path. The outermost
// handler sees the path first, so a path already recorded is kept.
func WithSent(r *http.Request) context.Context {
	ctx := r.Context()
	if _, ok := Sent(ctx); ok {
		return ctx
	}
	return context.WithValue(ctx, sentKey{}, r.URL.EscapedPath())
}

// Sent returns the path WithSent recorded. The bool is false when no handler
// rewrote the request's path.
func Sent(ctx context.Context) (string, bool) {
	path, ok := ctx.Value(sentKey{}).(string)
	return path, ok
}
