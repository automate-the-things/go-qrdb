// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
