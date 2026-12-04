// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package rest

import (
	"context"
	"net/http"
	"time"
)

// requestStartKey keys the request's arrival time in its context.
type requestStartKey struct{}

// requestStartMiddleware records when the request reached the server, ahead
// of every other layer (authentication included), so a handler bounded below
// the server's WriteTimeout counts from the moment that timeout started and
// not from when the handler itself began. now is the clock (time.Now outside
// tests).
func requestStartMiddleware(now func() time.Time, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), requestStartKey{}, now())))
	})
}

// requestBoundContext bounds r's work to bound past its arrival, as recorded
// by requestStartMiddleware (now when the request did not pass through it),
// keeping any earlier deadline the caller already set.
func requestBoundContext(r *http.Request, bound time.Duration) (context.Context, context.CancelFunc) {
	start, ok := r.Context().Value(requestStartKey{}).(time.Time)
	if !ok {
		start = time.Now()
	}
	return context.WithDeadline(r.Context(), start.Add(bound))
}
