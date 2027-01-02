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

package clientlimit

import (
	"context"
	"errors"
	"net/http"
	"strconv"

	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
)

// HTTP wraps next so every request is admitted before next runs. A refused
// request gets 429 Too Many Requests with a Retry-After header in whole
// seconds (RFC 9110 §10.2.3, RFC 6585 §4) and the refusal as the JSON body
// every other qrdb HTTP error carries. On a nil Limiter HTTP returns next
// unchanged.
func (l *Limiter) HTTP(next http.Handler) http.Handler {
	if l == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := l.AdmitRemoteAddr(r.RemoteAddr, r.Header.Values); err != nil {
			WriteHTTPError(w, err)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// admittedKey is the context key under which HTTPOnce records the Limiter
// that charged a request.
type admittedKey struct{}

// HTTPOnce wraps next as HTTP does and records, in the context of the
// request next receives, that l has charged it. A layer below next that
// shares l -- the gRPC interceptors behind the gRPC-Web translator -- then
// sees Admitted and does not charge the request a second time. On a nil
// Limiter HTTPOnce returns next unchanged.
func (l *Limiter) HTTPOnce(next http.Handler) http.Handler {
	if l == nil {
		return next
	}
	return l.HTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), admittedKey{}, l)))
	}))
}

// Admitted reports whether l itself already charged the request ctx
// belongs to, through HTTPOnce. A mark left by another Limiter does not
// count, so a layer never skips a charge its own Limiter has not made.
func (l *Limiter) Admitted(ctx context.Context) bool {
	if l == nil {
		return false
	}
	charged, _ := ctx.Value(admittedKey{}).(*Limiter)
	return charged == l
}

// WriteHTTPError writes err, a refusal from Admit, as the 429 response HTTP
// writes. An error that is not a *RateLimitedError is written as 429 without
// a Retry-After header.
func WriteHTTPError(w http.ResponseWriter, err error) {
	var rl *RateLimitedError
	if errors.As(err, &rl) {
		w.Header().Set("Retry-After", strconv.FormatInt(authmw.RetryAfterSeconds(rl.RetryAfter), 10))
	}
	authmw.WriteJSONError(w, http.StatusTooManyRequests, err.Error())
}
