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

package errclass

import (
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/clientlimit"
	"github.com/jeremyhahn/go-qrdb/pkg/pin"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// wrappedError wraps an error the way a transport or service layer might.
type wrappedError struct{ err error }

func (w *wrappedError) Error() string { return "wrapped: " + w.err.Error() }
func (w *wrappedError) Unwrap() error { return w.err }

// TestRetryAfter_ReadsEveryDelayingRefusal: each refusal that names a delay
// yields it, wrapped or not.
func TestRetryAfter_ReadsEveryDelayingRefusal(t *testing.T) {
	cases := map[string]struct {
		err  error
		want time.Duration
	}{
		"sign-csr":              {&service.SignCSRThrottledError{RetryAfter: time.Second}, time.Second},
		"quorum throttle":       {&ceremony.QuorumRateLimitedError{RetryAfter: 2 * time.Second}, 2 * time.Second},
		"SO PIN lockout":        {&pin.SOPINLockedError{RetryAfter: 3 * time.Second}, 3 * time.Second},
		"wrapped":               {&wrappedError{&pin.SOPINLockedError{RetryAfter: 4 * time.Second}}, 4 * time.Second},
		"tenant SO PIN lockout": {&auth.SOPINLockedError{RetryAfter: 5 * time.Second}, 5 * time.Second},
		"auth rate limit":       {&middleware.RateLimitedError{RetryAfter: 6 * time.Second}, 6 * time.Second},
		"undone tenant id":      {&tenant.TenantUndoPendingError{TenantID: "t", RetryAfter: 7 * time.Second}, 7 * time.Second},
		"client address limit":  {&clientlimit.RateLimitedError{Client: "192.0.2.1", RetryAfter: 8 * time.Second}, 8 * time.Second},
		"deletion audit":        {&tenant.TenantDeletedAuditPendingError{TenantID: "t", RetryAfter: 9 * time.Second}, 9 * time.Second},
	}
	for name, tc := range cases {
		got, ok := RetryAfter(tc.err)
		if !ok || got != tc.want {
			t.Errorf("%s: RetryAfter = %v, %v; want %v, true", name, got, ok, tc.want)
		}
	}
}

// TestRetryAfter_OtherErrorsNameNoDelay: nil and every other error name none.
func TestRetryAfter_OtherErrorsNameNoDelay(t *testing.T) {
	for _, err := range []error{nil, errors.New("boom"), pin.ErrPINLocked, pin.ErrPINInvalid} {
		if d, ok := RetryAfter(err); ok {
			t.Errorf("RetryAfter(%v) = %v, true; want none", err, d)
		}
	}
}
