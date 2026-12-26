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
	"net/http/httptest"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// A throttled ceremony-sign-csr is a PIN lockout the caller can wait out:
// 429, not the 500 an unclassified error gets.
func TestMapHTTPError_SignCSRThrottled(t *testing.T) {
	if got := mapHTTPError(&service.SignCSRThrottledError{RetryAfter: time.Second}); got != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429", got)
	}
}

// The 429 tells the caller how long to wait in the standard Retry-After
// header (RFC 9110, delay-seconds, rounded up so it is never too early),
// so a client does not have to parse the body to back off correctly.
func TestWriteErrorJSON_SignCSRThrottledSetsRetryAfter(t *testing.T) {
	for _, c := range []struct {
		wait time.Duration
		want string
	}{
		{2300 * time.Millisecond, "3"},
		{5 * time.Second, "5"},
		{10 * time.Millisecond, "1"},
	} {
		rec := httptest.NewRecorder()
		err := &service.SignCSRThrottledError{RetryAfter: c.wait}
		writeErrorJSON(rec, mapHTTPError(err), err)
		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("status = %d, want 429", rec.Code)
		}
		if got := rec.Header().Get("Retry-After"); got != c.want {
			t.Errorf("wait %v: Retry-After = %q, want %q", c.wait, got, c.want)
		}
	}
}

// A create of an undone id that a serving node has not yet released is 503
// with Retry-After (RFC 9110 §15.6.4, §10.2.3), not a throttle.
func TestWriteErrorJSON_UndoPendingIs503WithRetryAfter(t *testing.T) {
	rec := httptest.NewRecorder()
	err := &tenant.TenantUndoPendingError{TenantID: "acme", Pending: []string{"n2:7000"}, RetryAfter: tenant.UndoPendingRetryAfter}
	writeErrorJSON(rec, mapHTTPError(err), err)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
	if got := rec.Header().Get("Retry-After"); got != "5" {
		t.Fatalf("Retry-After = %q, want %q", got, "5")
	}
}

// A throttled quorum-challenge request is a 429 with the same Retry-After.
func TestWriteErrorJSON_QuorumBeginThrottledSetsRetryAfter(t *testing.T) {
	rec := httptest.NewRecorder()
	err := &ceremony.QuorumRateLimitedError{RetryAfter: 1500 * time.Millisecond}
	writeErrorJSON(rec, mapHTTPError(err), err)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429", rec.Code)
	}
	if got := rec.Header().Get("Retry-After"); got != "2" {
		t.Errorf("Retry-After = %q, want 2", got)
	}
}

// Nothing else gets a Retry-After from this path.
func TestWriteErrorJSON_NoRetryAfterForOtherErrors(t *testing.T) {
	rec := httptest.NewRecorder()
	err := &service.KeyNotFoundError{Key: "k"}
	writeErrorJSON(rec, mapHTTPError(err), err)
	if got := rec.Header().Get("Retry-After"); got != "" {
		t.Fatalf("Retry-After = %q, want none", got)
	}
}
