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

package grpc

import (
	"errors"
	"testing"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/pin"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// retryInfo returns the RetryInfo detail err's status carries, if any.
func retryInfo(t *testing.T, err error) *errdetails.RetryInfo {
	t.Helper()
	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("not a status error: %v", err)
	}
	for _, d := range st.Details() {
		if ri, ok := d.(*errdetails.RetryInfo); ok {
			return ri
		}
	}
	return nil
}

// TestMapServiceError_CarriesRetryInfo: a refusal that says how long to wait
// -- a throttled quorum request or sign-csr, an SO PIN lockout -- reaches a
// gRPC (and Unix socket) caller with a google.rpc.RetryInfo detail carrying
// the exact delay, as REST's Retry-After carries it, beside its
// RESOURCE_EXHAUSTED code. Any other failure carries no RetryInfo.
func TestMapServiceError_CarriesRetryInfo(t *testing.T) {
	cases := map[string]struct {
		err  error
		want time.Duration
	}{
		"quorum throttle": {&ceremony.QuorumRateLimitedError{RetryAfter: 1500 * time.Millisecond}, 1500 * time.Millisecond},
		"SO PIN lockout":  {&pin.SOPINLockedError{RetryAfter: 4 * time.Second}, 4 * time.Second},
		"sign-csr":        {&service.SignCSRThrottledError{RetryAfter: 2 * time.Second}, 2 * time.Second},
	}
	for name, tc := range cases {
		err := mapServiceError(tc.err)
		if status.Code(err) != codes.ResourceExhausted {
			t.Errorf("%s: code = %v, want ResourceExhausted", name, status.Code(err))
		}
		ri := retryInfo(t, err)
		if ri == nil {
			t.Fatalf("%s: no RetryInfo detail", name)
		}
		if got := ri.GetRetryDelay().AsDuration(); got != tc.want {
			t.Errorf("%s: RetryDelay = %v, want %v", name, got, tc.want)
		}
	}
	if ri := retryInfo(t, mapServiceError(errors.New("boom"))); ri != nil {
		t.Errorf("an error naming no delay carries RetryInfo %v", ri)
	}
}

// A create of an undone id that a serving node has not yet released is
// Unavailable, not a throttle, and still says when to try again.
func TestMapServiceError_UndoPendingIsUnavailableWithRetryInfo(t *testing.T) {
	err := mapServiceError(&tenant.TenantUndoPendingError{TenantID: "acme", Pending: []string{"n2:7000"}, RetryAfter: tenant.UndoPendingRetryAfter})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("code = %v, want Unavailable", status.Code(err))
	}
	ri := retryInfo(t, err)
	if ri == nil {
		t.Fatal("no RetryInfo detail")
	}
	if got := ri.GetRetryDelay().AsDuration(); got != tenant.UndoPendingRetryAfter {
		t.Fatalf("RetryDelay = %v, want %v", got, tenant.UndoPendingRetryAfter)
	}
}
