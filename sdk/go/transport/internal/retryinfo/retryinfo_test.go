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

package retryinfo

import (
	"testing"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

// TestDelay reads the first RetryInfo past other details, and names no delay
// for a status without one or with an invalid one.
func TestDelay(t *testing.T) {
	st, err := status.New(codes.ResourceExhausted, "m").WithDetails(
		&errdetails.ErrorInfo{Reason: "LOCKED"},
		&errdetails.RetryInfo{RetryDelay: durationpb.New(2 * time.Second)},
	)
	if err != nil {
		t.Fatal(err)
	}
	if got := Delay(st); got != 2*time.Second {
		t.Fatalf("Delay = %v, want 2s", got)
	}
	if got := Delay(status.New(codes.ResourceExhausted, "m")); got != 0 {
		t.Fatalf("no RetryInfo: Delay = %v, want 0", got)
	}
	invalid, err := status.New(codes.ResourceExhausted, "m").WithDetails(&errdetails.RetryInfo{RetryDelay: &durationpb.Duration{Seconds: 1, Nanos: -1}})
	if err != nil {
		t.Fatal(err)
	}
	if got := Delay(invalid); got != 0 {
		t.Fatalf("invalid delay: Delay = %v, want 0", got)
	}
}
