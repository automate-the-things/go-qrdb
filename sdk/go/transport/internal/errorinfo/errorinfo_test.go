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

package errorinfo

import (
	"testing"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func withDetails(t *testing.T, details ...*errdetails.ErrorInfo) *status.Status {
	t.Helper()
	st := status.New(codes.Unavailable, "refused")
	if len(details) == 0 {
		return st
	}
	// A RetryInfo ahead of the ErrorInfo proves Refusal skips detail types it
	// does not read rather than stopping at the first.
	withRetry, err := st.WithDetails(&errdetails.RetryInfo{RetryDelay: durationpb.New(time.Second)})
	if err != nil {
		t.Fatalf("WithDetails(RetryInfo): %v", err)
	}
	for _, d := range details {
		if withRetry, err = withRetry.WithDetails(d); err != nil {
			t.Fatalf("WithDetails(ErrorInfo): %v", err)
		}
	}
	return withRetry
}

func TestRefusal_ReturnsTheDomainsReasonAndMetadata(t *testing.T) {
	st := withDetails(t,
		&errdetails.ErrorInfo{Domain: "other.v1", Reason: "OTHER"},
		&errdetails.ErrorInfo{
			Domain:   "qrdb.v1",
			Reason:   "LEADER_TRANSFER_TIMEOUT",
			Metadata: map[string]string{"shard_id": "7"},
		},
	)

	reason, md := Refusal(st, "qrdb.v1")
	if reason != "LEADER_TRANSFER_TIMEOUT" {
		t.Fatalf("reason = %q, want LEADER_TRANSFER_TIMEOUT", reason)
	}
	if md["shard_id"] != "7" {
		t.Fatalf("metadata = %v, want shard_id=7", md)
	}
}

func TestRefusal_EmptyWithoutAMatchingDetail(t *testing.T) {
	for name, st := range map[string]*status.Status{
		"no details":   withDetails(t),
		"other domain": withDetails(t, &errdetails.ErrorInfo{Domain: "other.v1", Reason: "OTHER"}),
	} {
		t.Run(name, func(t *testing.T) {
			reason, md := Refusal(st, "qrdb.v1")
			if reason != "" || md != nil {
				t.Fatalf("Refusal = (%q, %v), want empty", reason, md)
			}
		})
	}
}

// TestRefusalDomain_MatchesServer pins the domain the gRPC and Unix
// transports pass to Refusal to the one the server sends its refusals in.
func TestRefusalDomain_MatchesServer(t *testing.T) {
	if transport.RefusalDomain != replicaforward.ErrorDomain {
		t.Fatalf("transport.RefusalDomain = %q, server sends %q", transport.RefusalDomain, replicaforward.ErrorDomain)
	}
}
