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

package quic

import (
	"context"
	"errors"
	"math"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestTransport_CredentialSetRotationPolicy_RetainVersionsRange pins that a
// retention count outside int32 is rejected before narrowing, so it never
// reaches the server as a wrapped count, while both int32 bounds are sent
// unchanged.
func TestTransport_CredentialSetRotationPolicy_RetainVersionsRange(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("credential.SetRotationPolicy", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, nil
	})

	// The rejected cases run first: LastRequest keeps the last request the
	// server saw, so a rejection must find none recorded.
	for _, tc := range []struct {
		name   string
		count  int
		reject bool
	}{
		{"below MinInt32", math.MinInt32 - 1, true},
		{"wraps to 1", -4294967295, true},
		{"above MaxInt32", math.MaxInt32 + 1, true},
		{"in range", 3, false},
		{"at MinInt32", math.MinInt32, false},
		{"at MaxInt32", math.MaxInt32, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tr.CredentialSetRotationPolicy(context.Background(), &transport.CredentialSetRotationPolicyRequest{
				Name: "db-cred", Enabled: true, Interval: "24h", RetainVersions: tc.count,
			})
			rec := srv.LastRequest("credential.SetRotationPolicy")
			if !tc.reject {
				if err != nil || rec == nil {
					t.Fatalf("err = %v, request sent = %v; want nil and a request", err, rec != nil)
				}
				var sent pb.CredentialSetRotationPolicyRequest
				if err := proto.Unmarshal(rec.Payload, &sent); err != nil {
					t.Fatalf("request payload: %v", err)
				}
				if sent.GetRetainVersions() != int32(tc.count) {
					t.Fatalf("sent retain versions = %d, want %d", sent.GetRetainVersions(), tc.count)
				}
				return
			}
			var re *transport.RetainVersionsRangeError
			if !errors.As(err, &re) || re.Count != tc.count {
				t.Fatalf("err = %v, want *RetainVersionsRangeError for %d", err, tc.count)
			}
			if rec != nil {
				t.Fatalf("a request reached the server for rejected count %d", tc.count)
			}
		})
	}
}
