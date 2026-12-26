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
	"context"
	"errors"
	"math"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestTransportCredential_SetRotationPolicy_RetainVersionsRange pins that a
// retention count outside int32 is rejected before narrowing, so it never
// reaches the server as a wrapped count, while both int32 bounds are sent
// unchanged.
func TestTransportCredential_SetRotationPolicy_RetainVersionsRange(t *testing.T) {
	calls := 0
	var got int
	svc := &fakeCredentialServicer{
		setPolicyFn: func(_ context.Context, _ string, policy credentials.RotationPolicy) error {
			calls++
			got = policy.RetainVersions
			return nil
		},
	}
	addr, stop := startCredentialServer(t, svc)
	defer stop()
	tr, cleanup := connectCredentialTransport(t, addr)
	defer cleanup()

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
			before := calls
			err := tr.CredentialSetRotationPolicy(context.Background(), &transport.CredentialSetRotationPolicyRequest{
				Name: "n", Enabled: true, Interval: "24h", RetainVersions: tc.count,
			})
			if !tc.reject {
				if err != nil || calls != before+1 || got != tc.count {
					t.Fatalf("err = %v, calls %d->%d, server saw %d; want nil and %d", err, before, calls, got, tc.count)
				}
				return
			}
			var re *transport.RetainVersionsRangeError
			if !errors.As(err, &re) || re.Count != tc.count {
				t.Fatalf("err = %v, want *RetainVersionsRangeError for %d", err, tc.count)
			}
			if calls != before {
				t.Fatalf("server called for rejected count %d", tc.count)
			}
		})
	}
}
