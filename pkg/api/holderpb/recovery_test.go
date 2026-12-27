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

package holderpb

import (
	"math"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// TestRecoveryKeysToPB pins the recovery share-set shape conversion.
func TestRecoveryKeysToPB(t *testing.T) {
	resp := RecoveryKeysToPB(&seal.RecoveryKeyResult{Threshold: 2, TotalShares: 3, ShareCount: 3})
	if resp.GetThreshold() != 2 || resp.GetTotal() != 3 || resp.GetShareCount() != 3 {
		t.Errorf("RecoveryKeysToPB = %+v", resp)
	}
}

// TestShareClaimToPB pins that the claimed share's index and envelope cross
// to the holder's own response.
func TestShareClaimToPB(t *testing.T) {
	resp := ShareClaimToPB(&ceremony.ShareClaimResult{ShareIndex: 4, Envelope: []byte("env")})
	if resp.GetShareIndex() != 4 || string(resp.GetEnvelope()) != "env" {
		t.Errorf("ShareClaimToPB = %+v", resp)
	}
}

// TestWireCount pins that a count outside the int32 wire range, or not
// positive, crosses as zero rather than wrapping.
func TestWireCount(t *testing.T) {
	cases := map[int]int32{1: 1, math.MaxInt32: math.MaxInt32, 0: 0, -1: 0}
	big := int64(math.MaxInt32) + 1
	cases[int(big)] = 0
	for in, want := range cases {
		if got := wireCount(in); got != want {
			t.Errorf("wireCount(%d) = %d, want %d", in, got, want)
		}
	}
}

// TestRecoveryThreshold pins the protobuf threshold check: positive passes,
// zero and negative are refused as InvalidArgument.
func TestRecoveryThreshold(t *testing.T) {
	if n, err := RecoveryThreshold(2); err != nil || n != 2 {
		t.Errorf("RecoveryThreshold(2) = (%d, %v), want (2, nil)", n, err)
	}
	for _, in := range []int32{0, -1} {
		n, err := RecoveryThreshold(in)
		if err == nil || n != 0 {
			t.Fatalf("RecoveryThreshold(%d) = (%d, %v), want a refusal", in, n, err)
		}
		if got := errclass.Classify(err); got != errclass.InvalidArgument {
			t.Errorf("Classify(%v) = %v, want InvalidArgument", err, got)
		}
	}
}
