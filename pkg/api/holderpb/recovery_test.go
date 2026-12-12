// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
