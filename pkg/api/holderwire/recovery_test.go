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

package holderwire

import (
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// TestRecoveryKeysTo pins the recovery share-set shape conversion: only the
// counts cross, never a share.
func TestRecoveryKeysTo(t *testing.T) {
	resp := RecoveryKeysTo(&seal.RecoveryKeyResult{Threshold: 2, TotalShares: 3, ShareCount: 3})
	if resp.Threshold != 2 || resp.Total != 3 || resp.ShareCount != 3 {
		t.Errorf("RecoveryKeysTo = %+v", resp)
	}
}

// TestCheckRecoveryThreshold pins that a positive threshold passes and a
// zero or negative one is refused as the caller's input.
func TestCheckRecoveryThreshold(t *testing.T) {
	if err := CheckRecoveryThreshold(1); err != nil {
		t.Errorf("CheckRecoveryThreshold(1) = %v, want nil", err)
	}
	for _, n := range []int{0, -3} {
		err := CheckRecoveryThreshold(n)
		var te *ThresholdError
		if !errors.As(err, &te) || te.Threshold != n {
			t.Fatalf("CheckRecoveryThreshold(%d) = %v, want *ThresholdError", n, err)
		}
		if !strings.Contains(err.Error(), "must be positive") {
			t.Errorf("ThresholdError text = %q", err.Error())
		}
		if got := errclass.Classify(err); got != errclass.InvalidArgument {
			t.Errorf("Classify(%v) = %v, want InvalidArgument", err, got)
		}
	}
}
