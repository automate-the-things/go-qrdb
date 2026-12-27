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
