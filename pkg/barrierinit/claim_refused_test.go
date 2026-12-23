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

package barrierinit_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestClaimErrors_ClaimRefused: the refusals Book.Claim decides before
// anything is written, or loses to a stored statement, are definitive for
// the tenant service; a store failure, whose write may still commit, is not.
func TestClaimErrors_ClaimRefused(t *testing.T) {
	for name, tc := range map[string]struct {
		err  error
		want bool
	}{
		"statement":   {&barrierinit.InitStatementError{Reason: barrierinit.ReasonMismatch}, true},
		"claimed":     {&barrierinit.BarrierAlreadyInitializedError{}, true},
		"epoch":       {&barrierinit.EpochConflictError{Epoch: 2}, true},
		"wrapped":     {fmt.Errorf("claim: %w", &barrierinit.BarrierAlreadyInitializedError{}), true},
		"store":       {&barrierinit.StoreError{Op: "claim init record", Err: errors.New("raft timeout")}, false},
		"unclassfied": {errors.New("deadline exceeded"), false},
	} {
		t.Run(name, func(t *testing.T) {
			var refusal tenant.ClaimRefusal
			got := errors.As(tc.err, &refusal) && refusal.ClaimRefused()
			if got != tc.want {
				t.Fatalf("ClaimRefused(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}
