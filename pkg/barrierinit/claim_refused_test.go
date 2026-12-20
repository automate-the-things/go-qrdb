// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
		"unguarded":   {&barrierinit.StoreError{Op: "claim init record", Err: &barrierinit.GuardedWritesUnavailableError{}}, true},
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
