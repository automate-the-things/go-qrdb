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

package errclass

import (
	"errors"
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// TestKeyPrunedError_IsMatchesTheWrapperItself answers errors.Is for the
// pruned wrapper by its own identity, and refuses the cut-off outcome.
func TestKeyPrunedError_IsMatchesTheWrapperItself(t *testing.T) {
	outage := &seal.BarrierKeyUnavailableError{Barrier: "tenant/t", Err: seal.ErrSealed}
	wrapper := fmt.Errorf("unseal tenant/t: %w", outage)
	pruned := pruneKeyErrors(wrapper)
	p, ok := pruned.(*keyPrunedError)
	if !ok {
		t.Fatalf("pruneKeyErrors = %T, want *keyPrunedError", pruned)
	}
	if !p.Is(wrapper) {
		t.Error("Is(wrapper) = false, want true: the wrapper is the pruned error itself")
	}
	if p.Is(outage) {
		t.Error("Is(outage) = true, want false: the outcome is cut off")
	}
	if p.Is(seal.ErrSealed) {
		t.Error("Is(seal.ErrSealed) = true, want false: the outcome's cause is cut off")
	}
}

// TestKeyPrunedError_AsRefusesAnInvalidTarget refuses a nil target, a
// non-pointer and a nil pointer instead of panicking.
func TestKeyPrunedError_AsRefusesAnInvalidTarget(t *testing.T) {
	outage := &seal.BarrierKeyUnavailableError{Barrier: "tenant/t", Err: seal.ErrSealed}
	p := &keyPrunedError{err: fmt.Errorf("unseal: %w", outage)}
	var nilPtr *error
	for name, target := range map[string]any{
		"nil":         nil,
		"non-pointer": struct{}{},
		"nil pointer": nilPtr,
	} {
		if p.As(target) {
			t.Errorf("As(%s) = true, want false", name)
		}
	}
}

// TestOwnLevelError_ErrorAndAsInvalidTarget prints the wrapped error's own
// text and refuses a non-pointer or nil pointer As target.
func TestOwnLevelError_ErrorAndAsInvalidTarget(t *testing.T) {
	base := errors.New("own level")
	l := ownLevelError{err: base}
	if got := l.Error(); got != base.Error() {
		t.Errorf("Error = %q, want %q", got, base.Error())
	}
	if l.As(struct{}{}) {
		t.Error("As(non-pointer) = true, want false")
	}
	var nilPtr *error
	if l.As(nilPtr) {
		t.Error("As(nil pointer) = true, want false")
	}
	var target error
	if !l.As(&target) || target != base {
		t.Errorf("As(&error) = %v, want the wrapped error", target)
	}
}

// TestRetryAfter_KeyOutcomeNamesNoDelay reports no delay for a key
// provider's outcome on its own, whatever its cause says.
func TestRetryAfter_KeyOutcomeNamesNoDelay(t *testing.T) {
	for name, err := range map[string]error{
		"outage":  &seal.BarrierKeyUnavailableError{Barrier: "tenant/t", Err: seal.ErrSealed},
		"refusal": &seal.BarrierKeyRefusedError{Barrier: "tenant/t", Reason: "policy says no"},
	} {
		if d, ok := RetryAfter(err); ok || d != 0 {
			t.Errorf("%s: RetryAfter = %v, %v; want 0, false", name, d, ok)
		}
	}
}
