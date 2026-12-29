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
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/pin"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// errOwnMark is what a lookThroughError answers for by itself.
var errOwnMark = errors.New("own mark")

// ownDetailError is what a lookThroughError's As method builds by itself.
type ownDetailError struct{ detail string }

func (e *ownDetailError) Error() string { return e.detail }

// lookThroughError is a wrapper whose Is and As methods look through its own
// cause, so they answer for errors far below it without an Unwrap step.
type lookThroughError struct{ err error }

func (e *lookThroughError) Error() string { return "look through: " + e.err.Error() }
func (e *lookThroughError) Unwrap() error { return e.err }

func (e *lookThroughError) Is(target error) bool {
	return target == errOwnMark || errors.Is(e.err, target)
}

func (e *lookThroughError) As(target any) bool {
	if own, ok := target.(**ownDetailError); ok {
		*own = &ownDetailError{detail: "own"}
		return true
	}
	return errors.As(e.err, target)
}

// TestWireLeaf_FoundInEveryChainShape finds a wire leaf that is the error
// itself, wrapped, or joined with others, and names only that leaf's cause.
func TestWireLeaf_FoundInEveryChainShape(t *testing.T) {
	cause := errors.New("provider text")
	second := errors.New("second provider text")
	leaf := &dek.KeyWrapFailedError{TenantID: "acme", Version: 1, Err: cause}
	other := &dek.KeyWrapFailedError{TenantID: "acme", Version: 2, Err: second}
	plain := errors.New("plain")
	for name, tc := range map[string]struct {
		err    error
		found  bool
		causes []error
	}{
		"nil":              {nil, false, nil},
		"plain":            {plain, false, nil},
		"wrapped plain":    {fmt.Errorf("context: %w", plain), false, nil},
		"joined plain":     {errors.Join(plain, cause), false, nil},
		"direct":           {leaf, true, []error{cause}},
		"wrapped":          {fmt.Errorf("a: %w", fmt.Errorf("b: %w", leaf)), true, []error{cause}},
		"joined":           {errors.Join(plain, fmt.Errorf("b: %w", leaf)), true, []error{cause}},
		"two leaves":       {errors.Join(leaf, plain, other), true, []error{cause, second}},
		"no cause":         {&dek.KeyWrapFailedError{TenantID: "acme"}, true, nil},
		"no cause wrapped": {fmt.Errorf("a: %w", &dek.KeyWrapFailedError{TenantID: "acme"}), true, nil},
	} {
		t.Run(name, func(t *testing.T) {
			if got := wireLeafIn(tc.err); got != tc.found {
				t.Errorf("wireLeafIn = %v, want %v", got, tc.found)
			}
			got := wireLeafCauses(tc.err)
			if len(got) != len(tc.causes) {
				t.Fatalf("wireLeafCauses = %v, want %v", got, tc.causes)
			}
			for i := range got {
				if got[i] != tc.causes[i] {
					t.Errorf("wireLeafCauses[%d] = %v, want %v", i, got[i], tc.causes[i])
				}
			}
			view := wireView(tc.err)
			if !tc.found && view != tc.err {
				t.Errorf("wireView = %T, want the error unchanged: it holds no wire leaf", view)
			}
			if tc.found && view.Error() != tc.err.Error() {
				t.Errorf("wireView text = %q, want %q", view, tc.err)
			}
			if again := wireView(view); again != view {
				t.Errorf("wireView of a view = %T, want the same view", again)
			}
			for _, c := range tc.causes {
				if errors.Is(view, c) {
					t.Errorf("the view answers for the cut-off cause %v", c)
				}
			}
		})
	}
}

// TestWireView_AnswersForTheErrorsItKeeps: the view of a chain answers Is and
// As for each wrapper and for the leaf, by identity and by type.
func TestWireView_AnswersForTheErrorsItKeeps(t *testing.T) {
	leaf := &dek.KeyWrapFailedError{TenantID: "acme", Version: 1, Err: errors.New("provider text")}
	wrapper := &wrappedError{leaf}
	outer := fmt.Errorf("outer: %w", wrapper)
	view := wireView(outer)
	for name, target := range map[string]error{
		"outer": outer, "wrapper": wrapper, "leaf": leaf, "leaf sentinel": dek.ErrKeyWrapFailed,
	} {
		if !errors.Is(view, target) {
			t.Errorf("Is(%s) = false, want true", name)
		}
	}
	if errors.Is(view, dek.ErrUnknownKey) {
		t.Error("Is(dek.ErrUnknownKey) = true, want false: it is not in the chain")
	}
	var gotWrapper *wrappedError
	if !errors.As(view, &gotWrapper) || gotWrapper != wrapper {
		t.Errorf("As(wrapper) = %v, want the wrapper itself", gotWrapper)
	}
	var gotLeaf *dek.KeyWrapFailedError
	if !errors.As(view, &gotLeaf) || gotLeaf != leaf {
		t.Errorf("As(leaf) = %v, want the leaf itself", gotLeaf)
	}
}

// TestWireView_RefusesAMethodThatLooksThroughTheCause: a wrapper's own Is and
// As methods still answer for the wrapper, never for the cut-off cause.
func TestWireView_RefusesAMethodThatLooksThroughTheCause(t *testing.T) {
	cause := &service.CommandConflictError{Message: "provider text"}
	err := &lookThroughError{&dek.KeyWrapFailedError{TenantID: "acme", Version: 1, Err: cause}}
	var conflict *service.CommandConflictError
	if !errors.Is(err, cause) || !errors.As(err, &conflict) {
		t.Fatal("in process the wrapper does not answer for the provider's error")
	}
	view := wireView(err)
	if !errors.Is(view, errOwnMark) {
		t.Error("Is(own mark) = false, want true: the wrapper answers for it by itself")
	}
	if errors.Is(view, cause) {
		t.Error("Is(cause) = true, want false: the cause is cut off")
	}
	var own *ownDetailError
	if !errors.As(view, &own) || own.detail != "own" {
		t.Errorf("As(own detail) = %v, want the wrapper's own answer", own)
	}
	conflict = nil
	if errors.As(view, &conflict) {
		t.Errorf("As(cause) = %v, want none: the cause is cut off", conflict)
	}
}

// TestWireView_AsRefusesAnInvalidTarget refuses a nil target, a non-pointer
// and a nil pointer instead of panicking.
func TestWireView_AsRefusesAnInvalidTarget(t *testing.T) {
	leaf := &dek.KeyWrapFailedError{TenantID: "acme", Version: 1, Err: errors.New("provider text")}
	var nilPtr *error
	for form, view := range map[string]error{
		"leaf":    wireView(leaf),
		"wrapped": wireView(&wrappedError{leaf}),
	} {
		x, ok := view.(interface{ As(any) bool })
		if !ok {
			t.Fatalf("%s: wireView = %T, want a view with an As method", form, view)
		}
		for name, target := range map[string]any{
			"nil":         nil,
			"non-pointer": struct{}{},
			"nil pointer": nilPtr,
		} {
			if x.As(target) {
				t.Errorf("%s: As(%s) = true, want false", form, name)
			}
		}
	}
}

// TestWireView_KeepsAnErrorJoinedWithTheLeaf: an error joined beside a wire
// leaf still gives its own refusal and delay, though the leaf's cut-off cause
// has the same type.
func TestWireView_KeepsAnErrorJoinedWithTheLeaf(t *testing.T) {
	below := func(cause error) error {
		return &dek.KeyWrapFailedError{TenantID: "acme", Version: 1, Err: cause}
	}
	delayed := errors.Join(below(&pin.SOPINLockedError{RetryAfter: time.Hour}), &pin.SOPINLockedError{RetryAfter: time.Second})
	if d, ok := RetryAfter(delayed); !ok || d != time.Second {
		t.Errorf("RetryAfter = %v, %v; want %v, true: the joined error's own delay", d, ok, time.Second)
	}
	beside := &service.CommandConflictError{Message: "beside"}
	var got *service.CommandConflictError
	if !errors.As(wireView(errors.Join(below(&service.CommandConflictError{Message: "below"}), beside)), &got) || got != beside {
		t.Errorf("As = %v, want the joined conflict and not the cut-off one", got)
	}
}
