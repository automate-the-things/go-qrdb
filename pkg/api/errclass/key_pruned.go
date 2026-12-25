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
	"reflect"
)

// pruneKeyErrors returns, of err's chain, only the errors that wrap a key
// provider error (keyErrorAt): each keeps its own structured identity -- an
// outer seal.UnsealError still answers errors.Is(err, seal.ErrUnsealFailed)
// and errors.As -- while the provider's outcome, everything it wraps, and
// every error joined beside it are cut off, so no field of the outcome or of
// a cause that came with it can be reached through the result. An err that
// is itself a key provider error prunes to nil; one that carries none is
// returned unchanged.
func pruneKeyErrors(err error) error {
	switch {
	case err == nil || keyErrorAt(err):
		return nil
	case outermostKeyError(err) == nil:
		return err
	}
	return &keyPrunedError{err: err}
}

// keyPrunedError is one error of a chain that wraps a key provider error, seen
// without it: it answers Is and As for err itself, never for what err wraps,
// and unwraps to err's children pruned the same way.
type keyPrunedError struct{ err error }

// Error is the sanitized outcome's text (Message), never err's own, which
// prints the provider's cause.
func (p *keyPrunedError) Error() string { return sanitizedKeyOutcome(p.err).Error() }

// Is reports whether err itself is target, by identity or by err's own Is
// method. A target the cut-off key provider error answers is refused even
// when err's Is method would answer it by looking through its cause.
func (p *keyPrunedError) Is(target error) bool {
	if errors.Is(outermostKeyError(p.err), target) {
		return false
	}
	if t := reflect.TypeOf(p.err); t.Comparable() && reflect.TypeOf(target) == t && p.err == target {
		return true
	}
	x, ok := p.err.(interface{ Is(error) bool })
	return ok && x.Is(target)
}

// As sets target to err itself when err's type is assignable to it, or by
// err's own As method; a target type the cut-off key provider error answers
// is refused to that method, which may look through err's cause.
func (p *keyPrunedError) As(target any) bool {
	val := reflect.ValueOf(target)
	if target == nil || val.Kind() != reflect.Pointer || val.IsNil() {
		return false
	}
	want := val.Type().Elem()
	if reflect.TypeOf(p.err).AssignableTo(want) {
		val.Elem().Set(reflect.ValueOf(p.err))
		return true
	}
	x, ok := p.err.(interface{ As(any) bool })
	if !ok || errors.As(outermostKeyError(p.err), reflect.New(want).Interface()) {
		return false
	}
	return x.As(target)
}

// Unwrap returns err's children that wrap a key provider error, each
// pruned: the provider error itself, and every child that carries none, are
// dropped.
func (p *keyPrunedError) Unwrap() []error {
	var children []error
	if u, ok := p.err.(interface{ Unwrap() []error }); ok {
		children = u.Unwrap()
	} else if u, ok := p.err.(interface{ Unwrap() error }); ok {
		children = []error{u.Unwrap()}
	}
	pruned := make([]error, 0, len(children))
	for _, c := range children {
		if c != nil && !keyErrorAt(c) && outermostKeyError(c) != nil {
			pruned = append(pruned, &keyPrunedError{err: c})
		}
	}
	return pruned
}
