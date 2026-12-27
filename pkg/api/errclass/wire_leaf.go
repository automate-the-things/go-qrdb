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

	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// A wire leaf is an error whose cause never reaches a transport: a
// *dek.KeyWrapFailedError keeps the key-wrap provider's error as its cause
// for errors.Is and errors.As in process, and that error may quote the key it
// was handed (docs/SPEC.md, the provider's diagnostic is never returned to a
// caller). A *seal.BackendPinRefusedError is one too: its cause is the error of
// the program's receiver, which was handed the PIN and may quote it.
// Every field a transport builds -- the class, the message, the
// refusal reason and metadata, the retry delay -- is read from wireView(err),
// the chain with each wire leaf's cause cut off, so no row of the table and
// no refusal encoder can find a typed error the provider returned (a
// *service.CommandConflictError whose Message quotes the key) below it.

// isWireLeaf reports whether err itself is a wire leaf.
func isWireLeaf(err error) bool {
	return isLeafOf[*dek.KeyWrapFailedError](err) || isLeafOf[*seal.BackendPinRefusedError](err)
}

// wireLeafIn reports whether err's chain holds a wire leaf.
func wireLeafIn(err error) bool {
	if err == nil {
		return false
	}
	if isWireLeaf(err) {
		return true
	}
	if u, ok := err.(interface{ Unwrap() []error }); ok {
		for _, e := range u.Unwrap() {
			if wireLeafIn(e) {
				return true
			}
		}
		return false
	}
	return wireLeafIn(errors.Unwrap(err))
}

// wireLeafCauses are the causes of the wire leaves in err's chain: what
// wireView cuts off.
func wireLeafCauses(err error) []error {
	if err == nil {
		return nil
	}
	if isWireLeaf(err) {
		if c := errors.Unwrap(err); c != nil {
			return []error{c}
		}
		return nil
	}
	if u, ok := err.(interface{ Unwrap() []error }); ok {
		var causes []error
		for _, e := range u.Unwrap() {
			causes = append(causes, wireLeafCauses(e)...)
		}
		return causes
	}
	return wireLeafCauses(errors.Unwrap(err))
}

// wireView is err as a transport sees it: each wire leaf in its chain ends
// the chain. An err that holds none is returned unchanged, and a view is its
// own view.
func wireView(err error) error {
	switch {
	case !wireLeafIn(err):
		return err
	case isWireLeaf(err):
		return wireLeafOnlyError{err: err}
	}
	return &wireCutError{err: err, cut: wireLeafCauses(err)}
}

// wireCutError is one error of a chain that holds a wire leaf, seen without
// the leaf's cause: it answers Is and As for err itself, never for a target
// only the cut-off cause answers, and unwraps to err's children seen the same
// way. Its text is err's own: a wire leaf's text already omits its cause.
type wireCutError struct {
	err error
	cut []error
}

func (c *wireCutError) Error() string { return c.err.Error() }

// Is reports whether err itself is target, by identity or by err's own Is
// method. A target a cut-off cause answers is refused even when err's Is
// method would answer it by looking through its cause.
func (c *wireCutError) Is(target error) bool {
	for _, cause := range c.cut {
		if errors.Is(cause, target) {
			return false
		}
	}
	if t := reflect.TypeOf(c.err); t.Comparable() && reflect.TypeOf(target) == t && c.err == target {
		return true
	}
	x, ok := c.err.(interface{ Is(error) bool })
	return ok && x.Is(target)
}

// As sets target to err itself when err's type is assignable to it, or by
// err's own As method; a target type a cut-off cause answers is refused to
// that method, which may look through err's cause.
func (c *wireCutError) As(target any) bool {
	val := reflect.ValueOf(target)
	if target == nil || val.Kind() != reflect.Pointer || val.IsNil() {
		return false
	}
	want := val.Type().Elem()
	if reflect.TypeOf(c.err).AssignableTo(want) {
		val.Elem().Set(reflect.ValueOf(c.err))
		return true
	}
	x, ok := c.err.(interface{ As(any) bool })
	if !ok {
		return false
	}
	for _, cause := range c.cut {
		if errors.As(cause, reflect.New(want).Interface()) {
			return false
		}
	}
	return x.As(target)
}

// Unwrap returns err's children seen through wireView.
func (c *wireCutError) Unwrap() []error {
	var children []error
	if u, ok := c.err.(interface{ Unwrap() []error }); ok {
		children = u.Unwrap()
	} else if u, ok := c.err.(interface{ Unwrap() error }); ok {
		children = []error{u.Unwrap()}
	}
	viewed := make([]error, 0, len(children))
	for _, ch := range children {
		if ch != nil {
			viewed = append(viewed, wireView(ch))
		}
	}
	return viewed
}

// wireLeafOnlyError is a wire leaf with nothing below it: it answers Is and As for
// the leaf alone and unwraps to nothing.
type wireLeafOnlyError struct{ err error }

func (l wireLeafOnlyError) Error() string { return l.err.Error() }

func (l wireLeafOnlyError) Is(target error) bool {
	if l.err == target {
		return true
	}
	x, ok := l.err.(interface{ Is(error) bool })
	return ok && x.Is(target)
}

func (l wireLeafOnlyError) As(target any) bool {
	val := reflect.ValueOf(target)
	if target == nil || val.Kind() != reflect.Pointer || val.IsNil() {
		return false
	}
	if !reflect.TypeOf(l.err).AssignableTo(val.Type().Elem()) {
		return false
	}
	val.Elem().Set(reflect.ValueOf(l.err))
	return true
}
